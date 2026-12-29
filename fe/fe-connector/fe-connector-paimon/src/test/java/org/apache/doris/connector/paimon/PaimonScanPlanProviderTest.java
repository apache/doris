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

import org.apache.doris.connector.spi.ConnectorBrokerAddress;
import org.apache.doris.connector.spi.ConnectorCapability;
import org.apache.doris.connector.spi.ConnectorContext;
import org.apache.doris.connector.spi.ConnectorSession;
import org.apache.doris.connector.spi.ConnectorStatementScope;
import org.apache.doris.connector.spi.ConnectorStorageContext;
import org.apache.doris.connector.spi.ConnectorType;
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.handle.ConnectorColumnHandle;
import org.apache.doris.connector.spi.mvcc.ConnectorMvccSnapshot;
import org.apache.doris.connector.spi.pushdown.ConnectorAnd;
import org.apache.doris.connector.spi.pushdown.ConnectorColumnRef;
import org.apache.doris.connector.spi.pushdown.ConnectorComparison;
import org.apache.doris.connector.spi.pushdown.ConnectorExpression;
import org.apache.doris.connector.spi.pushdown.ConnectorLiteral;
import org.apache.doris.connector.spi.scan.ConnectorScanRange;
import org.apache.doris.connector.spi.scan.ConnectorScanRequest;
import org.apache.doris.connector.spi.scan.ConnectorVectorSearch;
import org.apache.doris.connector.spi.scan.ScanNodePropertyKeys;
import org.apache.doris.filesystem.FileSystemType;
import org.apache.doris.filesystem.properties.BackendStorageKind;
import org.apache.doris.filesystem.properties.BackendStorageProperties;
import org.apache.doris.filesystem.properties.StorageKind;
import org.apache.doris.filesystem.properties.StorageProperties;
import org.apache.doris.thrift.TExternalSearchQuery;
import org.apache.doris.thrift.TExternalSearchRequest;
import org.apache.doris.thrift.TFileRangeDesc;
import org.apache.doris.thrift.TFileScanRangeParams;
import org.apache.doris.thrift.TFileType;
import org.apache.doris.thrift.TPaimonBlobResource;
import org.apache.doris.thrift.TPaimonFileDesc;
import org.apache.doris.thrift.TPrimitiveType;
import org.apache.doris.thrift.TTableFormatFileDesc;
import org.apache.doris.thrift.TVectorSearchParams;
import org.apache.doris.thrift.schema.external.TField;
import org.apache.doris.thrift.schema.external.TFieldPtr;
import org.apache.doris.thrift.schema.external.TSchema;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.FileSystemCatalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.Blob;
import org.apache.paimon.data.Decimal;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.deletionvectors.Bitmap64DeletionVector;
import org.apache.paimon.deletionvectors.BitmapDeletionVector;
import org.apache.paimon.deletionvectors.DeletionVector;
import org.apache.paimon.deletionvectors.append.BaseAppendDeleteFileMaintainer;
import org.apache.paimon.disk.IOManager;
import org.apache.paimon.disk.IOManagerImpl;
import org.apache.paimon.fs.FileStatus;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.globalindex.IndexedSplit;
import org.apache.paimon.index.IndexFileMeta;
import org.apache.paimon.io.CompactIncrement;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.io.DataIncrement;
import org.apache.paimon.io.DataInputDeserializer;
import org.apache.paimon.io.DataInputViewStreamWrapper;
import org.apache.paimon.operation.DataEvolutionSplitRead;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.reader.FileRecordIterator;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.schema.FileSystemSchemaManager;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.CatalogEnvironment;
import org.apache.paimon.table.FallbackReadFileStoreTable;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FileStoreTableFactory;
import org.apache.paimon.table.FormatTable;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.format.FormatDataSplit;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.table.source.BucketVectorSearchSplit;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.DeletionFile;
import org.apache.paimon.table.source.QueryAuthSplit;
import org.apache.paimon.table.source.RawFile;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.table.system.ReadOptimizedTable;
import org.apache.paimon.table.system.SystemTableLoader;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowKind;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.InstantiationUtil;
import org.apache.paimon.utils.JsonSerdeUtil;
import org.apache.paimon.utils.Range;
import org.apache.thrift.TSerializer;
import org.apache.thrift.protocol.TBinaryProtocol;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

/**
 * Tests for {@link PaimonScanPlanProvider#resolveTable}, pinning the transient-Table reload
 * fallback on the scan path (P5-T06). The scan path reads the handle's transient Paimon
 * {@link Table}, which becomes null after any Java serialization round-trip (cross-node /
 * plan-reuse); the reload mirrors the proven fallback in
 * {@link PaimonConnectorMetadata#getColumnHandles}.
 *
 * <p>Driven directly against {@code resolveTable} (package-private) rather than {@code planScan}
 * end-to-end: {@link FakePaimonTable#newReadBuilder()} throws, so the full scan cannot be driven
 * offline. The seam fully covers the remote {@code getTable} call, so each test uses a
 * {@link RecordingPaimonCatalogOps} fake and a {@code null} real catalog — entirely offline.
 */
public class PaimonScanPlanProviderTest {

    private static final String PAIMON_FILE_PATH_COL = "__paimon_file_path";
    private static final String PAIMON_ROW_POSITION_COL = "__paimon_row_index";

    @Test
    public void vectorSchemaHistoryIsLoadedOncePerStatement(@TempDir Path directory) throws Exception {
        TableSchema schema = new TableSchema(0,
                Collections.singletonList(new DataField(0, "v", DataTypes.INT())),
                0, Collections.emptyList(), Collections.emptyList(), Collections.emptyMap(), null);
        FileStoreTable original = FileStoreTableFactory.create(
                LocalFileIO.create(), new org.apache.paimon.fs.Path(directory.toUri()),
                schema, CatalogEnvironment.empty());
        AtomicInteger reads = new AtomicInteger();
        FileStoreTable counted = (FileStoreTable) Proxy.newProxyInstance(
                FileStoreTable.class.getClassLoader(), new Class<?>[] {FileStoreTable.class}, (proxy, method, args) -> {
                    if (method.getName().equals("schemaManager")) {
                        reads.incrementAndGet();
                    }
                    return method.invoke(original, args);
                });
        PaimonScanPlanProvider provider = new PaimonScanPlanProvider(
                PaimonCatalogProperties.of(Collections.emptyMap()), new RecordingPaimonCatalogOps());
        PaimonTableHandle handle = new PaimonTableHandle("db", "t", Collections.emptyList(), Collections.emptyList());
        ConnectorVectorSearch search =
                new ConnectorVectorSearch(
                        new TExternalSearchRequest().setSearchQuery(
                                TExternalSearchQuery.vector_search(
                                        new TVectorSearchParams().setColumn("v"))),
                        "_distance", true, Optional.empty());
        ConnectorSession session = sessionWithProps(Collections.emptyMap(), new TestStatementScope());
        Assertions.assertTrue(provider.compatibleVectorSchema(session, handle, counted, search));
        int firstReadCount = reads.get();
        Assertions.assertTrue(firstReadCount > 0);
        Assertions.assertTrue(provider.compatibleVectorSchema(session, handle, counted, search));
        Assertions.assertEquals(firstReadCount, reads.get());
        ConnectorSession otherStatement = sessionWithProps(Collections.emptyMap(), new TestStatementScope());
        Assertions.assertTrue(provider.compatibleVectorSchema(otherStatement, handle, counted, search));
        Assertions.assertTrue(reads.get() > firstReadCount);
    }

    @Test
    public void coarseSizeIsLimitedToNativeColumnarFiles() {
        Assertions.assertEquals(512 * MB,
                PaimonScanPlanProvider.coarseSplitSizeForRawFile("a.parquet", "orc", 512 * MB));
        Assertions.assertEquals(512 * MB,
                PaimonScanPlanProvider.coarseSplitSizeForRawFile("a.orc", "parquet", 512 * MB));
        Assertions.assertEquals(-1,
                PaimonScanPlanProvider.coarseSplitSizeForRawFile("a.avro", "avro", 512 * MB));
        Assertions.assertEquals(-1,
                PaimonScanPlanProvider.coarseSplitSizeForRawFile("a.parquet", "parquet", 0));
    }

    @Test
    public void scanReuseNamespaceUsesConnectorType() {
        String prefix = new PaimonConnectorProvider().getType() + ".";
        Assertions.assertTrue(PaimonScanPlanProvider.SCAN_REUSE_NAMESPACE.startsWith(prefix));
    }

    @Test
    public void descriptorReadsSharePayloadResourcesAndPreserveCachePolicy() throws Exception {
        PaimonScanPlanProvider provider = new PaimonScanPlanProvider(
                PaimonCatalogProperties.of(Collections.emptyMap()), new RecordingPaimonCatalogOps());
        Map<String, String> props = new HashMap<>();
        props.put("paimon.options_json", "{\"blob-as-descriptor\":\"true\"}");
        TFileScanRangeParams params = new TFileScanRangeParams()
                .setFileType(org.apache.doris.thrift.TFileType.FILE_HDFS)
                .setHdfsParams(new org.apache.doris.thrift.THdfsParams().setFsName("hdfs://default"))
                .setProperties(Collections.singletonMap("key", "value"))
                .setBrokerAddresses(Collections.singletonList(
                        new org.apache.doris.thrift.TNetworkAddress("broker", 8000)));
        TPaimonBlobResource paimonBlobResource = new TPaimonBlobResource()
                .setFileType(params.getFileType()).setHdfsParams(params.getHdfsParams())
                .setProperties(params.getProperties()).setBrokerAddresses(params.getBrokerAddresses());
        props.put(PaimonScanPlanProvider.BLOB_READ_RESOURCE, Base64.getEncoder().encodeToString(
                new TSerializer(new TBinaryProtocol.Factory()).serialize(paimonBlobResource)));
        provider.populateScanLevelParams(params, props);
        Map<String, org.apache.doris.thrift.TBlobReadResource> resources = params.getBlobReadResources();
        int sourceId = 1;
        for (org.apache.doris.thrift.TBlobReadResource resource : resources.values()) {
            Assertions.assertEquals(org.apache.doris.thrift.TBlobReadProvider.PAIMON, resource.getProvider());
            resource.setSourceId(sourceId++);
            Assertions.assertEquals("value", resource.getPaimonResource().getProperties().get("key"));
            Assertions.assertEquals("hdfs://default", resource.getPaimonResource().getHdfsParams().getFsName());
            Assertions.assertEquals(params.getBrokerAddresses(), resource.getPaimonResource().getBrokerAddresses());
        }
        Assertions.assertEquals(2, resources.size());
        for (String producer : Arrays.asList("native_append", "native_pk", "jni")) {
            for (boolean admit : new boolean[] {true, false}) {
                TPaimonFileDesc split = new TPaimonFileDesc();
                if (producer.equals("native_append")) {
                    split.setBlobFiles(Collections.emptyList());
                } else if (producer.equals("native_pk")) {
                    split.setBlobDescriptorFieldIds(Collections.singletonList(1));
                } else {
                    split.setReaderType(org.apache.doris.thrift.TPaimonReaderType.PAIMON_JNI);
                }
                TFileRangeDesc range = new TFileRangeDesc().setFileCacheAdmission(admit)
                        .setTableFormatParams(new TTableFormatFileDesc().setPaimonParams(split));
                provider.bindBlobReadResources(range, resources);
                String key = admit ? "raw" : "raw.no-cache";
                Assertions.assertEquals(resources.get(key).getSourceId(), split.getBlobReadSourceId());
                Assertions.assertEquals(admit, resources.get(key).getPaimonResource().isFileCacheAdmission());
            }
        }
        // A pathless JNI scan has no scan-level file_type, but still needs its storage binding.
        TFileScanRangeParams jniScan = new TFileScanRangeParams();
        provider.populateScanLevelParams(jniScan, props);
        Assertions.assertFalse(jniScan.isSetFileType());
        Assertions.assertEquals(paimonBlobResource, jniScan.getBlobReadResources().get("raw").getPaimonResource());
        Assertions.assertThrows(DorisConnectorException.class, () -> provider.populateScanLevelParams(
                jniScan, Collections.singletonMap(PaimonScanPlanProvider.BLOB_READ_RESOURCE, "invalid")));
        // Reusing params for eager content must not retain resources from descriptor mode.
        provider.populateScanLevelParams(params, Collections.emptyMap());
        Assertions.assertFalse(params.isSetBlobReadResources());
    }

    @Test
    public void managedBlobReadsUseNativeInputsAndRetainJniFallback(@TempDir Path warehouse) throws Exception {
        try (Catalog catalog = new FileSystemCatalog(LocalFileIO.create(),
                new org.apache.paimon.fs.Path(warehouse.toUri()))) {
            catalog.createDatabase("db", false);
            for (String name : Arrays.asList("append_blob", "pk_raw_blob", "pk_merge_blob")) {
                boolean primaryKey = name.startsWith("pk_");
                boolean requiresMerge = name.equals("pk_merge_blob");
                Identifier id = Identifier.create("db", name);
                Schema.Builder schema = Schema.newBuilder().column("id", DataTypes.INT())
                        .column("payload", DataTypes.BLOB()).option("blob-field", "payload")
                        .option("file.format", "parquet");
                if (primaryKey) {
                    schema.primaryKey("id").option("bucket", "1")
                            .option("deletion-vectors.enabled", String.valueOf(!requiresMerge))
                            .option("changelog-producer", "none");
                } else {
                    schema.option("bucket", "-1").option("row-tracking.enabled", "true")
                            .option("data-evolution.enabled", "true");
                }
                catalog.createTable(id, schema.build(), false);
                FileStoreTable table = (FileStoreTable) catalog.getTable(id);
                BatchWriteBuilder writer = table.newBatchWriteBuilder();
                try (IOManager ioManager = new IOManagerImpl(warehouse.toString());
                        BatchTableWrite write = writer.newWrite().withIOManager(ioManager);
                        BatchTableCommit commit = writer.newCommit()) {
                    write.write(GenericRow.of(1, org.apache.paimon.data.Blob.fromData(new byte[] {0, 1, -1})));
                    write.write(GenericRow.of(2, null));
                    commit.commit(write.prepareCommit());
                }
                if (requiresMerge) {
                    BatchWriteBuilder update = table.newBatchWriteBuilder();
                    try (IOManager ioManager = new IOManagerImpl(warehouse.toString());
                            BatchTableWrite write = update.newWrite().withIOManager(ioManager);
                            BatchTableCommit commit = update.newCommit()) {
                        write.write(GenericRow.of(1, org.apache.paimon.data.Blob.fromData(new byte[] {42})));
                        commit.commit(write.prepareCommit());
                    }
                }
                RecordingPaimonCatalogOps ops = new RecordingPaimonCatalogOps();
                ops.table = catalog.getTable(id);
                PaimonScanPlanProvider provider = new PaimonScanPlanProvider(
                        PaimonCatalogProperties.of(Collections.emptyMap()), ops);
                PaimonTableHandle handle = new PaimonTableHandle("db", name, Collections.emptyList(),
                        Collections.emptyList());
                List<ConnectorColumnHandle> columns = Arrays.asList(new PaimonColumnHandle("id", 0),
                        new PaimonColumnHandle("payload", 1));
                for (boolean forceJni : Arrays.asList(false, true)) {
                    List<ConnectorScanRange> ranges = provider.planScan(
                            sessionWithProps(Collections.singletonMap("force_jni_scanner", String.valueOf(forceJni))),
                            ConnectorScanRequest.builder(handle, columns).build());
                    Assertions.assertFalse(ranges.isEmpty());
                    Map<String, String> legacyScannerProperties = new HashMap<>();
                    legacyScannerProperties.put("force_jni_scanner", String.valueOf(forceJni));
                    legacyScannerProperties.put("enable_file_scanner_v2", "false");
                    List<ConnectorScanRange> legacyScannerRanges = provider.planScan(
                            sessionWithProps(legacyScannerProperties),
                            ConnectorScanRequest.builder(handle, columns).build());
                    Assertions.assertEquals(ranges.size(), legacyScannerRanges.size());
                    for (int index = 0; index < ranges.size(); index++) {
                        Assertions.assertEquals(ranges.get(index).isNativeReadRange(),
                                legacyScannerRanges.get(index).isNativeReadRange());
                    }
                    for (ConnectorScanRange range : ranges) {
                        Assertions.assertEquals(!forceJni && !requiresMerge, range.isNativeReadRange());
                        org.apache.doris.thrift.TTableFormatFileDesc format =
                                new org.apache.doris.thrift.TTableFormatFileDesc();
                        range.populateRangeParams(format, new org.apache.doris.thrift.TFileRangeDesc());
                        org.apache.doris.thrift.TPaimonFileDesc params = format.getPaimonParams();
                        if (forceJni || requiresMerge) {
                            Assertions.assertFalse(params.isSetBlobFiles());
                            Assertions.assertFalse(params.isSetBlobDescriptorFieldIds());
                        } else if (primaryKey) {
                            Assertions.assertEquals(Collections.singletonList(1), params.getBlobDescriptorFieldIds());
                        } else {
                            Assertions.assertFalse(params.getBlobFiles().isEmpty());
                            Assertions.assertEquals(2, params.getAnchorRowCount());
                            Assertions.assertEquals(1, params.getBlobFiles().get(0).getFieldId());
                        }
                    }
                }
                ops.table = ops.table.copy(Collections.singletonMap("blob-as-descriptor", "true"));
                Map<String, String> descriptorProps = provider.getScanNodeProperties(
                        sessionWithProps(Collections.singletonMap("force_jni_scanner", "true")),
                        handle, columns, Optional.empty());
                TFileScanRangeParams jniParams = new TFileScanRangeParams();
                provider.populateScanLevelParams(jniParams, descriptorProps);
                Assertions.assertFalse(jniParams.isSetFileType());
                Assertions.assertEquals(TFileType.FILE_LOCAL,
                        jniParams.getBlobReadResources().get("raw").getPaimonResource().getFileType());
                int sourceId = 1;
                for (org.apache.doris.thrift.TBlobReadResource resource : jniParams.getBlobReadResources().values()) {
                    resource.setSourceId(sourceId++);
                }
                List<ConnectorScanRange> jniRanges = provider.planScan(
                        sessionWithProps(Collections.singletonMap("force_jni_scanner", "true")),
                        ConnectorScanRequest.builder(handle, columns).build());
                Assertions.assertFalse(jniRanges.isEmpty());
                for (ConnectorScanRange range : jniRanges) {
                    Assertions.assertFalse(range.getPath().isPresent());
                    TFileRangeDesc thriftRange = new TFileRangeDesc();
                    TTableFormatFileDesc tableFormat = new TTableFormatFileDesc();
                    range.populateRangeParams(tableFormat, thriftRange);
                    thriftRange.setTableFormatParams(tableFormat);
                    provider.bindBlobReadResources(thriftRange, jniParams.getBlobReadResources());
                    Assertions.assertEquals(jniParams.getBlobReadResources().get("raw").getSourceId(),
                            tableFormat.getPaimonParams().getBlobReadSourceId());
                }
                if (!primaryKey) {
                    assertAppendBlobUrisMatchSdk(table);
                }
                Assertions.assertEquals("FILE", PaimonTypeMapping.toConnectorType(
                        table.rowType().getTypeAt(1), PaimonTypeMapping.Options.DEFAULT).getTypeName());
                if (primaryKey) {
                    Assertions.assertEquals(Collections.singletonList(1),
                            PaimonBlobScanPlanner.descriptorFieldIds(table, Collections.singleton("payload")));
                    Assertions.assertTrue(PaimonBlobScanPlanner.descriptorFieldIds(table, Collections.singleton("id")).isEmpty());
                }
            }
        }
    }

    @Test
    public void appendBlobPacksRequireExactAnchorCoverage(@TempDir Path warehouse) throws Exception {
        try (Catalog catalog = new FileSystemCatalog(LocalFileIO.create(),
                new org.apache.paimon.fs.Path(warehouse.toUri()))) {
            catalog.createDatabase("db", false);
            Identifier id = Identifier.create("db", "append_blob_coverage");
            catalog.createTable(id, Schema.newBuilder().column("id", DataTypes.INT())
                    .column("payload", DataTypes.BLOB()).column("thumbnail", DataTypes.BLOB())
                    .option("blob-field", "payload,thumbnail").option("file.format", "parquet")
                    .option("bucket", "-1").option("row-tracking.enabled", "true")
                    .option("data-evolution.enabled", "true").build(), false);
            FileStoreTable table = (FileStoreTable) catalog.getTable(id);
            BatchWriteBuilder builder = table.newBatchWriteBuilder();
            try (IOManager ioManager = new IOManagerImpl(warehouse.toString());
                    BatchTableWrite write = builder.newWrite().withIOManager(ioManager);
                    BatchTableCommit commit = builder.newCommit()) {
                for (int row = 0; row < 6; row++) {
                    write.write(GenericRow.of(row, Blob.fromData(new byte[] {(byte) row}),
                            Blob.fromData(new byte[] {(byte) (row + 10)})));
                }
                commit.commit(write.prepareCommit());
            }
            DataSplit original = (DataSplit) table.newReadBuilder().newScan().plan().splits().get(0);
            // Keep real SDK schemas and pack metadata, and vary only the manifest row intervals.
            DataFileMeta anchor = original.dataFiles().stream().filter(file -> file.fileName().endsWith(".parquet"))
                    .findFirst().orElseThrow().assignFirstRowId(100);
            DataFileMeta payload = original.dataFiles().stream()
                    .filter(file -> file.fileName().endsWith(".blob")
                            && file.writeCols().equals(Collections.singletonList("payload")))
                    .findFirst().orElseThrow();
            DataFileMeta thumbnail = original.dataFiles().stream()
                    .filter(file -> file.fileName().endsWith(".blob")
                            && file.writeCols().equals(Collections.singletonList("thumbnail")))
                    .findFirst().orElseThrow().assignFirstRowId(100);
            Assertions.assertEquals(6, anchor.rowCount());
            List<String> names = Arrays.asList("complete", "contiguous_reversed", "overlap", "duplicate",
                    "missing_tail", "missing_middle", "missing_prefix");
            List<long[][]> layouts = Arrays.asList(new long[][] {{100, 6}}, new long[][] {{103, 3}, {100, 3}},
                    new long[][] {{100, 6}, {102, 2}}, new long[][] {{100, 6}, {100, 6}},
                    new long[][] {{100, 3}}, new long[][] {{100, 2}, {104, 2}}, new long[][] {{102, 4}});
            for (int layout = 0; layout < layouts.size(); layout++) {
                List<DataFileMeta> files = new ArrayList<>(Arrays.asList(anchor, thumbnail));
                for (int pack = 0; pack < layouts.get(layout).length; pack++) {
                    long[] interval = layouts.get(layout)[pack];
                    files.add(copyBlobPackRange(payload, "coverage-" + pack + ".blob", interval[0], interval[1]));
                }
                DataSplit split = DataSplit.builder().withSnapshot(original.snapshotId())
                        .withPartition(original.partition()).withBucket(original.bucket())
                        .withBucketPath(original.bucketPath()).withDataFiles(files).build();
                // SDK logical counts also equal the anchor for sparse and overlapping packs.
                for (DataEvolutionSplitRead.FieldBunch bunch : DataEvolutionSplitRead.splitFieldBunches(
                        DataEvolutionSplitRead.mergeRangesAndSort(files).get(0),
                        file -> table.schemaManager().schema(file.schemaId()).logicalRowType())) {
                    Assertions.assertEquals(anchor.rowCount(), bunch.rowCount(), names.get(layout));
                }
                for (boolean descriptor : Arrays.asList(false, true)) {
                    FileStoreTable readingTable = table.copy(
                            Collections.singletonMap("blob-as-descriptor", String.valueOf(descriptor)));
                    PaimonBlobScanPlanner planner = new PaimonBlobScanPlanner(readingTable, uri -> uri, file -> true);
                    Optional<List<PaimonScanRange>> ranges = planner.planAppend(split,
                            new HashSet<>(Arrays.asList("id", "payload", "thumbnail")),
                            Collections.emptyMap(), 1024 * 1024, 1024 * 1024);
                    Assertions.assertEquals(layout < 2, ranges.isPresent(), names.get(layout));
                    Assertions.assertTrue(planner.planAppend(split, Collections.singleton("thumbnail"),
                            Collections.emptyMap(), 1024 * 1024, 1024 * 1024).isPresent(),
                            "An unprojected BLOB layout must not disable the supported projection");
                }
            }
        }
    }

    private static DataFileMeta copyBlobPackRange(DataFileMeta file, String name, long firstRowId, long rowCount) {
        return DataFileMeta.create(name, file.fileSize(), rowCount, file.minKey(), file.maxKey(),
                file.keyStats(), file.valueStats(), file.minSequenceNumber(), file.maxSequenceNumber(),
                file.schemaId(), file.level(), file.extraFiles(), file.deleteRowCount().orElse(null),
                file.embeddedIndex(), file.fileSource().orElse(null), file.valueStatsCols(),
                file.externalPath().orElse(null), firstRowId, file.writeCols());
    }

    private static void assertAppendBlobUrisMatchSdk(FileStoreTable table) throws Exception {
        DataSplit original = (DataSplit) table.newReadBuilder().newScan().plan().splits().get(0);
        for (String scheme : Arrays.asList("oss", "s3a")) {
            String bucketPath = scheme + "://bucket/db/table/bucket-0";
            DataSplit split = DataSplit.builder().withSnapshot(original.snapshotId())
                    .withPartition(original.partition()).withBucket(original.bucket())
                    .withBucketPath(bucketPath).withDataFiles(original.dataFiles()).build();
            PaimonBlobScanPlanner planner = new PaimonBlobScanPlanner(table,
                    uri -> uri.replaceFirst("^(oss|s3a)://", "s3://"), anchor -> true);
            List<PaimonScanRange> ranges = planner.planAppend(split, Collections.singleton("payload"),
                    Collections.emptyMap(), 1024 * 1024, 1024 * 1024).orElseThrow();
            Assertions.assertFalse(ranges.isEmpty());
            String blobName = original.dataFiles().stream()
                    .filter(file -> file.fileName().endsWith(".blob")).findFirst().orElseThrow().fileName();
            String sdkUri = Blob.fromFile(table.fileIO(),
                    new org.apache.paimon.fs.Path(bucketPath, blobName).toString(), 4, 3)
                    .toDescriptor().uri();
            for (PaimonScanRange range : ranges) {
                Assertions.assertTrue(range.getPath().orElseThrow().startsWith("s3://"));
                TTableFormatFileDesc format = new TTableFormatFileDesc();
                range.populateRangeParams(format, new TFileRangeDesc());
                Assertions.assertEquals(sdkUri, format.getPaimonParams().getBlobFiles().get(0).getPath());
            }
        }
    }

    @Test
    public void descriptorResourcesUseActualTableStorageInsteadOfLogicalSplitPaths() {
        for (TFileType fileType : Arrays.asList(TFileType.FILE_S3, TFileType.FILE_HDFS, TFileType.FILE_BROKER)) {
            String location = fileType == TFileType.FILE_S3 ? "oss://bucket/db/t"
                    : fileType == TFileType.FILE_HDFS ? "hdfs://namenode:8020/db/t" : "ofs://cluster/db/t";
            Map<String, String> backend = new HashMap<>();
            backend.put("AWS_ENDPOINT", "http://minio:9000");
            backend.put("AWS_ACCESS_KEY", "static-key");
            backend.put("fs.defaultFS", "hdfs://namenode:8020");
            backend.put("hadoop.username", "reader");
            backend.put("dfs.nameservices", "nameservice");
            ConnectorStorageContext storage = new ConnectorStorageContext() {
                @Override
                public List<StorageProperties> getStorageProperties() {
                    return Collections.singletonList(fakeBackendStorage(backend));
                }

                @Override
                public Map<String, String> vendStorageCredentials(Map<String, String> raw) {
                    return Collections.singletonMap("AWS_ACCESS_KEY", "vended-key");
                }

                @Override
                public String getBackendFileType(String rawUri, Map<String, String> rawVendedCredentials) {
                    Assertions.assertEquals(location, rawUri);
                    return fileType.name();
                }

                @Override
                public List<ConnectorBrokerAddress> getBrokerAddresses() {
                    return Collections.singletonList(new ConnectorBrokerAddress("broker", 8000));
                }
            };
            Map<String, String> options = new HashMap<>();
            options.put("blob-as-descriptor", "true");
            options.put("blob-field", "payload");
            options.put("data-evolution.enabled", "true");
            options.put("row-tracking.enabled", "true");
            TableSchema schema = new TableSchema(0, Arrays.asList(new DataField(0, "id", DataTypes.INT()),
                    new DataField(1, "payload", DataTypes.BLOB())), 1, Collections.emptyList(),
                    Collections.emptyList(), options, null);
            RecordingPaimonCatalogOps ops = new RecordingPaimonCatalogOps();
            ops.table = FileStoreTableFactory.create(LocalFileIO.create(), new org.apache.paimon.fs.Path(location),
                    schema, CatalogEnvironment.empty());
            PaimonScanPlanProvider provider = new PaimonScanPlanProvider(
                    PaimonCatalogProperties.of(Collections.emptyMap()), ops, scanContext(storage));
            Map<String, String> properties = provider.getScanNodeProperties(
                    sessionWithProps(Collections.singletonMap("force_jni_scanner", "true")),
                    new PaimonTableHandle("db", "t", Collections.emptyList(), Collections.emptyList()),
                    Collections.singletonList(new PaimonColumnHandle("payload", 1)), Optional.empty());
            TFileScanRangeParams params = new TFileScanRangeParams();
            provider.populateScanLevelParams(params, properties);
            Assertions.assertFalse(params.isSetFileType());
            TPaimonBlobResource paimonBlobResource = params.getBlobReadResources().get("raw").getPaimonResource();
            Assertions.assertEquals(fileType, paimonBlobResource.getFileType());
            Assertions.assertEquals("http://minio:9000", paimonBlobResource.getProperties().get("AWS_ENDPOINT"));
            Assertions.assertEquals("vended-key", paimonBlobResource.getProperties().get("AWS_ACCESS_KEY"));
            if (fileType == TFileType.FILE_HDFS || fileType == TFileType.FILE_BROKER) {
                Assertions.assertEquals("hdfs://namenode:8020", paimonBlobResource.getHdfsParams().getFsName());
                Assertions.assertEquals("reader", paimonBlobResource.getHdfsParams().getUser());
                Assertions.assertTrue(paimonBlobResource.getHdfsParams().getHdfsConf().stream()
                        .anyMatch(conf -> conf.getKey().equals("dfs.nameservices")
                                && conf.getValue().equals("nameservice")));
            }
            if (fileType == TFileType.FILE_BROKER) {
                Assertions.assertEquals("broker", paimonBlobResource.getBrokerAddresses().get(0).getHostname());
                Assertions.assertEquals(8000, paimonBlobResource.getBrokerAddresses().get(0).getPort());
            }
            Assertions.assertTrue(paimonBlobResource.isFileCacheAdmission());
            Assertions.assertFalse(params.getBlobReadResources().get("raw.no-cache")
                    .getPaimonResource().isFileCacheAdmission());
        }
    }

    private static RowType rowType(String... columnNames) {
        RowType.Builder builder = RowType.builder();
        for (String name : columnNames) {
            builder.field(name, DataTypes.INT());
        }
        return builder.build();
    }

    @Test
    public void timestampPredicatesAreMarkedUnsafeForPaimonPlanning() {
        RowType nested = RowType.builder()
                .field("payload", DataTypes.ROW(DataTypes.TIMESTAMP(4)))
                .field("id", DataTypes.INT())
                .build();
        RowType plain = RowType.builder().field("id", DataTypes.INT()).build();

        Assertions.assertTrue(PaimonScanPlanProvider.containsTimestampType(nested));
        Assertions.assertFalse(PaimonScanPlanProvider.containsTimestampType(plain));
    }

    @Test
    public void timestampPredicateRepairOnlyAppliesToNarrowedHistoricalSchemas() {
        DataType current = DataTypes.ROW(
                DataTypes.FIELD(0, "ts", DataTypes.TIMESTAMP(0)),
                DataTypes.FIELD(1, "id", DataTypes.INT()));
        DataType samePrecision = DataTypes.ROW(
                DataTypes.FIELD(0, "ts", DataTypes.TIMESTAMP(0)),
                DataTypes.FIELD(1, "id", DataTypes.INT()));
        DataType widenedHistorical = DataTypes.ROW(
                DataTypes.FIELD(0, "ts", DataTypes.TIMESTAMP(6)),
                DataTypes.FIELD(1, "id", DataTypes.INT()));

        Assertions.assertFalse(PaimonScanPlanProvider.hasTimestampPrecisionNarrowing(
                samePrecision, current));
        Assertions.assertTrue(PaimonScanPlanProvider.hasTimestampPrecisionNarrowing(
                widenedHistorical, current));
    }

    @Test
    public void stringCastsTrackNestedFieldIdsAndIgnoreReusedNames() {
        DataType before = DataTypes.ROW(DataTypes.FIELD(3, "old", DataTypes.STRING()));
        DataType after = DataTypes.ROW(DataTypes.FIELD(3, "renamed", DataTypes.VARCHAR(3)));
        DataType replaced = DataTypes.ROW(DataTypes.FIELD(4, "old", DataTypes.VARCHAR(3)));
        Assertions.assertTrue(PaimonScanPlanProvider.needsSdkCast(before, after));
        Assertions.assertFalse(PaimonScanPlanProvider.needsSdkCast(after, before));
        Assertions.assertFalse(PaimonScanPlanProvider.needsSdkCast(before, replaced));
        Assertions.assertFalse(PaimonScanPlanProvider.needsSdkCast(after, after));
        Assertions.assertTrue(PaimonScanPlanProvider.needsSdkCast(DataTypes.ARRAY(before), DataTypes.ARRAY(after)));
        Assertions.assertTrue(PaimonScanPlanProvider.needsSdkCast(DataTypes.MAP(DataTypes.INT(), before),
                DataTypes.MAP(DataTypes.INT(), after)));
        Assertions.assertTrue(PaimonScanPlanProvider.needsSdkCast(DataTypes.MAP(DataTypes.CHAR(6), before),
                DataTypes.MAP(DataTypes.VARCHAR(3), before)));
        Assertions.assertTrue(PaimonScanPlanProvider.needsSdkCast(DataTypes.CHAR(3), DataTypes.CHAR(10)));
        Assertions.assertTrue(PaimonScanPlanProvider.needsSdkCast(DataTypes.VARCHAR(3), DataTypes.CHAR(3)));
        Assertions.assertFalse(PaimonScanPlanProvider.needsSdkCast(DataTypes.CHAR(3).notNull(), DataTypes.CHAR(3)));
        Assertions.assertFalse(PaimonScanPlanProvider.needsSdkCast(DataTypes.CHAR(3), DataTypes.VARCHAR(10)));
        Assertions.assertFalse(PaimonScanPlanProvider.hasTimestampPrecisionNarrowing(before, after));
    }

    @Test
    public void nativeCastChecksReuseBranchProjectionAndHistory(@TempDir Path warehouse) throws Exception {
        try (Catalog catalog = new FileSystemCatalog(LocalFileIO.create(),
                new org.apache.paimon.fs.Path(warehouse.toUri()))) {
            catalog.createDatabase("db", false);
            Identifier id = Identifier.create("db", "history");
            catalog.createTable(id, Schema.newBuilder().column("v", DataTypes.INT())
                    .column("ts", DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(6))
                    .option(org.apache.paimon.format.OrcOptions.ORC_TIMESTAMP_LTZ_LEGACY_TYPE.key(), "true")
                    .build(), false);
            catalog.alterTable(id, Collections.singletonList(
                    SchemaChange.updateColumnType("v", DataTypes.STRING(), true)), false);
            FileStoreTable table = (FileStoreTable) catalog.getTable(id);
            AtomicInteger projections = new AtomicInteger();
            AtomicInteger lookups = new AtomicInteger();
            FileStoreTable counted = (FileStoreTable) Proxy.newProxyInstance(
                    FileStoreTable.class.getClassLoader(), new Class<?>[] {FileStoreTable.class},
                    (proxy, method, args) -> {
                        if (method.getName().equals("schemaManager")) {
                            lookups.incrementAndGet();
                        }
                        return method.invoke(table, args);
                    });
            PaimonScanPlanProvider.NativeCastChecks checks = new PaimonScanPlanProvider(
                    PaimonCatalogProperties.of(Collections.emptyMap()), new RecordingPaimonCatalogOps())
                    .new NativeCastChecks(null, counted, new HashMap<>(), () -> {
                        projections.incrementAndGet();
                        return table.rowType();
                    });
            RawFile current = new RawFile("new.parquet", 0L, 100L, 1L, "parquet", table.schema().id(), 0L);
            RawFile old = new RawFile("old.parquet", 0L, 100L, 1L, "parquet", 0L, 0L);
            Assertions.assertFalse(checks.requiresSdkCast(List.of(current), true));
            Assertions.assertEquals(0, projections.get());
            Assertions.assertEquals(0, lookups.get());
            for (int i = 0; i < 100; i++) {
                Assertions.assertTrue(checks.requiresSdkCast(List.of(current, old), true));
            }
            Assertions.assertEquals(1, projections.get());
            Assertions.assertEquals(1, lookups.get());
            // Current-schema ORC still needs the independent legacy timestamp check.
            RawFile orc = new RawFile("new.orc", 0L, 100L, 1L, "orc", table.schema().id(), 0L);
            Assertions.assertTrue(checks.requiresSdkCast(List.of(current, orc), true));
            Assertions.assertTrue(checks.requiresSdkCast(List.of(orc), true));
            Assertions.assertEquals(1, projections.get());
            Assertions.assertEquals(2, lookups.get());
        }
    }

    @Test
    public void nativeCastsKeepOnlyCompatibleLeafConversions() {
        Assertions.assertTrue(PaimonScanPlanProvider.needsSdkCast(DataTypes.INT(), DataTypes.TINYINT()));
        Assertions.assertTrue(PaimonScanPlanProvider.needsSdkCast(DataTypes.DOUBLE(), DataTypes.DECIMAL(3, 2)));
        Assertions.assertTrue(PaimonScanPlanProvider.needsSdkCast(DataTypes.DECIMAL(9, 4), DataTypes.DECIMAL(9, 2)));
        Assertions.assertTrue(PaimonScanPlanProvider.needsSdkCast(
                DataTypes.ARRAY(DataTypes.INT()), DataTypes.ARRAY(DataTypes.TIMESTAMP(3))));
        Assertions.assertFalse(PaimonScanPlanProvider.needsSdkCast(DataTypes.INT(), DataTypes.BIGINT()));
        Assertions.assertFalse(PaimonScanPlanProvider.needsSdkCast(DataTypes.FLOAT(), DataTypes.DOUBLE()));
        Assertions.assertFalse(PaimonScanPlanProvider.needsSdkCast(DataTypes.DECIMAL(9, 2), DataTypes.DECIMAL(12, 4)));
        Assertions.assertFalse(PaimonScanPlanProvider.needsSdkCast(DataTypes.TIMESTAMP(6), DataTypes.TIMESTAMP(3)));
    }

    @Test
    public void projectionCannotChangeHistoricalNumericConversions(@TempDir Path warehouse) throws Exception {
        RecordingConnectorContext context = new RecordingConnectorContext();
        TimestampHistoryFileIO io = new TimestampHistoryFileIO(context);
        try (Catalog catalog = new FileSystemCatalog(io, new org.apache.paimon.fs.Path(warehouse.toUri()))) {
            catalog.createDatabase("db", false);
            Identifier id = Identifier.create("db", "events");
            catalog.createTable(id, Schema.newBuilder().column("a", DataTypes.VARCHAR(10))
                    .column("b", DataTypes.INT()).column("c", DataTypes.INT()).column("d", DataTypes.DOUBLE())
                    .column("e", DataTypes.INT()).option("file.format", "parquet").build(), false);
            FileStoreTable old = (FileStoreTable) catalog.getTable(id);
            BatchWriteBuilder writer = old.newBatchWriteBuilder();
            try (BatchTableWrite write = writer.newWrite(); BatchTableCommit commit = writer.newCommit()) {
                write.write(GenericRow.of(BinaryString.fromString("abcdef"), 20240101, 383, 1.005, 7));
                commit.commit(write.prepareCommit());
            }
            catalog.alterTable(id, Arrays.asList(
                    SchemaChange.updateColumnType("a", DataTypes.VARCHAR(3), true),
                    SchemaChange.updateColumnType("b", DataTypes.TIMESTAMP(3), true),
                    SchemaChange.updateColumnType("c", DataTypes.TINYINT(), true),
                    SchemaChange.updateColumnType("d", DataTypes.DECIMAL(3, 2), true),
                    SchemaChange.updateColumnType("e", DataTypes.BIGINT(), true)), false);
            FileStoreTable current = (FileStoreTable) catalog.getTable(id);
            PaimonTableHandle handle = new PaimonTableHandle("db", "events", List.of(), List.of());
            handle.setPaimonTable(current);
            RecordingPaimonCatalogOps ops = new RecordingPaimonCatalogOps();
            ops.table = current;
            PaimonScanPlanProvider provider = new PaimonScanPlanProvider(
                    PaimonCatalogProperties.of(Collections.emptyMap()), ops, context);
            ConnectorSession session = sessionWithProps(Collections.emptyMap(), new TestStatementScope());
            List<ConnectorColumnHandle> widened = List.of(new PaimonColumnHandle("e", 4));
            Assertions.assertTrue(provider.planScan(session, ConnectorScanRequest.builder(handle, widened)
                    .build()).get(0).isNativeReadRange());
            for (int index = 1; index <= 3; index++) {
                ConnectorColumnHandle column = new PaimonColumnHandle(current.rowType().getFieldNames().get(index), index);
                for (boolean sibling : new boolean[] {false, true}) {
                    List<ConnectorColumnHandle> columns = sibling
                            ? List.of(new PaimonColumnHandle("a", 0), column) : List.of(column);
                    Assertions.assertFalse(provider.planScan(session, ConnectorScanRequest.builder(handle, columns)
                            .build()).get(0).isNativeReadRange(), "index=" + index + " sibling=" + sibling);
                }
            }
            ConnectorExpression filter = new ConnectorComparison(ConnectorComparison.Operator.EQ,
                    new ConnectorColumnRef("c", ConnectorType.of("TINYINT")), ConnectorLiteral.ofInt(127));
            Map<String, String> props = provider.getScanNodeProperties(session, handle, widened, Optional.of(filter));
            List<Predicate> pushed = InstantiationUtil.deserializeObject(
                    Base64.getDecoder().decode(props.get("paimon.predicate")), getClass().getClassLoader());
            Assertions.assertTrue(pushed.isEmpty(), "383 is 127 after Paimon's narrowing cast");
            int reads = io.schemaReads;
            provider.requiresTimestampPrecisionRepair(
                    sessionWithProps(Collections.emptyMap(), new TestStatementScope()), current, handle);
            Assertions.assertEquals(reads, io.schemaReads, "a warm catalog must reuse committed schemas");

            Map<String, String> options = PaimonScanParams.withBoundSchema(
                    PaimonScanParams.pinOptionsToSnapshot(Collections.emptyMap(), 1L), current.schema().id());
            options.putAll(PaimonSchemaPin.capture(current, current.schema().id(), 1L));
            PaimonTableHandle pinned = handle.withScanOptions(options);
            for (PaimonTableHandle scan : List.of(handle, pinned)) {
                ConnectorScanRequest request = ConnectorScanRequest.builder(scan, widened)
                        .filter(Optional.of(filter)).build();
                int before = io.initialSchemaReads;
                for (int attempt = 0; attempt < 2; attempt++) {
                    ConnectorSession fresh = sessionWithProps(Collections.emptyMap(), new TestStatementScope());
                    Assertions.assertFalse(provider.planScan(fresh, request).isEmpty());
                    provider.getScanNodeProperties(fresh, scan, widened, Optional.of(filter));
                    // The pin has its own generation. Pruning, physical files, and the dictionary
                    // must all share its first schema-0 load, even across statement scopes.
                    Assertions.assertEquals(before + (scan == pinned ? 1 : 0), io.initialSchemaReads);
                }
            }
        }
    }

    private static List<Arguments> historicalStringCasts() {
        BinaryString text = BinaryString.fromString("abcdef");
        return Arrays.asList(
                Arguments.of(DataTypes.VARCHAR(10), text, DataTypes.VARCHAR(3), "abc"),
                Arguments.of(DataTypes.VARCHAR(10), text, DataTypes.CHAR(10), "abcdef    "),
                Arguments.of(DataTypes.INT(), 12345, DataTypes.VARCHAR(3), "123"),
                Arguments.of(DataTypes.INT(), 7, DataTypes.CHAR(3), "7  "),
                Arguments.of(DataTypes.BOOLEAN(), true, DataTypes.STRING(), "true"));
    }

    @ParameterizedTest
    @MethodSource("historicalStringCasts")
    public void historicalStringProjectionAndFilterUseSdkCast(DataType source, Object value, DataType target,
            String expected, @TempDir Path warehouse) throws Exception {
        try (Catalog catalog = new FileSystemCatalog(LocalFileIO.create(),
                new org.apache.paimon.fs.Path(warehouse.toUri()))) {
            catalog.createDatabase("db", false);
            for (String format : Arrays.asList("parquet", "orc")) {
                Identifier id = Identifier.create("db", "cast_" + format);
                catalog.createTable(id, Schema.newBuilder().column("id", DataTypes.INT())
                        .column("v", source).column("pt", DataTypes.STRING()).partitionKeys("pt")
                        .option("file.format", format).option("write-only", "true").build(), false);
                BatchWriteBuilder writer = catalog.getTable(id).newBatchWriteBuilder();
                try (BatchTableWrite write = writer.newWrite(); BatchTableCommit commit = writer.newCommit()) {
                    write.write(GenericRow.of(1, value, BinaryString.fromString("old")));
                    commit.commit(write.prepareCommit());
                }
                catalog.alterTable(id, Collections.singletonList(
                        SchemaChange.updateColumnType("v", target, true)), false);
                Table table = catalog.getTable(id);
                PaimonTableHandle handle = new PaimonTableHandle(
                        "db", id.getObjectName(), Collections.emptyList(), Collections.emptyList());
                handle.setPaimonTable(table);
                RecordingPaimonCatalogOps ops = new RecordingPaimonCatalogOps();
                ops.table = table;
                PaimonScanPlanProvider provider = new PaimonScanPlanProvider(
                        PaimonCatalogProperties.of(Collections.emptyMap()), ops);
                ConnectorSession session = sessionWithProps(Collections.emptyMap());
                List<ConnectorColumnHandle> ids = Collections.singletonList(new PaimonColumnHandle("id", 0));
                List<ConnectorColumnHandle> values = Collections.singletonList(new PaimonColumnHandle("v", 1));
                ConnectorExpression filter = new ConnectorComparison(ConnectorComparison.Operator.EQ,
                        new ConnectorColumnRef("v", ConnectorType.of("STRING")),
                        ConnectorLiteral.ofString(expected));
                List<ConnectorScanRange> raw = provider.planScan(session,
                        ConnectorScanRequest.builder(handle, ids).build());
                Assertions.assertEquals(1, raw.size());
                Assertions.assertTrue(raw.get(0).isNativeReadRange(), "unrelated projections remain native");
                List<ConnectorScanRange> projection = provider.planScan(session,
                        ConnectorScanRequest.builder(handle, values).aggregatePushdown(true).build());
                Assertions.assertEquals(1, projection.size());
                Assertions.assertFalse(projection.get(0).isNativeReadRange(), "footer values are historical");
                List<ConnectorScanRange> filtered = provider.planScan(session,
                        ConnectorScanRequest.builder(handle, ids).filter(Optional.of(filter)).build());
                Assertions.assertEquals(1, filtered.size(), "the historical file must survive split pruning");
                Assertions.assertFalse(filtered.get(0).isNativeReadRange(), "filter-only columns also need casts");
                Map<String, String> props = provider.getScanNodeProperties(session, handle, ids, Optional.of(filter));
                List<Predicate> predicates = InstantiationUtil.deserializeObject(
                        Base64.getDecoder().decode(props.get("paimon.predicate")), getClass().getClassLoader());
                Assertions.assertTrue(predicates.isEmpty(), "JNI must not filter historical bytes");
                ConnectorExpression partition = new ConnectorComparison(ConnectorComparison.Operator.EQ,
                        new ConnectorColumnRef("pt", ConnectorType.of("STRING")), ConnectorLiteral.ofString("old"));
                props = provider.getScanNodeProperties(session, handle, ids,
                        Optional.of(new ConnectorAnd(Arrays.asList(filter, partition))));
                predicates = InstantiationUtil.deserializeObject(
                        Base64.getDecoder().decode(props.get("paimon.predicate")), getClass().getClassLoader());
                Assertions.assertEquals(1, predicates.size(), "unaffected partition pruning must survive");

                // A second partition written after ALTER must not inherit the first split's fallback.
                BatchWriteBuilder current = table.newBatchWriteBuilder();
                try (BatchTableWrite write = current.newWrite(); BatchTableCommit commit = current.newCommit()) {
                    write.write(GenericRow.of(2, BinaryString.fromString(expected), BinaryString.fromString("new")));
                    commit.commit(write.prepareCommit());
                }
                for (boolean rust : new boolean[] {false, true}) {
                    ConnectorSession mode = sessionWithProps(Map.of("enable_paimon_rust_reader", String.valueOf(rust)));
                    List<ConnectorScanRange> mixed = provider.planScan(mode,
                            ConnectorScanRequest.builder(handle, values)
                                    .backendCapabilities(Collections.singleton(PaimonRustReaderSelector.BACKEND_CAPABILITY))
                                    .build());
                    Assertions.assertEquals(2, mixed.size());
                    List<String> routes = mixed.stream().map(range -> range.getProperties()
                            .getOrDefault("paimon.reader_type", "PAIMON_NATIVE")).sorted().toList();
                    Assertions.assertEquals(rust ? Arrays.asList("PAIMON_RUST", "PAIMON_RUST")
                            : Arrays.asList("PAIMON_JNI", "PAIMON_NATIVE"), routes, format);
                }
            }
        }
    }

    @Test
    public void crossFamilyTimestampHistoryEnablesRepair(@TempDir Path warehouse) throws Exception {
        try (Catalog catalog = new FileSystemCatalog(LocalFileIO.create(),
                new org.apache.paimon.fs.Path(warehouse.toUri()))) {
            catalog.createDatabase("db", false);
            for (boolean toLtz : new boolean[] {false, true}) {
                DataType historical = toLtz ? DataTypes.TIMESTAMP(6)
                        : new org.apache.paimon.types.LocalZonedTimestampType(6);
                DataType current = toLtz ? new org.apache.paimon.types.LocalZonedTimestampType(0)
                        : DataTypes.TIMESTAMP(0);
                Assertions.assertTrue(PaimonScanPlanProvider.hasTimestampPrecisionNarrowing(historical, current));
                Assertions.assertFalse(PaimonScanPlanProvider.hasTimestampPrecisionNarrowing(current, historical));
                DataType equalPrecision = toLtz ? new org.apache.paimon.types.LocalZonedTimestampType(6)
                        : DataTypes.TIMESTAMP(6);
                Assertions.assertFalse(PaimonScanPlanProvider.hasTimestampPrecisionNarrowing(
                        historical, equalPrecision));
                Identifier id = Identifier.create("db", "cross_family_" + toLtz);
                catalog.createTable(id, Schema.newBuilder().column("ts", historical)
                        .option("file.format", "parquet").build(), false);
                Table table = catalog.getTable(id);
                BatchWriteBuilder writer = table.newBatchWriteBuilder();
                try (BatchTableWrite write = writer.newWrite()) {
                    write.write(GenericRow.of(org.apache.paimon.data.Timestamp.fromLocalDateTime(
                            java.time.LocalDateTime.of(1969, 12, 31, 23, 59, 59, 600_000_000))));
                    try (BatchTableCommit commit = writer.newCommit()) {
                        commit.commit(write.prepareCommit());
                    }
                }
                catalog.alterTable(id, Collections.singletonList(
                        SchemaChange.updateColumnType("ts", current, true)), false);
                table = catalog.getTable(id);
                PaimonTableHandle handle = new PaimonTableHandle(
                        "db", id.getObjectName(), Collections.emptyList(), Collections.emptyList());
                handle.setPaimonTable(table);
                RecordingPaimonCatalogOps ops = new RecordingPaimonCatalogOps();
                ops.table = table;
                PaimonScanPlanProvider provider = new PaimonScanPlanProvider(
                        PaimonCatalogProperties.of(Collections.emptyMap()), ops);
                ConnectorSession session = sessionWithProps(Collections.singletonMap("force_jni_scanner", "true"));
                List<ConnectorColumnHandle> columns = Collections.singletonList(new PaimonColumnHandle("ts", 0));
                ConnectorExpression filter = new ConnectorComparison(ConnectorComparison.Operator.EQ,
                        new ConnectorColumnRef("ts", ConnectorType.of(toLtz ? "TIMESTAMPTZ" : "DATETIMEV2")),
                        ConnectorLiteral.ofDatetime(java.time.LocalDateTime.of(1969, 12, 31, 23, 59, 59)));
                Assertions.assertFalse(provider.planScan(session,
                        ConnectorScanRequest.builder(handle, columns).filter(Optional.of(filter)).build()).isEmpty());
                Map<String, String> props = provider.getScanNodeProperties(session, handle, columns, Optional.of(filter));
                Assertions.assertTrue(props.get("paimon.options_json").contains(
                        "\"doris.timestamp-precision-repair\":\"true\""));
                List<Predicate> predicates = InstantiationUtil.deserializeObject(
                        Base64.getDecoder().decode(props.get("paimon.predicate")), getClass().getClassLoader());
                Assertions.assertTrue(predicates.isEmpty(), "cross-family timestamp equality must remain residual");
                Assertions.assertTrue(provider.planScan(sessionWithProps(Collections.emptyMap()),
                        ConnectorScanRequest.builder(handle, columns).build()).stream()
                        .allMatch(range -> !range.getPath().isPresent()),
                        "native cross-family narrowing must use the SDK instead of a rounding SQL cast");
            }
        }
    }

    private static final class OrderedLocalFileIO extends LocalFileIO {
        @Override
        public FileStatus[] listFiles(org.apache.paimon.fs.Path path, boolean recursive)
                throws IOException {
            FileStatus[] files = super.listFiles(path, recursive);
            // FormatTableScan preserves FileIO order, so pin it to keep the empty-file regression
            // independent of the host filesystem's directory iteration order.
            Arrays.sort(files, Comparator.comparing(file -> file.getPath().getName()));
            return files;
        }
    }

    @Test
    public void timestampHistoryChecksFallbackBranchesAndReusesStatementResult(@TempDir Path warehouse)
            throws Exception {
        RecordingConnectorContext context = new RecordingConnectorContext();
        TimestampHistoryFileIO fileIO = new TimestampHistoryFileIO(context);
        try (Catalog catalog = new FileSystemCatalog(fileIO, new org.apache.paimon.fs.Path(warehouse.toUri()))) {
            catalog.createDatabase("db", false);
            Identifier mainId = Identifier.create("db", "main");
            Identifier fallbackId = Identifier.create("db", "fallback");
            catalog.createTable(mainId, Schema.newBuilder().column("id", DataTypes.INT())
                    .column("ts", DataTypes.TIMESTAMP(4)).partitionKeys("id").build(), false);
            catalog.createTable(fallbackId, Schema.newBuilder().column("id", DataTypes.INT())
                    .column("ts", DataTypes.TIMESTAMP(6)).partitionKeys("id")
                    .option("row-tracking.enabled", "true").build(), false);
            FileStoreTable fallback = (FileStoreTable) catalog.getTable(fallbackId);
            BatchWriteBuilder writer = fallback.newBatchWriteBuilder();
            try (BatchTableWrite write = writer.newWrite()) {
                write.write(GenericRow.of(7, org.apache.paimon.data.Timestamp.fromLocalDateTime(
                        java.time.LocalDateTime.of(2025, 1, 1, 0, 0, 1, 1000))));
                try (BatchTableCommit commit = writer.newCommit()) {
                    commit.commit(write.prepareCommit());
                }
            }
            catalog.alterTable(fallbackId, Collections.singletonList(
                    SchemaChange.updateColumnType("ts", DataTypes.TIMESTAMP(4), true)), false);
            FileStoreTable main = (FileStoreTable) catalog.getTable(mainId);
            fallback = (FileStoreTable) catalog.getTable(fallbackId);
            Table pair = new FallbackReadFileStoreTable(main, fallback, true);
            PaimonTableHandle handle = new PaimonTableHandle(
                    "db", "main", Collections.singletonList("id"), Collections.emptyList());
            handle.setPaimonTable(pair);
            RecordingPaimonCatalogOps ops = new RecordingPaimonCatalogOps();
            ops.table = pair;
            PaimonScanPlanProvider provider = new PaimonScanPlanProvider(
                    PaimonCatalogProperties.of(Collections.emptyMap()), ops, context);
            ConnectorSession session = sessionWithProps(Collections.singletonMap("force_jni_scanner", "true"),
                    new TestStatementScope());
            ConnectorExpression filter = new ConnectorComparison(ConnectorComparison.Operator.EQ,
                    new ConnectorColumnRef("ts", ConnectorType.of("DATETIMEV2")),
                    ConnectorLiteral.ofDatetime(java.time.LocalDateTime.of(2025, 1, 1, 0, 0, 1)));
            fileIO.requireAuthentication = true;
            Assertions.assertTrue(provider.requiresTimestampPrecisionRepair(session, pair, handle));
            int lists = fileIO.schemaLists;
            // Each SPI path may use a fresh provider; the statement scope must own the memo.
            provider = new PaimonScanPlanProvider(PaimonCatalogProperties.of(Collections.emptyMap()), ops, context);
            List<ConnectorColumnHandle> columns = Collections.singletonList(new PaimonColumnHandle("ts", 1));
            Assertions.assertFalse(provider.planScan(session,
                    ConnectorScanRequest.builder(handle, columns).filter(Optional.of(filter)).build()).isEmpty(),
                    "fallback-only .000001 must survive FE equality pruning");
            Map<String, String> props = provider.getScanNodeProperties(session, handle, columns, Optional.of(filter));
            List<Predicate> predicates = InstantiationUtil.deserializeObject(
                    Base64.getDecoder().decode(props.get("paimon.predicate")), getClass().getClassLoader());
            Assertions.assertTrue(predicates.isEmpty());
            Assertions.assertTrue(props.get("paimon.options_json").contains(
                    "\"doris.timestamp-precision-repair\":\"true\""));
            Assertions.assertEquals(lists, fileIO.schemaLists);
            Assertions.assertTrue(provider.requiresTimestampPrecisionRepair(
                    sessionWithProps(Collections.emptyMap()), new FallbackReadFileStoreTable(fallback, main, true),
                    handle), "the narrowed branch can also be the wrapped branch");
            PaimonTableHandle ro = PaimonTableHandle.forSystemTable("db", "fallback", "ro", false);
            ro.setSysBaseTable(fallback);
            Table readOptimized = new ReadOptimizedTable(fallback);
            ro.setPaimonTable(readOptimized);
            // Equal system aliases retain independently resolved source generations.
            PaimonTableHandle earlier = PaimonTableHandle.forSystemTable("db", "fallback", "ro", false);
            earlier.setSysBaseTable(main);
            Table previous = new ReadOptimizedTable(main);
            earlier.setPaimonTable(previous);
            Assertions.assertEquals(earlier, ro);
            Assertions.assertFalse(provider.requiresTimestampPrecisionRepair(session, previous, earlier));
            Assertions.assertTrue(provider.requiresTimestampPrecisionRepair(session, readOptimized, ro));
            Assertions.assertTrue(provider.requiresTimestampPrecisionRepair(
                    sessionWithProps(Collections.emptyMap()), readOptimized, ro),
                    "$ro history reads must also stay inside the plugin authentication scope");
            for (String kind : Arrays.asList("audit_log", "binlog", "row_tracking")) {
                PaimonTableHandle system = PaimonTableHandle.forSystemTable("db", "fallback", kind, true);
                system.setSysBaseTable(fallback);
                system.setSystemTableSource(fallback);
                Table wrapper = org.apache.paimon.table.system.SystemTableLoader.load(kind, fallback);
                system.setPaimonTable(wrapper);
                Assertions.assertTrue(provider.requiresTimestampPrecisionRepair(
                        sessionWithProps(Collections.emptyMap()), wrapper, system), kind);
            }
            FileStoreTable authorized = fallback.copy(Collections.singletonMap("query-auth.enabled", "true"));
            PaimonTableHandle authHandle = new PaimonTableHandle(
                    "db", "fallback", Collections.singletonList("id"), Collections.emptyList());
            authHandle.setPaimonTable(authorized);
            Map<String, String> authProps = provider.getScanNodeProperties(
                    sessionWithProps(Collections.singletonMap("force_jni_scanner", "true")), authHandle,
                    Collections.singletonList(new PaimonColumnHandle("id", 0)), Optional.empty());
            Assertions.assertTrue(authProps.get("paimon.options_json").contains(
                    "\"doris.timestamp-precision-repair\":\"true\""),
                    "a catalog policy can read timestamps absent from the SQL projection");
            for (boolean wrappedFirst : new boolean[] {true, false}) {
                FileStoreTable authPair = wrappedFirst
                        ? new FallbackReadFileStoreTable(main, authorized, true)
                        : new FallbackReadFileStoreTable(main.copy(Collections.singletonMap(
                                org.apache.paimon.CoreOptions.SCAN_PRIMARY_BRANCH.key(), "primary")), authorized, false);
                for (String kind : Arrays.asList("", "audit_log")) {
                    Table scanTable = kind.isEmpty() ? authPair
                            : org.apache.paimon.table.system.SystemTableLoader.load(kind, authPair);
                    PaimonTableHandle policyHandle = kind.isEmpty() ? new PaimonTableHandle(
                            "db", "main", Collections.singletonList("id"), Collections.emptyList())
                            : PaimonTableHandle.forSystemTable("db", "main", kind, true);
                    policyHandle.setPaimonTable(scanTable);
                    if (!kind.isEmpty()) {
                        policyHandle.setSysBaseTable(authPair);
                        policyHandle.setSystemTableSource(authPair);
                    }
                    Map<String, String> policyProps = provider.getScanNodeProperties(
                            sessionWithProps(Collections.singletonMap("force_jni_scanner", "true")), policyHandle,
                            Collections.singletonList(new PaimonColumnHandle("id", 0)), Optional.empty());
                    Assertions.assertTrue(policyProps.get("paimon.options_json").contains(
                            "\"doris.timestamp-precision-repair\":\"true\""),
                            "hidden timestamp policies on the secondary branch require repair: " + kind);
                }
            }
            context.failAuth = true;
            Assertions.assertThrows(RuntimeException.class, () -> new PaimonScanPlanProvider(
                    PaimonCatalogProperties.of(Collections.emptyMap()), ops, context)
                    .requiresTimestampPrecisionRepair(sessionWithProps(Collections.emptyMap()), pair, handle));
        }
    }

    @Test
    public void unrelatedPredicatesSkipTimestampHistory(@TempDir Path warehouse) throws Exception {
        RecordingConnectorContext context = new RecordingConnectorContext();
        TimestampHistoryFileIO fileIO = new TimestampHistoryFileIO(context);
        try (Catalog catalog = new FileSystemCatalog(fileIO, new org.apache.paimon.fs.Path(warehouse.toUri()))) {
            catalog.createDatabase("db", false);
            for (boolean hasTimestamp : new boolean[] {false, true}) {
                Identifier id = Identifier.create("db", "table_" + hasTimestamp);
                Schema.Builder builder = Schema.newBuilder().column("id", DataTypes.INT());
                if (hasTimestamp) {
                    builder.column("ts", DataTypes.TIMESTAMP(4));
                }
                catalog.createTable(id, builder.build(), false);
                Table table = catalog.getTable(id);
                PaimonTableHandle handle = new PaimonTableHandle(
                        "db", id.getObjectName(), Collections.emptyList(), Collections.emptyList());
                handle.setPaimonTable(table);
                RecordingPaimonCatalogOps ops = new RecordingPaimonCatalogOps();
                ops.table = table;
                PaimonScanPlanProvider provider = new PaimonScanPlanProvider(
                        PaimonCatalogProperties.of(Collections.emptyMap()), ops, context);
                ConnectorSession session = sessionWithProps(Collections.singletonMap("force_jni_scanner", "true"));
                ConnectorExpression filter = new ConnectorComparison(ConnectorComparison.Operator.EQ,
                        new ConnectorColumnRef("id", ConnectorType.of("INT")), ConnectorLiteral.ofInt(1));
                int lists = fileIO.schemaLists;
                fileIO.requireAuthentication = true;
                List<ConnectorColumnHandle> columns = Collections.singletonList(new PaimonColumnHandle("id", 0));
                provider.planScan(session, ConnectorScanRequest.builder(handle, columns)
                        .filter(Optional.of(filter)).build());
                Map<String, String> props = provider.getScanNodeProperties(
                        session, handle, columns, Optional.of(filter));
                Assertions.assertEquals(lists, fileIO.schemaLists);
                List<Predicate> predicates = InstantiationUtil.deserializeObject(
                        Base64.getDecoder().decode(props.get("paimon.predicate")), getClass().getClassLoader());
                Assertions.assertEquals(1, predicates.size());
                Assertions.assertTrue(props.get("paimon.options_json").contains(
                        "\"doris.timestamp-precision-repair\":\"false\""));
                handle.setPaimonTable(table.copy(Collections.singletonMap("query-auth.enabled", "true")));
                Map<String, String> policyProps = provider.getScanNodeProperties(
                        session, handle, columns, Optional.of(filter));
                Assertions.assertTrue(policyProps.get("paimon.options_json").contains(
                        "\"doris.timestamp-precision-repair\":\"false\""),
                        "query auth alone must not enable repair without historical narrowing");
                if (!hasTimestamp) {
                    Assertions.assertEquals(lists, fileIO.schemaLists);
                }
                fileIO.requireAuthentication = false;
            }
        }
    }

    private static final class TimestampHistoryFileIO extends LocalFileIO {
        private final transient RecordingConnectorContext context;
        private boolean requireAuthentication;
        private int schemaLists;
        private int schemaReads;
        private int initialSchemaReads;

        private TimestampHistoryFileIO(RecordingConnectorContext context) {
            this.context = context;
        }

        @Override
        public FileStatus[] listFiles(org.apache.paimon.fs.Path path, boolean recursive) throws IOException {
            if (path.getName().equals("schema")) {
                schemaLists++;
                if (requireAuthentication) {
                    Assertions.assertTrue(context.authDepth > 0, "schema listing must be authenticated");
                }
            }
            return super.listFiles(path, recursive);
        }

        @Override
        public org.apache.paimon.fs.SeekableInputStream newInputStream(org.apache.paimon.fs.Path path)
                throws IOException {
            if (path.getName().startsWith("schema-")) {
                schemaReads++;
                if (path.getName().equals("schema-0")) {
                    initialSchemaReads++;
                }
            }
            if (requireAuthentication && path.getName().startsWith("schema-")) {
                Assertions.assertTrue(context.authDepth > 0, "schema loading must be authenticated");
            }
            return super.newInputStream(path);
        }
    }

    @Test
    public void narrowedNanosecondOrcUsesJniOnlyForAffectedFields(@TempDir Path warehouse) throws Exception {
        try (Catalog catalog = new FileSystemCatalog(LocalFileIO.create(),
                new org.apache.paimon.fs.Path(warehouse.toUri()))) {
            catalog.createDatabase("db", false);
            for (int precision : new int[] {6, 7, 9}) {
                Identifier id = Identifier.create("db", "orc_" + precision);
                catalog.createTable(id, Schema.newBuilder().column("id", DataTypes.INT())
                        .column("ts", DataTypes.TIMESTAMP(precision))
                        .column("ltz", new org.apache.paimon.types.LocalZonedTimestampType(precision))
                        .option("file.format", "orc")
                        .option(org.apache.paimon.format.OrcOptions.ORC_TIMESTAMP_LTZ_LEGACY_TYPE.key(), "false")
                        .build(), false);
                Table original = catalog.getTable(id);
                BatchWriteBuilder writer = original.newBatchWriteBuilder();
                try (BatchTableWrite write = writer.newWrite()) {
                    org.apache.paimon.data.Timestamp value = org.apache.paimon.data.Timestamp.fromLocalDateTime(
                            java.time.LocalDateTime.of(2025, 1, 1, 0, 0, 1, 999_999_500));
                    write.write(GenericRow.of(1, value, value));
                    try (BatchTableCommit commit = writer.newCommit()) {
                        commit.commit(write.prepareCommit());
                    }
                }
                catalog.alterTable(id, Arrays.asList(
                        SchemaChange.updateColumnType("ts", DataTypes.TIMESTAMP(0), true),
                        SchemaChange.updateColumnType("ltz", new org.apache.paimon.types.LocalZonedTimestampType(0),
                                true)), false);
                Table evolved = catalog.getTable(id);
                PaimonTableHandle handle = new PaimonTableHandle(
                        "db", id.getObjectName(), Collections.emptyList(), Collections.emptyList());
                handle.setPaimonTable(evolved);
                RecordingPaimonCatalogOps ops = new RecordingPaimonCatalogOps();
                ops.table = evolved;
                PaimonScanPlanProvider provider = new PaimonScanPlanProvider(
                        PaimonCatalogProperties.of(Collections.emptyMap()), ops);
                ConnectorSession session = sessionWithProps(Collections.emptyMap());
                for (String name : Arrays.asList("ts", "ltz")) {
                    List<ConnectorScanRange> ranges = provider.planScan(session, ConnectorScanRequest.builder(
                            handle, Collections.singletonList(new PaimonColumnHandle(name, name.equals("ts") ? 1 : 2)))
                            .build());
                    Assertions.assertFalse(ranges.isEmpty());
                    Assertions.assertEquals(precision <= 6, ranges.stream().allMatch(r -> r.getPath().isPresent()),
                            "only p7-p9 narrowing needs the SDK nanosecond reader");
                }
                Assertions.assertTrue(provider.planScan(session, ConnectorScanRequest.builder(handle,
                        Collections.singletonList(new PaimonColumnHandle("id", 0))).build())
                        .stream().allMatch(r -> r.getPath().isPresent()));
                ConnectorExpression filter = new ConnectorComparison(ConnectorComparison.Operator.EQ,
                        new ConnectorColumnRef("ts", ConnectorType.of("DATETIMEV2")),
                        ConnectorLiteral.ofDatetime(java.time.LocalDateTime.of(2025, 1, 1, 0, 0, 1)));
                List<ConnectorScanRange> ranges = provider.planScan(session, ConnectorScanRequest.builder(handle,
                        Collections.singletonList(new PaimonColumnHandle("id", 0)))
                        .filter(Optional.of(filter)).build());
                Assertions.assertFalse(ranges.isEmpty());
                Assertions.assertEquals(precision <= 6, ranges.stream().allMatch(r -> r.getPath().isPresent()),
                        "filter-only timestamps need the same routing as projected timestamps");
            }
        }
    }

    @Test
    public void resolveTableReloadsWhenTransientTableNull() {
        RecordingPaimonCatalogOps ops = new RecordingPaimonCatalogOps();
        Table reloaded = new FakePaimonTable(
                "t1",
                rowType("id", "name"),
                Collections.emptyList(),
                Collections.emptyList());
        ops.table = reloaded;
        // A handle whose transient Table is null (e.g. after serialization across the FE/BE
        // boundary or plan reuse) — the scan path must reload via the seam rather than NPE.
        PaimonTableHandle handle = new PaimonTableHandle(
                "db1", "t1", Collections.emptyList(), Collections.emptyList());
        Assertions.assertNull(handle.getPaimonTable(), "precondition: transient table is null");

        PaimonScanPlanProvider provider = new PaimonScanPlanProvider(PaimonCatalogProperties.of(Collections.emptyMap()), ops);
        Table table = provider.resolveTable(handle);

        // WHY: this is the serde-survival safety net. With a null transient Table, the scan path's
        // only way to read rowType()/serialize the table for BE is to re-fetch it from the catalog
        // seam. MUTATION: removing the `if (table == null) { table = catalogOps.getTable(id); }`
        // block -> returns null -> downstream NPE on table.rowType() -> red. The recorded getTable
        // call proves the reload happened.
        Assertions.assertSame(reloaded, table,
                "scan path must return the table reloaded from the seam when the transient ref is null");
        Assertions.assertTrue(ops.log.contains("getTable:db1.t1"),
                "reload-fallback must re-fetch the table from the seam when the transient ref is null");
    }

    @Test
    public void resolveTableForSysHandleReloadsViaFourArgSysIdentifier() {
        RecordingPaimonCatalogOps ops = new RecordingPaimonCatalogOps();
        // Base table (served for a 2-arg Identifier) has DIFFERENT columns than the sys table, so a
        // wrong-Identifier reload (base table) is detectable by the captured Identifier's sys name.
        ops.table = new FakePaimonTable(
                "t1", rowType("id"), Collections.emptyList(), Collections.emptyList());
        ops.sysTable = new FakePaimonTable(
                "t1$snapshots", rowType("snapshot_id", "schema_id"),
                Collections.emptyList(), Collections.emptyList());

        // A deserialized SYSTEM handle: sysTableName set, transient Table lost (null) — exactly the
        // FE/BE serialization or plan-reuse case the scan path must survive.
        PaimonTableHandle sysHandle = PaimonTableHandle.forSystemTable(
                "db1", "t1", "snapshots", false);
        Assertions.assertNull(sysHandle.getPaimonTable(), "precondition: transient table is null");

        PaimonScanPlanProvider provider = new PaimonScanPlanProvider(PaimonCatalogProperties.of(Collections.emptyMap()), ops);
        Table resolved = provider.resolveTable(sysHandle);

        // WHY: BLOCKER fix — the scan path's own resolveTable used to ALWAYS reload via the 2-arg
        // base Identifier, so a deserialized sys handle would silently resolve and scan the BASE
        // table (wrong rows) instead of the system table. The reload must be sys-aware (4-arg sys
        // Identifier), mirroring the metadata side, via the single shared PaimonTableResolver.
        // MUTATION: reverting the scan resolveTable to Identifier.create(db,table) -> the base table
        // is returned, the captured Identifier's sys name is null -> red.
        Assertions.assertSame(ops.sysTable, resolved,
                "scan path must reload the SYSTEM table (not the base table) for a sys handle");
        Assertions.assertNotNull(ops.lastGetTableId, "reload must have hit the seam");
        Assertions.assertEquals("snapshots", ops.lastGetTableId.getSystemTableName(),
                "the scan reload must use the 4-arg sys Identifier carrying the sys-table name");
        Assertions.assertEquals("main", ops.lastGetTableId.getBranchName(),
                "the sys Identifier branch must be hardcoded 'main' (legacy parity)");
    }

    @Test
    public void resolveTableRunsInsideAuthenticatorWhenContextPresent() {
        // M-11 (D-052): with a real ConnectorContext the scan-path reload must run inside
        // executeAuthenticated, so the FE-injected Kerberos UGI applies. Under failAuth the wrapped
        // reload aborts BEFORE the getTable seam runs. MUTATION: an un-wrapped resolveTable would call
        // catalogOps.getTable directly -> "getTable:db1.t1" logged despite the auth failure -> red.
        RecordingPaimonCatalogOps ops = new RecordingPaimonCatalogOps();
        ops.table = new FakePaimonTable(
                "t1", rowType("id"), Collections.emptyList(), Collections.emptyList());
        RecordingConnectorContext ctx = new RecordingConnectorContext();
        ctx.failAuth = true;
        PaimonScanPlanProvider provider = new PaimonScanPlanProvider(PaimonCatalogProperties.of(Collections.emptyMap()), ops, ctx);
        PaimonTableHandle handle = new PaimonTableHandle(
                "db1", "t1", Collections.emptyList(), Collections.emptyList());

        Assertions.assertThrows(RuntimeException.class, () -> provider.resolveTable(handle));
        Assertions.assertTrue(ops.log.isEmpty(),
                "auth failure must abort BEFORE the scan resolveTable getTable seam runs");
        Assertions.assertEquals(1, ctx.authCount);
    }

    @Test
    public void resolveTableEntersAuthenticatorOnHappyPath() {
        RecordingPaimonCatalogOps ops = new RecordingPaimonCatalogOps();
        ops.table = new FakePaimonTable(
                "t1", rowType("id"), Collections.emptyList(), Collections.emptyList());
        RecordingConnectorContext ctx = new RecordingConnectorContext();
        PaimonScanPlanProvider provider = new PaimonScanPlanProvider(PaimonCatalogProperties.of(Collections.emptyMap()), ops, ctx);
        PaimonTableHandle handle = new PaimonTableHandle(
                "db1", "t1", Collections.emptyList(), Collections.emptyList());

        provider.resolveTable(handle); // null transient -> reload via the wrapped seam
        Assertions.assertEquals(Collections.singletonList("getTable:db1.t1"), ops.log);
        Assertions.assertEquals(1, ctx.authCount);
    }

    @Test
    public void transientFreeSystemSourceReloadRunsInsideAuthenticator() {
        RecordingPaimonCatalogOps ops = new RecordingPaimonCatalogOps();
        ops.table = new FakePaimonTable(
                "t1", rowType("id"), Collections.emptyList(), Collections.emptyList());
        ops.sysTable = new FakePaimonTable(
                "t1$snapshots", rowType("snapshot_id"), Collections.emptyList(), Collections.emptyList());
        RecordingConnectorContext ctx = new RecordingConnectorContext();
        ctx.failAuthOnInvocation = 2;
        PaimonScanPlanProvider provider = new PaimonScanPlanProvider(PaimonCatalogProperties.of(Collections.emptyMap()), ops, ctx);
        PaimonTableHandle handle = PaimonTableHandle.forSystemTable(
                "db1", "t1", "snapshots", false);

        Assertions.assertThrows(RuntimeException.class, () -> provider.resolveScanTable(handle));
        Assertions.assertEquals(2, ctx.authCount,
                "the system wrapper and its base source must each reload inside authentication");
        Assertions.assertEquals(1, ops.log.size(),
                "the second auth failure must stop the base-table RPC before it reaches the catalog seam");
    }

    @Test
    public void planScanEnumeratesSplitsInsideAuthScope(@TempDir Path warehouse) throws Exception {
        // scan.plan() reads paimon's snapshot/manifest files remotely, on the planning thread — on a
        // Kerberos filesystem catalog that read runs on the PLUGIN's UGI copy, which only the plugin doAs
        // logs in (iceberg fourth-locus parity; iceberg CI proof: SELECT after INSERT failing SASL at the
        // plan-time manifest read). So planScan must wrap the enumeration in executeAuthenticated IN
        // ADDITION to resolveTable's load wrap. The generation lookup is also a remote read and the fake
        // below rejects it unless it runs inside authentication. MUTATION: dropping either remote-read
        // wrap makes this test fail.
        try (Catalog catalog = new FileSystemCatalog(LocalFileIO.create(),
                new org.apache.paimon.fs.Path(warehouse.toUri()))) {
            catalog.createDatabase("db", false);
            Identifier id = Identifier.create("db", "t");
            catalog.createTable(id, Schema.newBuilder()
                    .column("id", DataTypes.INT())
                    .column("val", DataTypes.BIGINT())
                    .primaryKey("id")
                    .option("bucket", "1")
                    .build(), false);
            Table table = catalog.getTable(id);
            BatchWriteBuilder wb = table.newBatchWriteBuilder();
            try (BatchTableWrite write = wb.newWrite()) {
                write.write(GenericRow.of(1, 100L));
                List<CommitMessage> messages = write.prepareCommit();
                try (BatchTableCommit commit = wb.newCommit()) {
                    commit.commit(messages);
                }
            }

            RecordingPaimonCatalogOps ops = new RecordingPaimonCatalogOps();
            ops.table = table;
            RecordingConnectorContext ctx = new RecordingConnectorContext();
            ops.latestSnapshotAuthentication = ctx::isAuthenticated;
            PaimonScanPlanProvider provider = new PaimonScanPlanProvider(
                    PaimonCatalogProperties.of(Collections.emptyMap()), ops, ctx);
            PaimonTableHandle handle = new PaimonTableHandle(
                    "db", "t", Collections.emptyList(), Collections.emptyList());

            ConnectorSession session = sessionWithProps(
                    Collections.singletonMap("enable_external_scan_task_reuse", "true"),
                    new TestStatementScope());
            ConnectorScanRequest firstRequest = ConnectorScanRequest.builder(handle, Collections.emptyList())
                    .filter(Optional.of(equalIdFilter(1)))
                    .build();
            ConnectorScanRequest secondRequest = ConnectorScanRequest.builder(handle, Collections.emptyList())
                    .filter(Optional.of(equalIdFilter(1)))
                    .build();
            Assertions.assertNotSame(firstRequest.getFilter().get(), secondRequest.getFilter().get());
            List<ConnectorScanRange> ranges = provider.planScan(session, firstRequest);
            List<ConnectorScanRange> reused = provider.planScan(session, secondRequest);

            Assertions.assertFalse(ranges.isEmpty(), "one committed row must plan at least one split");
            Assertions.assertSame(ranges, reused,
                    "independently built but structurally equal filters must share one statement plan");
            Assertions.assertEquals(4, ctx.authCount,
                    "two scans must authenticate one memoized table load, two generation lookups, "
                            + "and one memoized split enumeration");
        }
    }

    @Test
    public void fixedSnapshotAliasesDoNotReReadLiveGeneration(@TempDir Path warehouse) throws Exception {
        try (Catalog catalog = new FileSystemCatalog(LocalFileIO.create(),
                new org.apache.paimon.fs.Path(warehouse.toUri()))) {
            catalog.createDatabase("db", false);
            Identifier id = Identifier.create("db", "fixed_reuse");
            catalog.createTable(id, Schema.newBuilder()
                    .column("id", DataTypes.INT())
                    .option("bucket", "-1")
                    .build(), false);
            Table table = catalog.getTable(id);
            BatchWriteBuilder wb = table.newBatchWriteBuilder();
            try (BatchTableWrite write = wb.newWrite()) {
                write.write(GenericRow.of(1));
                List<CommitMessage> messages = write.prepareCommit();
                try (BatchTableCommit commit = wb.newCommit()) {
                    commit.commit(messages);
                }
            }

            long pinnedSnapshotId = table.latestSnapshot().orElseThrow(AssertionError::new).id();
            RecordingPaimonCatalogOps ops = new RecordingPaimonCatalogOps();
            ops.table = table;
            PaimonScanPlanProvider provider = new PaimonScanPlanProvider(
                    PaimonCatalogProperties.of(Collections.emptyMap()), ops);
            PaimonTableHandle handle = new PaimonTableHandle(
                    "db", "fixed_reuse", Collections.emptyList(), Collections.emptyList())
                    .withScanOptions(Collections.singletonMap(
                            CoreOptions.SCAN_SNAPSHOT_ID.key(), Long.toString(pinnedSnapshotId)));
            ConnectorSession session = sessionWithProps(
                    Collections.singletonMap("enable_external_scan_task_reuse", "true"),
                    new TestStatementScope());
            ConnectorScanRequest request = ConnectorScanRequest.builder(handle, Collections.emptyList()).build();

            ops.latestSnapshotId = OptionalLong.of(pinnedSnapshotId);
            List<ConnectorScanRange> first = provider.planScan(session, request);
            ops.latestSnapshotId = OptionalLong.of(pinnedSnapshotId + 1);
            List<ConnectorScanRange> second = provider.planScan(session, request);

            Assertions.assertSame(first, second,
                    "aliases pinned to one snapshot must reuse even when live latest advances");
            Assertions.assertFalse(ops.log.contains("latestSnapshotId"),
                    "a fixed snapshot identity must not probe the live latest pointer");
        }
    }

    @Test
    public void latestDependentIncrementalScanStillFencesOnLiveGeneration(@TempDir Path warehouse)
            throws Exception {
        try (Catalog catalog = new FileSystemCatalog(LocalFileIO.create(),
                new org.apache.paimon.fs.Path(warehouse.toUri()))) {
            catalog.createDatabase("db", false);
            Identifier id = Identifier.create("db", "incremental_reuse");
            catalog.createTable(id, Schema.newBuilder()
                    .column("id", DataTypes.INT())
                    .option("bucket", "-1")
                    .build(), false);
            Table table = catalog.getTable(id);
            BatchWriteBuilder wb = table.newBatchWriteBuilder();
            try (BatchTableWrite write = wb.newWrite()) {
                write.write(GenericRow.of(1));
                List<CommitMessage> messages = write.prepareCommit();
                try (BatchTableCommit commit = wb.newCommit()) {
                    commit.commit(messages);
                }
            }

            long latestSnapshotId = table.latestSnapshot().orElseThrow(AssertionError::new).id();
            RecordingPaimonCatalogOps ops = new RecordingPaimonCatalogOps();
            ops.table = table;
            PaimonScanPlanProvider provider = new PaimonScanPlanProvider(
                    PaimonCatalogProperties.of(Collections.emptyMap()), ops);
            PaimonTableHandle handle = new PaimonTableHandle(
                    "db", "incremental_reuse", Collections.emptyList(), Collections.emptyList())
                    .withScanOptions(Collections.singletonMap(
                            "incremental-between-timestamp", "0," + Long.MAX_VALUE));
            ConnectorSession session = sessionWithProps(
                    Collections.singletonMap("enable_external_scan_task_reuse", "true"),
                    new TestStatementScope());
            ConnectorScanRequest request = ConnectorScanRequest.builder(handle, Collections.emptyList()).build();

            ops.latestSnapshotId = OptionalLong.of(latestSnapshotId);
            List<ConnectorScanRange> first = provider.planScan(session, request);
            ops.latestSnapshotId = OptionalLong.of(latestSnapshotId + 1);
            List<ConnectorScanRange> second = provider.planScan(session, request);

            Assertions.assertNotSame(first, second,
                    "an open-ended incremental scan must not reuse across a live generation change");
            Assertions.assertEquals(2, ops.log.stream().filter("latestSnapshotId"::equals).count(),
                    "latest-dependent scans must retain one live generation fence per alias");
        }
    }

    @Test
    public void pinnedEmptyAliasesDoNotProbeLatest(@TempDir Path warehouse) throws Exception {
        try (Catalog catalog = new FileSystemCatalog(LocalFileIO.create(),
                new org.apache.paimon.fs.Path(warehouse.toUri()))) {
            catalog.createDatabase("db", false);
            Identifier id = Identifier.create("db", "empty_reuse");
            catalog.createTable(id, Schema.newBuilder()
                    .column("id", DataTypes.INT())
                    .option("bucket", "-1")
                    .build(), false);
            Table table = catalog.getTable(id);
            RecordingPaimonCatalogOps ops = new RecordingPaimonCatalogOps();
            ops.table = table;
            PaimonScanPlanProvider provider = new PaimonScanPlanProvider(
                    PaimonCatalogProperties.of(Collections.emptyMap()), ops);
            PaimonTableHandle handle = new PaimonTableHandle(
                    "db", "empty_reuse", Collections.emptyList(), Collections.emptyList())
                    .withScanOptions(PaimonScanParams.pinOptionsToSnapshot(Collections.emptyMap(), -1L));
            ConnectorSession session = sessionWithProps(
                    Collections.singletonMap("enable_external_scan_task_reuse", "true"),
                    new TestStatementScope());
            ConnectorScanRequest request = ConnectorScanRequest.builder(handle, Collections.emptyList()).build();

            List<ConnectorScanRange> first = provider.planScan(session, request);
            ops.latestSnapshotId = OptionalLong.of(1L);
            List<ConnectorScanRange> second = provider.planScan(session, request);

            Assertions.assertSame(first, second, "the statement's pinned-empty plan must remain empty and reusable");
            Assertions.assertTrue(first.isEmpty());
            Assertions.assertFalse(ops.log.contains("latestSnapshotId"),
                    "a pinned-empty identity must not probe the live latest pointer");
        }
    }

    @Test
    public void statementResolutionKeepsAliasesOnOnePhysicalGeneration() {
        RecordingPaimonCatalogOps ops = new RecordingPaimonCatalogOps();
        PaimonScanPlanProvider provider = new PaimonScanPlanProvider(
                PaimonCatalogProperties.of(Collections.emptyMap()), ops);
        FakePaimonTable generationA = new FakePaimonTable(
                "generation-a", rowType("id"), Collections.emptyList(), Collections.emptyList());
        FakePaimonTable generationB = new FakePaimonTable(
                "generation-b", rowType("id", "new_column"),
                Collections.emptyList(), Collections.emptyList());
        PaimonTableHandle firstAlias = new PaimonTableHandle(
                "db", "t", Collections.emptyList(), Collections.emptyList());
        firstAlias.setPaimonTable(generationA);
        PaimonTableHandle secondAlias = new PaimonTableHandle(
                "db", "t", Collections.emptyList(), Collections.emptyList());
        secondAlias.setPaimonTable(generationB);
        ConnectorSession session = sessionWithProps(
                Collections.singletonMap("enable_external_scan_task_reuse", "true"),
                new TestStatementScope());

        Table first = provider.resolveScanTableConsistent(session, firstAlias);
        Table second = provider.resolveScanTableConsistent(session, secondAlias);

        Assertions.assertSame(generationA, first);
        Assertions.assertSame(first, second,
                "equal logical aliases must not mix generation-A ranges with generation-B properties");
    }

    @Test
    public void systemTableResolutionKeepsWrapperAndSourceHandleLocal() {
        RecordingPaimonCatalogOps ops = new RecordingPaimonCatalogOps();
        PaimonScanPlanProvider provider = new PaimonScanPlanProvider(
                PaimonCatalogProperties.of(Collections.emptyMap()), ops);
        FakePaimonTable wrapperA = new FakePaimonTable(
                "wrapper-a", rowType("id"), Collections.emptyList(), Collections.emptyList());
        FakePaimonTable wrapperB = new FakePaimonTable(
                "wrapper-b", rowType("id", "new_column"),
                Collections.emptyList(), Collections.emptyList());
        FakePaimonTable sourceA = new FakePaimonTable(
                "source-a", rowType("id"), Collections.emptyList(), Collections.emptyList());
        FakePaimonTable sourceB = new FakePaimonTable(
                "source-b", rowType("id", "new_column"),
                Collections.emptyList(), Collections.emptyList());
        PaimonTableHandle firstAlias = PaimonTableHandle.forSystemTable("db", "t", "ro", false);
        firstAlias.setPaimonTable(wrapperA);
        firstAlias.setSystemTableSource(sourceA);
        PaimonTableHandle secondAlias = PaimonTableHandle.forSystemTable("db", "t", "ro", false);
        secondAlias.setPaimonTable(wrapperB);
        secondAlias.setSystemTableSource(sourceB);
        ConnectorSession session = sessionWithProps(
                Collections.singletonMap("enable_external_scan_task_reuse", "true"),
                new TestStatementScope());

        Table first = provider.resolveScanTableConsistent(session, firstAlias);
        Table second = provider.resolveScanTableConsistent(session, secondAlias);

        Assertions.assertEquals(firstAlias, secondAlias,
                "the regression requires aliases that would otherwise share the statement memo");
        Assertions.assertSame(wrapperA, first);
        Assertions.assertSame(wrapperB, second,
                "system-table properties must use the same handle-local generation as split planning");
        Assertions.assertSame(sourceA, firstAlias.getSystemTableSource());
        Assertions.assertSame(sourceB, secondAlias.getSystemTableSource());
    }

    @Test
    public void statementTableIdentityIncludesSystemTableBranchAndOptions() {
        PaimonTableHandle base = new PaimonTableHandle(
                "db", "t", Collections.emptyList(), Collections.emptyList());
        PaimonTableHandle system = PaimonTableHandle.forSystemTable("db", "t", "snapshots", false);
        PaimonTableHandle branch = base.withBranch("audit");
        Map<String, String> pinnedOptions = Collections.singletonMap("scan.snapshot-id", "7");
        PaimonTableHandle pinned = base.withScanOptions(pinnedOptions);

        PaimonScanPlanProvider.PaimonTableResolutionKey baseKey =
                new PaimonScanPlanProvider.PaimonTableResolutionKey(base, Collections.emptyMap());
        Assertions.assertNotEquals(baseKey,
                new PaimonScanPlanProvider.PaimonTableResolutionKey(system, Collections.emptyMap()));
        Assertions.assertNotEquals(baseKey,
                new PaimonScanPlanProvider.PaimonTableResolutionKey(branch, Collections.emptyMap()));
        Assertions.assertNotEquals(baseKey,
                new PaimonScanPlanProvider.PaimonTableResolutionKey(pinned, pinnedOptions));
    }

    @Test
    public void nativeBinaryPartitionsKeepAllPathValues(@TempDir Path warehouse) throws Exception {
        for (String format : Arrays.asList("parquet", "orc")) {
            try (Catalog catalog = new FileSystemCatalog(LocalFileIO.create(),
                    new org.apache.paimon.fs.Path(warehouse.resolve(format).toUri()))) {
                catalog.createDatabase("db", false);
                Identifier id = Identifier.create("db", "binary_parts");
                // Legacy partition names cannot name a binary partition (legacyNamedBinaryPartitionsFailScanPlanning).
                catalog.createTable(id, Schema.newBuilder().column("id", DataTypes.INT())
                        .column("key", DataTypes.BYTES()).column("region", DataTypes.STRING())
                        .partitionKeys("key", "region").option("bucket", "-1")
                        .option("partition.legacy-name", "false")
                        .option("file.format", format).build(), false);
                Table table = catalog.getTable(id);
                BatchWriteBuilder writer = table.newBatchWriteBuilder();
                try (BatchTableWrite write = writer.newWrite()) {
                    write.write(GenericRow.of(1, new byte[] {0, (byte) 255},
                            org.apache.paimon.data.BinaryString.fromString("east")));
                    try (BatchTableCommit commit = writer.newCommit()) {
                        commit.commit(write.prepareCommit());
                    }
                }
                RecordingPaimonCatalogOps ops = new RecordingPaimonCatalogOps();
                ops.table = table;
                PaimonScanPlanProvider provider = new PaimonScanPlanProvider(
                        PaimonCatalogProperties.of(Collections.emptyMap()), ops);
                PaimonTableHandle handle = new PaimonTableHandle("db", "binary_parts",
                        Collections.emptyList(), Collections.emptyList());
                List<ConnectorScanRange> ranges = provider.planScan(
                        sessionWithProps(Collections.emptyMap(), new TestStatementScope()),
                        ConnectorScanRequest.builder(handle, Arrays.asList(new PaimonColumnHandle("id", 0),
                                new PaimonColumnHandle("key", 1), new PaimonColumnHandle("region", 2))).build());
                Assertions.assertFalse(ranges.isEmpty());
                for (ConnectorScanRange range : ranges) {
                    PaimonScanRange split = (PaimonScanRange) range;
                    Assertions.assertEquals("0x00FF", split.getPartitionValues().get("key"));
                    Assertions.assertEquals("east", split.getPartitionValues().get("region"));
                }
            }
        }
    }

    @Test
    public void legacyNamedBinaryPartitionsFailScanPlanning(@TempDir Path warehouse) throws Exception {
        // With partition.legacy-name = true, the default, Paimon looks a non-NULL binary partition up under the name
        // of a Java array object, so the planned files never exist and the BE would skip them as missing files.
        try (Catalog catalog = new FileSystemCatalog(LocalFileIO.create(),
                new org.apache.paimon.fs.Path(warehouse.toUri()))) {
            catalog.createDatabase("db", false);
            Table legacy = binaryPartitionTable(catalog, "legacy", Collections.emptyMap(),
                    new byte[] {0x41, 0x42}, null);
            DorisConnectorException error = Assertions.assertThrows(DorisConnectorException.class,
                    () -> planBinaryPartitionScan(legacy, false));
            Assertions.assertTrue(error.getMessage().startsWith("Cannot read Paimon table db.legacy: the table uses"
                    + " legacy partition names ('partition.legacy-name' = 'true'), under which Paimon names partition"
                    + " key = 0x4142 after a Java array object"), error.getMessage());

            // COUNT(*) answers from the metadata row counts and reads no file.
            List<ConnectorScanRange> count = planBinaryPartitionScan(legacy, true);
            Assertions.assertEquals(1, count.size());
            Assertions.assertEquals(2, ((PaimonScanRange) count.get(0)).getPushDownRowCount());

            // The NULL partition is named after partition.default-name, which Paimon finds again.
            Table nullOnly = binaryPartitionTable(catalog, "null_only", Collections.emptyMap(), (byte[]) null);
            Assertions.assertEquals(1, planBinaryPartitionScan(nullOnly, false).size());
        }
    }

    @Test
    public void binaryPartitionFilesOfAnotherNamingFailScanPlanning(@TempDir Path warehouse) throws Exception {
        // Paimon writes a file under the name its partition has when written and looks it up under the name the
        // partition has when read, so a file written under a legacy name stays lost after the option changes.
        try (Catalog catalog = new FileSystemCatalog(LocalFileIO.create(),
                new org.apache.paimon.fs.Path(warehouse.toUri()))) {
            catalog.createDatabase("db", false);
            Table legacy = binaryPartitionTable(catalog, "renamed", Collections.emptyMap(), new byte[] {0x41, 0x42});
            String legacyFile = ((DataSplit) legacy.newReadBuilder().newScan().plan().splits().get(0))
                    .dataFiles().get(0).fileName();
            catalog.alterTable(Identifier.create("db", "renamed"), Collections.singletonList(
                    SchemaChange.setOption("partition.legacy-name", "false")), false);
            writeBinaryPartitions(catalog.getTable(Identifier.create("db", "renamed")), new byte[] {0x43, 0x44});
            Table current = catalog.getTable(Identifier.create("db", "renamed"));
            DorisConnectorException error = Assertions.assertThrows(DorisConnectorException.class,
                    () -> planBinaryPartitionScan(current, false));
            Assertions.assertTrue(error.getMessage().startsWith("Cannot read Paimon table db.renamed: data file "
                    + legacyFile + " of partition key = 0x4142 was written while the table used legacy partition"
                    + " names ('partition.legacy-name' = 'true')"), error.getMessage());

            // A file written under the bytes of its value is looked up under a legacy name once those are back on.
            binaryPartitionTable(catalog, "restored", Collections.singletonMap("partition.legacy-name", "false"),
                    new byte[] {0x41, 0x42});
            Table byBytes = catalog.getTable(Identifier.create("db", "restored"));
            Assertions.assertEquals(1, planBinaryPartitionScan(byBytes, false).size());
            catalog.alterTable(Identifier.create("db", "restored"), Collections.singletonList(
                    SchemaChange.setOption("partition.legacy-name", "true")), false);
            Table restored = catalog.getTable(Identifier.create("db", "restored"));
            error = Assertions.assertThrows(DorisConnectorException.class,
                    () -> planBinaryPartitionScan(restored, false));
            Assertions.assertTrue(error.getMessage().startsWith("Cannot read Paimon table db.restored: the table"
                    + " uses legacy partition names"), error.getMessage());
        }
    }

    @Test
    public void binaryPartitionFilesWrittenWithDynamicNamesStayReadable(@TempDir Path warehouse) throws Exception {
        // Dynamic options keep the schema ID, so a file written with a dynamic partition.legacy-name = false refers
        // to a schema with legacy names while it sits under the bytes of its value, where a lookup by bytes finds it.
        try (Catalog catalog = new FileSystemCatalog(LocalFileIO.create(),
                new org.apache.paimon.fs.Path(warehouse.toUri()))) {
            catalog.createDatabase("db", false);
            Identifier id = Identifier.create("db", "dynamic_names");
            Table legacy = binaryPartitionTable(catalog, "dynamic_names", Collections.emptyMap());
            writeBinaryPartitions(legacy.copy(Collections.singletonMap("partition.legacy-name", "false")),
                    new byte[] {0x41, 0x42});
            Table current = catalog.getTable(id);
            DorisConnectorException error = Assertions.assertThrows(DorisConnectorException.class,
                    () -> planBinaryPartitionScan(current, false));
            Assertions.assertTrue(error.getMessage().startsWith("Cannot read Paimon table db.dynamic_names: the"
                    + " table uses legacy partition names"), error.getMessage());

            catalog.alterTable(id, Collections.singletonList(
                    SchemaChange.setOption("partition.legacy-name", "false")), false);
            List<ConnectorScanRange> ranges = planBinaryPartitionScan(catalog.getTable(id), false);
            Assertions.assertEquals(1, ranges.size());
            String path = ranges.get(0).getPath().orElseThrow(AssertionError::new);
            Assertions.assertTrue(path.contains("/key=AB/"), path);
            Assertions.assertTrue(LocalFileIO.create().exists(new org.apache.paimon.fs.Path(path)), path);
        }
    }

    @Test
    public void legacyNamedBinaryPartitionFilesAtExternalPathsStayReadable(@TempDir Path warehouse) throws Exception {
        // A file at an external path is read from the path its metadata records, whatever its partition is named.
        try (Catalog catalog = new FileSystemCatalog(LocalFileIO.create(),
                new org.apache.paimon.fs.Path(warehouse.resolve("warehouse").toUri()))) {
            catalog.createDatabase("db", false);
            String externalRoot = warehouse.resolve("external").toUri().toString();
            Map<String, String> options = new HashMap<>();
            options.put("data-file.external-paths", externalRoot);
            options.put("data-file.external-paths.strategy", "round-robin");
            Table legacy = binaryPartitionTable(catalog, "external_files", options, new byte[] {0x41, 0x42});
            List<ConnectorScanRange> ranges = planBinaryPartitionScan(legacy, false);
            Assertions.assertEquals(1, ranges.size());
            String path = ranges.get(0).getPath().orElseThrow(AssertionError::new);
            Assertions.assertTrue(path.contains(warehouse.resolve("external").toString()), path);
            Assertions.assertTrue(LocalFileIO.create().exists(new org.apache.paimon.fs.Path(path)), path);
        }
    }

    @Test
    public void externalBinaryPartitionFileWithLocalDeletionVectorFailsScanPlanning(@TempDir Path warehouse)
            throws Exception {
        // With index-file-in-data-file-dir, a deletion vector written while no external data path is configured
        // records only its name and is looked up under the directory of its partition, which a legacy name never
        // finds, while its data file keeps its external path. The BE skips the whole data file when it cannot open
        // the deletion vector, rows that were not deleted included.
        try (Catalog catalog = new FileSystemCatalog(LocalFileIO.create(),
                new org.apache.paimon.fs.Path(warehouse.resolve("warehouse").toUri()))) {
            catalog.createDatabase("db", false);
            Identifier id = Identifier.create("db", "local_dv");
            deletionVectorBinaryPartitionTable(catalog, "local_dv", warehouse);
            catalog.alterTable(id, Arrays.asList(SchemaChange.removeOption("data-file.external-paths"),
                    SchemaChange.removeOption("data-file.external-paths.strategy")), false);
            Table table = catalog.getTable(id);
            DataFileMeta file = ((DataSplit) table.newReadBuilder().newScan().plan().splits().get(0))
                    .dataFiles().get(0);
            Assertions.assertTrue(file.externalPath().isPresent());
            String deletionVector = deleteFirstRow(table);
            DorisConnectorException error = Assertions.assertThrows(DorisConnectorException.class,
                    () -> planBinaryPartitionScan(table, false));
            Assertions.assertTrue(error.getMessage().startsWith("Cannot read Paimon table db.local_dv: deletion vector"
                    + " file " + deletionVector + " of data file " + file.fileName() + " of partition key = 0x4142"
                    + " does not exist"), error.getMessage());
        }
    }

    @Test
    public void externalBinaryPartitionDeletionVectorAtExternalPathStaysReadable(@TempDir Path warehouse)
            throws Exception {
        // A deletion vector written while an external data path is configured records its absolute path.
        try (Catalog catalog = new FileSystemCatalog(LocalFileIO.create(),
                new org.apache.paimon.fs.Path(warehouse.resolve("warehouse").toUri()))) {
            catalog.createDatabase("db", false);
            Table table = deletionVectorBinaryPartitionTable(catalog, "external_dv", warehouse);
            deleteFirstRow(table);
            List<ConnectorScanRange> ranges = planBinaryPartitionScan(table, false);
            Assertions.assertEquals(1, ranges.size());
            String deletionVector = ranges.get(0).getProperties().get("paimon.deletion_file.path");
            Assertions.assertTrue(deletionVector.contains(warehouse.resolve("external").toString()), deletionVector);
            Assertions.assertTrue(LocalFileIO.create().exists(new org.apache.paimon.fs.Path(deletionVector)),
                    deletionVector);
        }
    }

    @Test
    public void fallbackBinaryPartitionsUseTheNamingOfTheirBranch(@TempDir Path warehouse) throws Exception {
        // A partition missing on the main branch is planned and read under the options of the fallback branch,
        // while the table and its $audit_log wrapper report the options of the main branch.
        for (boolean fallbackUsesBytes : new boolean[] {true, false}) {
            try (Catalog catalog = new FileSystemCatalog(LocalFileIO.create(),
                    new org.apache.paimon.fs.Path(warehouse.resolve("fallback_bytes_" + fallbackUsesBytes).toUri()))) {
                catalog.createDatabase("db", false);
                Map<String, String> byBytes = Collections.singletonMap("partition.legacy-name", "false");
                // The main branch only holds the NULL partition, which every naming finds.
                FileStoreTable main = (FileStoreTable) binaryPartitionTable(catalog, "main",
                        fallbackUsesBytes ? Collections.emptyMap() : byBytes, (byte[]) null);
                FileStoreTable fallback = (FileStoreTable) binaryPartitionTable(catalog, "fallback",
                        fallbackUsesBytes ? byBytes : Collections.emptyMap(), new byte[] {0x41, 0x42});
                FallbackReadFileStoreTable pair = new FallbackReadFileStoreTable(main, fallback, true);
                if (!fallbackUsesBytes) {
                    Map<String, Supplier<List<ConnectorScanRange>>> plans = new LinkedHashMap<>();
                    plans.put("table", () -> planBinaryPartitionScan(pair, false));
                    plans.put("$audit_log", () -> planSystemTableScan("audit_log", pair));
                    plans.forEach((name, plan) -> {
                        DorisConnectorException error = Assertions.assertThrows(DorisConnectorException.class,
                                plan::get, name);
                        Assertions.assertTrue(error.getMessage().startsWith("Cannot read Paimon table db.main: the"
                                + " table uses legacy partition names ('partition.legacy-name' = 'true'), under which"
                                + " Paimon names partition key = 0x4142"), error.getMessage());
                    });
                    continue;
                }
                List<ConnectorScanRange> ranges = planBinaryPartitionScan(pair, false);
                Assertions.assertEquals(2, ranges.size());
                for (ConnectorScanRange range : ranges) {
                    String path = range.getPath().orElseThrow(AssertionError::new);
                    Assertions.assertTrue(LocalFileIO.create().exists(new org.apache.paimon.fs.Path(path)), path);
                }
                Assertions.assertTrue(ranges.stream().anyMatch(range -> range.getPath().get().contains("/key=AB/")));

                List<ConnectorScanRange> auditLog = planSystemTableScan("audit_log", pair);
                Assertions.assertEquals(2, auditLog.size());
                List<String> rows = new ArrayList<>();
                SystemTableLoader.load("audit_log", pair).newReadBuilder().newRead()
                        .createReader(deserializeJniSplits(auditLog))
                        .forEachRemaining(row -> rows.add(row.getString(0) + " " + (row.isNullAt(2) ? "NULL"
                                : java.util.HexFormat.of().withUpperCase().formatHex(row.getBinary(2)))));
                rows.sort(Comparator.naturalOrder());
                Assertions.assertEquals(Arrays.asList("+I 4142", "+I NULL"), rows);
            }
        }
    }

    @Test
    public void fileCreationTimeScanOfFallbackTableChecksBinaryPartitionsOfTheMainBranch(@TempDir Path warehouse)
            throws Exception {
        // A scan.file-creation-time-millis read plans a fallback table through its SnapshotReader, which reads the
        // main branch and returns plain DataSplits rather than the FallbackSplits of the fallback scan.
        try (Catalog catalog = new FileSystemCatalog(LocalFileIO.create(),
                new org.apache.paimon.fs.Path(warehouse.toUri()))) {
            catalog.createDatabase("db", false);
            Map<String, String> byBytes = Collections.singletonMap("partition.legacy-name", "false");
            FileStoreTable main = (FileStoreTable) binaryPartitionTable(catalog, "main", byBytes,
                    new byte[] {0x41, 0x42});
            FileStoreTable fallback = (FileStoreTable) binaryPartitionTable(catalog, "fallback", byBytes,
                    new byte[] {0x43, 0x44});
            FallbackReadFileStoreTable pair = new FallbackReadFileStoreTable(main, fallback, true);
            RecordingPaimonCatalogOps ops = new RecordingPaimonCatalogOps();
            ops.table = pair;
            PaimonScanPlanProvider provider = new PaimonScanPlanProvider(
                    PaimonCatalogProperties.of(Collections.emptyMap()), ops);
            PaimonTableHandle handle = new PaimonTableHandle("db", "main", Collections.emptyList(),
                    Collections.emptyList()).withScanOptions(PaimonScanParams.markAsOptions(
                            PaimonScanParams.resolveOptions(pair, Collections.singletonMap(
                                    CoreOptions.SCAN_FILE_CREATION_TIME_MILLIS.key(), "0"))));
            List<ConnectorScanRange> ranges = provider.planScan(
                    sessionWithProps(Collections.emptyMap(), new TestStatementScope()),
                    ConnectorScanRequest.builder(handle, Arrays.asList(new PaimonColumnHandle("id", 0),
                            new PaimonColumnHandle("key", 1))).build());
            Assertions.assertEquals(1, ranges.size());
            String path = ranges.get(0).getPath().orElseThrow(AssertionError::new);
            Assertions.assertTrue(path.contains("/key=AB/"), path);

            DataSplit split = (DataSplit) pair.newSnapshotReader().read().splits().get(0);
            Assertions.assertFalse(split instanceof FallbackReadFileStoreTable.FallbackSplit);
            Assertions.assertSame(main, PaimonScanPlanProvider.legacyOrcSplitTable(pair, split));
            IndexedSplit indexed = new IndexedSplit(split, List.of(new Range(0, 0)), null);
            for (boolean other : List.of(false, true)) {
                Split wrapped = FallbackReadFileStoreTable.toFallbackSplit(new QueryAuthSplit(indexed, null), other);
                Assertions.assertSame(other ? fallback : main,
                        PaimonScanPlanProvider.legacyOrcSplitTable(pair, wrapped));
                Assertions.assertSame(other ? fallback : main,
                        PaimonScanPlanProvider.legacyOrcSplitTable(pair, new QueryAuthSplit(wrapped, null)));
            }
        }
    }

    private static Table binaryPartitionTable(Catalog catalog, String name, Map<String, String> options,
            byte[]... keys) throws Exception {
        Identifier id = Identifier.create("db", name);
        Schema.Builder schema = Schema.newBuilder().column("id", DataTypes.INT()).column("key", DataTypes.BYTES())
                .partitionKeys("key").option("bucket", "-1");
        options.forEach(schema::option);
        catalog.createTable(id, schema.build(), false);
        writeBinaryPartitions(catalog.getTable(id), keys);
        return catalog.getTable(id);
    }

    private static void writeBinaryPartitions(Table table, byte[]... keys) throws Exception {
        BatchWriteBuilder writer = table.newBatchWriteBuilder();
        try (BatchTableWrite write = writer.newWrite()) {
            for (int i = 0; i < keys.length; i++) {
                write.write(GenericRow.of(i, keys[i]));
            }
            try (BatchTableCommit commit = writer.newCommit()) {
                commit.commit(write.prepareCommit());
            }
        }
    }

    private static List<ConnectorScanRange> planBinaryPartitionScan(Table table, boolean countPushdown) {
        RecordingPaimonCatalogOps ops = new RecordingPaimonCatalogOps();
        ops.table = table;
        PaimonScanPlanProvider provider = new PaimonScanPlanProvider(
                PaimonCatalogProperties.of(Collections.emptyMap()), ops);
        PaimonTableHandle handle = new PaimonTableHandle("db", table.name(),
                Collections.emptyList(), Collections.emptyList());
        return provider.planScan(sessionWithProps(Collections.emptyMap(), new TestStatementScope()),
                ConnectorScanRequest.builder(handle, Arrays.asList(new PaimonColumnHandle("id", 0),
                        new PaimonColumnHandle("key", 1))).countPushdown(countPushdown).build());
    }

    /** Plans a scan of {@code source$kind} the way the connector metadata builds its system table handle. */
    private static List<ConnectorScanRange> planSystemTableScan(String kind, FileStoreTable source) {
        RecordingPaimonCatalogOps ops = new RecordingPaimonCatalogOps();
        ops.table = source;
        PaimonScanPlanProvider provider = new PaimonScanPlanProvider(
                PaimonCatalogProperties.of(Collections.emptyMap()), ops);
        PaimonTableHandle handle = PaimonTableHandle.forSystemTable("db", source.name(), kind,
                PaimonScanParams.requiresPaimonReader(kind));
        handle.setPaimonTable(SystemTableLoader.load(kind, source));
        handle.setSysBaseTable(source);
        handle.setSystemTableSource(source);
        return provider.planScan(sessionWithProps(Collections.emptyMap(), new TestStatementScope()),
                ConnectorScanRequest.builder(handle, Collections.emptyList()).build());
    }

    private static Table deletionVectorBinaryPartitionTable(Catalog catalog, String name, Path warehouse)
            throws Exception {
        Map<String, String> options = new HashMap<>();
        options.put("deletion-vectors.enabled", "true");
        options.put("index-file-in-data-file-dir", "true");
        options.put("data-file.external-paths", warehouse.resolve("external").toUri().toString());
        options.put("data-file.external-paths.strategy", "round-robin");
        return binaryPartitionTable(catalog, name, options, new byte[] {0x41, 0x42}, new byte[] {0x41, 0x42});
    }

    /** Deletes the first row of the first data file the way a Spark DELETE persists its deletion vectors. */
    private static String deleteFirstRow(Table table) throws Exception {
        return deleteFirstRow(table, new BitmapDeletionVector());
    }

    private static String deleteFirstRow(Table table, DeletionVector deletionVector) throws Exception {
        DataSplit split = (DataSplit) table.newReadBuilder().newScan().plan().splits().get(0);
        // PaimonSparkWriter.persistDeletionVectors writes the index files under the table's current options.
        BaseAppendDeleteFileMaintainer maintainer = BaseAppendDeleteFileMaintainer.forUnawareAppend(
                ((FileStoreTable) table).store().newIndexFileHandler(), table.latestSnapshot().get(),
                split.partition());
        deletionVector.delete(0);
        maintainer.notifyNewDeletionVector(split.dataFiles().get(0).fileName(), deletionVector);
        List<IndexFileMeta> indexFiles = new ArrayList<>();
        maintainer.persist().forEach(entry -> indexFiles.add(entry.indexFile()));
        try (BatchTableCommit commit = table.newBatchWriteBuilder().newCommit()) {
            commit.commit(Collections.singletonList(new CommitMessageImpl(maintainer.getPartition(),
                    maintainer.getBucket(), null, DataIncrement.indexIncrement(indexFiles),
                    CompactIncrement.emptyIncrement())));
        }
        return indexFiles.get(0).fileName();
    }

    @Test
    public void evolvedDeletionVectorsRetainBoundaryMatches(@TempDir Path warehouse) throws Exception {
        try (Catalog catalog = new FileSystemCatalog(LocalFileIO.create(),
                new org.apache.paimon.fs.Path(warehouse.toUri()))) {
            catalog.createDatabase("db", false);
            for (String format : Arrays.asList("parquet", "orc")) {
                for (boolean bitmap64 : new boolean[] {true, false}) {
                    Identifier id = Identifier.create("db", "dv_" + format + "_" + bitmap64);
                    catalog.createTable(id, Schema.newBuilder().column("id", DataTypes.INT())
                            .column("v", DataTypes.TINYINT()).column("pt", DataTypes.INT()).partitionKeys("pt")
                            .option("file.format", format).option("bucket", "-1").option("write-only", "true")
                            .option("deletion-vectors.enabled", "true")
                            .option("deletion-vectors.bitmap64", String.valueOf(bitmap64)).build(), false);
                    Table original = catalog.getTable(id);
                    BatchWriteBuilder writer = original.newBatchWriteBuilder();
                    try (BatchTableWrite write = writer.newWrite(); BatchTableCommit commit = writer.newCommit()) {
                        write.write(GenericRow.of(1, (byte) 127, 7));
                        write.write(GenericRow.of(2, (byte) 127, 7));
                        write.write(GenericRow.of(3, null, 7));
                        commit.commit(write.prepareCommit());
                    }
                    deleteFirstRow(original, bitmap64 ? new Bitmap64DeletionVector() : new BitmapDeletionVector());
                    catalog.alterTable(id, Collections.singletonList(SchemaChange.addColumn("extra", DataTypes.INT())),
                            false);
                    Table table = catalog.getTable(id);
                    ConnectorExpression filter = new ConnectorComparison(ConnectorComparison.Operator.LT,
                            new ConnectorColumnRef("v", ConnectorType.of("TINYINT")), ConnectorLiteral.ofLong(128));
                    assertEvolvedDeletionVectorPlan(table, id, filter);
                    // Both 127s pass the residual. The physical deletion must remove just the first one.
                    List<Integer> matches = new ArrayList<>();
                    var read = table.newReadBuilder().withFilter(
                            new PaimonPredicateConverter(table.rowType()).convert(filter));
                    for (Split split : read.newScan().plan().splits()) {
                        try (RecordReader<InternalRow> reader = read.newRead().createReader(split)) {
                            reader.forEachRemaining(row -> {
                                Assertions.assertTrue(row.isNullAt(3));
                                if (!row.isNullAt(1)) {
                                    matches.add(row.getInt(0));
                                }
                            });
                        }
                    }
                    Assertions.assertEquals(Collections.singletonList(2), matches, id.toString());
                }
            }
        }
    }

    private void assertEvolvedDeletionVectorPlan(Table table, Identifier id, ConnectorExpression filter) {
        RecordingPaimonCatalogOps ops = new RecordingPaimonCatalogOps();
        ops.table = table;
        PaimonScanPlanProvider provider = new PaimonScanPlanProvider(
                PaimonCatalogProperties.of(Collections.emptyMap()), ops);
        PaimonTableHandle handle = new PaimonTableHandle(
                "db", id.getObjectName(), Collections.emptyList(), Collections.emptyList());
        handle.setPaimonTable(table);
        List<ConnectorColumnHandle> columns = Arrays.asList(
                new PaimonColumnHandle("id", 0), new PaimonColumnHandle("extra", 3));
        for (boolean force : new boolean[] {false, true}) {
            for (boolean rust : new boolean[] {false, true}) {
                ConnectorSession session = sessionWithProps(Map.of("enable_paimon_rust_reader", String.valueOf(rust),
                        "force_jni_scanner", String.valueOf(force)));
                List<ConnectorScanRange> ranges = provider.planScan(session,
                        ConnectorScanRequest.builder(handle, columns).filter(Optional.of(filter))
                                .backendCapabilities(Collections.singleton(PaimonRustReaderSelector.BACKEND_CAPABILITY))
                                .build());
                Assertions.assertEquals(1, ranges.size(), id.toString());
                Map<String, String> properties = ranges.get(0).getProperties();
                String expected = force ? "PAIMON_JNI" : (rust ? "PAIMON_RUST" : "PAIMON_NATIVE");
                Assertions.assertEquals(expected, properties.getOrDefault("paimon.reader_type", "PAIMON_NATIVE"));
                if (ranges.get(0).isNativeReadRange()) {
                    Assertions.assertNotNull(properties.get("paimon.deletion_file.path"));
                }
            }
        }
    }

    @Test
    public void planScanPushesLimitIntoPaimonSplitPlanning(@TempDir Path warehouse) throws Exception {
        try (Catalog catalog = new FileSystemCatalog(LocalFileIO.create(),
                new org.apache.paimon.fs.Path(warehouse.toUri()))) {
            catalog.createDatabase("db", false);
            Identifier id = Identifier.create("db", "limited");
            catalog.createTable(id, Schema.newBuilder()
                    .column("id", DataTypes.INT())
                    .column("pt", DataTypes.INT())
                    .partitionKeys("pt")
                    .option("bucket", "1")
                    .option("bucket-key", "id")
                    .build(), false);
            Table table = catalog.getTable(id);
            BatchWriteBuilder wb = table.newBatchWriteBuilder();
            try (BatchTableWrite write = wb.newWrite()) {
                write.write(GenericRow.of(1, 1));
                write.write(GenericRow.of(2, 2));
                List<CommitMessage> messages = write.prepareCommit();
                try (BatchTableCommit commit = wb.newCommit()) {
                    commit.commit(messages);
                }
            }

            RecordingPaimonCatalogOps ops = new RecordingPaimonCatalogOps();
            ops.table = table;
            PaimonScanPlanProvider provider = new PaimonScanPlanProvider(
                    PaimonCatalogProperties.of(Collections.emptyMap()), ops);
            PaimonTableHandle handle = new PaimonTableHandle(
                    "db", "limited", Collections.emptyList(), Collections.emptyList());
            ConnectorSession session = sessionWithProps(Collections.emptyMap(), new TestStatementScope());

            List<ConnectorScanRange> unlimited = provider.planScan(session,
                    ConnectorScanRequest.builder(handle, Collections.emptyList()).build());
            List<ConnectorScanRange> limited = provider.planScan(session,
                    ConnectorScanRequest.builder(handle, Collections.emptyList()).limit(1).build());
            List<ConnectorScanRange> oversized = provider.planScan(session,
                    ConnectorScanRequest.builder(handle, Collections.emptyList())
                            .limit((long) Integer.MAX_VALUE + 1)
                            .build());

            Assertions.assertTrue(unlimited.size() >= 2,
                    "fixture must plan at least one split for each partition");
            Assertions.assertEquals(1, limited.size(),
                    "LIMIT 1 must let Paimon stop split planning after enough rows are covered");
            Assertions.assertEquals(unlimited.size(), oversized.size(),
                    "a Doris limit wider than Paimon's int must not be narrowed during split planning");
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"full", "lost", "empty", "corrupt", "count", "offset"})
    public void rowLayoutUsesPhysicalEvidenceAndHonorsScanPolicy(String scenario, @TempDir Path warehouse)
            throws Exception {
        try (Catalog catalog = new FileSystemCatalog(LocalFileIO.create(),
                new org.apache.paimon.fs.Path(warehouse.toUri()))) {
            catalog.createDatabase("db", false);
            Identifier id = Identifier.create("db", "row_projection");
            catalog.createTable(id, Schema.newBuilder().column("id", DataTypes.INT()).column("v", DataTypes.INT())
                    .primaryKey("id").option("bucket", "1").option("file.format", "row")
                    .option("data-file.thin-mode", "true").option("write-only", "true")
                    .option("deletion-vectors.enabled", "false").build(), false);
            FileStoreTable table = (FileStoreTable) catalog.getTable(id);
            BatchWriteBuilder builder = table.copy(Map.of("data-file.thin-mode", "false")).newBatchWriteBuilder();
            try (BatchTableWrite write = builder.newWrite(); BatchTableCommit commit = builder.newCommit()) {
                write.write(GenericRow.of(1, 101));
                commit.commit(write.prepareCommit());
            }
            if (scenario.equals("full")) {
                assertRowProjection(table, List.of(101));
                return;
            }
            DataSplit split = (DataSplit) table.newReadBuilder().newScan().plan().splits().get(0);
            Path file = Path.of(new org.apache.paimon.fs.Path(split.bucketPath(),
                    split.dataFiles().get(0).fileName()).toUri());
            boolean lost = scenario.equals("lost");
            if (lost) {
                java.nio.file.Files.delete(file);
            } else {
                byte[] broken = switch (scenario) {
                    case "empty" -> new byte[0];
                    case "count" -> com.github.luben.zstd.Zstd.compress(new byte[8]);
                    case "offset" -> com.github.luben.zstd.Zstd.compress(new byte[] {0, 1, 0, 0, 0, 1, 0, 0, 0});
                    default -> new byte[64];
                };
                java.nio.file.Files.write(file, broken);
            }
            Assertions.assertThrows(DorisConnectorException.class, () -> assertRowProjection(table, List.of()));
            String missing = "scan.ignore-lost-files";
            String corrupt = "scan.ignore-corrupt-files";
            FileStoreTable strict = table.copy(Map.of(lost ? corrupt : missing, "true"));
            Assertions.assertThrows(DorisConnectorException.class, () -> assertRowProjection(strict, List.of()));
            assertRowProjection(table.copy(Map.of(lost ? missing : corrupt, "true")), List.of());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void nullableValueBeforePrimaryKeyUsesFullRowLayout(boolean nullableKey, @TempDir Path warehouse)
            throws Exception {
        try (Catalog catalog = new FileSystemCatalog(LocalFileIO.create(),
                new org.apache.paimon.fs.Path(warehouse.toUri()))) {
            catalog.createDatabase("db", false);
            Identifier id = Identifier.create("db", "row_projection");
            catalog.createTable(id, Schema.newBuilder().column("v", DataTypes.BIGINT()).column("id", DataTypes.INT())
                    .primaryKey("id").option("bucket", "1").option("file.format", "row")
                    .option("primary-key.nullable", Boolean.toString(nullableKey))
                    .option("data-file.thin-mode", "false").option("write-only", "true")
                    .option("deletion-vectors.enabled", "false").build(), false);
            Table table = catalog.getTable(id);
            BatchWriteBuilder builder = table.newBatchWriteBuilder();
            try (BatchTableWrite write = builder.newWrite(); BatchTableCommit commit = builder.newCommit()) {
                write.write(GenericRow.of(null, 1));
                if (nullableKey) {
                    write.write(GenericRow.of(7L, 2));
                }
                commit.commit(write.prepareCommit());
            }
            RecordingPaimonCatalogOps ops = new RecordingPaimonCatalogOps();
            ops.table = table;
            PaimonScanPlanProvider provider = new PaimonScanPlanProvider(PaimonCatalogProperties.of(Map.of()), ops);
            PaimonTableHandle handle = new PaimonTableHandle("db", "row_projection", List.of(), List.of());
            List<ConnectorScanRange> ranges = provider.planScan(sessionWithProps(Map.of("force_jni_scanner", "true")),
                    ConnectorScanRequest.builder(handle, List.of(new PaimonColumnHandle("v", 0))).build());
            List<Long> values = new ArrayList<>();
            try (RecordReader<InternalRow> reader = table.newReadBuilder()
                    .withReadType(table.rowType().project(new int[] {0})).newRead()
                    .createReader(deserializeJniSplits(ranges))) {
                reader.forEachRemaining(row -> values.add(row.isNullAt(0) ? null : row.getLong(0)));
            }
            Assertions.assertEquals(nullableKey ? Arrays.asList(null, 7L) : Collections.singletonList(null), values);
        }
    }

    @ParameterizedTest
    @CsvSource({"false,false", "true,false", "false,true", "true,true"})
    public void primaryKeyRowDeleteMayOmitRequiredValues(boolean thin, boolean override, @TempDir Path warehouse)
            throws Exception {
        LocalFileIO io = LocalFileIO.create();
        org.apache.paimon.fs.Path path = new org.apache.paimon.fs.Path(warehouse.toUri());
        Schema.Builder schema = Schema.newBuilder().column("id", DataTypes.INT().notNull());
        if (thin || override) {
            schema.column("x", DataTypes.BIGINT());
        }
        if (override) {
            schema.option("sequence.field", "v");
        }
        new FileSystemSchemaManager(io, path).createTable(schema.column("v", DataTypes.INT().notNull())
                .primaryKey("id").option("bucket", "1").option("file.format", "row")
                .option("write-only", "true").option("data-file.thin-mode", String.valueOf(thin)).build());
        FileStoreTable table = FileStoreTableFactory.create(io, path);
        FileStoreTable writer = override ? table.copy(Map.of("sequence.field", "x")) : table;
        BatchWriteBuilder builder = writer.newBatchWriteBuilder();
        try (BatchTableWrite write = builder.newWrite(); BatchTableCommit commit = builder.newCommit()) {
            // A full positional decode of the thin row would emit 101 as an inserted primary key.
            write.write(thin || override ? GenericRow.ofKind(RowKind.DELETE, 1, 101L, null)
                    : GenericRow.ofKind(RowKind.DELETE, 1, null));
            if (!thin) {
                write.write(override ? GenericRow.of(2, 102L, 202) : GenericRow.of(2, 202));
            }
            commit.commit(write.prepareCommit());
        }
        RecordingPaimonCatalogOps ops = new RecordingPaimonCatalogOps();
        ops.table = table;
        PaimonScanPlanProvider provider = new PaimonScanPlanProvider(PaimonCatalogProperties.of(Map.of()), ops);
        PaimonTableHandle handle = new PaimonTableHandle("db", "delete_test", List.of(), List.of());
        ConnectorScanRequest request = ConnectorScanRequest.builder(handle,
                List.of(new PaimonColumnHandle("id", 0))).build();
        ConnectorSession session = sessionWithProps(Map.of("force_jni_scanner", "true"));
        if (thin) {
            Assertions.assertTrue(Assertions.assertThrows(DorisConnectorException.class,
                    () -> provider.planScan(session, request)).getMessage().contains("data-file.thin-mode"));
        } else {
            List<ConnectorScanRange> ranges = provider.planScan(session, request);
            List<Integer> ids = new ArrayList<>();
            try (RecordReader<InternalRow> reader = table.newReadBuilder().newRead()
                    .createReader(deserializeJniSplits(ranges))) {
                reader.forEachRemaining(row -> ids.add(row.getInt(0)));
            }
            Assertions.assertEquals(List.of(2), ids);
        }
    }

    @Test
    public void primaryKeyRowWithNullFirstValueIsNotThin(@TempDir Path warehouse) throws Exception {
        try (Catalog catalog = new FileSystemCatalog(LocalFileIO.create(),
                new org.apache.paimon.fs.Path(warehouse.toUri()))) {
            catalog.createDatabase("db", false);
            Identifier id = Identifier.create("db", "row_projection");
            catalog.createTable(id, Schema.newBuilder().column("id", DataTypes.INT()).column("v", DataTypes.INT())
                    .primaryKey("id").option("bucket", "1").option("file.format", "row")
                    .option("write-only", "true").option("deletion-vectors.enabled", "false").build(), false);
            Table table = catalog.getTable(id);
            BatchWriteBuilder builder = table.newBatchWriteBuilder();
            try (BatchTableWrite write = builder.newWrite(); BatchTableCommit commit = builder.newCommit()) {
                write.write(GenericRow.of(0, null));
                commit.commit(write.prepareCommit());
            }
            assertRowProjection(table, Collections.singletonList(null));
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void primaryKeyRowProjectionUsesKeyValueSchema(boolean indexed, @TempDir Path warehouse)
            throws Exception {
        try (Catalog catalog = new FileSystemCatalog(LocalFileIO.create(),
                new org.apache.paimon.fs.Path(warehouse.toUri()))) {
            catalog.createDatabase("db", false);
            Identifier id = Identifier.create("db", "row_projection");
            Schema.Builder schema = Schema.newBuilder().column("id", DataTypes.INT()).column("v", DataTypes.INT())
                    .primaryKey("id").option("bucket", "1").option("file.format", "row")
                    .option("deletion-vectors.enabled", Boolean.toString(indexed));
            if (indexed) {
                schema.option("pk-btree.index.columns", "id").option("data-file.thin-mode", "false");
            }
            catalog.createTable(id, schema.build(), false);
            Table table = catalog.getTable(id);
            for (int batch = 0; batch < 2; batch++) {
                BatchWriteBuilder builder = table.copy(Map.of("write-only", "true")).newBatchWriteBuilder();
                try (BatchTableWrite write = builder.newWrite(); BatchTableCommit commit = builder.newCommit()) {
                    write.write(GenericRow.of(1, batch == 0 ? 101 : 303));
                    write.write(batch == 0 ? GenericRow.of(2, null) : GenericRow.of(3, 404));
                    commit.commit(write.prepareCommit());
                }
                if (!indexed && batch == 0) {
                    assertRowProjection(table, Arrays.asList(101, null));
                }
            }
            BatchWriteBuilder builder = table.newBatchWriteBuilder();
            try (IOManager io = new IOManagerImpl(warehouse.toString());
                    BatchTableWrite write = builder.newWrite().withIOManager(io);
                    BatchTableCommit commit = builder.newCommit()) {
                write.compact(BinaryRow.EMPTY_ROW, 0, true);
                commit.commit(write.prepareCommit());
            }
            assertRowProjection(table, Arrays.asList(303, null, 404));
            if (!indexed) {
                return;
            }
            PredicateBuilder predicates = new PredicateBuilder(table.rowType());
            Assertions.assertInstanceOf(IndexedSplit.class, table.newReadBuilder()
                    .withFilter(predicates.equal(0, 1)).newScan().plan().splits().get(0));
            RecordingPaimonCatalogOps ops = new RecordingPaimonCatalogOps();
            ops.table = table;
            PaimonScanPlanProvider provider = new PaimonScanPlanProvider(PaimonCatalogProperties.of(Map.of()), ops);
            PaimonTableHandle handle = new PaimonTableHandle("db", "row_projection", List.of(), List.of());
            ConnectorExpression filter = new ConnectorComparison(ConnectorComparison.Operator.EQ,
                    new ConnectorColumnRef("id", ConnectorType.of("INT")), ConnectorLiteral.ofInt(1));
            List<ConnectorScanRange> ranges = provider.planScan(sessionWithProps(Map.of("force_jni_scanner", "true")),
                    ConnectorScanRequest.builder(handle, List.of(new PaimonColumnHandle("id", 0),
                            new PaimonColumnHandle("v", 1)))
                            .filter(Optional.of(filter)).build());
            List<Integer> matches = new ArrayList<>();
            try (RecordReader<InternalRow> reader = table.newReadBuilder()
                    .newRead()
                    .createReader(deserializeJniSplits(ranges))) {
                reader.forEachRemaining(row -> {
                    if (row.getInt(0) == 1) {
                        matches.add(row.getInt(1));
                    }
                });
            }
            Assertions.assertEquals(List.of(303), matches);
            ConnectorSession rust = sessionWithProps(Map.of("enable_paimon_rust_reader", "true",
                    "enable_file_scanner_v2", "true"));
            List<ConnectorScanRange> indexedRanges = provider.planScan(rust, ConnectorScanRequest.builder(handle,
                    List.of(new PaimonColumnHandle("id", 0), new PaimonColumnHandle("v", 1)))
                    .filter(Optional.of(filter)).backendCapabilities(Set.of(PaimonRustReaderSelector.BACKEND_CAPABILITY))
                    .build());
            Assertions.assertEquals(1, indexedRanges.size());
            Assertions.assertEquals("PAIMON_RUST", indexedRanges.get(0).getProperties().get("paimon.reader_type"));
            byte[] encoded = Base64.getDecoder().decode(indexedRanges.get(0).getProperties().get("paimon.split"));
            Assertions.assertEquals(1L, IndexedSplit.deserialize(new DataInputDeserializer(encoded)).rowCount());

            long snapshot = table.latestSnapshot().orElseThrow().id();
            catalog.alterTable(id, List.of(SchemaChange.addColumn("extra", DataTypes.INT())), false);
            FileStoreTable current = (FileStoreTable) catalog.getTable(id);
            ops.table = current;
            Map<String, String> options = PaimonScanParams.withBoundSchema(
                    PaimonScanParams.pinOptionsToSnapshot(Map.of(), snapshot), current.schema().id());
            options.putAll(PaimonSchemaPin.capture(current, current.schema().id(), snapshot));
            List<ConnectorScanRange> evolved = provider.planScan(sessionWithProps(Map.of("force_jni_scanner", "true")),
                    ConnectorScanRequest.builder(handle.withScanOptions(options), List.of(
                            new PaimonColumnHandle("id", 0), new PaimonColumnHandle("extra", 2)))
                            .filter(Optional.of(filter)).build());
            List<Integer> missing = new ArrayList<>();
            try (RecordReader<InternalRow> reader = current.newReadBuilder()
                    .withReadType(current.rowType().project(new int[] {0, 2})).newRead()
                    .createReader(deserializeJniSplits(evolved))) {
                reader.forEachRemaining(row -> {
                    if (row.getInt(0) == 1 && row.isNullAt(1)) {
                        missing.add(row.getInt(0));
                    }
                });
            }
            Assertions.assertEquals(List.of(1), missing);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void thinPrimaryKeyRowFilesFailBeforeReadingTheWrongKey(boolean override, @TempDir Path warehouse)
            throws Exception {
        try (Catalog catalog = new FileSystemCatalog(LocalFileIO.create(),
                new org.apache.paimon.fs.Path(warehouse.toUri()))) {
            catalog.createDatabase("db", false);
            Identifier id = Identifier.create("db", "thin_row");
            catalog.createTable(id, Schema.newBuilder().column("id", DataTypes.INT()).column("v", DataTypes.INT())
                    .primaryKey("id").option("bucket", "1").option("file.format", "row")
                    .option("data-file.thin-mode", String.valueOf(!override)).option("write-only", "true")
                    .option("deletion-vectors.enabled", "false").build(), false);
            FileStoreTable base = (FileStoreTable) catalog.getTable(id);
            FileStoreTable writer = base.copy(Map.of("data-file.thin-mode", "true"));
            Assertions.assertEquals(base.schema().id(), writer.schema().id());
            BatchWriteBuilder builder = writer.newBatchWriteBuilder();
            try (BatchTableWrite write = builder.newWrite(); BatchTableCommit commit = builder.newCommit()) {
                write.write(GenericRow.of(0, 101));
                commit.commit(write.prepareCommit());
            }
            RecordingPaimonCatalogOps ops = new RecordingPaimonCatalogOps();
            PaimonScanPlanProvider provider = new PaimonScanPlanProvider(PaimonCatalogProperties.of(Map.of()), ops);
            PaimonTableHandle handle = new PaimonTableHandle("db", "thin_row", List.of(), List.of());
            for (boolean alter : List.of(false, true)) {
                if (alter && !override) {
                    catalog.alterTable(id, List.of(SchemaChange.setOption("data-file.thin-mode", "false")), false);
                }
                // Skipping broken files must never allow a readable thin record to supply a wrong key.
                ops.table = catalog.getTable(id).copy(Map.of("scan.ignore-corrupt-files", "true"));
                for (String force : List.of("true", "false")) {
                    ConnectorSession session = sessionWithProps(Map.of("force_jni_scanner", force,
                            "enable_paimon_rust_reader", "true", "enable_file_scanner_v2", "true"));
                    ConnectorScanRequest request = ConnectorScanRequest.builder(handle,
                            List.of(new PaimonColumnHandle("id", 0)))
                            .backendCapabilities(Set.of(PaimonRustReaderSelector.BACKEND_CAPABILITY)).build();
                    DorisConnectorException error = Assertions.assertThrows(DorisConnectorException.class,
                            () -> provider.planScan(session, request));
                    Assertions.assertTrue(error.getMessage().contains("data-file.thin-mode"), error::getMessage);
                    if (!alter) {
                        DataSplit split = (DataSplit) base.newReadBuilder().newScan().plan().splits().get(0);
                        BucketVectorSearchSplit bucket = new BucketVectorSearchSplit(split, List.of());
                        Assertions.assertThrows(DorisConnectorException.class, () -> provider.readVectorRanges(
                                session, handle, base, List.of(bucket), false));
                    }
                }
            }
            if (override) {
                // The manifest now has two layouts with the same schema ID.
                BatchWriteBuilder ordinary = base.newBatchWriteBuilder();
                try (BatchTableWrite write = ordinary.newWrite(); BatchTableCommit commit = ordinary.newCommit()) {
                    write.write(GenericRow.of(2, 303));
                    commit.commit(write.prepareCommit());
                }
                ConnectorScanRequest mixed = ConnectorScanRequest.builder(handle,
                        List.of(new PaimonColumnHandle("v", 1))).build();
                Assertions.assertThrows(DorisConnectorException.class,
                        () -> provider.planScan(sessionWithProps(Map.of()), mixed));
            }
            BatchWriteBuilder current = catalog.getTable(id).newBatchWriteBuilder().withOverwrite();
            try (BatchTableWrite write = current.newWrite(); BatchTableCommit commit = current.newCommit()) {
                write.write(GenericRow.of(1, 202));
                commit.commit(write.prepareCommit());
            }
            ops.table = catalog.getTable(id);
            ConnectorScanRequest diff = ConnectorScanRequest.builder(handle.withScanOptions(Map.of(
                    "incremental-between", override ? "2,3" : "1,2", "incremental-between-scan-mode", "diff")),
                    List.of(new PaimonColumnHandle("id", 0))).build();
            DorisConnectorException error = Assertions.assertThrows(DorisConnectorException.class,
                    () -> provider.planScan(sessionWithProps(Map.of("force_jni_scanner", "true")), diff));
            Assertions.assertTrue(error.getMessage().contains("data-file.thin-mode"), error::getMessage);
        }
    }

    @Test
    public void primaryKeyRowMetadataForMissingField(@TempDir Path warehouse) throws Exception {
        try (Catalog catalog = new FileSystemCatalog(LocalFileIO.create(),
                new org.apache.paimon.fs.Path(warehouse.toUri()))) {
            catalog.createDatabase("db", false);
            Identifier id = Identifier.create("db", "row_metadata");
            catalog.createTable(id, Schema.newBuilder().column("id", DataTypes.INT()).column("v", DataTypes.INT())
                    .primaryKey("id").option("bucket", "1").option("file.format", "row").build(), false);
            BatchWriteBuilder builder = catalog.getTable(id).newBatchWriteBuilder();
            try (BatchTableWrite write = builder.newWrite(); BatchTableCommit commit = builder.newCommit()) {
                write.write(GenericRow.of(1, 101));
                commit.commit(write.prepareCommit());
            }
            catalog.alterTable(id, List.of(SchemaChange.addColumn("ts", DataTypes.TIMESTAMP(9))), false);
            Table table = catalog.getTable(id);
            RecordingPaimonCatalogOps ops = new RecordingPaimonCatalogOps();
            ops.table = table;
            PaimonScanPlanProvider provider = new PaimonScanPlanProvider(PaimonCatalogProperties.of(Map.of()), ops);
            PaimonTableHandle handle = new PaimonTableHandle("db", "row_metadata", List.of(), List.of());
            List<ConnectorScanRange> ranges = provider.planScan(sessionWithProps(Map.of()),
                    ConnectorScanRequest.builder(handle, List.of(new PaimonColumnHandle("ts", 2),
                            new PaimonColumnHandle(PAIMON_FILE_PATH_COL, -1),
                            new PaimonColumnHandle(PAIMON_ROW_POSITION_COL, -1))).build());
            List<Split> splits = deserializeJniSplits(ranges);
            Assertions.assertTrue(((DataSplit) splits.get(0)).rawConvertible());
            try (RecordReader<InternalRow> reader = table.newReadBuilder()
                    .withReadType(table.rowType().project(new int[] {2})).newRead().createReader(splits)) {
                RecordReader.RecordIterator<InternalRow> batch = reader.readBatch();
                Assertions.assertTrue(batch.next().isNullAt(0));
                FileRecordIterator<?> physical = Assertions.assertInstanceOf(FileRecordIterator.class, batch);
                Assertions.assertEquals(0L, physical.returnedPosition());
                Assertions.assertEquals(((DataSplit) splits.get(0)).dataFiles().get(0).fileName(),
                        physical.filePath().getName());
                Assertions.assertNull(batch.next());
                batch.releaseBatch();
            }
        }
    }

    private static void assertRowProjection(Table table, List<Integer> expected) throws Exception {
        DataSplit original = (DataSplit) table.newReadBuilder().newScan().plan().splits().get(0);
        Assertions.assertTrue(original.rawConvertible());
        for (boolean fallback : List.of(false, true)) {
            DataSplit wrapped = (DataSplit) FallbackReadFileStoreTable.toFallbackSplit(original, fallback);
            DataSplit converted = PaimonScanPlanProvider.jniDataSplit(table, wrapped);
            DataSplit decoded = InstantiationUtil.deserializeObject(InstantiationUtil.serializeObject(converted),
                    PaimonScanPlanProviderTest.class.getClassLoader());
            Assertions.assertFalse(decoded.rawConvertible());
            Assertions.assertEquals(fallback, ((FallbackReadFileStoreTable.FallbackSplit) decoded).isFallback());
        }
        RecordingPaimonCatalogOps ops = new RecordingPaimonCatalogOps();
        ops.table = table;
        PaimonScanPlanProvider provider = new PaimonScanPlanProvider(PaimonCatalogProperties.of(Map.of()), ops);
        PaimonTableHandle handle = new PaimonTableHandle("db", "row_projection", List.of(), List.of());
        List<ConnectorScanRange> ranges = provider.planScan(sessionWithProps(Map.of("force_jni_scanner", "true")),
                ConnectorScanRequest.builder(handle, List.of(new PaimonColumnHandle("v", 1))).build());
        List<Integer> values = new ArrayList<>();
        try (RecordReader<InternalRow> reader = table.newReadBuilder()
                .withReadType(table.rowType().project(new int[] {1})).newRead()
                .createReader(deserializeJniSplits(ranges))) {
            reader.forEachRemaining(row -> values.add(row.isNullAt(0) ? null : row.getInt(0)));
        }
        Assertions.assertEquals(expected, values);
    }

    private static FileStoreTable evolvedSiblingTable(Path warehouse, boolean withBlob) throws Exception {
        org.apache.paimon.fs.Path location = new org.apache.paimon.fs.Path(warehouse.toUri());
        LocalFileIO io = LocalFileIO.create();
        FileSystemSchemaManager manager = new FileSystemSchemaManager(io, location);
        Schema.Builder schema = Schema.newBuilder().column("payload", DataTypes.ROW(
                DataTypes.FIELD(1, "keep", DataTypes.INT()),
                DataTypes.FIELD(2, "detail", DataTypes.ROW(DataTypes.FIELD(3, "a", DataTypes.INT())))))
                .option("bucket", "-1");
        if (withBlob) {
            schema.column("bin", DataTypes.BLOB()).option("blob-field", "bin").option("file.format", "parquet")
                    .option("row-tracking.enabled", "true").option("data-evolution.enabled", "true");
        }
        manager.createTable(schema.build());
        FileStoreTable table = FileStoreTableFactory.create(io, location);
        BatchWriteBuilder builder = table.newBatchWriteBuilder();
        try (IOManager ioManager = new IOManagerImpl(warehouse.toString());
                BatchTableWrite write = builder.newWrite().withIOManager(ioManager);
                BatchTableCommit commit = builder.newCommit()) {
            GenericRow payload = GenericRow.of(7, GenericRow.of(11));
            write.write(withBlob ? GenericRow.of(payload, Blob.fromData(new byte[] {1})) : GenericRow.of(payload));
            commit.commit(write.prepareCommit());
        }
        manager.commitChanges(List.of(SchemaChange.addColumn(
                new String[] {"payload", "detail", "b"}, DataTypes.INT(), null, null)));
        manager.commitChanges(List.of(SchemaChange.dropColumn(new String[] {"payload", "detail", "a"})));
        return FileStoreTableFactory.create(io, location);
    }

    @Test
    public void sharedSequenceFieldUsesEffectiveOrderingGroup(@TempDir Path warehouse) throws Exception {
        LocalFileIO io = LocalFileIO.create();
        org.apache.paimon.fs.Path location = new org.apache.paimon.fs.Path(warehouse.toUri());
        FileSystemSchemaManager manager = new FileSystemSchemaManager(io, location);
        manager.createTable(Schema.newBuilder().column("id", DataTypes.INT().notNull())
                .column("a", DataTypes.INT()).column("b", DataTypes.INT()).column("r", DataTypes.INT())
                .column("sb", DataTypes.ROW(DataTypes.FIELD(5, "x", DataTypes.INT())))
                .primaryKey("id").option("bucket", "1").option("write-only", "true")
                .option("merge-engine", "partial-update").option("fields.r.sequence-group", "a")
                .option("fields.sb,r.sequence-group", "b").build());
        FileStoreTable table = FileStoreTableFactory.create(io, location);
        for (int i = 1; i <= 2; i++) {
            BatchWriteBuilder builder = table.newBatchWriteBuilder();
            try (BatchTableWrite write = builder.newWrite(); BatchTableCommit commit = builder.newCommit()) {
                write.write(GenericRow.of(1, i, i, i, GenericRow.of(i)));
                commit.commit(write.prepareCommit());
            }
        }
        manager.commitChanges(List.of(SchemaChange.addColumn(
                new String[] {"sb", "y"}, DataTypes.INT(), null, null)));
        manager.commitChanges(List.of(SchemaChange.dropColumn(new String[] {"sb", "x"})));
        RecordingPaimonCatalogOps ops = new RecordingPaimonCatalogOps();
        ops.table = FileStoreTableFactory.create(io, location);
        PaimonScanPlanProvider provider = new PaimonScanPlanProvider(PaimonCatalogProperties.of(Map.of()), ops);
        ConnectorSession session = sessionWithProps(Map.of("force_jni_scanner", "true"));
        PaimonTableHandle handle = new PaimonTableHandle("db", "events", List.of(), table.primaryKeys());
        // A shared ordering column has a single effective comparator in the SDK.
        for (String name : List.of("r", "a", "b")) {
            ConnectorScanRequest request = ConnectorScanRequest.builder(handle, List.of(
                    new PaimonColumnHandle(name, table.rowType().getFieldIndex(name)))).build();
            if (name.equals("b")) {
                Assertions.assertTrue(Assertions.assertThrows(DorisConnectorException.class,
                        () -> provider.planScan(session, request)).getMessage().contains("no common child"));
            } else {
                Assertions.assertFalse(provider.planScan(session, request).isEmpty(), name);
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"deduplicate", "partial-update"})
    public void disjointMergeSectionsDoNotCompareHiddenSequences(String engine, @TempDir Path warehouse)
            throws Exception {
        org.apache.paimon.fs.Path location = new org.apache.paimon.fs.Path(warehouse.toUri());
        LocalFileIO io = LocalFileIO.create();
        FileSystemSchemaManager manager = new FileSystemSchemaManager(io, location);
        Schema.Builder schema = Schema.newBuilder().column("id", DataTypes.INT().notNull())
                .column("v", DataTypes.INT()).column("seq", DataTypes.ROW(DataTypes.FIELD(3, "a", DataTypes.INT())))
                .primaryKey("id").option("bucket", "1").option("write-only", "true").option("merge-engine", engine);
        if ("partial-update".equals(engine)) {
            schema.option("fields.seq.sequence-group", "v");
        } else {
            schema.option("sequence.field", "seq");
        }
        manager.createTable(schema.build());
        for (int id = 1; id <= 2; id++) {
            if (id == 2) {
                manager.commitChanges(List.of(SchemaChange.addColumn(
                        new String[] {"seq", "b"}, DataTypes.INT(), null, null)));
                manager.commitChanges(List.of(SchemaChange.dropColumn(new String[] {"seq", "a"})));
            }
            BatchWriteBuilder builder = FileStoreTableFactory.create(io, location).newBatchWriteBuilder();
            try (BatchTableWrite write = builder.newWrite(); BatchTableCommit commit = builder.newCommit()) {
                write.write(GenericRow.of(id, id * 10, GenericRow.of(id + 6)));
                commit.commit(write.prepareCommit());
            }
        }
        RecordingPaimonCatalogOps ops = new RecordingPaimonCatalogOps();
        ops.table = FileStoreTableFactory.create(io, location);
        PaimonScanPlanProvider provider = new PaimonScanPlanProvider(PaimonCatalogProperties.of(Map.of()), ops);
        PaimonTableHandle handle = new PaimonTableHandle("db", "t", List.of(), List.of("id"));
        ConnectorSession session = sessionWithProps(Map.of("force_jni_scanner", "true"));
        ConnectorScanRequest scalar = ConnectorScanRequest.builder(handle,
                List.of(new PaimonColumnHandle("id", 0), new PaimonColumnHandle("v", 1))).build();
        Assertions.assertEquals(1, provider.planScan(session, scalar).size());
        ConnectorScanRequest explicit = ConnectorScanRequest.builder(handle,
                List.of(new PaimonColumnHandle("seq", 2))).build();
        Assertions.assertTrue(Assertions.assertThrows(DorisConnectorException.class,
                () -> provider.planScan(session, explicit)).getMessage().contains("no common child"));
    }

    @Test
    public void nestedMergeInputsSurviveProjection(@TempDir Path warehouse) throws Exception {
        for (String engine : List.of("deduplicate", "partial-update", "aggregation")) {
            org.apache.paimon.fs.Path location = new org.apache.paimon.fs.Path(warehouse.resolve(engine).toUri());
            LocalFileIO io = LocalFileIO.create();
            FileSystemSchemaManager manager = new FileSystemSchemaManager(io, location);
            Schema.Builder schema = Schema.newBuilder().column("id", DataTypes.INT().notNull())
                    .column("v", DataTypes.INT()).column("seq", DataTypes.ROW(DataTypes.FIELD(3, "a", DataTypes.INT())))
                    .primaryKey("id").option("bucket", "1").option("write-only", "true").option("merge-engine", engine);
            if ("partial-update".equals(engine)) {
                schema.option("fields.seq.sequence-group", "v");
            } else {
                schema.option("sequence.field", "seq");
            }
            manager.createTable(schema.build());
            FileStoreTable table = FileStoreTableFactory.create(io, location);
            RecordingPaimonCatalogOps ops = new RecordingPaimonCatalogOps();
            ops.table = table;
            ops.latestSchema = Optional.of(new PaimonCatalogOps.PaimonSchemaSnapshot(
                    0L, table.rowType().getFields(), List.of(), table.primaryKeys()));
            PaimonTableHandle handle = new PaimonTableHandle("db", engine, List.of(), table.primaryKeys());
            PaimonCatalogProperties properties = PaimonCatalogProperties.of(Map.of());
            PaimonConnectorMetadata metadata = new PaimonConnectorMetadata(ops, properties,
                    new RecordingConnectorContext());
            Assertions.assertFalse(metadata.getTableSchema(null, handle).getTableCapabilities()
                    .contains(ConnectorCapability.SUPPORTS_NESTED_COLUMN_PRUNE), engine);
            for (int i = 1; i <= 2; i++) {
                BatchWriteBuilder builder = table.newBatchWriteBuilder();
                try (BatchTableWrite write = builder.newWrite(); BatchTableCommit commit = builder.newCommit()) {
                    write.write(GenericRow.of(1, i * 10, i == 1 ? GenericRow.of(7) : null));
                    commit.commit(write.prepareCommit());
                }
            }
            manager.commitChanges(List.of(SchemaChange.addColumn(
                    new String[] {"seq", "b"}, DataTypes.INT(), null, null)));
            manager.commitChanges(List.of(SchemaChange.dropColumn(new String[] {"seq", "a"})));
            ops.table = FileStoreTableFactory.create(io, location);
            ops.latestSchema = Optional.empty();
            PaimonScanPlanProvider provider = new PaimonScanPlanProvider(properties, ops);
            ConnectorSession session = sessionWithProps(Map.of("force_jni_scanner", "true"));
            ConnectorScanRequest request = ConnectorScanRequest.builder(
                    new PaimonTableHandle("db", engine, List.of(), table.primaryKeys()),
                    List.of(new PaimonColumnHandle("v", 1))).build();
            Assertions.assertTrue(Assertions.assertThrows(DorisConnectorException.class,
                    () -> provider.planScan(session, request), engine).getMessage().contains("no common child"));
            for (String system : List.of("audit_log", "binlog")) {
                PaimonTableHandle wrapped = PaimonTableHandle.forSystemTable("db", engine, system, true);
                wrapped.setPaimonTable(SystemTableLoader.load(system, (FileStoreTable) ops.table));
                wrapped.setSysBaseTable((FileStoreTable) ops.table);
                wrapped.setSystemTableSource(ops.table);
                ConnectorScanRequest scalar = ConnectorScanRequest.builder(wrapped,
                        List.of(new PaimonColumnHandle("v", 2))).build();
                Assertions.assertTrue(Assertions.assertThrows(DorisConnectorException.class,
                        () -> provider.planScan(session, scalar), engine + " " + system)
                        .getMessage().contains("no common child"));
            }
        }
    }

    @Test
    public void distinctRowsIgnoreUnprojectedReducers(@TempDir Path warehouse) throws Exception {
        LocalFileIO io = LocalFileIO.create();
        org.apache.paimon.fs.Path location = new org.apache.paimon.fs.Path(warehouse.toUri());
        new FileSystemSchemaManager(io, location).createTable(Schema.newBuilder()
                .column("id", DataTypes.INT().notNull()).primaryKey("id")
                .column("v", DataTypes.ARRAY(DataTypes.ROW(DataTypes.FIELD(2, "k", DataTypes.INT()))))
                .column("w", DataTypes.ARRAY(DataTypes.INT()))
                .column("required_items", DataTypes.ARRAY(DataTypes.INT().notNull()))
                .option("bucket", "1").option("write-only", "true").option("deletion-vectors.enabled", "false")
                .option("merge-engine", "aggregation").option("fields.v.aggregate-function", "collect")
                .option("fields.v.distinct", "true").option("fields.w.aggregate-function", "collect")
                .option("fields.w.distinct", "true")
                .option("fields.required_items.aggregate-function", "last_non_null_value")
                .build());
        FileStoreTable table = FileStoreTableFactory.create(io, location);
        for (int i = 0; i < 2; i++) {
            BatchWriteBuilder builder = table.newBatchWriteBuilder();
            try (BatchTableWrite write = builder.newWrite(); BatchTableCommit commit = builder.newCommit()) {
                write.write(GenericRow.of(1, new org.apache.paimon.data.GenericArray(
                        new Object[] {i == 0 ? null : GenericRow.of(7)}),
                        new org.apache.paimon.data.GenericArray(new int[] {1}),
                        new org.apache.paimon.data.GenericArray(new int[] {1})));
                commit.commit(write.prepareCommit());
            }
        }
        RecordingPaimonCatalogOps ops = new RecordingPaimonCatalogOps();
        ops.table = table;
        PaimonScanPlanProvider provider = new PaimonScanPlanProvider(PaimonCatalogProperties.of(Map.of()), ops);
        PaimonTableHandle handle = new PaimonTableHandle("db", "events", List.of(), List.of("id"));
        ConnectorSession session = sessionWithProps(Map.of(
                "enable_paimon_rust_reader", "true", "enable_file_scanner_v2", "true"));
        for (PaimonTableHandle target : List.of(handle, auditHandle(table))) {
            String rust = target.isSystemTable() ? "PAIMON_RUST_AUDIT" : "PAIMON_RUST";
            for (String column : List.of("v", "w", "required_items")) {
                int index = table.rowType().getFieldIndex(column) + (target.isSystemTable() ? 1 : 0);
                ConnectorScanRequest request = ConnectorScanRequest.builder(target,
                        List.of(new PaimonColumnHandle(column, index)))
                        .backendCapabilities(Set.of(PaimonRustReaderSelector.BACKEND_CAPABILITY)).build();
                List<ConnectorScanRange> ranges = provider.planScan(session, request);
                Assertions.assertEquals(1, ranges.size());
                Assertions.assertEquals("v".equals(column) ? rust : "PAIMON_JNI",
                        ranges.get(0).getProperties().get("paimon.reader_type"), target.getTableName() + "." + column);
            }
        }
    }

    @Test
    public void ignoredHistoricalDeletesDoNotComparePartialUpdatePayload(@TempDir Path warehouse) throws Exception {
        LocalFileIO io = LocalFileIO.create();
        org.apache.paimon.fs.Path location = new org.apache.paimon.fs.Path(warehouse.toUri());
        FileSystemSchemaManager manager = new FileSystemSchemaManager(io, location);
        manager.createTable(Schema.newBuilder().column("id", DataTypes.INT().notNull()).primaryKey("id")
                .column("events", DataTypes.ARRAY(DataTypes.ROW(DataTypes.FIELD(2, "k", DataTypes.INT()),
                        DataTypes.FIELD(3, "detail", DataTypes.ROW(DataTypes.FIELD(4, "a", DataTypes.INT()))))))
                .column("seq", DataTypes.INT()).option("write-only", "true").option("bucket", "1")
                .option("merge-engine", "partial-update").option("fields.seq.sequence-group", "events")
                .option("fields.events.aggregate-function", "collect").build());
        for (int i = 1; i <= 3; i++) {
            if (i == 3) {
                manager.commitChanges(List.of(SchemaChange.addColumn(
                        new String[] {"events", "element", "detail", "b"}, DataTypes.INT(), null, null)));
                manager.commitChanges(List.of(SchemaChange.dropColumn(
                        new String[] {"events", "element", "detail", "a"}),
                        SchemaChange.setOption("ignore-delete", "true")));
            }
            BatchWriteBuilder builder = FileStoreTableFactory.create(io, location).newBatchWriteBuilder();
            try (BatchTableWrite write = builder.newWrite(); BatchTableCommit commit = builder.newCommit()) {
                Object[] events = i == 3 ? new Object[0]
                        : new Object[] {GenericRow.of(7, i == 1 ? GenericRow.of(11) : null)};
                write.write(GenericRow.ofKind(i == 2 ? RowKind.DELETE : RowKind.INSERT, 1,
                        new org.apache.paimon.data.GenericArray(events), i));
                commit.commit(write.prepareCommit());
            }
        }
        RecordingPaimonCatalogOps ops = new RecordingPaimonCatalogOps();
        ops.table = FileStoreTableFactory.create(io, location);
        PaimonScanPlanProvider provider = new PaimonScanPlanProvider(PaimonCatalogProperties.of(Map.of()), ops);
        ConnectorColumnHandle size = new PaimonColumnHandle("events", 1)
                .withLogicalReadPaths(Map.of(List.of("events"), false));
        PaimonTableHandle handle = new PaimonTableHandle("db", "events", List.of(), List.of("id"));
        ConnectorScanRequest request = ConnectorScanRequest.builder(handle, List.of(size)).build();
        Assertions.assertFalse(provider.planScan(sessionWithProps(Map.of("force_jni_scanner", "true")), request)
                .isEmpty());
    }

    @Test
    public void pinnedSequenceUsesItsHistoricalName(@TempDir Path warehouse) throws Exception {
        LocalFileIO io = LocalFileIO.create();
        org.apache.paimon.fs.Path location = new org.apache.paimon.fs.Path(warehouse.toUri());
        FileSystemSchemaManager manager = new FileSystemSchemaManager(io, location);
        TableSchema initial = manager.createTable(Schema.newBuilder().column("id", DataTypes.INT().notNull())
                .column("seq", DataTypes.ROW(DataTypes.FIELD(2, "a", DataTypes.INT()),
                        DataTypes.FIELD(3, "b", DataTypes.INT())))
                .primaryKey("id").option("bucket", "1").option("sequence.field", "seq").build());
        manager.commitChanges(List.of(SchemaChange.renameColumn("seq", "ord")));
        RecordingPaimonCatalogOps ops = new RecordingPaimonCatalogOps();
        ops.table = FileStoreTableFactory.create(io, location);
        ops.schemaAt = new PaimonCatalogOps.PaimonSchemaSnapshot(
                initial.id(), initial.fields(), List.of(), initial.primaryKeys());
        PaimonConnectorMetadata metadata = new PaimonConnectorMetadata(ops, PaimonCatalogProperties.of(Map.of()),
                new RecordingConnectorContext());
        PaimonTableHandle handle = new PaimonTableHandle("db", "ordered", List.of(), initial.primaryKeys());
        ConnectorMvccSnapshot pin = ConnectorMvccSnapshot.builder().snapshotId(2L).schemaId(initial.id())
                .property("scan.snapshot-id", "2").build();
        Assertions.assertFalse(metadata.getTableSchema(null, handle, pin).getTableCapabilities()
                .contains(ConnectorCapability.SUPPORTS_NESTED_COLUMN_PRUNE));
    }

    @ParameterizedTest
    @CsvSource({"collect,false,false", "collect,false,true", "nested_update,false,false",
            "nested_update,true,false", "nested_partial_update,true,false"})
    public void validateOnlyComparedEventFields(String function, boolean keyed, boolean distinct,
            @TempDir Path warehouse) throws Exception {
        LocalFileIO io = LocalFileIO.create();
        org.apache.paimon.fs.Path location = new org.apache.paimon.fs.Path(warehouse.toUri());
        FileSystemSchemaManager manager = new FileSystemSchemaManager(io, location);
        Schema.Builder schema = Schema.newBuilder().column("id", DataTypes.INT().notNull()).primaryKey("id")
                .column("events", DataTypes.ARRAY(DataTypes.ROW(DataTypes.FIELD(2, "k", DataTypes.INT()),
                        DataTypes.FIELD(3, "detail", DataTypes.ROW(DataTypes.FIELD(4, "a", DataTypes.INT()))))))
                .option("write-only", "true").option("bucket", "1").option("merge-engine", "aggregation")
                .option("aggregation.remove-record-on-delete", "false")
                .option("fields.events.aggregate-function", function);
        if (distinct) {
            schema.option("fields.events.distinct", "true");
        }
        if (keyed) {
            schema.option("fields.events.nested-key", "k");
        }
        manager.createTable(schema.build());
        RecordingPaimonCatalogOps ops = new RecordingPaimonCatalogOps();
        PaimonTableHandle handle = new PaimonTableHandle("db", "events", List.of(), List.of("id"));
        ConnectorColumnHandle size = new PaimonColumnHandle("events", 1)
                .withLogicalReadPaths(Map.of(List.of("events"), false));
        ConnectorScanRequest request = ConnectorScanRequest.builder(handle, List.of(size)).build();
        ConnectorSession session = sessionWithProps(Map.of("force_jni_scanner", "true"));
        for (int i = 0; i < 5; i++) {
            if (i == 1) {
                manager.commitChanges(List.of(SchemaChange.addColumn(
                        new String[] {"events", "element", "detail", "b"}, DataTypes.INT(), null, null)));
                manager.commitChanges(List.of(SchemaChange.dropColumn(
                        new String[] {"events", "element", "detail", "a"})));
            }
            FileStoreTable table = FileStoreTableFactory.create(io, location);
            BatchWriteBuilder builder = table.newBatchWriteBuilder();
            try (BatchTableWrite write = builder.newWrite(); BatchTableCommit commit = builder.newCommit()) {
                GenericRow event = GenericRow.of(i == 1 ? 8 : 7, i == 0 ? GenericRow.of(11) : null);
                // DISTINCT needs the lost child only when two runs can supply the same key.
                int id = (distinct && i == 1) || i == 2 || i == 3 ? 2 : 1;
                RowKind kind = i == 3 || (i == 4 && !distinct) ? RowKind.DELETE : RowKind.INSERT;
                write.write(GenericRow.ofKind(kind, id,
                        new org.apache.paimon.data.GenericArray(new Object[] {event})));
                commit.commit(write.prepareCommit());
            }
            ops.table = table;
            PaimonScanPlanProvider provider = new PaimonScanPlanProvider(PaimonCatalogProperties.of(Map.of()), ops);
            if (i == 4 && !keyed) {
                // Losing detail would equate the old (7, ROW(11)) and the new (7, NULL).
                Assertions.assertTrue(Assertions.assertThrows(DorisConnectorException.class,
                        () -> provider.planScan(session, request)).getMessage().contains("no common child"));
            } else {
                // A DELETE for key 2 in the same split does not compare values for key 1.
                Assertions.assertEquals(1, provider.planScan(session, request).size());
            }
        }
    }

    @Test
    public void timedMapMergeDoesNotComparePayload(@TempDir Path warehouse) throws Exception {
        LocalFileIO io = LocalFileIO.create();
        org.apache.paimon.fs.Path location = new org.apache.paimon.fs.Path(warehouse.toUri());
        FileSystemSchemaManager manager = new FileSystemSchemaManager(io, location);
        manager.createTable(Schema.newBuilder().column("id", DataTypes.INT().notNull()).primaryKey("id")
                .column("m", DataTypes.MAP(DataTypes.INT(), DataTypes.ROW(
                        DataTypes.FIELD(2, "detail", DataTypes.ROW(DataTypes.FIELD(3, "a", DataTypes.INT()))),
                        DataTypes.FIELD(4, "ts", DataTypes.STRING()))))
                .option("write-only", "true").option("bucket", "1").option("merge-engine", "aggregation")
                .option("fields.m.aggregate-function", "merge_map_with_keytime").build());
        RecordingPaimonCatalogOps ops = new RecordingPaimonCatalogOps();
        for (int i = 1; i <= 2; i++) {
            if (i == 2) {
                manager.commitChanges(List.of(SchemaChange.addColumn(
                        new String[] {"m", "value", "detail", "b"}, DataTypes.INT(), null, null)));
                manager.commitChanges(List.of(SchemaChange.dropColumn(new String[] {"m", "value", "detail", "a"})));
            }
            FileStoreTable table = FileStoreTableFactory.create(io, location);
            BatchWriteBuilder builder = table.newBatchWriteBuilder();
            try (BatchTableWrite write = builder.newWrite(); BatchTableCommit commit = builder.newCommit()) {
                GenericRow value = GenericRow.of(GenericRow.of(i), BinaryString.fromString(Integer.toString(i)));
                write.write(GenericRow.of(1, new org.apache.paimon.data.GenericMap(Map.of(1, value))));
                commit.commit(write.prepareCommit());
            }
            ops.table = table;
        }
        PaimonScanPlanProvider provider = new PaimonScanPlanProvider(PaimonCatalogProperties.of(Map.of()), ops);
        ConnectorColumnHandle size = new PaimonColumnHandle("m", 1).withLogicalReadPaths(Map.of(List.of("m"), false));
        PaimonTableHandle handle = new PaimonTableHandle("db", "timed", List.of(), List.of("id"));
        ConnectorScanRequest request = ConnectorScanRequest.builder(handle, List.of(size)).build();
        Assertions.assertFalse(provider.planScan(sessionWithProps(Map.of("force_jni_scanner", "true")), request)
                .isEmpty());
    }

    @Test
    public void blobAnchorValidatesProjectedNestedFields(@TempDir Path warehouse) throws Exception {
        RecordingPaimonCatalogOps ops = new RecordingPaimonCatalogOps();
        ops.table = evolvedSiblingTable(warehouse, true);
        PaimonScanPlanProvider provider = new PaimonScanPlanProvider(PaimonCatalogProperties.of(Map.of()), ops);
        PaimonTableHandle handle = new PaimonTableHandle("db", "siblings", List.of(), List.of());
        PaimonColumnHandle root = new PaimonColumnHandle("payload", 0);
        PaimonColumnHandle blob = new PaimonColumnHandle("bin", 1);
        ConnectorColumnHandle keep = root.withLogicalReadPaths(Map.of(List.of("payload", "keep"), true));
        ConnectorColumnHandle detail = root.withLogicalReadPaths(Map.of(List.of("payload", "detail"), false));
        for (boolean forceJni : List.of(false, true)) {
            ConnectorSession session = sessionWithProps(Map.of("force_jni_scanner", String.valueOf(forceJni)));
            ConnectorScanRequest good = ConnectorScanRequest.builder(handle, List.of(keep, blob)).build();
            Assertions.assertEquals(!forceJni, provider.planScan(session, good).get(0).isNativeReadRange());
            for (ConnectorColumnHandle bad : List.of(root, detail)) {
                ConnectorScanRequest request = ConnectorScanRequest.builder(handle, List.of(bad, blob)).build();
                Assertions.assertTrue(Assertions.assertThrows(DorisConnectorException.class,
                        () -> provider.planScan(session, request)).getMessage().contains("no common child"));
            }
        }
    }

    @Test
    public void widenedProjectionValidatesOnlyReferencedSiblings(@TempDir Path warehouse) throws Exception {
        RecordingPaimonCatalogOps ops = new RecordingPaimonCatalogOps();
        ops.table = evolvedSiblingTable(warehouse, false);
        PaimonScanPlanProvider provider = new PaimonScanPlanProvider(PaimonCatalogProperties.of(Map.of()), ops);
        PaimonTableHandle handle = new PaimonTableHandle("db", "siblings", List.of(), List.of());
        PaimonColumnHandle root = new PaimonColumnHandle("payload", 0);
        List<String> keep = List.of("payload", "keep");
        List<String> detail = List.of("payload", "detail", "b");
        for (String force : List.of("true", "false")) {
            ConnectorSession session = sessionWithProps(Map.of("force_jni_scanner", force,
                    "enable_paimon_rust_reader", "true", "enable_external_scan_task_reuse", "true"),
                    new TestStatementScope());
            // A successful read of one sibling cannot satisfy the next alias from the range cache.
            ConnectorScanRequest good = ConnectorScanRequest.builder(handle,
                    List.of(root.withLogicalReadPaths(Map.of(keep, true)))).build();
            Assertions.assertFalse(provider.planScan(session, good).isEmpty());
            ConnectorColumnHandle nullTest = root.withLogicalReadPaths(Map.of(List.of("payload"), false));
            Assertions.assertFalse(provider.planScan(session,
                    ConnectorScanRequest.builder(handle, List.of(nullTest)).build()).isEmpty());
            for (ConnectorColumnHandle bad : List.of(root,
                    root.withLogicalReadPaths(Map.of(List.of("payload", "detail"), false)),
                    root.withLogicalReadPaths(Map.of(detail, true)),
                    root.withLogicalReadPaths(Map.of(keep, true, detail, true)))) {
                ConnectorScanRequest request = ConnectorScanRequest.builder(handle, List.of(bad)).build();
                Assertions.assertTrue(Assertions.assertThrows(DorisConnectorException.class,
                        () -> provider.planScan(session, request)).getMessage().contains("no common child"));
            }
            PaimonTableHandle binlog = PaimonTableHandle.forSystemTable("db", "siblings", "binlog", true);
            binlog.setPaimonTable(SystemTableLoader.load("binlog", (FileStoreTable) ops.table));
            binlog.setSysBaseTable((FileStoreTable) ops.table);
            binlog.setSystemTableSource(ops.table);
            ConnectorColumnHandle wrapped = new PaimonColumnHandle("payload", 1)
                    .withLogicalReadPaths(Map.of(List.of("payload", "*", "detail"), false));
            ConnectorScanRequest request = ConnectorScanRequest.builder(binlog, List.of(wrapped)).build();
            Assertions.assertTrue(Assertions.assertThrows(DorisConnectorException.class,
                    () -> provider.planScan(session, request)).getMessage().contains("no common child"));
        }
    }

    @Test
    public void validateContainerShapeAndMapSidesIndependently() {
        RowType oldDetail = DataTypes.ROW(DataTypes.FIELD(3, "a", DataTypes.INT()));
        RowType newDetail = DataTypes.ROW(DataTypes.FIELD(4, "b", DataTypes.INT()));
        DataField keep = DataTypes.FIELD(1, "keep", DataTypes.INT());
        RowType old = DataTypes.ROW(keep, DataTypes.FIELD(2, "detail", oldDetail));
        RowType current = DataTypes.ROW(keep, DataTypes.FIELD(2, "detail", newDetail));
        Assertions.assertFalse(PaimonScanPlanProvider.missingPhysicalChild(
                DataTypes.ARRAY(old), DataTypes.ARRAY(current), List.of("events"), 1, false));
        Assertions.assertTrue(PaimonScanPlanProvider.missingPhysicalChild(
                DataTypes.ARRAY(old), DataTypes.ARRAY(current), List.of("events"), 1, true));
        RowType before = DataTypes.ROW(DataTypes.FIELD(1, "i", DataTypes.INT()), DataTypes.FIELD(2, "ı", oldDetail));
        RowType after = DataTypes.ROW(DataTypes.FIELD(1, "i", DataTypes.INT()), DataTypes.FIELD(2, "ı", newDetail));
        Assertions.assertFalse(PaimonScanPlanProvider.missingPhysicalChild(
                before, after, List.of("payload", "i"), 1, true));
        Assertions.assertTrue(PaimonScanPlanProvider.missingPhysicalChild(
                before, after, List.of("payload", "ı"), 1, true));
        DataType source = DataTypes.MAP(DataTypes.STRING(), old);
        DataType target = DataTypes.MAP(DataTypes.STRING(), current);
        Assertions.assertFalse(PaimonScanPlanProvider.missingPhysicalChild(
                source, target, List.of("m", "KEYS"), 1, true));
        Assertions.assertTrue(PaimonScanPlanProvider.missingPhysicalChild(
                source, target, List.of("m", "VALUES"), 1, true));
        Assertions.assertFalse(PaimonScanPlanProvider.missingPhysicalChild(
                source, target, List.of("m", "*", "keep"), 1, true));
        // A shared intermediate ID cannot preserve offsets when no leaf survives.
        Assertions.assertTrue(PaimonScanPlanProvider.missingPhysicalChild(
                DataTypes.ARRAY(DataTypes.ROW(DataTypes.FIELD(2, "detail", oldDetail))),
                DataTypes.ARRAY(DataTypes.ROW(DataTypes.FIELD(2, "detail", newDetail),
                        DataTypes.FIELD(5, "extra", DataTypes.INT()))),
                List.of("events", "*", "extra"), 1, true));
    }

    @Test
    public void validateBothSidesOfNestedIncrementalDiff(@TempDir Path warehouse) throws Exception {
        LocalFileIO io = LocalFileIO.create();
        org.apache.paimon.fs.Path location = new org.apache.paimon.fs.Path(warehouse.toUri());
        FileSystemSchemaManager manager = new FileSystemSchemaManager(io, location);
        manager.createTable(Schema.newBuilder().column("id", DataTypes.INT().notNull()).primaryKey("id")
                .column("events", DataTypes.ARRAY(DataTypes.ROW(DataTypes.FIELD(2, "a", DataTypes.INT()))))
                .option("write-only", "true").option("bucket", "1").option("file.format", "parquet")
                .option("deletion-vectors.enabled", "false").build());
        for (int id = 1; id <= 3; id++) {
            if (id == 3) {
                manager.commitChanges(List.of(SchemaChange.addColumn(
                        new String[] {"events", "element", "b"}, DataTypes.INT(), null, null)));
                manager.commitChanges(List.of(SchemaChange.dropColumn(new String[] {"events", "element", "a"})));
            }
            BatchWriteBuilder builder = FileStoreTableFactory.create(io, location).newBatchWriteBuilder();
            if (id == 3) {
                builder.withOverwrite();
            }
            try (BatchTableWrite write = builder.newWrite(); BatchTableCommit commit = builder.newCommit()) {
                write.write(GenericRow.of(id, new org.apache.paimon.data.GenericArray(
                        new Object[] {GenericRow.of(11), GenericRow.of(22)})));
                commit.commit(write.prepareCommit());
            }
        }
        RecordingPaimonCatalogOps ops = new RecordingPaimonCatalogOps();
        ops.table = FileStoreTableFactory.create(io, location);
        PaimonScanPlanProvider provider = new PaimonScanPlanProvider(PaimonCatalogProperties.of(Map.of()), ops);
        for (String range : List.of("1,2", "2,3")) {
            PaimonTableHandle handle = new PaimonTableHandle("db", "events", List.of(), List.of()).withScanOptions(
                    Map.of("incremental-between", range, "incremental-between-scan-mode", "diff"));
            for (PaimonColumnHandle column : List.of(new PaimonColumnHandle("events", 1),
                    new PaimonColumnHandle("id", 0))) {
                ConnectorScanRequest request = ConnectorScanRequest.builder(handle, List.of(column)).build();
                DorisConnectorException error = Assertions.assertThrows(DorisConnectorException.class,
                        () -> provider.planScan(sessionWithProps(Map.of("force_jni_scanner", "true")), request));
                Assertions.assertTrue(error.getMessage().contains("no common child"), error::getMessage);
            }
        }
    }

    @ParameterizedTest
    @CsvSource({"parquet,false,false", "orc,false,false", "avro,false,false", "parquet,true,false",
            "orc,true,false", "avro,true,false", "parquet,true,true", "orc,true,true", "avro,true,true"})
    public void rejectMissingPhysicalChildrenOnlyWhenReferenced(String format, boolean evolution,
            boolean anchored, @TempDir Path warehouse)
            throws Exception {
        org.apache.paimon.fs.Path location = new org.apache.paimon.fs.Path(warehouse.toUri());
        LocalFileIO io = LocalFileIO.create();
        FileSystemSchemaManager manager = new FileSystemSchemaManager(io, location);
        manager.createTable(Schema.newBuilder().column("id", DataTypes.INT())
                .column("events", DataTypes.ARRAY(DataTypes.ROW(DataTypes.FIELD(2, "a", DataTypes.INT()))))
                .option("row-tracking.enabled", String.valueOf(evolution))
                .option("data-evolution.enabled", String.valueOf(evolution))
                .option("data-evolution.nested-field.enabled", String.valueOf(anchored))
                .option("file.format", format).option("bucket", "-1").build());
        FileStoreTable table = FileStoreTableFactory.create(io, location);
        BatchWriteBuilder builder = table.newBatchWriteBuilder();
        try (BatchTableWrite write = builder.newWrite(); BatchTableCommit commit = builder.newCommit()) {
            write.write(GenericRow.of(1, new org.apache.paimon.data.GenericArray(
                    new Object[] {GenericRow.of(11), GenericRow.of(22)})));
            commit.commit(write.prepareCommit());
        }
        manager.commitChanges(List.of(SchemaChange.addColumn(
                new String[] {"events", "element", "b"}, DataTypes.INT(), null, null)));
        manager.commitChanges(List.of(SchemaChange.dropColumn(new String[] {"events", "element", "a"})));
        RecordingPaimonCatalogOps ops = new RecordingPaimonCatalogOps();
        ops.table = FileStoreTableFactory.create(io, location);
        PaimonScanPlanProvider provider = new PaimonScanPlanProvider(PaimonCatalogProperties.of(Map.of()), ops);
        PaimonTableHandle handle = new PaimonTableHandle("db", "events_table", List.of(), List.of());
        ConnectorScanRequest scalar = ConnectorScanRequest.builder(handle, List.of(new PaimonColumnHandle("id", 0)))
                .build();
        ConnectorScanRequest nested = ConnectorScanRequest.builder(handle,
                List.of(new PaimonColumnHandle("events", 1)))
                .backendCapabilities(Set.of(PaimonRustReaderSelector.BACKEND_CAPABILITY)).build();
        for (String force : List.of("true", "false")) {
            ConnectorSession session = sessionWithProps(Map.of("force_jni_scanner", force,
                    "enable_paimon_rust_reader", "true", "enable_file_scanner_v2", "true"));
            Assertions.assertFalse(provider.planScan(session, scalar).isEmpty());
            ConnectorColumnHandle placeholder = new PaimonColumnHandle("events", 1)
                    .withLogicalReadPaths(Map.of(List.of(), false));
            Assertions.assertFalse(provider.planScan(session,
                    ConnectorScanRequest.builder(handle, List.of(placeholder)).build()).isEmpty());
            PaimonTableHandle binlog = PaimonTableHandle.forSystemTable("db", "events_table", "binlog", true);
            binlog.setPaimonTable(SystemTableLoader.load("binlog", (FileStoreTable) ops.table));
            binlog.setSysBaseTable((FileStoreTable) ops.table);
            binlog.setSystemTableSource(ops.table);
            ConnectorColumnHandle size = new PaimonColumnHandle("events", 2)
                    .withLogicalReadPaths(Map.of(List.of("events"), false));
            Assertions.assertFalse(provider.planScan(session,
                    ConnectorScanRequest.builder(binlog, List.of(size)).build()).isEmpty());
            if (anchored) {
                List<ConnectorScanRange> ranges = provider.planScan(session, nested);
                Assertions.assertEquals(1, ranges.size());
                Assertions.assertEquals(Boolean.parseBoolean(force) ? "PAIMON_JNI" : "PAIMON_RUST",
                        ranges.get(0).getProperties().get("paimon.reader_type"));
                if (Boolean.parseBoolean(force)) {
                    try (RecordReader<InternalRow> reader = ops.table.newReadBuilder()
                            .withReadType(ops.table.rowType().project(new int[] {1})).newRead()
                            .createReader(deserializeJniSplits(ranges))) {
                        List<Integer> sizes = new ArrayList<>();
                        reader.forEachRemaining(row -> {
                            sizes.add(row.getArray(0).size());
                            for (int index = 0; index < row.getArray(0).size(); index++) {
                                Assertions.assertFalse(row.getArray(0).isNullAt(index));
                                Assertions.assertTrue(row.getArray(0).getRow(index, 1).isNullAt(0));
                            }
                        });
                        Assertions.assertEquals(List.of(2), sizes);
                    }
                }
                continue;
            }
            DorisConnectorException error = Assertions.assertThrows(DorisConnectorException.class,
                    () -> provider.planScan(session, nested));
            Assertions.assertTrue(error.getMessage().contains("no common child"));
            ConnectorScanRequest audit = ConnectorScanRequest.builder(auditHandle((FileStoreTable) ops.table),
                    List.of(new PaimonColumnHandle("rowkind", 0), new PaimonColumnHandle("events", 2))).build();
            Assertions.assertTrue(Assertions.assertThrows(DorisConnectorException.class,
                    () -> provider.planScan(session, audit)).getMessage().contains("no common child"));
        }
        if (evolution && !anchored) {
            FileStoreTable evolved = (FileStoreTable) ops.table;
            DataSplit original = (DataSplit) evolved.newReadBuilder().newScan().plan().splits().get(0);
            long firstRow = original.dataFiles().get(0).nonNullFirstRowId();
            BatchWriteBuilder update = evolved.newBatchWriteBuilder();
            try (BatchTableWrite write = update.newWrite().withWriteType(evolved.rowType().project(new int[] {1}));
                    BatchTableCommit commit = update.newCommit()) {
                write.write(GenericRow.of(new org.apache.paimon.data.GenericArray(new Object[] {GenericRow.of(33)})));
                List<CommitMessage> messages = new ArrayList<>();
                for (CommitMessage message : write.prepareCommit()) {
                    CommitMessageImpl saved = (CommitMessageImpl) message;
                    DataIncrement increment = saved.newFilesIncrement();
                    DataFileMeta replacement = increment.newFiles().get(0).assignFirstRowId(firstRow);
                    messages.add(new CommitMessageImpl(saved.partition(), saved.bucket(), saved.totalBuckets(),
                            new DataIncrement(List.of(replacement), increment.deletedFiles(), increment.changelogFiles()),
                            saved.compactIncrement()));
                }
                commit.commit(messages);
            }
            List<ConnectorScanRange> ranges = provider.planScan(sessionWithProps(Map.of("force_jni_scanner", "true")),
                    ConnectorScanRequest.builder(handle, List.of(new PaimonColumnHandle("id", 0),
                            new PaimonColumnHandle("events", 1))).build());
            List<List<Integer>> values = new ArrayList<>();
            try (RecordReader<InternalRow> reader = evolved.newReadBuilder().newRead()
                    .createReader(deserializeJniSplits(ranges))) {
                reader.forEachRemaining(row -> values.add(List.of(row.getInt(0), row.getArray(1).size(),
                        row.getArray(1).getRow(0, 1).getInt(0))));
            }
            Assertions.assertEquals(List.of(List.of(1, 1, 33)), values);
        }
    }

    @Test
    public void primaryKeyLimitKeepsAllRowsForUnsafeSplitAccounting(@TempDir Path warehouse)
            throws Exception {
        try (Catalog catalog = new FileSystemCatalog(LocalFileIO.create(),
                new org.apache.paimon.fs.Path(warehouse.toUri()))) {
            catalog.createDatabase("db", false);
            Identifier id = Identifier.create("db", "primary_key_limit");
            catalog.createTable(id, Schema.newBuilder()
                    .column("id", DataTypes.INT())
                    .column("pt", DataTypes.INT())
                    .partitionKeys("pt")
                    .primaryKey("id", "pt")
                    .option("bucket", "1")
                    .build(), false);
            Table table = catalog.getTable(id);
            BatchWriteBuilder wb = table.newBatchWriteBuilder();
            try (BatchTableWrite write = wb.newWrite()) {
                write.write(GenericRow.of(1, 1));
                write.write(GenericRow.of(2, 2));
                List<CommitMessage> messages = write.prepareCommit();
                try (BatchTableCommit commit = wb.newCommit()) {
                    commit.commit(messages);
                }
            }

            RecordingPaimonCatalogOps ops = new RecordingPaimonCatalogOps();
            ops.table = table;
            PaimonScanPlanProvider provider = new PaimonScanPlanProvider(
                    PaimonCatalogProperties.of(Collections.emptyMap()), ops);
            PaimonTableHandle handle = new PaimonTableHandle(
                    "db", "primary_key_limit", Collections.emptyList(), Collections.emptyList());
            List<ConnectorScanRange> ranges = provider.planScan(
                    sessionWithProps(Collections.singletonMap("force_jni_scanner", "true")),
                    ConnectorScanRequest.builder(handle, Collections.emptyList())
                            .limit(1)
                            .build());

            RecordReader<InternalRow> reader = table.newReadBuilder()
                    .newRead()
                    .createReader(deserializeJniSplits(ranges));
            List<Integer> ids = new ArrayList<>();
            reader.forEachRemaining(row -> ids.add(row.getInt(0)));
            ids.sort(Integer::compareTo);
            Assertions.assertEquals(Arrays.asList(1, 2), ids,
                    "primary-key metadata may count deleted rows, so Doris must retain every split");
        }
    }

    @Test
    public void formatTableLimitDoesNotTreatFilesAsRows(@TempDir Path warehouse)
            throws Exception {
        Path dataDir = Files.createDirectories(warehouse.resolve("format_data"));
        Files.write(dataDir.resolve("000-empty.csv"), new byte[0]);
        Files.write(dataDir.resolve("999-live.csv"), Collections.singletonList("7"),
                StandardCharsets.UTF_8);
        Map<String, String> formatOptions = new HashMap<>();
        formatOptions.put(CoreOptions.FILE_FORMAT.key(), "csv");
        // Paimon 2.0 packs small files into one split by default. Keep one file per split so
        // an unsafe limit based on split count would still discard the live file.
        formatOptions.put(CoreOptions.SOURCE_SPLIT_TARGET_SIZE.key(), "1 mb");
        FormatTable table = FormatTable.builder()
                .fileIO(new OrderedLocalFileIO())
                .identifier(Identifier.create("db", "format_limit"))
                .rowType(rowType("id"))
                .partitionKeys(Collections.emptyList())
                .location(dataDir.toUri().toString())
                .format(FormatTable.Format.CSV)
                .options(formatOptions)
                .build();
        List<Split> plannedSplits = table.newReadBuilder().newScan().plan().splits();
        Assertions.assertTrue(plannedSplits.size() >= 2,
                "fixture must expose both the empty and live format files");
        Assertions.assertEquals("000-empty.csv",
                ((FormatDataSplit) plannedSplits.get(0)).files().get(0).filePath().getName(),
                "the unsafe file-count limit must encounter the empty file first");
        RecordingPaimonCatalogOps ops = new RecordingPaimonCatalogOps();
        ops.table = table;
        PaimonScanPlanProvider provider = new PaimonScanPlanProvider(
                PaimonCatalogProperties.of(Collections.emptyMap()), ops);
        PaimonTableHandle handle = new PaimonTableHandle(
                "db", "format_limit", Collections.emptyList(), Collections.emptyList());
        List<ConnectorScanRange> ranges = provider.planScan(
                sessionWithProps(Collections.singletonMap("force_jni_scanner", "true")),
                ConnectorScanRequest.builder(handle, Collections.emptyList()).limit(1).build());

        RecordReader<InternalRow> reader = table.newReadBuilder()
                .newRead()
                .createReader(deserializeJniSplits(ranges));
        List<Integer> ids = new ArrayList<>();
        reader.forEachRemaining(row -> ids.add(row.getInt(0)));
        Assertions.assertEquals(Collections.singletonList(7), ids,
                "a LIMIT measured in rows must not stop after an empty format file");
    }

    private static List<Split> deserializeJniSplits(List<ConnectorScanRange> ranges)
            throws Exception {
        List<Split> splits = new ArrayList<>();
        for (ConnectorScanRange range : ranges) {
            String encoded = range.getProperties().get("paimon.split");
            Assertions.assertNotNull(encoded, "the result-bearing test requires JNI splits");
            splits.add((Split) InstantiationUtil.deserializeObject(
                    Base64.getDecoder().decode(encoded),
                    PaimonScanPlanProviderTest.class.getClassLoader()));
        }
        return splits;
    }

    @Test
    public void filteredLimitDoesNotDiscardLaterMatchingSplit(@TempDir Path warehouse)
            throws Exception {
        try (Catalog catalog = new FileSystemCatalog(LocalFileIO.create(),
                new org.apache.paimon.fs.Path(warehouse.toUri()))) {
            catalog.createDatabase("db", false);
            Identifier id = Identifier.create("db", "filtered_limit");
            catalog.createTable(id, Schema.newBuilder()
                    .column("id", DataTypes.INT())
                    .column("pt", DataTypes.INT())
                    .partitionKeys("pt")
                    .option("bucket", "-1")
                    .build(), false);
            Table table = catalog.getTable(id);
            BatchWriteBuilder wb = table.newBatchWriteBuilder();
            try (BatchTableWrite write = wb.newWrite()) {
                // The first split's [1, 3] min/max admits id=2, but contains no matching row.
                write.write(GenericRow.of(1, 2));
                write.write(GenericRow.of(3, 2));
                write.write(GenericRow.of(2, 1));
                List<CommitMessage> messages = write.prepareCommit();
                try (BatchTableCommit commit = wb.newCommit()) {
                    commit.commit(messages);
                }
            }

            RecordingPaimonCatalogOps ops = new RecordingPaimonCatalogOps();
            ops.table = table;
            PaimonScanPlanProvider provider = new PaimonScanPlanProvider(
                    PaimonCatalogProperties.of(Collections.emptyMap()), ops);
            PaimonTableHandle handle = new PaimonTableHandle(
                    "db", "filtered_limit", Collections.emptyList(), Collections.emptyList());
            ConnectorExpression filter = new ConnectorComparison(
                    ConnectorComparison.Operator.EQ,
                    new ConnectorColumnRef("id", ConnectorType.of("INT")),
                    ConnectorLiteral.ofInt(2));
            List<ConnectorScanRange> ranges = provider.planScan(
                    sessionWithProps(Collections.singletonMap("force_jni_scanner", "true")),
                    ConnectorScanRequest.builder(handle, Collections.emptyList())
                            .filter(Optional.of(filter))
                            .limit(1)
                            .build());

            List<Predicate> predicates = new PaimonPredicateConverter(table.rowType()).convert(filter);
            List<Split> filteredSplits = table.newReadBuilder()
                    .withFilter(predicates)
                    .newScan()
                    .plan()
                    .splits();
            Assertions.assertEquals(2, filteredSplits.size(),
                    "both min/max-admitted partitions must remain in the fixture");
            Assertions.assertEquals(2,
                    ((DataSplit) filteredSplits.get(0)).partition().getInt(0),
                    "the first split must contain only non-matching ids 1 and 3");
            Assertions.assertEquals(1,
                    ((DataSplit) filteredSplits.get(1)).partition().getInt(0),
                    "the later split must contain the matching id 2");
            RecordReader<InternalRow> reader = table.newReadBuilder()
                    .withFilter(predicates)
                    .newRead()
                    .executeFilter()
                    .createReader(deserializeJniSplits(ranges));
            List<Integer> ids = new ArrayList<>();
            reader.forEachRemaining(row -> ids.add(row.getInt(0)));
            Assertions.assertEquals(Collections.singletonList(2), ids,
                    "LIMIT split pruning must not discard a later split containing the match");
        }
    }

    @Test
    public void fallbackLimitDoesNotExposeStaleFallbackRows(@TempDir Path warehouse)
            throws Exception {
        try (Catalog catalog = new FileSystemCatalog(LocalFileIO.create(),
                new org.apache.paimon.fs.Path(warehouse.toUri()))) {
            catalog.createDatabase("db", false);
            Schema schema = Schema.newBuilder()
                    .column("id", DataTypes.INT())
                    .column("pt", DataTypes.INT())
                    .column("val", DataTypes.INT())
                    .partitionKeys("pt")
                    .option("bucket", "-1")
                    .build();
            Identifier mainId = Identifier.create("db", "fallback_main");
            Identifier fallbackId = Identifier.create("db", "fallback_old");
            catalog.createTable(mainId, schema, false);
            catalog.createTable(fallbackId, schema, false);
            FileStoreTable main = (FileStoreTable) catalog.getTable(mainId);
            FileStoreTable fallback = (FileStoreTable) catalog.getTable(fallbackId);

            BatchWriteBuilder mainWriteBuilder = main.newBatchWriteBuilder();
            try (BatchTableWrite write = mainWriteBuilder.newWrite()) {
                write.write(GenericRow.of(1, 2, 200));
                write.write(GenericRow.of(2, 1, 100));
                List<CommitMessage> messages = write.prepareCommit();
                try (BatchTableCommit commit = mainWriteBuilder.newCommit()) {
                    commit.commit(messages);
                }
            }
            BatchWriteBuilder fallbackWriteBuilder = fallback.newBatchWriteBuilder();
            try (BatchTableWrite write = fallbackWriteBuilder.newWrite()) {
                write.write(GenericRow.of(2, 1, 50));
                List<CommitMessage> messages = write.prepareCommit();
                try (BatchTableCommit commit = fallbackWriteBuilder.newCommit()) {
                    commit.commit(messages);
                }
            }

            FallbackReadFileStoreTable pair = new FallbackReadFileStoreTable(main, fallback, true);
            RecordingPaimonCatalogOps ops = new RecordingPaimonCatalogOps();
            ops.table = pair;
            PaimonScanPlanProvider provider = new PaimonScanPlanProvider(
                    PaimonCatalogProperties.of(Collections.emptyMap()), ops);
            PaimonTableHandle handle = new PaimonTableHandle(
                    "db", "fallback_main", Collections.emptyList(), Collections.emptyList());
            List<ConnectorScanRange> ranges = provider.planScan(
                    sessionWithProps(Collections.singletonMap("force_jni_scanner", "true")),
                    ConnectorScanRequest.builder(handle, Collections.emptyList())
                            .limit(1)
                            .build());

            RecordReader<InternalRow> reader = pair.newReadBuilder()
                    .newRead()
                    .createReader(deserializeJniSplits(ranges));
            List<Integer> values = new ArrayList<>();
            reader.forEachRemaining(row -> values.add(row.getInt(2)));
            values.sort(Integer::compareTo);
            Assertions.assertEquals(Arrays.asList(100, 200), values,
                    "fallback tables must never expose stale rows");

            RecordingPaimonCatalogOps systemOps = new RecordingPaimonCatalogOps();
            systemOps.table = pair;
            PaimonScanPlanProvider systemProvider = new PaimonScanPlanProvider(
                    PaimonCatalogProperties.of(Collections.emptyMap()), systemOps);
            PaimonTableHandle systemHandle = PaimonTableHandle.forSystemTable(
                    "db", "fallback_main", "ro", false);
            systemHandle.setPaimonTable(new ReadOptimizedTable(pair));
            systemHandle.setSysBaseTable(pair);
            systemHandle.setSystemTableSource(pair);
            ConnectorSession forceJni = sessionWithProps(
                    Collections.singletonMap("force_jni_scanner", "true"));
            List<ConnectorScanRange> unlimitedSystemRanges = systemProvider.planScan(
                    forceJni,
                    ConnectorScanRequest.builder(systemHandle, Collections.emptyList()).build());
            List<ConnectorScanRange> systemRanges = systemProvider.planScan(
                    forceJni,
                    ConnectorScanRequest.builder(systemHandle, Collections.emptyList())
                            .limit(1)
                            .build());
            List<String> fallbackFiles = new ArrayList<>();
            for (Split split : fallback.newReadBuilder().newScan().plan().splits()) {
                for (DataFileMeta file : ((DataSplit) split).dataFiles()) {
                    fallbackFiles.add(file.fileName());
                }
            }
            List<Split> systemSplits = deserializeJniSplits(systemRanges);
            Assertions.assertEquals(unlimitedSystemRanges.size(), systemSplits.size(),
                    "the system wrapper must not hide fallback ownership from limit safety");
            for (Split split : systemSplits) {
                for (DataFileMeta file : ((DataSplit) split).dataFiles()) {
                    Assertions.assertFalse(fallbackFiles.contains(file.fileName()),
                            "a system wrapper must not hide fallback ownership from limit safety");
                }
            }
        }
    }

    @Test
    public void fileCreationTimeScanDoesNotApplyLimitToDiscardedTableScan(
            @TempDir Path warehouse) throws Exception {
        try (Catalog catalog = new FileSystemCatalog(LocalFileIO.create(),
                new org.apache.paimon.fs.Path(warehouse.toUri()))) {
            catalog.createDatabase("db", false);
            Identifier id = Identifier.create("db", "creation_time_limit");
            catalog.createTable(id, Schema.newBuilder()
                    .column("id", DataTypes.INT())
                    .column("pt", DataTypes.INT())
                    .partitionKeys("pt")
                    .primaryKey("id", "pt")
                    .option("bucket", "1")
                    .build(), false);
            Table table = catalog.getTable(id);
            BatchWriteBuilder wb = table.newBatchWriteBuilder();
            try (BatchTableWrite write = wb.newWrite()) {
                write.write(GenericRow.of(1, 1));
                write.write(GenericRow.of(2, 2));
                List<CommitMessage> messages = write.prepareCommit();
                try (BatchTableCommit commit = wb.newCommit()) {
                    commit.commit(messages);
                }
            }

            RecordingPaimonCatalogOps ops = new RecordingPaimonCatalogOps();
            ops.table = table;
            PaimonScanPlanProvider provider = new PaimonScanPlanProvider(
                    PaimonCatalogProperties.of(Collections.emptyMap()), ops);
            PaimonTableHandle handle = new PaimonTableHandle(
                    "db", "creation_time_limit", Collections.emptyList(), Collections.emptyList());
            Map<String, String> resolved = PaimonScanParams.markAsOptions(
                    PaimonScanParams.resolveOptions(table, Collections.singletonMap(
                            CoreOptions.SCAN_FILE_CREATION_TIME_MILLIS.key(), "0")));
            PaimonTableHandle pinned = handle.withScanOptions(resolved);
            ConnectorSession session = sessionWithProps(Collections.emptyMap());

            List<ConnectorScanRange> unlimited = provider.planScan(session,
                    ConnectorScanRequest.builder(pinned, Collections.emptyList()).build());
            List<ConnectorScanRange> limited = provider.planScan(session,
                    ConnectorScanRequest.builder(pinned, Collections.emptyList()).limit(1).build());
            Assertions.assertTrue(unlimited.size() >= 2,
                    "fixture must include multiple file-creation-time splits");
            Assertions.assertEquals(unlimited.size(), limited.size(),
                    "the SnapshotReader path has no safe limit API and must retain its full plan");
        }
    }

    @Test
    public void statementReuseKeepsScansWithDifferentPlanningInputsApart(@TempDir Path warehouse) throws Exception {
        // The memo caches the final range list (split, routed and COUNT-collapsed), so every fact those ranges
        // depend on must be in the reuse key. LIMIT and COUNT pushdown change the ranges themselves: sharing the
        // plan would hand LIMIT 1's single split or the COUNT range to a scan that must read every row.
        // MUTATION: dropping any fact from PaimonScanReuseKey (or the catalog id from the memo key) makes that
        // scan return an earlier plan -> red.
        try (Catalog catalog = new FileSystemCatalog(LocalFileIO.create(),
                new org.apache.paimon.fs.Path(warehouse.toUri()))) {
            catalog.createDatabase("db", false);
            Identifier id = Identifier.create("db", "reuse_key");
            catalog.createTable(id, Schema.newBuilder()
                    .column("id", DataTypes.INT())
                    .column("pt", DataTypes.INT())
                    .partitionKeys("pt")
                    .option("bucket", "1")
                    .option("bucket-key", "id")
                    .build(), false);
            Table table = catalog.getTable(id);
            commitRows(table, GenericRow.of(1, 1), GenericRow.of(2, 2));
            long s1 = table.latestSnapshot().orElseThrow(AssertionError::new).id();
            commitRows(table, GenericRow.of(3, 1));
            long s2 = table.latestSnapshot().orElseThrow(AssertionError::new).id();

            RecordingPaimonCatalogOps ops = new RecordingPaimonCatalogOps();
            ops.table = table;
            ops.latestSnapshotId = OptionalLong.of(s2);
            PaimonScanPlanProvider provider = new PaimonScanPlanProvider(
                    PaimonCatalogProperties.of(Collections.emptyMap()), ops);
            TestStatementScope scope = new TestStatementScope();
            ConnectorSession session = reuseSession(scope, 0L);
            PaimonTableHandle latest = new PaimonTableHandle(
                    "db", "reuse_key", Collections.emptyList(), Collections.emptyList());

            List<ConnectorScanRange> plain = provider.planScan(session, scanOf(latest).build());
            Assertions.assertTrue(plain.size() >= 2, "fixture must plan one split for each partition");
            Assertions.assertSame(plain, provider.planScan(session, scanOf(latest).build()));
            List<ConnectorScanRange> atS1 = provider.planScan(session, scanOf(pinnedTo(latest, s1)).build());
            List<ConnectorScanRange> atS2 = provider.planScan(session, scanOf(pinnedTo(latest, s2)).build());
            Map<String, String> sinceS1 = new LinkedHashMap<>();
            sinceS1.put("incremental-between", s1 + "," + s2);
            sinceS1.put("incremental-between-scan-mode", "delta");
            Map<String, String> sinceS1Reordered = new LinkedHashMap<>();
            sinceS1Reordered.put("incremental-between-scan-mode", "delta");
            sinceS1Reordered.put("incremental-between", s1 + "," + s2);
            List<ConnectorScanRange> delta = provider.planScan(session,
                    scanOf(latest.withScanOptions(sinceS1)).build());
            Assertions.assertSame(delta, provider.planScan(session,
                    scanOf(latest.withScanOptions(sinceS1Reordered)).build()),
                    "the same bounded incremental range given in another option order must reuse");
            List<ConnectorScanRange> filtered = provider.planScan(session,
                    scanOf(latest).filter(Optional.of(equalIdFilter(1))).build());
            List<ConnectorScanRange> otherFilter = provider.planScan(session,
                    scanOf(latest).filter(Optional.of(equalIdFilter(2))).build());
            PaimonColumnHandle fullColumn = new PaimonColumnHandle("id", 0);
            PaimonColumnHandle nestedColumn = (PaimonColumnHandle) fullColumn
                    .withProjectedFieldIds(Collections.emptySet());
            List<ConnectorScanRange> projected = provider.planScan(session, ConnectorScanRequest.builder(
                    latest, Collections.singletonList(fullColumn)).build());
            List<ConnectorScanRange> nestedProjected = provider.planScan(session, ConnectorScanRequest.builder(
                    latest, Collections.singletonList(nestedColumn)).build());
            List<ConnectorScanRange> rustBackendProjected = provider.planScan(session,
                    ConnectorScanRequest.builder(latest, Collections.singletonList(fullColumn))
                            .backendCapabilities(Collections.singleton(
                                    PaimonRustReaderSelector.BACKEND_CAPABILITY))
                            .build());
            List<ConnectorScanRange> aggregated = provider.planScan(session,
                    scanOf(latest).aggregatePushdown(true).build());
            List<ConnectorScanRange> limited = provider.planScan(session, scanOf(latest).limit(1).build());
            Assertions.assertEquals(1, limited.size(), "LIMIT 1 stops split planning after one split");
            List<ConnectorScanRange> count = provider.planScan(session, scanOf(latest).countPushdown(true).build());
            Assertions.assertEquals(1, count.size(), "COUNT pushdown collapses the splits into one range");
            Assertions.assertEquals("3", count.get(0).getProperties().get("paimon.row_count"));
            List<ConnectorScanRange> onBranch = provider.planScan(session,
                    scanOf(latest.withBranch("audit")).build());
            List<ConnectorScanRange> otherCatalog = provider.planScan(reuseSession(scope, 1L),
                    scanOf(latest).build());

            List<List<ConnectorScanRange>> plans = Arrays.asList(plain, atS1, atS2, delta, filtered, otherFilter,
                    projected, nestedProjected, rustBackendProjected, aggregated, limited, count, onBranch, otherCatalog);
            Set<List<ConnectorScanRange>> distinct = Collections.newSetFromMap(new IdentityHashMap<>());
            distinct.addAll(plans);
            Assertions.assertEquals(plans.size(), distinct.size(),
                    "scans with different inputs must not share a plan");
        }
    }

    @Test
    public void statementReuseLastsOnlyWhilePlanning(@TempDir Path warehouse) throws Exception {
        // Identical scans share their ranges only within one plan, so the range memo is kept for planning only:
        // once the engine ends planning no range is held, and a later plan of the statement plans the scan again.
        // The table resolved for the statement stays, so that plan still reads the same table generation.
        // MUTATION: keeping the range memo for the whole statement (computeIfAbsent) -> red.
        try (Catalog catalog = new FileSystemCatalog(LocalFileIO.create(),
                new org.apache.paimon.fs.Path(warehouse.toUri()))) {
            catalog.createDatabase("db", false);
            Identifier id = Identifier.create("db", "reuse_planning");
            catalog.createTable(id, Schema.newBuilder()
                    .column("id", DataTypes.INT())
                    .option("bucket", "-1")
                    .build(), false);
            Table table = catalog.getTable(id);
            commitRows(table, GenericRow.of(1));

            RecordingPaimonCatalogOps ops = new RecordingPaimonCatalogOps();
            ops.table = table;
            PaimonScanPlanProvider provider = new PaimonScanPlanProvider(
                    PaimonCatalogProperties.of(Collections.emptyMap()), ops);
            TestStatementScope scope = new TestStatementScope();
            ConnectorSession session = reuseSession(scope, 0L);
            PaimonTableHandle handle = new PaimonTableHandle(
                    "db", "reuse_planning", Collections.emptyList(), Collections.emptyList());
            List<ConnectorScanRange> planned = provider.planScan(session, scanOf(handle).build());

            scope.endPlanning();

            Assertions.assertFalse(scope.contains(PaimonScanPlanProvider.SCAN_REUSE_NAMESPACE + ":0:q"),
                    "the planned ranges must not outlive planning");
            Assertions.assertTrue(scope.contains(PaimonScanPlanProvider.SCAN_REUSE_NAMESPACE + ":tables:0:q"),
                    "the table resolved for the statement stays");
            List<ConnectorScanRange> replanned = provider.planScan(session, scanOf(handle).build());
            Assertions.assertFalse(planned.isEmpty(), "one committed row must plan at least one split");
            Assertions.assertNotSame(planned, replanned, "a scan planned after planning ended plans again");
            Assertions.assertEquals(planned.size(), replanned.size());
        }
    }

    @Test
    public void statementReuseNeverMemoizesSystemTables(@TempDir Path warehouse) throws Exception {
        // System tables resolve their snapshot on the BE and are never reused. MUTATION: dropping the
        // system-table bypass in planScan -> the statement scope gains the reuse memo -> red.
        try (Catalog catalog = new FileSystemCatalog(LocalFileIO.create(),
                new org.apache.paimon.fs.Path(warehouse.toUri()))) {
            catalog.createDatabase("db", false);
            Identifier id = Identifier.create("db", "system_reuse");
            catalog.createTable(id, Schema.newBuilder()
                    .column("id", DataTypes.INT())
                    .option("bucket", "-1")
                    .build(), false);
            FileStoreTable table = (FileStoreTable) catalog.getTable(id);
            commitRows(table, GenericRow.of(1));

            RecordingPaimonCatalogOps ops = new RecordingPaimonCatalogOps();
            ops.table = table;
            PaimonScanPlanProvider provider = new PaimonScanPlanProvider(
                    PaimonCatalogProperties.of(Collections.emptyMap()), ops);
            PaimonTableHandle handle = PaimonTableHandle.forSystemTable("db", "system_reuse", "ro", false);
            handle.setPaimonTable(new ReadOptimizedTable(table));
            handle.setSysBaseTable(table);
            handle.setSystemTableSource(table);
            TestStatementScope scope = new TestStatementScope();
            ConnectorSession session = reuseSession(scope, 0L);
            ConnectorScanRequest request = scanOf(handle).build();

            List<ConnectorScanRange> first = provider.planScan(session, request);
            List<ConnectorScanRange> second = provider.planScan(session, request);

            Assertions.assertFalse(first.isEmpty(), "one committed row must plan at least one split");
            Assertions.assertNotSame(first, second);
            Assertions.assertFalse(scope.contains(PaimonScanPlanProvider.SCAN_REUSE_NAMESPACE + ":0:q"),
                    "a system table must not be planned through the statement reuse memo");
        }
    }

    @Test
    public void prunedSecondStructFieldCanUseRust(
            @TempDir Path warehouse) throws Exception {
        try (Catalog catalog = new FileSystemCatalog(LocalFileIO.create(),
                new org.apache.paimon.fs.Path(warehouse.toUri()))) {
            catalog.createDatabase("db", false);
            Identifier id = Identifier.create("db", "rust_nested");
            catalog.createTable(id, Schema.newBuilder()
                    .column("v", DataTypes.ROW(DataTypes.FIELD(1, "a", DataTypes.INT()),
                            DataTypes.FIELD(2, "b", DataTypes.INT())))
                    .option("bucket", "-1")
                    .option("file.format", "parquet")
                    .build(), false);
            Table table = catalog.getTable(id);
            commitRows(table, GenericRow.of(GenericRow.of(11, 22)));

            RecordingPaimonCatalogOps ops = new RecordingPaimonCatalogOps();
            ops.table = table;
            PaimonScanPlanProvider provider = new PaimonScanPlanProvider(
                    PaimonCatalogProperties.of(Collections.emptyMap()), ops);
            PaimonTableHandle handle = new PaimonTableHandle(
                    "db", "rust_nested", Collections.emptyList(), Collections.emptyList());
            List<ConnectorColumnHandle> columns = Collections.singletonList(
                    new PaimonColumnHandle("v", 0).withProjectedFieldIds(Collections.singleton(2)));

            ConnectorScanRequest request = ConnectorScanRequest.builder(handle, columns)
                    .backendCapabilities(Collections.singleton(PaimonRustReaderSelector.BACKEND_CAPABILITY))
                    .build();
            Map<String, String> properties = new HashMap<>();
            properties.put("enable_paimon_rust_reader", "true");
            for (boolean forceJni : Arrays.asList(false, true)) {
                properties.put("force_jni_scanner", Boolean.toString(forceJni));
                List<ConnectorScanRange> ranges = provider.planScan(sessionWithProps(properties), request);
                Assertions.assertFalse(ranges.isEmpty());
                for (ConnectorScanRange range : ranges) {
                    Assertions.assertEquals(!forceJni, "PAIMON_RUST".equals(
                            range.getProperties().get("paimon.reader_type")));
                }
            }
        }
    }

    @Test
    public void rustSystemAndIncrementalRangesUseThePhysicalSchema(@TempDir Path warehouse) throws Exception {
        try (Catalog catalog = new FileSystemCatalog(LocalFileIO.create(),
                new org.apache.paimon.fs.Path(warehouse.toUri()))) {
            catalog.createDatabase("db", false);
            Identifier id = Identifier.create("db", "rust_source");
            catalog.createTable(id, Schema.newBuilder().column("id", DataTypes.INT())
                    .option("bucket", "-1").option("file.format", "parquet").build(), false);
            FileStoreTable table = (FileStoreTable) catalog.getTable(id);
            commitRows(table, GenericRow.of(1));
            commitRows(table, GenericRow.of(2));
            RecordingPaimonCatalogOps ops = new RecordingPaimonCatalogOps();
            ops.table = table;
            PaimonScanPlanProvider provider = new PaimonScanPlanProvider(
                    PaimonCatalogProperties.of(Collections.emptyMap()), ops);
            for (String kind : List.of("audit_log", "ro", "incremental")) {
                boolean audit = "audit_log".equals(kind);
                PaimonTableHandle handle;
                if ("incremental".equals(kind)) {
                    handle = new PaimonTableHandle("db", table.name(), Collections.emptyList(), Collections.emptyList())
                            .withScanOptions(Map.of("incremental-between", "1,2",
                                    "incremental-between-scan-mode", "delta"));
                } else {
                    handle = PaimonTableHandle.forSystemTable("db", table.name(), kind, audit);
                    handle.setPaimonTable(SystemTableLoader.load(kind, table));
                    handle.setSysBaseTable(table);
                    handle.setSystemTableSource(table);
                }
                List<ConnectorColumnHandle> columns = List.of(new PaimonColumnHandle(audit ? "rowkind" : "id", 0));
                ConnectorScanRequest request = ConnectorScanRequest.builder(handle, columns)
                        .backendCapabilities(Collections.singleton(PaimonRustReaderSelector.BACKEND_CAPABILITY))
                        .build();
                Map<String, String> props = new HashMap<>();
                props.put("enable_paimon_rust_reader", "true");
                props.put("enable_file_scanner_v2", "true");
                ConnectorSession session = sessionWithProps(props, new TestStatementScope());
                List<ConnectorScanRange> ranges = provider.planScan(session, request);
                Assertions.assertFalse(ranges.isEmpty(), kind);
                for (ConnectorScanRange range : ranges) {
                    Assertions.assertEquals(audit ? "PAIMON_RUST_AUDIT" : "PAIMON_RUST",
                            range.getProperties().get("paimon.reader_type"), kind);
                }
                TFileScanRangeParams params = new TFileScanRangeParams();
                provider.populateScanLevelParams(params,
                        provider.getScanNodeProperties(session, handle, columns, Optional.empty()));
                Assertions.assertEquals(table.name(), params.getPaimonTableDesc().getTableName());
                TableSchema schema = JsonSerdeUtil.fromJson(params.getPaimonTableDesc().getSchemaJson(),
                        TableSchema.class);
                Assertions.assertEquals(table.rowType(), schema.logicalRowType());
                Assertions.assertFalse(schema.options().containsKey("incremental-between"));
                props.put("force_jni_scanner", "true");
                List<ConnectorScanRange> forced = provider.planScan(
                        sessionWithProps(props, new TestStatementScope()), request);
                Assertions.assertFalse(forced.isEmpty());
                for (ConnectorScanRange range : forced) {
                    Assertions.assertEquals("PAIMON_JNI", range.getProperties().get("paimon.reader_type"), kind);
                }
            }
        }
    }

    @Test
    public void explicitlyEnabledRustReaderPrecedesNativeAndForceJniStillWins(
            @TempDir Path warehouse) throws Exception {
        try (Catalog catalog = new FileSystemCatalog(LocalFileIO.create(),
                new org.apache.paimon.fs.Path(warehouse.toUri()))) {
            catalog.createDatabase("db", false);
            Identifier id = Identifier.create("db", "rust_reader_priority");
            catalog.createTable(id, Schema.newBuilder()
                    .column("id", DataTypes.INT())
                    .option("bucket", "-1")
                    .option("file.format", "parquet")
                    .build(), false);
            Table table = catalog.getTable(id);
            commitRows(table, GenericRow.of(1));

            RecordingPaimonCatalogOps ops = new RecordingPaimonCatalogOps();
            ops.table = table;
            PaimonScanPlanProvider provider = new PaimonScanPlanProvider(
                    PaimonCatalogProperties.of(Collections.emptyMap()), ops);
            PaimonTableHandle handle = new PaimonTableHandle(
                    "db", "rust_reader_priority", Collections.emptyList(), Collections.emptyList());
            List<ConnectorColumnHandle> columns = Collections.singletonList(
                    new PaimonColumnHandle("id", 0));

            Map<String, String> rustProperties = new HashMap<>();
            rustProperties.put("enable_paimon_rust_reader", "true");
            rustProperties.put("enable_file_scanner_v2", "true");
            rustProperties.put("force_jni_scanner", "false");
            ConnectorScanRequest rustRequest = ConnectorScanRequest.builder(handle, columns)
                    .backendCapabilities(Collections.singleton(
                            PaimonRustReaderSelector.BACKEND_CAPABILITY))
                    .build();
            List<ConnectorScanRange> rustRanges = provider.planScan(
                    sessionWithProps(rustProperties), rustRequest);
            Assertions.assertFalse(rustRanges.isEmpty());
            Assertions.assertTrue(rustRanges.stream().allMatch(range -> "PAIMON_RUST".equals(
                            range.getProperties().get("paimon.reader_type"))),
                    "explicitly enabled compatible Rust reads must precede native raw-file routing");

            ConnectorScanRequest aggregateRequest = ConnectorScanRequest.builder(handle, columns)
                    .backendCapabilities(Collections.singleton(PaimonRustReaderSelector.BACKEND_CAPABILITY))
                    .aggregatePushdown(true)
                    .build();
            List<ConnectorScanRange> aggregateRanges = provider.planScan(
                    sessionWithProps(rustProperties), aggregateRequest);
            Assertions.assertFalse(aggregateRanges.isEmpty());
            Assertions.assertTrue(aggregateRanges.stream().allMatch(range ->
                    !range.getProperties().containsKey("paimon.split")),
                    "footer aggregates require native physical-file ranges even with Rust enabled");

            Map<String, String> ignoreJniProperties = new HashMap<>(rustProperties);
            ignoreJniProperties.put("ignore_split_type", "IGNORE_JNI");
            Assertions.assertTrue(provider.planScan(sessionWithProps(ignoreJniProperties), rustRequest).isEmpty(),
                    "IGNORE_JNI must drop logical Rust ranges");

            ConnectorScanRequest countRequest = ConnectorScanRequest.builder(handle, columns)
                    .backendCapabilities(Collections.singleton(PaimonRustReaderSelector.BACKEND_CAPABILITY))
                    .countPushdown(true).aggregatePushdown(true).build();
            List<ConnectorScanRange> countRanges = provider.planScan(sessionWithProps(rustProperties), countRequest);
            Assertions.assertEquals(1, countRanges.size());
            Assertions.assertEquals("1", countRanges.get(0).getProperties().get("paimon.row_count"));
            Assertions.assertNotEquals("PAIMON_RUST", countRanges.get(0).getProperties().get("paimon.reader_type"));

            Map<String, String> relationOptions = new HashMap<>();
            relationOptions.put(CoreOptions.SCAN_SNAPSHOT_ID.key(),
                    Long.toString(table.latestSnapshot().orElseThrow(AssertionError::new).id()));
            relationOptions.put(CoreOptions.SCAN_MANIFEST_PARALLELISM.key(), "17");
            PaimonTableHandle pinned = handle.withScanOptions(relationOptions);
            List<ConnectorScanRange> pinnedRanges = provider.planScan(sessionWithProps(rustProperties),
                    ConnectorScanRequest.builder(pinned, columns)
                            .backendCapabilities(Collections.singleton(PaimonRustReaderSelector.BACKEND_CAPABILITY))
                            .build());
            Assertions.assertFalse(pinnedRanges.isEmpty());
            Map<String, String> payload = pinnedRanges.get(0).getProperties();
            Assertions.assertEquals("PAIMON_RUST", payload.get("paimon.reader_type"));
            Map<String, String> scanProperties = provider.getScanNodeProperties(sessionWithProps(rustProperties),
                    pinned, columns, Optional.empty());
            TFileScanRangeParams scanParams = new TFileScanRangeParams();
            provider.populateScanLevelParams(scanParams, scanProperties);
            Assertions.assertEquals("db", scanParams.getPaimonTableDesc().getDatabaseName());
            Assertions.assertEquals("rust_reader_priority", scanParams.getPaimonTableDesc().getTableName());
            TableSchema schema = JsonSerdeUtil.fromJson(scanParams.getPaimonTableDesc().getSchemaJson(),
                    TableSchema.class);
            Assertions.assertFalse(schema.options().containsKey(CoreOptions.SCAN_SNAPSHOT_ID.key()));
            int expectedParallelism = Math.min(17,
                    PaimonReaderOptions.backendManifestParallelismCap(table).getAsInt());
            Assertions.assertEquals(Integer.toString(expectedParallelism),
                    schema.options().get(CoreOptions.SCAN_MANIFEST_PARALLELISM.key()));
            Assertions.assertFalse(payload.containsKey("paimon.branch_name"), "main is the default Rust branch");

            Map<String, String> forceJniProperties = new HashMap<>(rustProperties);
            forceJniProperties.put("force_jni_scanner", "true");
            List<ConnectorScanRange> jniRanges = provider.planScan(
                    sessionWithProps(forceJniProperties), rustRequest);
            Assertions.assertFalse(jniRanges.isEmpty());
            Assertions.assertTrue(jniRanges.stream().allMatch(range -> "PAIMON_JNI".equals(
                            range.getProperties().get("paimon.reader_type"))),
                    "force_jni_scanner must override an explicitly enabled Rust reader");
        }
    }

    private static void commitRows(Table table, GenericRow... rows) throws Exception {
        BatchWriteBuilder writeBuilder = table.newBatchWriteBuilder();
        try (BatchTableWrite write = writeBuilder.newWrite()) {
            for (GenericRow row : rows) {
                write.write(row);
            }
            List<CommitMessage> messages = write.prepareCommit();
            try (BatchTableCommit commit = writeBuilder.newCommit()) {
                commit.commit(messages);
            }
        }
    }

    private static PaimonTableHandle pinnedTo(PaimonTableHandle handle, long snapshotId) {
        return handle.withScanOptions(Collections.singletonMap(
                CoreOptions.SCAN_SNAPSHOT_ID.key(), Long.toString(snapshotId)));
    }

    private static ConnectorSession reuseSession(TestStatementScope scope, long catalogId) {
        return sessionWithProps(Collections.singletonMap("enable_external_scan_task_reuse", "true"),
                scope, catalogId);
    }

    private static ConnectorScanRequest.Builder scanOf(PaimonTableHandle handle) {
        return ConnectorScanRequest.builder(handle, Collections.emptyList());
    }

    private static ConnectorExpression equalIdFilter(long value) {
        return new ConnectorComparison(ConnectorComparison.Operator.EQ,
                new ConnectorColumnRef("id", ConnectorType.of("INT")),
                new ConnectorLiteral(ConnectorType.of("INT"), value));
    }

    /** Builds a native-eligible RawFile (parquet suffix). The numeric fields are irrelevant to the
     * native-vs-JNI routing decision under test, only the path suffix matters. */
    private static RawFile parquetRawFile(String path) {
        return new RawFile(path, 0L, 100L, 100L, "parquet", 0L, 0L);
    }

    @Test
    public void forceJniSysTableSplitDoesNotTakeNativePathEvenWithRawFiles() {
        // A binlog/audit_log sys handle: forceJni=true. Its DataSplit WOULD support native (raw
        // parquet files present), but the binlog/audit_log read semantics (pack/merge, rowkind/
        // sequence-number projection) are not reproducible by the native ORC/Parquet reader.
        Optional<List<RawFile>> rawFiles = Optional.of(
                Arrays.asList(parquetRawFile("/data/part-0.parquet")));

        // WHY: legacy forces binlog/audit_log to JNI (PaimonScanNode.shouldForceJniForSystemTable,
        // captured as handle.isForceJni()). Without the gate the native path would silently return
        // wrong rows. MUTATION: dropping the `!forceJni` guard in shouldUseNativeReader ->
        // returns true here (native) -> red.
        Assertions.assertFalse(
                PaimonScanPlanProvider.shouldUseNativeReader(
                        /*forceJni*/ true, /*forceJniScanner*/ false, rawFiles),
                "a forceJni (binlog/audit_log) sys split must route to JNI, never native, "
                        + "even when its raw files would otherwise support the native reader");
    }

    @Test
    public void nonForcedSplitWithRawFilesStillTakesNativePath() {
        // A normal table (or a non-forced DataTable sys table like "ro"): forceJni=false. With raw
        // files that support the native reader, it must still be allowed the native path.
        Optional<List<RawFile>> rawFiles = Optional.of(
                Arrays.asList(parquetRawFile("/data/part-0.parquet")));

        // WHY: the gate must be the forceJni flag ONLY — over-forcing JNI for non-forced splits
        // would regress the native fast path for normal tables and "ro". MUTATION: gating native on
        // anything stricter (e.g. isSystemTable) -> returns false here -> red.
        Assertions.assertTrue(
                PaimonScanPlanProvider.shouldUseNativeReader(
                        /*forceJni*/ false, /*forceJniScanner*/ false, rawFiles),
                "a non-forced split with native-eligible raw files must still take the native path");
    }

    @Test
    public void nonForcedSplitWithoutNativeFilesTakesJni() {
        // Sanity: even when not forced, a split whose raw files are absent must not go native.
        // MUTATION: making shouldUseNativeReader ignore supportNativeReader -> returns true -> red.
        Assertions.assertFalse(
                PaimonScanPlanProvider.shouldUseNativeReader(
                        /*forceJni*/ false, /*forceJniScanner*/ false, Optional.empty()),
                "a split without convertible raw files must route to JNI regardless of forceJni");
    }

    @Test
    public void forceJniScannerRoutesNativeEligibleSplitToJni() {
        // FIX-FORCE-JNI-SCANNER (M-1): a normal (non-name-forced) split whose raw files DO support the
        // native reader must STILL route to JNI when the session sets force_jni_scanner=true — this is the
        // user escape hatch legacy honors (PaimonScanNode.getSplits gate: !forceJniScanner && ...). Without
        // it the native-reader bug the user is trying to dodge stays on the native path.
        Optional<List<RawFile>> rawFiles = Optional.of(
                Arrays.asList(parquetRawFile("/data/part-0.parquet")));

        // WHY: routing-correctness — force_jni_scanner is a sibling of the handle name-force, ANDed into
        // the same native gate. MUTATION: dropping the `!forceJniScanner` conjunct in shouldUseNativeReader
        // -> this native-eligible split goes native despite force_jni_scanner=true -> red.
        Assertions.assertFalse(
                PaimonScanPlanProvider.shouldUseNativeReader(
                        /*forceJni*/ false, /*forceJniScanner*/ true, rawFiles),
                "force_jni_scanner=true must route even native-eligible ORC/Parquet splits to JNI");
    }

    @Test
    public void variantProjectionHonorsJniForcingAndUsesNativeOnlyForCompatibleFiles() {
        Optional<List<RawFile>> rawFiles = Optional.of(
                Arrays.asList(parquetRawFile("/data/part-0.parquet")));

        Assertions.assertFalse(PaimonScanPlanProvider.shouldUseNativeReader(
                        true, false, true, rawFiles),
                "system-table forceJni preserves semantics that the raw-file reader cannot reproduce");
        Assertions.assertFalse(PaimonScanPlanProvider.shouldUseNativeReader(
                        false, true, true, rawFiles),
                "force_jni_scanner must route Variant projections through the JNI carrier");
        Assertions.assertTrue(PaimonScanPlanProvider.shouldUseNativeReader(
                        false, false, true, rawFiles),
                "physical Variant fields in Parquet use the native schema override");

        Optional<List<RawFile>> orcFiles = Optional.of(Arrays.asList(
                new RawFile("/data/part-0.orc", 0L, 100L, 100L, "orc", 0L, 0L)));
        Assertions.assertFalse(PaimonScanPlanProvider.shouldUseNativeReader(
                        false, false, true, orcFiles),
                "BE installs the Paimon Variant schema override only for Parquet files");
        Assertions.assertTrue(PaimonScanPlanProvider.shouldUseNativeReader(
                        false, false, true, Collections.emptySet(), orcFiles),
                "an ORC file without a physical Variant field needs no schema override");
        Assertions.assertFalse(PaimonScanPlanProvider.shouldUseNativeReader(
                        false, false, true, Collections.singleton(0L), orcFiles),
                "a physical Variant field in ORC remains unsupported");
    }

    // ---- FIX-URI-NORMALIZE (B-7DF data file + B-7DV deletion vector) ----

    @Test
    public void nativeRangeNormalizesBothDataAndDeletionVectorPaths() {
        RecordingConnectorContext ctx = new RecordingConnectorContext();
        PaimonScanPlanProvider provider = new PaimonScanPlanProvider(
                PaimonCatalogProperties.of(new HashMap<>()), new RecordingPaimonCatalogOps(), ctx);
        RawFile file = parquetRawFile("oss://bkt/warehouse/db/t/part-0.parquet");
        DeletionFile dv = new DeletionFile(
                "oss://bkt/warehouse/db/t/index/dv-0.index", 8L, 16L, 4L);

        PaimonScanRange range = provider.buildNativeRange(
                file, dv, "parquet", Collections.emptyMap(), Collections.emptyMap(), 0L, 100L, 64L * 1024 * 1024, 0);

        // WHY: BE's scheme-dispatched S3 file factory only opens canonical s3://. An un-normalized
        // oss:// DATA-file path fails the native ORC/Parquet read outright; an un-normalized oss:// DV
        // path silently drops the deletion vector so DELETEd rows reappear (merge-on-read corruption).
        // BOTH must route through ConnectorStorageContext.normalizeStorageUri (legacy PaimonScanNode normalizes
        // both via the 2-arg LocationPath.of). MUTATION: dropping normalizeUri on either site -> that
        // path stays oss:// -> red.
        Assertions.assertEquals("s3://bkt/warehouse/db/t/part-0.parquet",
                range.getPath().orElse(null), "data-file path must be normalized to s3://");
        Assertions.assertEquals("s3://bkt/warehouse/db/t/index/dv-0.index",
                range.getProperties().get("paimon.deletion_file.path"),
                "deletion-vector path must be normalized to s3://");
        Assertions.assertEquals(2, ctx.normalizeCount,
                "both the data-file and the DV path must be routed through normalizeStorageUri");
    }

    @Test
    public void nativeRangeWithoutDeletionVectorNormalizesOnlyDataPath() {
        RecordingConnectorContext ctx = new RecordingConnectorContext();
        PaimonScanPlanProvider provider = new PaimonScanPlanProvider(
                PaimonCatalogProperties.of(new HashMap<>()), new RecordingPaimonCatalogOps(), ctx);

        PaimonScanRange range = provider.buildNativeRange(
                parquetRawFile("oss://bkt/a/part-0.parquet"), null, "parquet",
                Collections.emptyMap(), Collections.emptyMap(), 0L, 100L, 64L * 1024 * 1024, 0);

        // WHY: a DV-less native split must still normalize its data-file path and must NOT emit a DV
        // descriptor. MUTATION: emitting a deletion_file for a null DV, or skipping data normalization -> red.
        Assertions.assertEquals("s3://bkt/a/part-0.parquet", range.getPath().orElse(null));
        Assertions.assertFalse(range.getProperties().containsKey("paimon.deletion_file.path"),
                "no deletion vector -> no deletion_file descriptor");
        Assertions.assertEquals(1, ctx.normalizeCount);
    }

    @Test
    public void nativeRangeWithoutContextPreservesRawPath() {
        // 3-arg ctor leaves context == null (the offline harness path): no normalization machinery is
        // available, so the raw path is preserved without NPE. The real oss://->s3:// rewrite is
        // covered by DefaultConnectorContextNormalizeUriTest (fe-core).
        PaimonScanPlanProvider provider = new PaimonScanPlanProvider(
                PaimonCatalogProperties.of(new HashMap<>()), new RecordingPaimonCatalogOps());

        PaimonScanRange range = provider.buildNativeRange(
                parquetRawFile("oss://bkt/a/part-0.parquet"), null, "parquet",
                Collections.emptyMap(), Collections.emptyMap(), 0L, 100L, 64L * 1024 * 1024, 0);

        // MUTATION: NPE on null context, or fabricating a normalized path from nothing -> red.
        Assertions.assertEquals("oss://bkt/a/part-0.parquet", range.getPath().orElse(null));
    }

    @Test
    public void buildNativeRangeThreadsVendedTokenToBothPaths() {
        // FIX-REST-VENDED-URI-NORMALIZE (P9-1, BLOCKER): the per-table vended token must reach the
        // engine's normalize seam on BOTH the data-file AND the deletion-vector path, so a REST
        // object-store read (whose catalog static storage map is empty by design) normalizes via the
        // vended credentials instead of throwing "No storage properties found for schema: oss". The
        // positive RESTTokenFileIO extraction needs a live REST stack (E2E-gated); here we pin that
        // whatever token the scan computes is threaded VERBATIM to each normalize call.
        RecordingConnectorContext ctx = new RecordingConnectorContext();
        PaimonScanPlanProvider provider = new PaimonScanPlanProvider(
                PaimonCatalogProperties.of(new HashMap<>()), new RecordingPaimonCatalogOps(), ctx);
        Map<String, String> vendedToken = new HashMap<>();
        vendedToken.put("fs.oss.accessKeyId", "STS.ak");
        vendedToken.put("fs.oss.accessKeySecret", "sk");
        RawFile file = parquetRawFile("oss://bkt/warehouse/db/t/part-0.parquet");
        DeletionFile dv = new DeletionFile(
                "oss://bkt/warehouse/db/t/index/dv-0.index", 8L, 16L, 4L);

        PaimonScanRange range = provider.buildNativeRange(
                file, dv, "parquet", Collections.emptyMap(), vendedToken, 0L, 100L, 64L * 1024 * 1024, 0);

        // WHY: the engine seam normalizes against the VENDED map (the REST static map is empty). If the
        // connector dropped the token (reverting to the 1-arg seam) or substituted an empty map, a REST
        // native read would reach BE with an un-openable oss:// (data) or a silently-dropped DV
        // (merge-on-read corruption). MUTATION: 1-arg normalize (token lost -> lastVendedToken null), or
        // passing Collections.emptyMap() instead of the token -> assertSame red.
        Assertions.assertEquals("s3://bkt/warehouse/db/t/part-0.parquet", range.getPath().orElse(null));
        Assertions.assertEquals("s3://bkt/warehouse/db/t/index/dv-0.index",
                range.getProperties().get("paimon.deletion_file.path"));
        Assertions.assertEquals(2, ctx.normalizeCount,
                "both the data-file and the DV path must route through the vended-aware normalize");
        Assertions.assertSame(vendedToken, ctx.lastVendedToken,
                "the per-table vended token must be threaded to the normalize seam (not empty/null)");
    }

    @Test
    public void resolveScanTableAppliesSnapshotPinViaCopy() {
        RecordingPaimonCatalogOps ops = new RecordingPaimonCatalogOps();
        FakePaimonTable base = new FakePaimonTable(
                "t1", rowType("id"), Collections.emptyList(), Collections.emptyList());
        // The pinned (copied) table is a DISTINCT instance so we can prove the scan uses the COPY,
        // not the un-pinned base.
        FakePaimonTable pinned = new FakePaimonTable(
                "t1@5", rowType("id"), Collections.emptyList(), Collections.emptyList());
        base.copyResult = pinned;

        PaimonTableHandle handle = new PaimonTableHandle(
                "db1", "t1", Collections.emptyList(), Collections.emptyList());
        handle.setPaimonTable(base);
        // A snapshot-pinned handle: applySnapshot would have produced exactly this scanOptions map.
        PaimonTableHandle pinnedHandle = handle.withScanOptions(
                Collections.singletonMap("scan.snapshot-id", "5"));

        PaimonScanPlanProvider provider = new PaimonScanPlanProvider(PaimonCatalogProperties.of(Collections.emptyMap()), ops);
        Table scanTable = provider.resolveScanTable(pinnedHandle);

        // WHY: a snapshot-pinned handle must read at the pinned version on BOTH the planned-splits
        // and the JNI serialized-table paths. The scan provider applies the pin by layering the
        // handle's scanOptions onto the resolved table via Table.copy(scanOptions). MUTATION:
        // skipping the copy (using the un-pinned resolveTable result) -> scanTable is `base`, not
        // `pinned`, and lastCopyOptions stays null -> red; passing the wrong options -> the
        // scan.snapshot-id assertion below -> red.
        Assertions.assertSame(pinned, scanTable,
                "the scan path must use the snapshot-pinned (copied) table, not the un-pinned base");
        Assertions.assertEquals(Collections.singletonMap("scan.snapshot-id", "5"),
                base.lastCopyOptions,
                "the scan path must layer the handle's scanOptions via Table.copy(scanOptions)");
    }

    @Test
    public void resolveScanTableKeepsCurrentSchemaForStatementSnapshot(@TempDir Path warehouse)
            throws Exception {
        try (Catalog catalog = new FileSystemCatalog(LocalFileIO.create(),
                new org.apache.paimon.fs.Path(warehouse.toUri()))) {
            catalog.createDatabase("db", false);
            Identifier id = Identifier.create("db", "t");
            catalog.createTable(id, Schema.newBuilder()
                    .column("id", DataTypes.INT())
                    .primaryKey("id")
                    .option("bucket", "1")
                    .build(), false);
            FileStoreTable firstGeneration = (FileStoreTable) catalog.getTable(id);
            BatchWriteBuilder writeBuilder = firstGeneration.newBatchWriteBuilder();
            try (BatchTableWrite write = writeBuilder.newWrite()) {
                write.write(GenericRow.of(1));
                List<CommitMessage> messages = write.prepareCommit();
                try (BatchTableCommit commit = writeBuilder.newCommit()) {
                    commit.commit(messages);
                }
            }
            long dataSnapshotId = firstGeneration.latestSnapshot()
                    .orElseThrow(AssertionError::new).id();
            new FileSystemSchemaManager(firstGeneration.fileIO(), firstGeneration.location())
                    .commitChanges(SchemaChange.addColumn("added", DataTypes.INT()));
            FileStoreTable latestGeneration = (FileStoreTable) catalog.getTable(id);

            RecordingPaimonCatalogOps ops = new RecordingPaimonCatalogOps();
            PaimonTableHandle handle = new PaimonTableHandle(
                    "db", "t", Collections.emptyList(), Collections.emptyList());
            handle.setPaimonTable(latestGeneration);
            PaimonTableHandle pinned = (PaimonTableHandle) new PaimonConnectorMetadata(
                    ops, PaimonCatalogProperties.of(Collections.emptyMap()), new RecordingConnectorContext())
                    .applySnapshot(null, handle, ConnectorMvccSnapshot.builder()
                            .snapshotId(dataSnapshotId)
                            .build());

            Table scanTable = new PaimonScanPlanProvider(
                    PaimonCatalogProperties.of(Collections.emptyMap()), ops).resolveScanTable(pinned);

            Assertions.assertTrue(scanTable.rowType().getFieldNames().contains("added"),
                    "pinning data visibility must not roll a normal query back to the snapshot's old schema");
            Assertions.assertEquals(String.valueOf(dataSnapshotId),
                    scanTable.options().get(CoreOptions.SCAN_SNAPSHOT_ID.key()));
        }
    }

    @Test
    public void resolveScanTableKeepsCurrentSchemaForReaderOnlyOptions(@TempDir Path warehouse)
            throws Exception {
        try (Catalog catalog = new FileSystemCatalog(LocalFileIO.create(),
                new org.apache.paimon.fs.Path(warehouse.toUri()))) {
            catalog.createDatabase("db", false);
            Identifier id = Identifier.create("db", "t");
            catalog.createTable(id, Schema.newBuilder()
                    .column("id", DataTypes.INT())
                    .primaryKey("id")
                    .option("bucket", "1")
                    .build(), false);
            FileStoreTable firstGeneration = (FileStoreTable) catalog.getTable(id);
            BatchWriteBuilder writeBuilder = firstGeneration.newBatchWriteBuilder();
            try (BatchTableWrite write = writeBuilder.newWrite()) {
                write.write(GenericRow.of(1));
                List<CommitMessage> messages = write.prepareCommit();
                try (BatchTableCommit commit = writeBuilder.newCommit()) {
                    commit.commit(messages);
                }
            }
            long dataSnapshotId = firstGeneration.latestSnapshot()
                    .orElseThrow(AssertionError::new).id();
            new FileSystemSchemaManager(firstGeneration.fileIO(), firstGeneration.location())
                    .commitChanges(SchemaChange.addColumn("added", DataTypes.INT()));
            FileStoreTable latestGeneration = (FileStoreTable) catalog.getTable(id);

            PaimonTableHandle handle = new PaimonTableHandle(
                    "db", "t", Collections.emptyList(), Collections.emptyList());
            handle.setPaimonTable(latestGeneration);
            Map<String, String> scanOptions = PaimonScanParams.markAsOptions(
                    PaimonScanParams.pinOptionsToSnapshot(
                            Collections.singletonMap("scan.plan-sort-partition", "true"),
                            dataSnapshotId));

            Table scanTable = new PaimonScanPlanProvider(
                    PaimonCatalogProperties.of(Collections.emptyMap()), new RecordingPaimonCatalogOps())
                    .resolveScanTable(handle.withScanOptions(scanOptions));

            Assertions.assertTrue(scanTable.rowType().getFieldNames().contains("added"),
                    "reader-only OPTIONS must retain the current bound schema while pinning data visibility");
            Assertions.assertEquals("true", scanTable.options().get("scan.plan-sort-partition"));
        }
    }

    @Test
    public void resolveScanTableWithoutScanOptionsDoesNotCopy() {
        RecordingPaimonCatalogOps ops = new RecordingPaimonCatalogOps();
        FakePaimonTable base = new FakePaimonTable(
                "t1", rowType("id"), Collections.emptyList(), Collections.emptyList());
        // A normal (un-pinned) handle: empty scanOptions.
        PaimonTableHandle handle = new PaimonTableHandle(
                "db1", "t1", Collections.emptyList(), Collections.emptyList());
        handle.setPaimonTable(base);

        PaimonScanPlanProvider provider = new PaimonScanPlanProvider(PaimonCatalogProperties.of(Collections.emptyMap()), ops);
        Table scanTable = provider.resolveScanTable(handle);

        // WHY: a normal read must NOT call Table.copy at all — copying with empty options is wasted
        // work and, more importantly, the un-pinned path must return the resolved table verbatim.
        // MUTATION: unconditionally calling copy(scanOptions) -> lastCopyOptions becomes non-null
        // (and FakePaimonTable.copy would be hit) -> red.
        Assertions.assertSame(base, scanTable,
                "an un-pinned handle must return the resolved table without a copy");
        Assertions.assertNull(base.lastCopyOptions,
                "an un-pinned handle must NOT invoke Table.copy");
    }

    @Test
    public void resolveScanTableRejectsUnsafePhysicalOptionsAtFinalBoundary() {
        FakePaimonTable base = new FakePaimonTable(
                "t1", rowType("id"), Collections.emptyList(), Collections.emptyList());
        base.setOptions(Collections.singletonMap("read.batch-size", "0"));
        PaimonTableHandle handle = new PaimonTableHandle(
                "db1", "t1", Collections.emptyList(), Collections.emptyList());
        handle.setPaimonTable(base);

        PaimonScanPlanProvider provider = new PaimonScanPlanProvider(
                PaimonCatalogProperties.of(Collections.emptyMap()), new RecordingPaimonCatalogOps());

        IllegalArgumentException e = Assertions.assertThrows(IllegalArgumentException.class,
                () -> provider.resolveScanTable(handle));
        Assertions.assertTrue(e.getMessage().contains("read.batch-size"));
    }

    @Test
    public void resolveScanTableAllowsSafeRelationOptionToOverrideUnsafePhysicalOption() {
        FakePaimonTable base = new FakePaimonTable(
                "t1", rowType("id"), Collections.emptyList(), Collections.emptyList());
        base.setOptions(Collections.singletonMap("read.batch-size", "0"));
        FakePaimonTable copied = new FakePaimonTable(
                "t1@options", rowType("id"), Collections.emptyList(), Collections.emptyList());
        copied.setOptions(Collections.singletonMap("read.batch-size", "4096"));
        base.copyResult = copied;
        PaimonTableHandle handle = new PaimonTableHandle(
                "db1", "t1", Collections.emptyList(), Collections.emptyList());
        handle.setPaimonTable(base);
        PaimonTableHandle optionsHandle = handle.withScanOptions(PaimonScanParams.markAsOptions(
                Collections.singletonMap("read.batch-size", "4096")));

        PaimonScanPlanProvider provider = new PaimonScanPlanProvider(
                PaimonCatalogProperties.of(Collections.emptyMap()), new RecordingPaimonCatalogOps());

        Assertions.assertSame(copied, provider.resolveScanTable(optionsHandle));
    }

    @Test
    public void resolveSystemScanTableValidatesHiddenDataTable() {
        RecordingPaimonCatalogOps ops = new RecordingPaimonCatalogOps();
        FakePaimonTable dataTable = new FakePaimonTable(
                "data", rowType("id"), Collections.emptyList(), Collections.emptyList());
        dataTable.setOptions(Collections.singletonMap("scan.manifest.parallelism", "0"));
        FakePaimonTable systemTable = new FakePaimonTable(
                "partitions", rowType("id"), Collections.emptyList(), Collections.emptyList());
        ops.table = dataTable;
        ops.sysTable = systemTable;
        PaimonTableHandle handle = PaimonTableHandle.forSystemTable(
                "db1", "t1", "partitions", false);
        handle.setPaimonTable(systemTable);

        PaimonScanPlanProvider provider = new PaimonScanPlanProvider(PaimonCatalogProperties.of(Collections.emptyMap()), ops);

        // The connector boundary must keep one stable exception type while preserving the
        // actionable validation detail in the user-facing message and the original cause.
        DorisConnectorException e = Assertions.assertThrows(DorisConnectorException.class,
                () -> provider.resolveScanTable(handle));
        Assertions.assertTrue(e.getMessage().contains("scan.manifest.parallelism"));
        Assertions.assertInstanceOf(IllegalArgumentException.class, e.getCause());
        Assertions.assertTrue(e.getCause().getMessage().contains("scan.manifest.parallelism"));
    }

    @Test
    public void resolveSystemScanTableValidatesPinnedSourceGeneration() {
        RecordingPaimonCatalogOps ops = new RecordingPaimonCatalogOps();
        FakePaimonTable pinnedSource = new FakePaimonTable(
                "pinned", rowType("id"), Collections.emptyList(), Collections.emptyList());
        pinnedSource.setOptions(Collections.singletonMap("scan.manifest.parallelism", "0"));
        FakePaimonTable reloadedSource = new FakePaimonTable(
                "reloaded", rowType("id"), Collections.emptyList(), Collections.emptyList());
        reloadedSource.setOptions(Collections.singletonMap("scan.manifest.parallelism", "1"));
        FakePaimonTable systemTable = new FakePaimonTable(
                "partitions", rowType("id"), Collections.emptyList(), Collections.emptyList());
        ops.sysTable = systemTable;
        PaimonTableHandle base = new PaimonTableHandle(
                "db1", "t1", Collections.emptyList(), Collections.emptyList());
        base.setPaimonTable(pinnedSource);
        PaimonTableHandle system = (PaimonTableHandle) new PaimonConnectorMetadata(
                ops, PaimonCatalogProperties.of(Collections.emptyMap()), new RecordingConnectorContext())
                .getSysTableHandle(null, base, "partitions").orElseThrow(AssertionError::new);
        ops.table = reloadedSource;

        PaimonScanPlanProvider provider = new PaimonScanPlanProvider(PaimonCatalogProperties.of(Collections.emptyMap()), ops);

        DorisConnectorException e = Assertions.assertThrows(DorisConnectorException.class,
                () -> provider.resolveScanTable(system));
        Assertions.assertInstanceOf(IllegalArgumentException.class, e.getCause());
        Assertions.assertTrue(e.getCause().getMessage().contains("scan.manifest.parallelism"));
    }

    @Test
    public void resolveSystemScanTableAppliesSafeOverrideToHiddenDataTable() {
        RecordingPaimonCatalogOps ops = new RecordingPaimonCatalogOps();
        FakePaimonTable dataTable = new FakePaimonTable(
                "data", rowType("id"), Collections.emptyList(), Collections.emptyList());
        dataTable.setOptions(Collections.singletonMap("scan.manifest.parallelism", "0"));
        FakePaimonTable safeDataTable = new FakePaimonTable(
                "data@options", rowType("id"), Collections.emptyList(), Collections.emptyList());
        safeDataTable.setOptions(Collections.singletonMap("scan.manifest.parallelism", "1"));
        dataTable.copyResult = safeDataTable;
        FakePaimonTable systemTable = new FakePaimonTable(
                "partitions", rowType("id"), Collections.emptyList(), Collections.emptyList());
        FakePaimonTable safeSystemTable = new FakePaimonTable(
                "partitions@options", rowType("id"), Collections.emptyList(), Collections.emptyList());
        safeSystemTable.setOptions(Collections.singletonMap("scan.manifest.parallelism", "1"));
        systemTable.copyResult = safeSystemTable;
        ops.table = dataTable;
        ops.sysTable = systemTable;
        PaimonTableHandle handle = PaimonTableHandle.forSystemTable(
                "db1", "t1", "partitions", false);
        handle.setPaimonTable(systemTable);
        PaimonTableHandle optionsHandle = handle.withScanOptions(PaimonScanParams.markAsOptions(
                Collections.singletonMap("scan.manifest.parallelism", "1")));

        PaimonScanPlanProvider provider = new PaimonScanPlanProvider(PaimonCatalogProperties.of(Collections.emptyMap()), ops);

        Assertions.assertSame(safeSystemTable, provider.resolveScanTable(optionsHandle));
        Assertions.assertEquals("1", dataTable.lastCopyOptions.get("scan.manifest.parallelism"));
    }

    @Test
    public void resolveSystemScanTableDoesNotRecapReturnedWrapper() {
        int localCapacity = Runtime.getRuntime().availableProcessors();
        org.junit.jupiter.api.Assumptions.assumeTrue(
                localCapacity < PaimonReaderOptions.MAX_MANIFEST_PARALLELISM);
        int acceptedButUnsafe = localCapacity + 1;
        RecordingPaimonCatalogOps ops = new RecordingPaimonCatalogOps();
        FakePaimonTable dataTable = new FakePaimonTable(
                "data", rowType("id"), Collections.emptyList(), Collections.emptyList());
        dataTable.setOptions(Collections.singletonMap(
                "scan.manifest.parallelism", String.valueOf(acceptedButUnsafe)));
        FakePaimonTable cappedDataTable = new FakePaimonTable(
                "data@runtime", rowType("id"), Collections.emptyList(), Collections.emptyList());
        cappedDataTable.setOptions(Collections.singletonMap(
                "scan.manifest.parallelism", String.valueOf(localCapacity)));
        dataTable.copyResult = cappedDataTable;
        FakePaimonTable systemTable = new FakePaimonTable(
                "partitions", rowType("id"), Collections.emptyList(), Collections.emptyList());
        FakePaimonTable relationSystemTable = new FakePaimonTable(
                "partitions@options", rowType("id"), Collections.emptyList(), Collections.emptyList());
        relationSystemTable.setOptions(Collections.singletonMap("read.batch-size", "4096"));
        systemTable.copyResult = relationSystemTable;
        ops.table = dataTable;
        ops.sysTable = systemTable;
        PaimonTableHandle handle = PaimonTableHandle.forSystemTable(
                "db1", "t1", "partitions", false);
        handle.setPaimonTable(systemTable);
        handle.setSystemTableSource(dataTable);
        PaimonTableHandle optionsHandle = handle.withScanOptions(PaimonScanParams.markAsOptions(
                Collections.singletonMap("read.batch-size", "4096")));

        PaimonScanPlanProvider provider = new PaimonScanPlanProvider(PaimonCatalogProperties.of(Collections.emptyMap()), ops);
        Table resolved = provider.resolveScanTable(optionsHandle);

        // The hidden source is normalized independently. Re-copying the outer wrapper with one cap
        // would broadcast it through a fallback tree and erase a smaller sibling preference.
        Assertions.assertSame(relationSystemTable, resolved);
        Assertions.assertNull(relationSystemTable.lastCopyOptions);
        Assertions.assertEquals(localCapacity,
                provider.backendManifestParallelism(optionsHandle, resolved).getAsInt());
    }

    @Test
    public void resolveScanTableResetsStalePinForIncrementalRead(@TempDir Path warehouse) throws Exception {
        // A REAL paimon table (not FakePaimonTable, whose copy() is a no-op recorder that cannot
        // reproduce paimon's merge/remove/immutability) that PERSISTS a stale scan.snapshot-id/scan.mode
        // in its schema options — legal & mutable via TBLPROPERTIES / ALTER TABLE SET / table-default.*.
        try (Catalog catalog = new FileSystemCatalog(LocalFileIO.create(),
                new org.apache.paimon.fs.Path(warehouse.toUri()))) {
            catalog.createDatabase("db", false);
            Identifier id = Identifier.create("db", "t");
            catalog.createTable(id, Schema.newBuilder()
                    .column("id", DataTypes.INT())
                    .column("val", DataTypes.BIGINT())
                    .primaryKey("id")
                    .option("bucket", "1")
                    .option("scan.snapshot-id", "1")
                    .option("scan.mode", "from-snapshot")
                    .build(), false);
            Table base = catalog.getTable(id);
            Assertions.assertEquals("1", base.options().get("scan.snapshot-id"),
                    "fixture precondition: the base table must persist a stale scan.snapshot-id");

            RecordingPaimonCatalogOps ops = new RecordingPaimonCatalogOps();
            PaimonTableHandle handle = new PaimonTableHandle(
                    "db", "t", Collections.emptyList(), Collections.emptyList());
            handle.setPaimonTable(base);
            // applySnapshot's INCREMENTAL pin produces exactly this scanOptions map (incremental-between
            // ONLY — the null resets are NOT carried through the SPI; they are reapplied at copy time).
            PaimonTableHandle incrHandle = handle.withScanOptions(
                    Collections.singletonMap("incremental-between", "3,5"));

            PaimonScanPlanProvider provider = new PaimonScanPlanProvider(PaimonCatalogProperties.of(Collections.emptyMap()), ops);
            Table scanTable = provider.resolveScanTable(incrHandle);

            // WHY (FIX-INCR-SCAN-RESET): an @incr read over a base table that persists a stale
            // scan.snapshot-id must reset it to null BEFORE Table.copy (the single chokepoint shared by
            // the native/JNI scan path planScanInternal and the JNI serialized-table path
            // getScanNodeProperties). Without the reset, paimon 1.3.1 THROWS at copy()
            // ("[incremental-between] must be null when you set [scan.snapshot-id,scan.tag-name]") — so
            // resolveScanTable would throw before reaching these assertions — or silently downgrades to
            // FROM_SNAPSHOT at the stale id (wrong @incr rows). With the reset, the stale pin is removed
            // and the incremental window survives. MUTATION: dropping applyResetsIfIncremental in
            // resolveScanTable -> copy throws (or returns a table still carrying scan.snapshot-id) -> red.
            Assertions.assertFalse(scanTable.options().containsKey("scan.snapshot-id"),
                    "the stale persisted scan.snapshot-id must be reset (removed) for an @incr read");
            Assertions.assertEquals("3,5", scanTable.options().get("incremental-between"),
                    "the @incr window (incremental-between) must survive the copy");
        }
    }

    @Test
    public void getScanNodePropertiesAlwaysEmitsPredicateForNoFilterScan(@TempDir Path warehouse)
            throws Exception {
        // RC-2 (CI 968828): a paimon scan with NO pushed-down filter must STILL emit the paimon.predicate
        // param. PaimonJniScanner.getPredicates() deserializes it UNCONDITIONALLY, so when the key is
        // absent the JNI reader NPEs ("encodedStr is null") on every no-WHERE force_jni read. Legacy
        // PaimonScanNode.createScanRangeLocations always serialized the (possibly empty) predicate list.
        // MUTATION: re-gating props.put("paimon.predicate", ...) on filter.isPresent() && !isEmpty (the
        // pre-fix behavior) -> the key is absent for a no-filter scan -> red.
        try (Catalog catalog = new FileSystemCatalog(LocalFileIO.create(),
                new org.apache.paimon.fs.Path(warehouse.toUri()))) {
            catalog.createDatabase("db", false);
            Identifier id = Identifier.create("db", "t");
            catalog.createTable(id, Schema.newBuilder()
                    .column("id", DataTypes.INT())
                    .column("val", DataTypes.BIGINT())
                    .primaryKey("id")
                    .option("bucket", "1")
                    .build(), false);
            Table base = catalog.getTable(id);

            RecordingPaimonCatalogOps ops = new RecordingPaimonCatalogOps();
            PaimonTableHandle handle = new PaimonTableHandle(
                    "db", "t", Collections.emptyList(), Collections.emptyList());
            handle.setPaimonTable(base);

            PaimonScanPlanProvider provider = new PaimonScanPlanProvider(PaimonCatalogProperties.of(Collections.emptyMap()), ops);
            Map<String, String> props = provider.getScanNodeProperties(
                    null, handle, Collections.emptyList(), Optional.empty());

            String encoded = props.get("paimon.predicate");
            Assertions.assertNotNull(encoded,
                    "a no-filter scan must still emit paimon.predicate (else the BE JNI reader NPEs on "
                            + "deserialize(null) -> 'encodedStr is null')");
            // Round-trips (same Base64 + paimon InstantiationUtil the BE PaimonUtils.deserialize uses) to
            // an EMPTY predicate list, so ReadBuilder.withFilter(emptyList) applies no filter.
            byte[] decoded = Base64.getDecoder().decode(encoded.getBytes(StandardCharsets.UTF_8));
            Object obj = InstantiationUtil.deserializeObject(decoded, getClass().getClassLoader());
            Assertions.assertTrue(obj instanceof List, "paimon.predicate must deserialize to a List");
            Assertions.assertTrue(((List<?>) obj).isEmpty(),
                    "a no-filter scan's predicate list must deserialize to empty (no filter applied)");
        }
    }

    @Test
    public void getScanNodePropertiesEmitsPathPartitionKeysForPartitionedTable(@TempDir Path warehouse)
            throws Exception {
        // RC (CI 968880): a partitioned paimon table must declare path_partition_keys so
        // PluginDrivenScanNode.getPathPartitionKeys excludes the partition columns from the file/decode
        // set. Paimon stores partition columns IN the data file and the per-split columnsFromPath already
        // appends them; without path_partition_keys the BE both DECODES dt from the ORC file AND APPENDS
        // it -> a row-count double-fill that aborts the native OrcReader (DCHECK block rows != dt rows).
        // MUTATION: dropping the props.put("path_partition_keys", ...) -> the key is absent -> red.
        try (Catalog catalog = new FileSystemCatalog(LocalFileIO.create(),
                new org.apache.paimon.fs.Path(warehouse.toUri()))) {
            catalog.createDatabase("db", false);
            Identifier id = Identifier.create("db", "t");
            catalog.createTable(id, Schema.newBuilder()
                    .column("id", DataTypes.INT())
                    .column("dt", DataTypes.STRING())
                    .partitionKeys("dt")
                    .option("bucket", "-1")
                    .build(), false);
            Table base = catalog.getTable(id);

            RecordingPaimonCatalogOps ops = new RecordingPaimonCatalogOps();
            PaimonTableHandle handle = new PaimonTableHandle(
                    "db", "t", Collections.emptyList(), Collections.emptyList());
            handle.setPaimonTable(base);

            PaimonScanPlanProvider provider = new PaimonScanPlanProvider(PaimonCatalogProperties.of(Collections.emptyMap()), ops);
            Map<String, String> props = provider.getScanNodeProperties(
                    null, handle, Collections.emptyList(), Optional.empty());

            Assertions.assertEquals("dt", props.get("path_partition_keys"),
                    "a partitioned paimon table must declare its partition columns as path_partition_keys "
                            + "so the BE excludes them from the file decode set (else double-fill -> crash)");
        }
    }

    @Test
    public void getScanNodePropertiesEmitsSchemaEvolutionForReadOptimizedSysTable(@TempDir Path warehouse)
            throws Exception {
        // RC (BE SIGSEGV, CI 4b983431bda): a native read of a paimon $ro (read-optimized) system table
        // must STILL emit the paimon.schema_evolution dict, so BE sets history_schema_info and matches
        // file<->table columns BY FIELD ID. A $ro table resolves to a paimon ReadOptimizedTable, which
        // is NOT an instanceof FileStoreTable (it WRAPS one), so buildSchemaEvolutionParam used to skip
        // it and emit nothing. With no history_schema_info, BE's gen_table_info_node_by_field_id falls
        // into the legacy name-matching branch by_parquet_name(tuple_descriptor, ...), where the paimon
        // reader passes a still-null _tuple_descriptor (get_tuple_descriptor() is only populated later in
        // _do_init_reader, after on_before_init_reader) and dereferences it
        // (table_schema_change_helper.cpp:94) -> SIGSEGV that aborts the whole BE. Legacy PaimonScanNode
        // set history_schema_info for ANY paimon table (incl. $ro) in doInitialize; this restores that
        // parity by building the dict from the BASE FileStoreTable that $ro reads.
        // MUTATION: reverting resolveSchemaDictTable to pass the $ro table straight to
        // buildSchemaEvolutionParam (its instanceof FileStoreTable guard returns empty) -> the key is
        // absent -> red.
        try (Catalog catalog = new FileSystemCatalog(LocalFileIO.create(),
                new org.apache.paimon.fs.Path(warehouse.toUri()))) {
            catalog.createDatabase("db", false);
            Identifier id = Identifier.create("db", "t");
            catalog.createTable(id, Schema.newBuilder()
                    .column("id", DataTypes.INT())
                    .column("name", DataTypes.STRING())
                    .primaryKey("id")
                    .option("bucket", "1")
                    .build(), false);
            FileStoreTable base = (FileStoreTable) catalog.getTable(id);
            // $ro resolves to a ReadOptimizedTable wrapping the base FileStoreTable.
            ReadOptimizedTable roTable = new ReadOptimizedTable(base);

            RecordingPaimonCatalogOps ops = new RecordingPaimonCatalogOps();
            // The sys reload (4-arg sys Identifier) serves the $ro table; the base reload the fix issues
            // for the schema dict (2-arg base Identifier) serves the base FileStoreTable.
            ops.sysTable = roTable;
            ops.table = base;
            // A deserialized $ro handle: sysTableName="ro", forceJni=false (only binlog/audit_log force
            // JNI), transient Table lost so resolveScanTable reloads the ReadOptimizedTable.
            PaimonTableHandle handle = PaimonTableHandle.forSystemTable("db", "t", "ro", false);

            PaimonScanPlanProvider provider = new PaimonScanPlanProvider(PaimonCatalogProperties.of(Collections.emptyMap()), ops);
            Map<String, String> props = provider.getScanNodeProperties(
                    null, handle, Collections.emptyList(), Optional.empty());

            String encoded = props.get("paimon.schema_evolution");
            Assertions.assertNotNull(encoded,
                    "a native $ro read must emit paimon.schema_evolution so BE sets history_schema_info "
                            + "and uses field-id matching; without it BE falls into the name-matching "
                            + "branch and dereferences a null tuple descriptor -> BE SIGSEGV");
            // Decodes to current_schema_id = -1 (latest sentinel) and a non-empty history dictionary,
            // exactly what BE's field-id matcher consumes.
            TFileScanRangeParams params = new TFileScanRangeParams();
            PaimonScanPlanProvider.applySchemaEvolutionParam(params, encoded);
            Assertions.assertTrue(params.isSetHistorySchemaInfo() && !params.getHistorySchemaInfo().isEmpty(),
                    "the $ro schema dict must carry history_schema_info entries");
            Assertions.assertEquals(-1L, params.getCurrentSchemaId(),
                    "the current/target schema id must be the -1 sentinel (legacy parity)");
        }
    }

    @Test
    public void readOptimizedSchemaDictionaryUsesPinnedSourceGeneration(@TempDir Path warehouse)
            throws Exception {
        try (Catalog catalog = new FileSystemCatalog(LocalFileIO.create(),
                new org.apache.paimon.fs.Path(warehouse.toUri()))) {
            catalog.createDatabase("db", false);
            Identifier pinnedId = Identifier.create("db", "pinned");
            catalog.createTable(pinnedId, Schema.newBuilder()
                    .column("pinned_id", DataTypes.INT())
                    .primaryKey("pinned_id")
                    .option("bucket", "1")
                    .build(), false);
            Identifier reloadedId = Identifier.create("db", "reloaded");
            catalog.createTable(reloadedId, Schema.newBuilder()
                    .column("reloaded_id", DataTypes.INT())
                    .primaryKey("reloaded_id")
                    .option("bucket", "1")
                    .build(), false);
            FileStoreTable pinned = (FileStoreTable) catalog.getTable(pinnedId);
            FileStoreTable reloaded = (FileStoreTable) catalog.getTable(reloadedId);

            RecordingPaimonCatalogOps ops = new RecordingPaimonCatalogOps();
            PaimonTableHandle base = new PaimonTableHandle(
                    "db", "t", Collections.emptyList(), Collections.emptyList());
            base.setPaimonTable(pinned);
            PaimonTableHandle ro = (PaimonTableHandle) new PaimonConnectorMetadata(
                    ops, PaimonCatalogProperties.of(Collections.emptyMap()), new RecordingConnectorContext())
                    .getSysTableHandle(null, base, "ro").orElseThrow(AssertionError::new);
            ops.table = reloaded;

            Map<String, String> props = new PaimonScanPlanProvider(PaimonCatalogProperties.of(Collections.emptyMap()), ops)
                    .getScanNodeProperties(null, ro, Collections.emptyList(), Optional.empty());
            TFileScanRangeParams params = new TFileScanRangeParams();
            PaimonScanPlanProvider.applySchemaEvolutionParam(
                    params, props.get("paimon.schema_evolution"));
            String currentName = params.getHistorySchemaInfo().get(0)
                    .getRootField().getFields().get(0).getFieldPtr().getName();

            Assertions.assertEquals("pinned_id", currentName,
                    "$ro splits and schema dictionary must come from the same pinned generation");
        }
    }

    @Test
    public void readOptimizedSchemaDictionaryUsesOptionSelectedSnapshot(@TempDir Path warehouse)
            throws Exception {
        try (Catalog catalog = new FileSystemCatalog(LocalFileIO.create(),
                new org.apache.paimon.fs.Path(warehouse.toUri()))) {
            catalog.createDatabase("db", false);
            Identifier id = Identifier.create("db", "t");
            catalog.createTable(id, Schema.newBuilder()
                    .column("id", DataTypes.INT())
                    .column("old_name", DataTypes.STRING())
                    .primaryKey("id")
                    .option("bucket", "1")
                    .build(), false);
            FileStoreTable firstGeneration = (FileStoreTable) catalog.getTable(id);
            BatchWriteBuilder writeBuilder = firstGeneration.newBatchWriteBuilder();
            try (BatchTableWrite write = writeBuilder.newWrite()) {
                write.write(GenericRow.of(1, BinaryString.fromString("v")));
                List<CommitMessage> messages = write.prepareCommit();
                try (BatchTableCommit commit = writeBuilder.newCommit()) {
                    commit.commit(messages);
                }
            }
            long oldSnapshotId = firstGeneration.latestSnapshot().orElseThrow(AssertionError::new).id();
            new FileSystemSchemaManager(firstGeneration.fileIO(), firstGeneration.location())
                    .commitChanges(SchemaChange.renameColumn("old_name", "new_name"));
            FileStoreTable latestGeneration = (FileStoreTable) catalog.getTable(id);

            RecordingPaimonCatalogOps ops = new RecordingPaimonCatalogOps();
            PaimonTableHandle base = new PaimonTableHandle(
                    "db", "t", Collections.emptyList(), Collections.emptyList());
            base.setPaimonTable(latestGeneration);
            PaimonTableHandle ro = (PaimonTableHandle) new PaimonConnectorMetadata(
                    ops, PaimonCatalogProperties.of(Collections.emptyMap()), new RecordingConnectorContext())
                    .getSysTableHandle(null, base, "ro").orElseThrow(AssertionError::new);
            ro = ro.withScanOptions(PaimonScanParams.markAsOptions(Collections.singletonMap(
                    CoreOptions.SCAN_SNAPSHOT_ID.key(), String.valueOf(oldSnapshotId))));

            Map<String, String> props = new PaimonScanPlanProvider(PaimonCatalogProperties.of(Collections.emptyMap()), ops)
                    .getScanNodeProperties(null, ro,
                            Collections.singletonList(new PaimonColumnHandle("old_name", 1)),
                            Optional.empty());
            TFileScanRangeParams params = new TFileScanRangeParams();
            PaimonScanPlanProvider.applySchemaEvolutionParam(
                    params, props.get("paimon.schema_evolution"));
            String currentName = params.getHistorySchemaInfo().get(0)
                    .getRootField().getFields().get(0).getFieldPtr().getName();

            Assertions.assertEquals("old_name", currentName,
                    "$ro schema dictionary must describe the same option-selected snapshot as its splits");
        }
    }

    @Test
    public void resolveTableUsesTransientWithoutReload() {
        RecordingPaimonCatalogOps ops = new RecordingPaimonCatalogOps();
        FakePaimonTable table = new FakePaimonTable(
                "t1",
                rowType("id", "name"),
                Collections.emptyList(),
                Collections.emptyList());
        PaimonTableHandle handle = new PaimonTableHandle(
                "db1", "t1", Collections.emptyList(), Collections.emptyList());
        handle.setPaimonTable(table);

        PaimonScanPlanProvider provider = new PaimonScanPlanProvider(PaimonCatalogProperties.of(Collections.emptyMap()), ops);
        Table resolved = provider.resolveTable(handle);

        // WHY: the fast path — when the transient Table is already present, resolveTable must use it
        // and NOT make a redundant remote getTable call. MUTATION: always reloading would record a
        // getTable entry -> red. This pins the reload as a fallback, not the default.
        Assertions.assertSame(table, resolved);
        Assertions.assertTrue(ops.log.isEmpty(),
                "with a present transient table, no remote getTable reload must happen");
    }

    // ---------------------------------------------------------------------
    // FIX-CPP-READER — split serialization format must match the BE reader
    // ---------------------------------------------------------------------

    /** FE Java-serde leg, byte-identical to PaimonScanPlanProvider.encodeObjectToString (private). */
    private static String feJavaEncode(Object obj) throws Exception {
        byte[] bytes = InstantiationUtil.serializeObject(obj);
        return new String(Base64.getEncoder().encode(bytes), StandardCharsets.UTF_8);
    }

    /**
     * Builds a REAL paimon {@link DataSplit} offline: a local FileSystemCatalog over LocalFileIO
     * under the @TempDir warehouse, a real keyed table, two committed rows, then plan().splits().
     * (Same local-catalog recipe proven by PaimonTableSerdeRoundTripTest; this adds the write step.)
     */
    private static DataSplit buildRealDataSplit(Path warehouse) throws Exception {
        try (Catalog catalog = new FileSystemCatalog(LocalFileIO.create(),
                new org.apache.paimon.fs.Path(warehouse.toUri()))) {
            catalog.createDatabase("db", false);
            Identifier id = Identifier.create("db", "t");
            catalog.createTable(id, Schema.newBuilder()
                    .column("id", DataTypes.INT())
                    .column("val", DataTypes.BIGINT())
                    .primaryKey("id")
                    .option("bucket", "1")
                    .build(), false);
            Table table = catalog.getTable(id);

            BatchWriteBuilder wb = table.newBatchWriteBuilder();
            try (BatchTableWrite write = wb.newWrite()) {
                write.write(GenericRow.of(1, 100L));
                write.write(GenericRow.of(2, 200L));
                List<CommitMessage> messages = write.prepareCommit();
                try (BatchTableCommit commit = wb.newCommit()) {
                    commit.commit(messages);
                }
            }

            for (Split s : table.newReadBuilder().newScan().plan().splits()) {
                if (s instanceof DataSplit) {
                    return (DataSplit) s;
                }
            }
            throw new IllegalStateException("test fixture produced no DataSplit");
        }
    }

    /** The native binary split encoding (DataSplit.serialize + Base64), which is not used by JNI. */
    private static String nativeBinaryEncode(DataSplit dataSplit) throws Exception {
        java.io.ByteArrayOutputStream baos = new java.io.ByteArrayOutputStream();
        dataSplit.serialize(new org.apache.paimon.io.DataOutputViewStreamWrapper(baos));
        return Base64.getEncoder().encodeToString(baos.toByteArray());
    }

    @Test
    public void encodeSplitAlwaysUsesJavaSerializationForDataSplit(@TempDir Path warehouse) throws Exception {
        DataSplit dataSplit = buildRealDataSplit(warehouse);

        // The JNI split wire format is Java object serialization, which PaimonJniScanner deserializes.
        String wire = PaimonScanPlanProvider.encodeSplit(dataSplit);
        Assertions.assertEquals(feJavaEncode(dataSplit), wire,
                "a DataSplit must be Java-object-serialized byte-for-byte (the Java JNI reader's format)");
        Assertions.assertNotEquals(nativeBinaryEncode(dataSplit), wire,
                "FE must not emit the native binary split format for a JNI range");

        // Sanity-check that the negative reference decodes through Paimon's native deserializer.
        byte[] nativeBytes = Base64.getDecoder().decode(
                nativeBinaryEncode(dataSplit).getBytes(StandardCharsets.UTF_8));
        Assertions.assertEquals(dataSplit, DataSplit.deserialize(
                        new DataInputViewStreamWrapper(new ByteArrayInputStream(nativeBytes))),
                "precondition: nativeBinaryEncode really is the paimon::Split::Deserialize format");
    }

    /** A non-DataSplit Split used to verify the Java serialization route. */
    private static final class NonDataSplitStub implements Split {
        private static final long serialVersionUID = 1L;

        @Override
        public long rowCount() {
            return 0;
        }

        @Override
        public OptionalLong mergedRowCount() {
            return OptionalLong.empty();
        }
    }

    @Test
    public void nonDataSplitStaysJavaSerialized() throws Exception {
        NonDataSplitStub stub = new NonDataSplitStub();

        // WHY: system splits (the nonDataSplits loop) and the no-raw-file JNI fallback are not DataSplits and
        // have no native form at all, so Java object serialization is the only possible encoding for them.
        // MUTATION: any format switch keyed off the split type -> red.
        Assertions.assertEquals(feJavaEncode(stub),
                PaimonScanPlanProvider.encodeSplit(stub),
                "a non-DataSplit must be Java-object-serialized");
    }

    @Test
    public void countPushdownSplitDetectedOnlyWhenAggCountAndMergedCountAvailable(
            @TempDir Path warehouse) throws Exception {
        // FIX-COUNT-PUSHDOWN (M-2): a freshly written PK-table split has a precomputed merged
        // (post-merge / post-deletion-vector) row count, so a COUNT(*) over it can be served from
        // metadata instead of materializing rows.
        DataSplit dataSplit = buildRealDataSplit(warehouse);
        Assertions.assertTrue(dataSplit.mergedRowCount().isPresent(),
                "precondition: a freshly written PK split has a precomputed merged row count");
        Assertions.assertEquals(2L, dataSplit.mergedRowCount().getAsLong(), "two rows were written");

        // WHY: the count branch must fire ONLY when BOTH the agg is COUNT (countPushdown) AND the SDK
        // precomputed the post-merge count — mirrors legacy `applyCountPushdown &&
        // dataSplit.mergedRowCount().isPresent()`. MUTATION: dropping `countPushdown &&` (or hard-coding
        // the helper to false) -> one of these two assertions flips -> red.
        Assertions.assertTrue(PaimonScanPlanProvider.isCountPushdownSplit(true, dataSplit),
                "a count query over a split with a precomputed merged count must push the count down");
        Assertions.assertFalse(PaimonScanPlanProvider.isCountPushdownSplit(false, dataSplit),
                "without count pushdown a split must take the normal scan path, never the count branch");
    }

    @Test
    public void countPushdownCollapsesMultipleSplitsToOneRangeBearingSummedTotal(
            @TempDir Path warehouse) throws Exception {
        // A PARTITIONED PK table with TWO partitions of DIFFERENT row counts (pt=1 -> 2 rows, pt=2 ->
        // 3 rows) yields TWO count-eligible DataSplits with ASYMMETRIC mergedRowCounts (2 and 3). This
        // is deliberately multi-split with asymmetric counts so the test pins BOTH halves of the fix's
        // collapse-to-one (design D-054): (a) collapse N->1 — exactly ONE range despite >=2 eligible
        // splits, and (b) cross-split summation — the one range carries 2+3=5, a total NOT reachable
        // from any single split (so first-split-only / last-split-wins / per-split-emit all go red).
        // (A single-split fixture would make these assertions degenerate — sum==first==last for N=1.)
        try (Catalog catalog = new FileSystemCatalog(LocalFileIO.create(),
                new org.apache.paimon.fs.Path(warehouse.toUri()))) {
            catalog.createDatabase("db", false);
            Identifier id = Identifier.create("db", "t");
            catalog.createTable(id, Schema.newBuilder()
                    .column("pt", DataTypes.INT())
                    .column("id", DataTypes.INT())
                    .column("val", DataTypes.BIGINT())
                    .partitionKeys("pt")
                    .primaryKey("pt", "id")
                    .option("bucket", "1")
                    .build(), false);
            Table table = catalog.getTable(id);
            BatchWriteBuilder wb = table.newBatchWriteBuilder();
            try (BatchTableWrite write = wb.newWrite()) {
                write.write(GenericRow.of(1, 1, 100L));        // pt=1: 2 rows
                write.write(GenericRow.of(1, 2, 200L));
                write.write(GenericRow.of(2, 1, 300L));        // pt=2: 3 rows
                write.write(GenericRow.of(2, 2, 400L));
                write.write(GenericRow.of(2, 3, 500L));
                List<CommitMessage> messages = write.prepareCommit();
                try (BatchTableCommit commit = wb.newCommit()) {
                    commit.commit(messages);
                }
            }

            RecordingPaimonCatalogOps ops = new RecordingPaimonCatalogOps();
            ops.table = table;
            PaimonScanPlanProvider provider = new PaimonScanPlanProvider(PaimonCatalogProperties.of(Collections.emptyMap()), ops);
            PaimonTableHandle handle = new PaimonTableHandle(
                    "db", "t", Collections.emptyList(), Collections.emptyList());
            ConnectorSession session = sessionWithProps(Collections.emptyMap());
            List<ConnectorColumnHandle> noColumns = Collections.emptyList();

            // Precondition: the read plan really does produce >=2 count-eligible DataSplits (else the
            // collapse assertion below would be degenerate). This guards the fixture itself.
            int eligibleSplits = 0;
            for (Split s : table.newReadBuilder().newScan().plan().splits()) {
                if (s instanceof DataSplit
                        && PaimonScanPlanProvider.isCountPushdownSplit(true, (DataSplit) s)) {
                    ++eligibleSplits;
                }
            }
            Assertions.assertTrue(eligibleSplits >= 2,
                    "fixture precondition: two partitions must yield >=2 count-eligible splits, got "
                            + eligibleSplits);

            // count pushdown ON: collapse-to-one — exactly ONE range carrying the SUMMED total (5).
            // MUTATION (collapse): per-split emit -> >=2 ranges carry row_count -> countRanges!=1 -> red.
            // MUTATION (sum): `countSum = split.mergedRowCount()` (first/last-wins instead of +=) -> "2"
            // or "3" instead of "5" -> red. So both halves of design D-054 are pinned.
            List<ConnectorScanRange> withCount = provider.planScan(session,
                    ConnectorScanRequest.builder(handle, noColumns)
                    .countPushdown(true).build());
            int countRanges = 0;
            String emittedCount = null;
            for (ConnectorScanRange r : withCount) {
                String v = r.getProperties().get("paimon.row_count");
                if (v != null) {
                    ++countRanges;
                    emittedCount = v;
                }
            }
            Assertions.assertEquals(1, countRanges,
                    "count pushdown must collapse >=2 eligible splits into exactly ONE count range");
            Assertions.assertEquals("5", emittedCount,
                    "the single count range must carry the cross-split SUM (2 + 3 = 5), "
                            + "a total unreachable from any single split");

            // Both partitions match. A residual still needs their rows even if COUNT was requested.
            ConnectorExpression filter = new ConnectorComparison(ConnectorComparison.Operator.GT,
                    new ConnectorColumnRef("val", ConnectorType.of("BIGINT")), ConnectorLiteral.ofLong(100));
            List<ConnectorScanRange> filtered = provider.planScan(session,
                    ConnectorScanRequest.builder(handle, noColumns).filter(Optional.of(filter))
                            .countPushdown(true).build());
            Assertions.assertTrue(filtered.size() >= 2);
            Assertions.assertTrue(filtered.stream().noneMatch(r -> r.getProperties().containsKey("paimon.row_count")));

            // count pushdown OFF: no range may carry a pushed-down row count (normal scan; BE counts).
            // MUTATION: emitting row_count regardless of the flag -> red.
            List<ConnectorScanRange> withoutCount = provider.planScan(session,
                    ConnectorScanRequest.builder(handle, noColumns)
                    .countPushdown(false).build());
            for (ConnectorScanRange r : withoutCount) {
                Assertions.assertFalse(r.getProperties().containsKey("paimon.row_count"),
                        "without count pushdown no range may carry a pushed-down row count");
            }
        }
    }

    @Test
    public void jniAndCountRangesCarryRealFileFormatNotJni(@TempDir Path warehouse) throws Exception {
        // FIX-JNI-FILE-FORMAT (P7-1): a JNI-serialized split (the default reader path AND the COUNT(*)
        // collapse range) must emit the REAL data-file format in fileDesc.file_format, NOT "jni". JNI
        // routing is gated by the paimon.split property, NOT this string. The table is
        // created with explicit file.format=orc so the asserted value is the table option (distinct from
        // the "parquet" fallback) — proving the real option is read, not a constant.
        try (Catalog catalog = new FileSystemCatalog(LocalFileIO.create(),
                new org.apache.paimon.fs.Path(warehouse.toUri()))) {
            catalog.createDatabase("db", false);
            Identifier id = Identifier.create("db", "t");
            catalog.createTable(id, Schema.newBuilder()
                    .column("pt", DataTypes.INT())
                    .column("id", DataTypes.INT())
                    .column("val", DataTypes.BIGINT())
                    .partitionKeys("pt")
                    .primaryKey("pt", "id")
                    .option("bucket", "1")
                    .option("file.format", "orc")
                    .build(), false);
            Table table = catalog.getTable(id);
            BatchWriteBuilder wb = table.newBatchWriteBuilder();
            try (BatchTableWrite write = wb.newWrite()) {
                write.write(GenericRow.of(1, 1, 100L));
                write.write(GenericRow.of(1, 2, 200L));
                List<CommitMessage> messages = write.prepareCommit();
                try (BatchTableCommit commit = wb.newCommit()) {
                    commit.commit(messages);
                }
            }

            RecordingPaimonCatalogOps ops = new RecordingPaimonCatalogOps();
            ops.table = table;
            PaimonScanPlanProvider provider = new PaimonScanPlanProvider(PaimonCatalogProperties.of(Collections.emptyMap()), ops);
            PaimonTableHandle handle = new PaimonTableHandle(
                    "db", "t", Collections.emptyList(), Collections.emptyList());
            List<ConnectorColumnHandle> noColumns = Collections.emptyList();

            // (a) JNI data range: force_jni_scanner=true routes the native-eligible ORC split to JNI
            // (buildJniScanRange). Its file_format must be the table's "orc", not "jni".
            ConnectorSession forceJni = sessionWithProps(
                    Collections.singletonMap("force_jni_scanner", "true"));
            List<ConnectorScanRange> jniRanges = provider.planScan(forceJni,
                    ConnectorScanRequest.builder(handle, noColumns)
                    .countPushdown(false).build());
            Assertions.assertFalse(jniRanges.isEmpty(), "force_jni scan must emit >=1 JNI range");
            for (ConnectorScanRange r : jniRanges) {
                Assertions.assertTrue(r.getProperties().containsKey("paimon.split"),
                        "force_jni_scanner=true must route the split to the JNI path");
                // MUTATION: buildJniScanRange .fileFormat("jni") -> not "orc" -> red.
                Assertions.assertEquals("orc", ((PaimonScanRange) r).getFileFormat(),
                        "a JNI range must carry the real data-file format, not \"jni\"");
            }

            // (b) COUNT(*) collapse range (buildCountRange): same real-format requirement; also pins that
            // defaultFileFormat is threaded into buildCountRange's new parameter from the call site.
            ConnectorSession plain = sessionWithProps(Collections.emptyMap());
            List<ConnectorScanRange> countRanges = provider.planScan(plain,
                    ConnectorScanRequest.builder(handle, noColumns)
                    .countPushdown(true).build());
            PaimonScanRange countRange = null;
            for (ConnectorScanRange r : countRanges) {
                if (r.getProperties().containsKey("paimon.row_count")) {
                    countRange = (PaimonScanRange) r;
                }
            }
            Assertions.assertNotNull(countRange, "count pushdown must emit a collapsed count range");
            // MUTATION: buildCountRange .fileFormat("jni"), or dropping the threaded defaultFileFormat -> red.
            Assertions.assertEquals("orc", countRange.getFileFormat(),
                    "the COUNT(*) collapse range must carry the real data-file format, not \"jni\"");
        }
    }

    @Test
    public void jniAndCountRangesUseFileSuffixNotAlteredTableDefault(@TempDir Path warehouse) throws Exception {
        // FIX-L11: the JNI-serialized split (default reader path) and the COUNT(*) collapse range must derive
        // file_format from the split's FIRST data-file SUFFIX (legacy PaimonScanNode.getFileFormat(getPathString)
        // -> dataSplitFileFormat), NOT the table-level file.format option. These DIVERGE for an altered /
        // mixed-format table: the option is changed to parquet while historical data files remain .orc. HEAD
        // regressed to emitting the bare table default, which would describe those files incorrectly.
        // WHY it matters: unlike jniAndCountRangesCarryRealFileFormatNotJni (where the
        // table default == the .orc suffix, so it cannot distinguish default from suffix), this test forces a
        // mismatch and thus is the one that actually goes RED if the emission points revert to defaultFileFormat.
        try (Catalog catalog = new FileSystemCatalog(LocalFileIO.create(),
                new org.apache.paimon.fs.Path(warehouse.toUri()))) {
            catalog.createDatabase("db", false);
            Identifier id = Identifier.create("db", "t");
            catalog.createTable(id, Schema.newBuilder()
                    .column("pt", DataTypes.INT())
                    .column("id", DataTypes.INT())
                    .column("val", DataTypes.BIGINT())
                    .partitionKeys("pt")
                    .primaryKey("pt", "id")
                    .option("bucket", "1")
                    .option("file.format", "orc")   // on-disk data files are written as .orc
                    .build(), false);
            Table table = catalog.getTable(id);
            BatchWriteBuilder wb = table.newBatchWriteBuilder();
            try (BatchTableWrite write = wb.newWrite()) {
                write.write(GenericRow.of(1, 1, 100L));
                write.write(GenericRow.of(1, 2, 200L));
                List<CommitMessage> messages = write.prepareCommit();
                try (BatchTableCommit commit = wb.newCommit()) {
                    commit.commit(messages);
                }
            }

            // Overlay file.format=parquet as a dynamic option: the table now REPORTS parquet as its default
            // (the connector reads table.options().file.format at plan time), while the committed data files
            // stay .orc. copy() overlays read-time options only; it does NOT rewrite the on-disk files, and
            // reads still decode each file by its own recorded format.
            Table altered = table.copy(Collections.singletonMap("file.format", "parquet"));
            Assertions.assertEquals("parquet", altered.options().get("file.format"),
                    "precondition: the altered table default must be parquet (distinct from the .orc files)");

            RecordingPaimonCatalogOps ops = new RecordingPaimonCatalogOps();
            ops.table = altered;
            PaimonScanPlanProvider provider = new PaimonScanPlanProvider(PaimonCatalogProperties.of(Collections.emptyMap()), ops);
            PaimonTableHandle handle = new PaimonTableHandle(
                    "db", "t", Collections.emptyList(), Collections.emptyList());
            List<ConnectorColumnHandle> noColumns = Collections.emptyList();

            // (a) JNI data range: force_jni routes the .orc split to buildJniScanRange. Its file_format must be
            // "orc" (the real data-file suffix), NOT "parquet" (the altered table default).
            ConnectorSession forceJni = sessionWithProps(
                    Collections.singletonMap("force_jni_scanner", "true"));
            List<ConnectorScanRange> jniRanges = provider.planScan(forceJni,
                    ConnectorScanRequest.builder(handle, noColumns)
                    .countPushdown(false).build());
            Assertions.assertFalse(jniRanges.isEmpty(), "force_jni scan must emit >=1 JNI range");
            for (ConnectorScanRange r : jniRanges) {
                Assertions.assertTrue(r.getProperties().containsKey("paimon.split"),
                        "force_jni_scanner=true must route the split to the JNI path");
                // MUTATION: buildJniScanRange .fileFormat(defaultFileFormat) -> "parquet" -> red.
                Assertions.assertEquals("orc", ((PaimonScanRange) r).getFileFormat(),
                        "a JNI range must carry the real data-file suffix (orc), not the altered table default");
            }

            // (b) COUNT(*) collapse range (buildCountRange): same suffix-over-default requirement.
            ConnectorSession plain = sessionWithProps(Collections.emptyMap());
            List<ConnectorScanRange> countRanges = provider.planScan(plain,
                    ConnectorScanRequest.builder(handle, noColumns)
                    .countPushdown(true).build());
            PaimonScanRange countRange = null;
            for (ConnectorScanRange r : countRanges) {
                if (r.getProperties().containsKey("paimon.row_count")) {
                    countRange = (PaimonScanRange) r;
                }
            }
            Assertions.assertNotNull(countRange, "count pushdown must emit a collapsed count range");
            // MUTATION: buildCountRange .fileFormat(defaultFileFormat) -> "parquet" -> red.
            Assertions.assertEquals("orc", countRange.getFileFormat(),
                    "the COUNT(*) collapse range must carry the real data-file suffix (orc), not the altered default");
        }
    }

    // ---- FIX-L14: ignore_split_type escape hatch ----

    @Test
    public void ignoreJniDropsForcedJniSplit(@TempDir Path warehouse) throws Exception {
        // FIX-L14: force_jni routes the DataSplit to the JNI arm; ignore_split_type=IGNORE_JNI must then drop
        // it (legacy PaimonScanNode.getSplits:483). MUTATION: not honoring IGNORE_JNI -> the JNI range is
        // still emitted -> red.
        try (Catalog catalog = new FileSystemCatalog(LocalFileIO.create(),
                new org.apache.paimon.fs.Path(warehouse.toUri()))) {
            catalog.createDatabase("db", false);
            Identifier id = Identifier.create("db", "t");
            catalog.createTable(id, Schema.newBuilder()
                    .column("id", DataTypes.INT())
                    .column("val", DataTypes.BIGINT())
                    .primaryKey("id")
                    .option("bucket", "1")
                    .build(), false);
            Table table = catalog.getTable(id);
            BatchWriteBuilder wb = table.newBatchWriteBuilder();
            try (BatchTableWrite write = wb.newWrite()) {
                write.write(GenericRow.of(1, 100L));
                write.write(GenericRow.of(2, 200L));
                List<CommitMessage> messages = write.prepareCommit();
                try (BatchTableCommit commit = wb.newCommit()) {
                    commit.commit(messages);
                }
            }

            RecordingPaimonCatalogOps ops = new RecordingPaimonCatalogOps();
            ops.table = table;
            PaimonScanPlanProvider provider = new PaimonScanPlanProvider(PaimonCatalogProperties.of(Collections.emptyMap()), ops);
            PaimonTableHandle handle = new PaimonTableHandle(
                    "db", "t", Collections.emptyList(), Collections.emptyList());
            List<ConnectorColumnHandle> noColumns = Collections.emptyList();

            // Baseline: force_jni alone emits a JNI range.
            List<ConnectorScanRange> baseline = provider.planScan(
                    sessionWithProps(Collections.singletonMap("force_jni_scanner", "true")),
                    ConnectorScanRequest.builder(handle, noColumns)
                    .countPushdown(false).build());
            Assertions.assertFalse(baseline.isEmpty(), "force_jni alone must emit >=1 JNI range (baseline)");

            // force_jni + IGNORE_JNI: the JNI split is dropped (2-entry props map).
            Map<String, String> props = new HashMap<>();
            props.put("force_jni_scanner", "true");
            props.put("ignore_split_type", "IGNORE_JNI");
            List<ConnectorScanRange> ignored = provider.planScan(sessionWithProps(props),
                    ConnectorScanRequest.builder(handle, noColumns)
                    .build());
            Assertions.assertTrue(ignored.isEmpty(),
                    "ignore_split_type=IGNORE_JNI must drop the forced-JNI DataSplit");
        }
    }

    @Test
    public void ignoreJniDropsVariantSplitBeforeCompatibilityCheck(@TempDir Path warehouse) throws Exception {
        try (Catalog catalog = new FileSystemCatalog(LocalFileIO.create(),
                new org.apache.paimon.fs.Path(warehouse.toUri()))) {
            catalog.createDatabase("db", false);
            Identifier id = Identifier.create("db", "t");
            catalog.createTable(id, Schema.newBuilder()
                    .column("id", DataTypes.INT())
                    .column("payload", DataTypes.BIGINT())
                    .option("bucket", "-1")
                    .option("file.format", "orc")
                    .build(), false);
            Table storageTable = catalog.getTable(id);
            BatchWriteBuilder wb = storageTable.newBatchWriteBuilder();
            try (BatchTableWrite write = wb.newWrite()) {
                write.write(GenericRow.of(1, 100L));
                List<CommitMessage> messages = write.prepareCommit();
                try (BatchTableCommit commit = wb.newCommit()) {
                    commit.commit(messages);
                }
            }

            RowType variantRowType = RowType.builder()
                    .field("id", DataTypes.INT())
                    .field("payload", new org.apache.paimon.types.VariantType())
                    .build();
            // The local Paimon test writer cannot materialize Variant values. Keep its real ORC
            // split while overriding only the planning schema so this test reaches Doris routing.
            Table planningTable = (Table) Proxy.newProxyInstance(
                    Table.class.getClassLoader(), new Class<?>[] {Table.class}, (proxy, method, args) -> {
                        if ("rowType".equals(method.getName())) {
                            return variantRowType;
                        }
                        if ("copy".equals(method.getName())) {
                            return proxy;
                        }
                        try {
                            return method.invoke(storageTable, args);
                        } catch (java.lang.reflect.InvocationTargetException e) {
                            throw e.getCause();
                        }
                    });

            RecordingPaimonCatalogOps ops = new RecordingPaimonCatalogOps();
            ops.table = planningTable;
            PaimonScanPlanProvider provider = new PaimonScanPlanProvider(
                    PaimonCatalogProperties.of(Collections.emptyMap()), ops);
            PaimonTableHandle handle = new PaimonTableHandle(
                    "db", "t", Collections.emptyList(), Collections.emptyList());
            ConnectorSession session = sessionWithProps(
                    Collections.singletonMap("ignore_split_type", "IGNORE_JNI"));

            List<ConnectorScanRange> ranges = provider.planScan(session,
                    ConnectorScanRequest.builder(handle,
                            Collections.singletonList(new PaimonColumnHandle("payload", 1)))
                    .build());

            // IGNORE_JNI is a planning escape hatch: a discarded JNI-only split must not be
            // rejected for lacking a Variant carrier that will never be instantiated.
            Assertions.assertTrue(ranges.isEmpty(),
                    "ignored JNI Variant splits must be dropped before compatibility validation");

            // Set the serialized force-JNI hint directly to cover the earlier system-table fence
            // without requiring a live Paimon system-table implementation in this routing test.
            PaimonTableHandle forcedHandle = new PaimonTableHandle(
                    "db", "t", Collections.emptyList(), Collections.emptyList(), null, true);
            List<ConnectorScanRange> forcedRanges = provider.planScan(session,
                    ConnectorScanRequest.builder(forcedHandle,
                            Collections.singletonList(new PaimonColumnHandle("payload", 1)))
                    .build());
            Assertions.assertTrue(forcedRanges.isEmpty(),
                    "ignored force-JNI Variant scans must bypass the system-table carrier fence");
        }
    }

    @Test
    public void oldOrcFileWithoutPhysicalVariantUsesNativeReaderAfterVariantEvolution(
            @TempDir Path warehouse) throws Exception {
        try (Catalog catalog = new FileSystemCatalog(LocalFileIO.create(),
                new org.apache.paimon.fs.Path(warehouse.toUri()))) {
            catalog.createDatabase("db", false);
            Identifier id = Identifier.create("db", "t");
            catalog.createTable(id, Schema.newBuilder()
                    .column("id", DataTypes.INT())
                    .column("payload", DataTypes.BIGINT())
                    .option("bucket", "-1")
                    .option("file.format", "orc")
                    .build(), false);
            FileStoreTable storageTable = (FileStoreTable) catalog.getTable(id);
            BatchWriteBuilder wb = storageTable.newBatchWriteBuilder();
            try (BatchTableWrite write = wb.newWrite()) {
                write.write(GenericRow.of(1, 100L));
                List<CommitMessage> messages = write.prepareCommit();
                try (BatchTableCommit commit = wb.newCommit()) {
                    commit.commit(messages);
                }
            }

            RowType variantRowType = RowType.builder()
                    .field("id", DataTypes.INT())
                    .field("payload", new org.apache.paimon.types.VariantType())
                    .build();
            FileStoreTable planningTable = (FileStoreTable) Proxy.newProxyInstance(
                    FileStoreTable.class.getClassLoader(), new Class<?>[] {FileStoreTable.class},
                    (proxy, method, args) -> {
                        if ("rowType".equals(method.getName())) {
                            return variantRowType;
                        }
                        if ("copy".equals(method.getName())) {
                            return proxy;
                        }
                        try {
                            return method.invoke(storageTable, args);
                        } catch (java.lang.reflect.InvocationTargetException e) {
                            throw e.getCause();
                        }
                    });

            RecordingPaimonCatalogOps ops = new RecordingPaimonCatalogOps();
            ops.table = planningTable;
            PaimonScanPlanProvider provider = new PaimonScanPlanProvider(
                    PaimonCatalogProperties.of(Collections.emptyMap()), ops);
            PaimonTableHandle handle = new PaimonTableHandle(
                    "db", "t", Collections.emptyList(), Collections.emptyList());

            List<ConnectorScanRange> ranges = provider.planScan(sessionWithProps(Collections.emptyMap()),
                    ConnectorScanRequest.builder(handle,
                            Collections.singletonList(new PaimonColumnHandle("payload", 1)))
                    .build());

            Assertions.assertFalse(ranges.isEmpty(),
                    "an old ORC file without a physical Variant field remains native-readable");
            Assertions.assertTrue(ranges.stream()
                            .noneMatch(range -> range.getProperties().containsKey("paimon.split")),
                    "the historical schema must keep the old ORC file on the native path");
        }
    }

    @Test
    public void readOptimizedOldOrcFileUsesPinnedBaseSchemaAfterVariantEvolution(
            @TempDir Path warehouse) throws Exception {
        try (Catalog catalog = new FileSystemCatalog(LocalFileIO.create(),
                new org.apache.paimon.fs.Path(warehouse.toUri()))) {
            catalog.createDatabase("db", false);
            Identifier id = Identifier.create("db", "t");
            catalog.createTable(id, Schema.newBuilder()
                    .column("id", DataTypes.INT())
                    .option("bucket", "-1")
                    .option("file.format", "orc")
                    .build(), false);
            FileStoreTable storageTable = (FileStoreTable) catalog.getTable(id);
            BatchWriteBuilder wb = storageTable.newBatchWriteBuilder();
            try (BatchTableWrite write = wb.newWrite()) {
                write.write(GenericRow.of(1));
                List<CommitMessage> messages = write.prepareCommit();
                try (BatchTableCommit commit = wb.newCommit()) {
                    commit.commit(messages);
                }
            }

            // Simulate the pinned current generation after adding a nullable Variant field while
            // retaining the real schema dictionary and ORC file from the previous generation.
            RowType variantRowType = RowType.builder()
                    .field("id", DataTypes.INT())
                    .field("payload", new org.apache.paimon.types.VariantType())
                    .build();
            FileStoreTable pinnedBase = (FileStoreTable) Proxy.newProxyInstance(
                    FileStoreTable.class.getClassLoader(), new Class<?>[] {FileStoreTable.class},
                    (proxy, method, args) -> {
                        if ("rowType".equals(method.getName())) {
                            return variantRowType;
                        }
                        if ("copy".equals(method.getName())) {
                            return proxy;
                        }
                        try {
                            return method.invoke(storageTable, args);
                        } catch (java.lang.reflect.InvocationTargetException e) {
                            throw e.getCause();
                        }
                    });
            ReadOptimizedTable roTable = new ReadOptimizedTable(pinnedBase);
            PaimonTableHandle handle = PaimonTableHandle.forSystemTable("db", "t", "ro", false);
            handle.setPaimonTable(roTable);
            handle.setSysBaseTable(pinnedBase);

            PaimonScanPlanProvider provider = new PaimonScanPlanProvider(
                    PaimonCatalogProperties.of(Collections.emptyMap()),
                    new RecordingPaimonCatalogOps());
            List<ConnectorScanRange> ranges = provider.planScan(
                    sessionWithProps(Collections.emptyMap()),
                    ConnectorScanRequest.builder(handle,
                            Collections.singletonList(new PaimonColumnHandle("payload", 1)))
                            .build());

            Assertions.assertFalse(ranges.isEmpty());
            Assertions.assertTrue(ranges.stream()
                            .noneMatch(range -> range.getProperties().containsKey("paimon.split")),
                    "$ro historical ORC files without physical Variant must remain native-readable");
        }
    }

    @Test
    public void ignoreNativeLimitKeepsLaterJniSplit(@TempDir Path warehouse) throws Exception {
        try (Catalog catalog = new FileSystemCatalog(LocalFileIO.create(),
                new org.apache.paimon.fs.Path(warehouse.toUri()))) {
            catalog.createDatabase("db", false);
            Identifier id = Identifier.create("db", "mixed_limit");
            catalog.createTable(id, Schema.newBuilder()
                    .column("id", DataTypes.INT())
                    .column("pt", DataTypes.INT())
                    .partitionKeys("pt")
                    .option("bucket", "-1")
                    .option("file.format", "avro")
                    .build(), false);
            Table avroTable = catalog.getTable(id);
            BatchWriteBuilder avroWriteBuilder = avroTable.newBatchWriteBuilder();
            try (BatchTableWrite write = avroWriteBuilder.newWrite()) {
                write.write(GenericRow.of(1, 1));
                List<CommitMessage> messages = write.prepareCommit();
                try (BatchTableCommit commit = avroWriteBuilder.newCommit()) {
                    commit.commit(messages);
                }
            }

            catalog.alterTable(id, SchemaChange.setOption("file.format", "csv"), false);
            // CSV must stay on JNI without depending on native Hadoop compression libraries.
            catalog.alterTable(id, SchemaChange.setOption("file.compression", "none"), false);
            Table mixedTable = catalog.getTable(id);
            BatchWriteBuilder csvWriteBuilder = mixedTable.newBatchWriteBuilder();
            try (BatchTableWrite write = csvWriteBuilder.newWrite()) {
                write.write(GenericRow.of(2, 2));
                List<CommitMessage> messages = write.prepareCommit();
                try (BatchTableCommit commit = csvWriteBuilder.newCommit()) {
                    commit.commit(messages);
                }
            }

            List<Split> plannedSplits = mixedTable.newReadBuilder().newScan().plan().splits();
            Assertions.assertEquals(2, plannedSplits.size(),
                    "fixture must plan one split for each file format");
            Assertions.assertEquals("avro", firstRawFileFormat(plannedSplits.get(0)),
                    "the native split must be first so an unsafe LIMIT 1 would retain only it");
            Assertions.assertEquals("csv", firstRawFileFormat(plannedSplits.get(1)),
                    "the later split must require the JNI reader");

            RecordingPaimonCatalogOps ops = new RecordingPaimonCatalogOps();
            ops.table = mixedTable;
            PaimonScanPlanProvider provider = new PaimonScanPlanProvider(
                    PaimonCatalogProperties.of(Collections.emptyMap()), ops);
            PaimonTableHandle handle = new PaimonTableHandle(
                    "db", "mixed_limit", Collections.emptyList(), Collections.emptyList());
            List<ConnectorScanRange> ranges = provider.planScan(
                    sessionWithProps(Collections.singletonMap(
                            "ignore_split_type", "IGNORE_NATIVE")),
                    ConnectorScanRequest.builder(handle, Collections.emptyList())
                            .limit(1)
                            .build());

            Assertions.assertEquals(1, ranges.size(),
                    "ignoring native splits must retain the later JNI split despite LIMIT 1");
            List<Integer> ids = new ArrayList<>();
            try (RecordReader<InternalRow> reader = mixedTable.newReadBuilder().newRead()
                    .createReader(deserializeJniSplits(ranges))) {
                reader.forEachRemaining(row -> ids.add(row.getInt(0)));
            }
            Assertions.assertEquals(Collections.singletonList(2), ids,
                    "routing after split planning must not turn a non-empty scan into zero rows");

            ConnectorSession session = sessionWithProps(
                    Collections.singletonMap("enable_external_scan_task_reuse", "true"),
                    new TestStatementScope());
            ConnectorScanRequest request = ConnectorScanRequest.builder(handle, Collections.emptyList()).build();
            List<ConnectorScanRange> mixedRanges = provider.planScan(session, request);
            Assertions.assertSame(mixedRanges, provider.planScan(session, request));
            Assertions.assertEquals(2, mixedRanges.size());
            Assertions.assertTrue(mixedRanges.get(0).isNativeReadRange());
            Assertions.assertEquals("avro", ((PaimonScanRange) mixedRanges.get(0)).getFileFormat());
            Assertions.assertFalse(mixedRanges.get(1).isNativeReadRange());
            List<ConnectorScanRange> forced = provider.planScan(
                    sessionWithProps(Collections.singletonMap("force_jni_scanner", "true")), request);
            Assertions.assertEquals(2, forced.size());
            Assertions.assertTrue(forced.stream().noneMatch(ConnectorScanRange::isNativeReadRange));
        }
    }

    private static String firstRawFileFormat(Split split) {
        List<RawFile> rawFiles = split.convertToRawFiles().orElseThrow(
                () -> new AssertionError("fixture split must expose a raw file"));
        Assertions.assertFalse(rawFiles.isEmpty(), "fixture split must contain a raw file");
        return rawFiles.get(0).format();
    }

    @Test
    public void ignoreNativeDropsNativeSplit(@TempDir Path warehouse) throws Exception {
        // FIX-L14: an append-only table's DataSplit is native-eligible; ignore_split_type=IGNORE_NATIVE must
        // drop it (legacy PaimonScanNode.getSplits:443). MUTATION: not honoring IGNORE_NATIVE -> the native
        // range is still emitted -> red.
        try (Catalog catalog = new FileSystemCatalog(LocalFileIO.create(),
                new org.apache.paimon.fs.Path(warehouse.toUri()))) {
            catalog.createDatabase("db", false);
            Identifier id = Identifier.create("db", "t");
            catalog.createTable(id, Schema.newBuilder()
                    .column("id", DataTypes.INT())
                    .column("val", DataTypes.BIGINT())
                    .option("bucket", "-1")   // append-only (no primary key) -> raw files -> native reader
                    .build(), false);
            Table table = catalog.getTable(id);
            BatchWriteBuilder wb = table.newBatchWriteBuilder();
            try (BatchTableWrite write = wb.newWrite()) {
                write.write(GenericRow.of(1, 100L));
                write.write(GenericRow.of(2, 200L));
                List<CommitMessage> messages = write.prepareCommit();
                try (BatchTableCommit commit = wb.newCommit()) {
                    commit.commit(messages);
                }
            }

            RecordingPaimonCatalogOps ops = new RecordingPaimonCatalogOps();
            ops.table = table;
            PaimonScanPlanProvider provider = new PaimonScanPlanProvider(PaimonCatalogProperties.of(Collections.emptyMap()), ops);
            PaimonTableHandle handle = new PaimonTableHandle(
                    "db", "t", Collections.emptyList(), Collections.emptyList());
            List<ConnectorColumnHandle> noColumns = Collections.emptyList();

            // Baseline (NONE): a native range is emitted (no paimon.split marker == native path).
            List<ConnectorScanRange> baseline = provider.planScan(sessionWithProps(Collections.emptyMap()),
                    ConnectorScanRequest.builder(handle, noColumns)
                    .build());
            Assertions.assertFalse(baseline.isEmpty(), "append-only scan must emit >=1 range (baseline)");
            boolean anyNative = baseline.stream()
                    .anyMatch(r -> !r.getProperties().containsKey("paimon.split"));
            Assertions.assertTrue(anyNative,
                    "precondition: the append-only split must take the native path (no paimon.split)");

            // IGNORE_NATIVE: the native split is dropped.
            List<ConnectorScanRange> ignored = provider.planScan(
                    sessionWithProps(Collections.singletonMap("ignore_split_type", "IGNORE_NATIVE")),
                    ConnectorScanRequest.builder(handle, noColumns)
                    .build());
            boolean anyNativeAfter = ignored.stream()
                    .anyMatch(r -> !r.getProperties().containsKey("paimon.split"));
            Assertions.assertFalse(anyNativeAfter,
                    "ignore_split_type=IGNORE_NATIVE must drop the native split");
        }
    }

    @Test
    public void ignorePaimonCppIsNoOpParity(@TempDir Path warehouse) throws Exception {
        // FIX-L14: IGNORE_PAIMON_CPP is a documented ignore_split_type value that legacy
        // PaimonScanNode.getSplits NEVER consulted, so it stays a no-op (legacy parity) — the scan emits the
        // same ranges as NONE. Retain this compatibility behavior while the enum value remains on the wire.
        try (Catalog catalog = new FileSystemCatalog(LocalFileIO.create(),
                new org.apache.paimon.fs.Path(warehouse.toUri()))) {
            catalog.createDatabase("db", false);
            Identifier id = Identifier.create("db", "t");
            catalog.createTable(id, Schema.newBuilder()
                    .column("id", DataTypes.INT())
                    .column("val", DataTypes.BIGINT())
                    .primaryKey("id")
                    .option("bucket", "1")
                    .build(), false);
            Table table = catalog.getTable(id);
            BatchWriteBuilder wb = table.newBatchWriteBuilder();
            try (BatchTableWrite write = wb.newWrite()) {
                write.write(GenericRow.of(1, 100L));
                write.write(GenericRow.of(2, 200L));
                List<CommitMessage> messages = write.prepareCommit();
                try (BatchTableCommit commit = wb.newCommit()) {
                    commit.commit(messages);
                }
            }

            RecordingPaimonCatalogOps ops = new RecordingPaimonCatalogOps();
            ops.table = table;
            PaimonScanPlanProvider provider = new PaimonScanPlanProvider(PaimonCatalogProperties.of(Collections.emptyMap()), ops);
            PaimonTableHandle handle = new PaimonTableHandle(
                    "db", "t", Collections.emptyList(), Collections.emptyList());
            List<ConnectorColumnHandle> noColumns = Collections.emptyList();

            int noneCount = provider.planScan(sessionWithProps(Collections.emptyMap()),
                    ConnectorScanRequest.builder(handle, noColumns)
                    .build()).size();
            int cppCount = provider.planScan(
                    sessionWithProps(Collections.singletonMap("ignore_split_type", "IGNORE_PAIMON_CPP")),
                    ConnectorScanRequest.builder(handle, noColumns)
                    .build()).size();
            Assertions.assertTrue(noneCount > 0, "baseline scan must emit >=1 range");
            Assertions.assertEquals(noneCount, cppCount,
                    "IGNORE_PAIMON_CPP must be a no-op (legacy parity): same range count as NONE");
        }
    }

    // ---- FIX-NATIVE-SUBSPLIT (M-3) ----

    private static final long MB = 1024L * 1024L;

    /** Asserts the [start,length] ranges tile [0, fileLength) with no gap/overlap and positive lengths. */
    private static void assertContiguousTiling(List<long[]> ranges, long fileLength) {
        long expectedStart = 0;
        for (long[] r : ranges) {
            Assertions.assertEquals(expectedStart, r[0],
                    "ranges must tile contiguously with no gap/overlap");
            Assertions.assertTrue(r[1] > 0, "every range length must be positive");
            expectedStart += r[1];
        }
        Assertions.assertEquals(fileLength, expectedStart, "ranges must cover exactly [0, fileLength)");
    }

    @Test
    public void computeFileSplitOffsetsTilesWithOneTenthTailGuard() {
        // 250MB / 64MB: the >1.1D guard keeps the 58MB remainder in the LAST range (no tiny 5th split) —
        // byte-identical to legacy FileSplitter.splitFile. MUTATION: naive ceilDiv -> a 5th 58MB-or-tiny
        // split / wrong last length -> red.
        List<long[]> s = PaimonScanPlanProvider.computeFileSplitOffsets(250 * MB, 64 * MB);
        Assertions.assertEquals(4, s.size(),
                "250MB/64MB -> 4 ranges (the 1.1x tail guard absorbs the 58MB remainder)");
        assertContiguousTiling(s, 250 * MB);
        Assertions.assertEquals(64 * MB, s.get(0)[1]);
        Assertions.assertEquals(58 * MB, s.get(3)[1], "last range absorbs the remainder (58MB < 1.1x target)");

        // 256MB / 64MB: exact multiple -> 4 even ranges (the last is exactly 64MB, not 0).
        List<long[]> even = PaimonScanPlanProvider.computeFileSplitOffsets(256 * MB, 64 * MB);
        Assertions.assertEquals(4, even.size());
        assertContiguousTiling(even, 256 * MB);
        Assertions.assertEquals(64 * MB, even.get(3)[1]);
    }

    @Test
    public void computeFileSplitOffsetsKeepsSmallOrEmptyFilesCorrect() {
        // fileLen <= 1.1*target -> ONE whole-file range (the 1.1x guard avoids a tiny tail).
        List<long[]> small = PaimonScanPlanProvider.computeFileSplitOffsets(70 * MB, 64 * MB);
        Assertions.assertEquals(1, small.size(), "70MB <= 1.1*64MB -> one whole-file range");
        Assertions.assertArrayEquals(new long[] {0L, 70 * MB}, small.get(0));

        // zero/negative length -> no range (legacy FileSplitter skips empty files).
        Assertions.assertTrue(PaimonScanPlanProvider.computeFileSplitOffsets(0L, 64L).isEmpty());
        Assertions.assertTrue(PaimonScanPlanProvider.computeFileSplitOffsets(-5L, 64L).isEmpty());

        // non-positive target -> single whole-file range (defensive; never happens on the connector path).
        List<long[]> defensive = PaimonScanPlanProvider.computeFileSplitOffsets(123L, 0L);
        Assertions.assertEquals(1, defensive.size());
        Assertions.assertArrayEquals(new long[] {0L, 123L}, defensive.get(0));
    }

    @Test
    public void determineTargetSplitSizeMirrorsLegacyHeuristic() {
        long init = 32 * MB;   // max_initial_file_split_size default
        long max = 64 * MB;    // max_file_split_size default
        long initNum = 200;    // max_initial_file_split_num default
        long maxNum = 100000;  // max_file_split_num default

        // file_split_size > 0 wins outright (legacy: the explicit override short-circuit).
        Assertions.assertEquals(7L,
                PaimonScanPlanProvider.determineTargetSplitSize(7L, init, max, initNum, maxNum, 999L * MB));
        // total below max*initNum (64MB*200 = 12800MB) -> initial split size (32MB).
        Assertions.assertEquals(init,
                PaimonScanPlanProvider.determineTargetSplitSize(0L, init, max, initNum, maxNum, 1024L * MB));
        // total at/above max*initNum -> max split size (64MB).
        Assertions.assertEquals(max,
                PaimonScanPlanProvider.determineTargetSplitSize(0L, init, max, initNum, maxNum, 20000L * MB));
        // max_file_split_num floor raises the size above the heuristic: ceil(total/maxNum) > 64MB.
        long hugeTotal = 10_000_000L * MB;   // ceil(/100000) = 100MB > 64MB
        Assertions.assertEquals((hugeTotal + maxNum - 1L) / maxNum,
                PaimonScanPlanProvider.determineTargetSplitSize(0L, init, max, initNum, maxNum, hugeTotal),
                "max_file_split_num floor (ceil(total/maxNum)) must raise the target above 64MB");
    }

    @Test
    public void nanosecondColumnsRetainPhysicalMetadata(@TempDir Path warehouse) throws Exception {
        try (Catalog catalog = new FileSystemCatalog(LocalFileIO.create(),
                new org.apache.paimon.fs.Path(warehouse.toUri()))) {
            catalog.createDatabase("db", false);
            for (String format : Arrays.asList("parquet", "orc")) {
                Identifier id = Identifier.create("db", "events_" + format);
                catalog.createTable(id, Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("event_time", new org.apache.paimon.types.TimestampType(9))
                        .option("file.format", format).build(), false);
                Table table = catalog.getTable(id);
                BatchWriteBuilder builder = table.newBatchWriteBuilder();
                try (BatchTableWrite write = builder.newWrite()) {
                    write.write(GenericRow.of(1, org.apache.paimon.data.Timestamp.fromLocalDateTime(
                            java.time.LocalDateTime.parse("2024-01-01T00:00:00.123456789"))));
                    try (BatchTableCommit commit = builder.newCommit()) {
                        commit.commit(write.prepareCommit());
                    }
                }
                RecordingPaimonCatalogOps ops = new RecordingPaimonCatalogOps();
                ops.table = table;
                PaimonScanPlanProvider provider = new PaimonScanPlanProvider(
                        PaimonCatalogProperties.of(Collections.emptyMap()), ops);
                PaimonTableHandle handle = new PaimonTableHandle(
                        "db", id.getObjectName(), Collections.emptyList(), Collections.emptyList());
                List<ConnectorScanRange> ranges = provider.planScan(sessionWithProps(Collections.emptyMap()),
                        ConnectorScanRequest.builder(handle, Arrays.asList(
                                new PaimonColumnHandle("event_time", 1),
                                new PaimonColumnHandle(PAIMON_FILE_PATH_COL, -1),
                                new PaimonColumnHandle(PAIMON_ROW_POSITION_COL, -1))).build());
                Assertions.assertFalse(ranges.isEmpty());
                for (ConnectorScanRange range : ranges) {
                    Assertions.assertTrue(range.getProperties().containsKey("paimon.split"));
                }
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"parquet", "orc", "avro"})
    public void incompatibleHistoryOnlyAffectsItsOwnPartition(String format, @TempDir Path warehouse)
            throws Exception {
        try (Catalog catalog = new FileSystemCatalog(LocalFileIO.create(),
                new org.apache.paimon.fs.Path(warehouse.toUri()))) {
            catalog.createDatabase("db", false);
            Identifier id = Identifier.create("db", "events");
            catalog.createTable(id, Schema.newBuilder().column("id", DataTypes.INT().notNull())
                    .column("v", DataTypes.BOOLEAN()).column("pt", DataTypes.INT().notNull())
                    .primaryKey("pt", "id").partitionKeys("pt").option("bucket", "2")
                    .option("file.format", format).option("write-only", "true")
                    .option("deletion-vectors.enabled", "false").build(), false);
            Table table = catalog.getTable(id);
            commitRows(table, GenericRow.of(1, false, 1), GenericRow.of(1, true, 3));
            commitRows(table, GenericRow.of(1, true, 1));
            catalog.alterTable(id, SchemaChange.updateColumnType("v", DataTypes.DECIMAL(10, 2), true), false);
            Table current = catalog.getTable(id);
            commitRows(current, GenericRow.of(1, Decimal.fromUnscaledLong(111, 10, 2), 2),
                    GenericRow.of(1, null, 3));
            commitRows(current, GenericRow.of(1, Decimal.fromUnscaledLong(222, 10, 2), 2));

            RecordingPaimonCatalogOps ops = new RecordingPaimonCatalogOps();
            ops.table = current;
            PaimonScanPlanProvider provider = new PaimonScanPlanProvider(
                    PaimonCatalogProperties.of(Collections.emptyMap()), ops);
            PaimonTableHandle handle = new PaimonTableHandle("db", "events", List.of(), List.of());
            ConnectorScanRequest request = ConnectorScanRequest.builder(handle,
                    List.of(new PaimonColumnHandle("v", 1), new PaimonColumnHandle("pt", 2)))
                    .backendCapabilities(Set.of(PaimonRustReaderSelector.BACKEND_CAPABILITY)).build();
            for (boolean enabled : new boolean[] {false, true}) {
                for (boolean force : new boolean[] {false, true}) {
                    ConnectorSession session = sessionWithProps(Map.of("enable_paimon_rust_reader",
                            Boolean.toString(enabled), "force_jni_scanner", Boolean.toString(force)));
                    List<ConnectorScanRange> ranges = provider.planScan(session, request);
                    Assertions.assertEquals(3, ranges.size());
                    Map<Integer, String> values = new HashMap<>();
                    for (ConnectorScanRange range : ranges) {
                        Map<String, String> props = range.getProperties();
                        boolean rust = "PAIMON_RUST".equals(props.get("paimon.reader_type"));
                        byte[] bytes = Base64.getDecoder().decode(props.get("paimon.split"));
                        DataSplit split = rust
                                ? DataSplit.deserialize(new DataInputViewStreamWrapper(new ByteArrayInputStream(bytes)))
                                : InstantiationUtil.deserializeObject(bytes, getClass().getClassLoader());
                        int pt = split.partition().getInt(0);
                        // Even a losing BOOLEAN row still needs the Java cast in the mixed split.
                        boolean compatible = enabled && !force && pt == 2;
                        Assertions.assertEquals(compatible ? "PAIMON_RUST" : "PAIMON_JNI",
                                props.get("paimon.reader_type"), format + " partition " + pt);
                        Assertions.assertEquals(2, split.dataFiles().size());
                        try (RecordReader<InternalRow> reader = current.newReadBuilder().newRead().createReader(split)) {
                            reader.forEachRemaining(row -> {
                                Assertions.assertEquals(pt, row.getInt(2));
                                Assertions.assertNull(values.put(pt, row.isNullAt(1) ? "NULL"
                                        : row.getDecimal(1, 10, 2).toBigDecimal().toPlainString()));
                            });
                        }
                    }
                    Assertions.assertEquals(Map.of(1, "1.00", 2, "2.22", 3, "NULL"), values);
                }
            }
        }
    }

    private static void writeLegacyRows(Table table, GenericRow... rows) throws Exception {
        BatchWriteBuilder builder = table.newBatchWriteBuilder();
        try (BatchTableWrite write = builder.newWrite()) {
            for (GenericRow row : rows) {
                write.write(row);
            }
            List<CommitMessage> messages = new ArrayList<>();
            for (CommitMessage message : write.prepareCommit()) {
                CommitMessageImpl original = (CommitMessageImpl) message;
                List<DataFileMeta> files = new ArrayList<>();
                for (DataFileMeta file : original.newFilesIncrement().newFiles()) {
                    // Older manifests omit deleteRowCount even when the split is raw-convertible.
                    files.add(DataFileMeta.create(file.fileName(), file.fileSize(), file.rowCount(),
                            file.minKey(), file.maxKey(), file.keyStats(), file.valueStats(),
                            file.minSequenceNumber(), file.maxSequenceNumber(), file.schemaId(), file.level(),
                            file.extraFiles(), null, file.embeddedIndex(), file.fileSource().orElse(null),
                            file.valueStatsCols(), file.externalPath().orElse(null), file.firstRowId(),
                            file.writeCols()));
                }
                messages.add(new CommitMessageImpl(original.partition(),
                        original.bucket(), original.totalBuckets(),
                        new DataIncrement(files,
                                original.newFilesIncrement().deletedFiles(),
                                original.newFilesIncrement().changelogFiles()), original.compactIncrement()));
            }
            try (BatchTableCommit commit = builder.newCommit()) {
                commit.commit(messages);
            }
        }
    }

    @ParameterizedTest
    @CsvSource({"aggregation,2", "aggregation,1", "partial-update,2", "deduplicate,2"})
    public void auditRetainsDeletesAndSequenceNumbers(String engine, int deletedId, @TempDir Path warehouse)
            throws Exception {
        LocalFileIO io = LocalFileIO.create();
        org.apache.paimon.fs.Path location = new org.apache.paimon.fs.Path(warehouse.toUri());
        Schema.Builder schema = Schema.newBuilder().column("id", DataTypes.INT().notNull())
                .column("v", DataTypes.INT()).primaryKey("id").option("bucket", "1")
                .option("merge-engine", engine).option("write-only", "true")
                .option("deletion-vectors.enabled", "false").option("table-read.sequence-number.enabled", "true");
        if ("aggregation".equals(engine)) {
            schema.option("fields.v.aggregate-function", "sum")
                    .option("aggregation.remove-record-on-delete", "false");
        }
        new FileSystemSchemaManager(io, location).createTable(schema.build());
        FileStoreTable table = FileStoreTableFactory.create(io, location);
        RecordingPaimonCatalogOps ops = new RecordingPaimonCatalogOps();
        ops.table = table;
        PaimonScanPlanProvider provider = new PaimonScanPlanProvider(PaimonCatalogProperties.of(Map.of()), ops);
        ConnectorSession session = sessionWithProps(Map.of(
                "enable_paimon_rust_reader", "true", "enable_file_scanner_v2", "true"));
        for (int i = 0; i < 4; i++) {
            commitRows(table, GenericRow.of(1, 1));
        }
        for (boolean deleted : List.of(false, true)) {
            if (deleted) {
                commitRows(table, GenericRow.ofKind(RowKind.DELETE, deletedId, 9));
            }
            ConnectorScanRequest request = ConnectorScanRequest.builder(auditHandle(table), List.of(
                    new PaimonColumnHandle("rowkind", 0), new PaimonColumnHandle("_SEQUENCE_NUMBER", 1),
                    new PaimonColumnHandle("id", 2), new PaimonColumnHandle("v", 3)))
                    .backendCapabilities(Set.of(PaimonRustReaderSelector.BACKEND_CAPABILITY)).build();
            List<ConnectorScanRange> ranges = provider.planScan(session, request);
            Assertions.assertEquals(1, ranges.size());
            boolean jni = deleted && !"deduplicate".equals(engine);
            Assertions.assertEquals(jni ? "PAIMON_JNI" : "PAIMON_RUST_AUDIT",
                    ranges.get(0).getProperties().get("paimon.reader_type"));
            if (jni) {
                List<String> rows = new ArrayList<>();
                try (RecordReader<InternalRow> reader = SystemTableLoader.load("audit_log", table)
                        .newReadBuilder().newRead().createReader(deserializeJniSplits(ranges))) {
                    reader.forEachRemaining(row -> rows.add(row.getString(0) + " " + row.getLong(1)
                            + " " + row.getInt(2) + " " + row.getInt(3)));
                }
                // A same-key retraction advances the sequence even though the aggregate survives.
                String first = "aggregation".equals(engine) ? "+I 3 1 4" : "+I 3 1 1";
                Assertions.assertEquals(deletedId == 1 ? List.of("+I 4 1 -5") : List.of(first, "-D 4 2 9"), rows);
            }
        }
    }

    @Test
    public void legacyAuditMergeRespectsDeleteBudget(@TempDir Path warehouse) throws Exception {
        try (Catalog catalog = new FileSystemCatalog(LocalFileIO.create(),
                new org.apache.paimon.fs.Path(warehouse.toUri()))) {
            catalog.createDatabase("db", false);
            Identifier id = Identifier.create("db", "events");
            catalog.createTable(id, Schema.newBuilder().column("id", DataTypes.INT().notNull())
                    .primaryKey("id").option("bucket", "1").option("write-only", "true")
                    .option("deletion-vectors.enabled", "false").build(), false);
            FileStoreTable table = (FileStoreTable) catalog.getTable(id);
            GenericRow[] rows = new GenericRow[1025];
            Arrays.setAll(rows, i -> GenericRow.of(i));
            writeLegacyRows(table, rows);
            PaimonTableHandle handle = auditHandle(table);
            RecordingPaimonCatalogOps ops = new RecordingPaimonCatalogOps();
            ops.table = table;
            PaimonScanPlanProvider provider = new PaimonScanPlanProvider(PaimonCatalogProperties.of(Map.of()), ops);
            ConnectorScanRequest request = ConnectorScanRequest.builder(handle,
                    List.of(new PaimonColumnHandle("rowkind", 0), new PaimonColumnHandle("id", 1)))
                    .backendCapabilities(Set.of(PaimonRustReaderSelector.BACKEND_CAPABILITY)).build();
            List<ConnectorScanRange> ranges = provider.planScan(sessionWithProps(Map.of(
                    "enable_paimon_rust_reader", "true", "enable_file_scanner_v2", "true")), request);
            Assertions.assertEquals(1, ranges.size());
            Assertions.assertEquals("PAIMON_JNI", ranges.get(0).getProperties().get("paimon.reader_type"));
        }
    }

    private static PaimonTableHandle auditHandle(FileStoreTable table) {
        PaimonTableHandle handle = PaimonTableHandle.forSystemTable("db", table.name(), "audit_log", true);
        handle.setPaimonTable(SystemTableLoader.load("audit_log", table));
        handle.setSysBaseTable(table);
        handle.setSystemTableSource(table);
        return handle;
    }

    @ParameterizedTest
    @ValueSource(strings = {"parquet", "row"})
    public void countUsesPrimaryKeysOfTheSelectedBranch(String format, @TempDir Path warehouse) throws Exception {
        try (Catalog catalog = new FileSystemCatalog(LocalFileIO.create(),
                new org.apache.paimon.fs.Path(warehouse.toUri()))) {
            catalog.createDatabase("db", false);
            List<FileStoreTable> tables = new ArrayList<>();
            for (String name : List.of("main", "backup")) {
                Identifier id = Identifier.create("db", name);
                Schema.Builder schema = Schema.newBuilder().column("p", DataTypes.INT().notNull())
                        .column("id", DataTypes.INT().notNull()).partitionKeys("p")
                        .option("bucket", "1").option("bucket-key", "id").option("write-only", "true");
                if (name.equals("backup")) {
                    schema.primaryKey("p", "id").option("deletion-vectors.enabled", "false")
                            .option("file.format", format);
                }
                catalog.createTable(id, schema.build(), false);
                tables.add((FileStoreTable) catalog.getTable(id));
            }
            writeLegacyRows(tables.get(0), GenericRow.of(1, 10));
            writeLegacyRows(tables.get(1), GenericRow.ofKind(RowKind.DELETE, 2, 1), GenericRow.of(2, 2));
            RecordingPaimonCatalogOps ops = new RecordingPaimonCatalogOps();
            ops.table = new FallbackReadFileStoreTable(tables.get(0), tables.get(1), true);
            PaimonScanPlanProvider provider = new PaimonScanPlanProvider(PaimonCatalogProperties.of(Map.of()), ops);
            PaimonTableHandle handle = new PaimonTableHandle("db", "main", List.of(), List.of());
            ConnectorScanRequest request = ConnectorScanRequest.builder(handle,
                    List.of(new PaimonColumnHandle("id", 1))).countPushdown(true).build();
            List<ConnectorScanRange> ranges = provider.planScan(sessionWithProps(Map.of()), request);
            Assertions.assertEquals(2, ranges.size());
            long count = 0;
            for (ConnectorScanRange range : ranges) {
                Map<String, String> properties = range.getProperties();
                if (properties.containsKey("paimon.row_count")) {
                    Assertions.assertEquals("1", properties.get("paimon.row_count"));
                    count++;
                } else {
                    Split split = InstantiationUtil.deserializeObject(
                            Base64.getDecoder().decode(properties.get("paimon.split")), getClass().getClassLoader());
                    try (RecordReader<InternalRow> reader = ops.table.newReadBuilder().newRead().createReader(split)) {
                        List<Integer> ids = new ArrayList<>();
                        reader.forEachRemaining(row -> ids.add(row.getInt(1)));
                        Assertions.assertEquals(List.of(2), ids);
                        count += ids.size();
                    }
                }
            }
            Assertions.assertEquals(2, count);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"parquet", "orc", "avro"})
    public void legacyDeleteStatsCannotBypassMerge(String format, @TempDir Path warehouse) throws Exception {
        try (Catalog catalog = new FileSystemCatalog(LocalFileIO.create(),
                new org.apache.paimon.fs.Path(warehouse.toUri()))) {
            catalog.createDatabase("db", false);
            Identifier id = Identifier.create("db", "events");
            catalog.createTable(id, Schema.newBuilder().column("id", DataTypes.INT().notNull())
                    .primaryKey("id").option("bucket", "1").option("file.format", format)
                    .option("write-only", "true").option("deletion-vectors.enabled", "false").build(), false);
            Table table = catalog.getTable(id);
            writeLegacyRows(table, GenericRow.ofKind(RowKind.DELETE, 1), GenericRow.of(2));
            DataSplit original = (DataSplit) table.newReadBuilder().newScan().plan().splits().get(0);
            Assertions.assertTrue(original.rawConvertible());
            Assertions.assertEquals(2, original.rowCount());
            Assertions.assertTrue(original.dataFiles().get(0).deleteRowCount().isEmpty());

            IndexedSplit indexed = new IndexedSplit(original, List.of(new Range(1, 1)), new float[] {0.5f});
            for (boolean fallback : List.of(false, true)) {
                Split wrapped = FallbackReadFileStoreTable.toFallbackSplit(indexed, fallback);
                Split normalized = PaimonScanPlanProvider.normalizePrimaryKeySplit(wrapped);
                FallbackReadFileStoreTable.FallbackSplit branch = Assertions.assertInstanceOf(
                        FallbackReadFileStoreTable.FallbackSplit.class, normalized);
                Assertions.assertEquals(fallback, branch.isFallback());
                IndexedSplit selected = Assertions.assertInstanceOf(IndexedSplit.class, branch.wrapped());
                Assertions.assertFalse(selected.dataSplit().rawConvertible());
                Assertions.assertEquals(indexed.rowRanges(), selected.rowRanges());
                Assertions.assertArrayEquals(indexed.scores(), selected.scores());
                Assertions.assertSame(normalized, PaimonScanPlanProvider.normalizePrimaryKeySplit(normalized));
            }

            RecordingPaimonCatalogOps ops = new RecordingPaimonCatalogOps();
            ops.table = table;
            PaimonScanPlanProvider provider = new PaimonScanPlanProvider(
                    PaimonCatalogProperties.of(Collections.emptyMap()), ops);
            PaimonTableHandle handle = new PaimonTableHandle("db", "events", List.of(), List.of());
            for (boolean enabled : new boolean[] {false, true}) {
                for (boolean forceJni : new boolean[] {false, true}) {
                    ConnectorSession session = sessionWithProps(Map.of("enable_paimon_rust_reader",
                            Boolean.toString(enabled), "force_jni_scanner", Boolean.toString(forceJni)));
                    for (boolean count : new boolean[] {false, true}) {
                        ConnectorScanRequest request = ConnectorScanRequest.builder(handle,
                                List.of(new PaimonColumnHandle("id", 0))).countPushdown(count)
                                .backendCapabilities(Set.of(PaimonRustReaderSelector.BACKEND_CAPABILITY)).build();
                        List<ConnectorScanRange> ranges = provider.planScan(session, request);
                        Assertions.assertEquals(1, ranges.size());
                        Map<String, String> props = ranges.get(0).getProperties();
                        boolean rust = enabled && !forceJni;
                        Assertions.assertEquals(rust ? "PAIMON_RUST" : "PAIMON_JNI", props.get("paimon.reader_type"));
                        byte[] bytes = Base64.getDecoder().decode(props.get("paimon.split"));
                        DataSplit planned = rust
                                ? DataSplit.deserialize(new DataInputViewStreamWrapper(new ByteArrayInputStream(bytes)))
                                : InstantiationUtil.deserializeObject(bytes, getClass().getClassLoader());
                        Assertions.assertFalse(planned.rawConvertible());
                        Assertions.assertFalse(planned.mergedRowCount().isPresent());
                        List<Integer> ids = new ArrayList<>();
                        try (RecordReader<InternalRow> reader = table.newReadBuilder().newRead().createReader(planned)) {
                            reader.forEachRemaining(row -> ids.add(row.getInt(0)));
                        }
                        Assertions.assertEquals(List.of(2), ids);
                    }
                }
            }
        }
    }

    @Test
    public void legacyPrimaryKeyFilesCannotExposePhysicalMetadata(@TempDir Path warehouse) throws Exception {
        try (Catalog catalog = new FileSystemCatalog(LocalFileIO.create(),
                new org.apache.paimon.fs.Path(warehouse.toUri()))) {
            catalog.createDatabase("db", false);
            Identifier id = Identifier.create("db", "events");
            catalog.createTable(id, Schema.newBuilder()
                    .column("id", DataTypes.INT().notNull())
                    .column("event_time", new org.apache.paimon.types.LocalZonedTimestampType(6))
                    .primaryKey("id").option("bucket", "1")
                    .option("file.format", "orc").option("orc.timestamp-ltz.legacy.type", "true")
                    .build(), false);
            Table table = catalog.getTable(id);
            writeLegacyRows(table, GenericRow.of(1, org.apache.paimon.data.Timestamp.fromEpochMillis(1000)));
            DataSplit split = (DataSplit) table.newReadBuilder().newScan().plan().splits().get(0);
            Assertions.assertTrue(split.convertToRawFiles().isPresent());
            Assertions.assertFalse(split.dataFiles().get(0).deleteRowCount().isPresent());
            try (RecordReader<InternalRow> reader = table.newReadBuilder().newRead().createReader(split)) {
                RecordReader.RecordIterator<InternalRow> batch = reader.readBatch();
                Assertions.assertNotNull(batch.next());
                Assertions.assertFalse(batch instanceof org.apache.paimon.reader.FileRecordIterator);
                batch.releaseBatch();
            }
            RecordingPaimonCatalogOps ops = new RecordingPaimonCatalogOps();
            ops.table = table;
            PaimonScanPlanProvider provider = new PaimonScanPlanProvider(
                    PaimonCatalogProperties.of(Collections.emptyMap()), ops);
            PaimonTableHandle handle = new PaimonTableHandle(
                    "db", "events", Collections.emptyList(), Collections.emptyList());
            for (String metadata : Arrays.asList(PAIMON_FILE_PATH_COL, PAIMON_ROW_POSITION_COL)) {
                Assertions.assertThrows(DorisConnectorException.class, () -> provider.planScan(
                        sessionWithProps(Collections.emptyMap()), ConnectorScanRequest.builder(handle, Arrays.asList(
                                new PaimonColumnHandle("event_time", 1),
                                new PaimonColumnHandle(metadata, -1))).build()));
            }
            Assertions.assertFalse(provider.planScan(sessionWithProps(Collections.emptyMap()),
                    ConnectorScanRequest.builder(handle,
                            Collections.singletonList(new PaimonColumnHandle("event_time", 1))).build()).isEmpty());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void physicalMetadataAfterAddingLtzRequiresKnownZeroDeletes(boolean legacy, @TempDir Path warehouse)
            throws Exception {
        try (Catalog catalog = new FileSystemCatalog(LocalFileIO.create(),
                new org.apache.paimon.fs.Path(warehouse.toUri()))) {
            catalog.createDatabase("db", false);
            Identifier id = Identifier.create("db", "events");
            catalog.createTable(id, Schema.newBuilder()
                    .column("id", DataTypes.INT().notNull())
                    .primaryKey("id").option("bucket", "1")
                    .option("file.format", "orc").option("orc.timestamp-ltz.legacy.type", "true")
                    .build(), false);
            Table table = catalog.getTable(id);
            if (legacy) {
                writeLegacyRows(table, GenericRow.of(1));
            } else {
                BatchWriteBuilder builder = table.newBatchWriteBuilder();
                try (BatchTableWrite write = builder.newWrite(); BatchTableCommit commit = builder.newCommit()) {
                    write.write(GenericRow.of(1));
                    commit.commit(write.prepareCommit());
                }
            }
            catalog.alterTable(id, Collections.singletonList(SchemaChange.addColumn("event_time",
                    new org.apache.paimon.types.LocalZonedTimestampType(6))), false);
            Table evolved = catalog.getTable(id);
            DataSplit split = (DataSplit) evolved.newReadBuilder().newScan().plan().splits().get(0);
            Assertions.assertTrue(split.convertToRawFiles().isPresent());
            Assertions.assertEquals(legacy ? Optional.empty() : Optional.of(0L),
                    split.dataFiles().get(0).deleteRowCount());
            RecordingPaimonCatalogOps ops = new RecordingPaimonCatalogOps();
            ops.table = evolved;
            PaimonScanPlanProvider provider = new PaimonScanPlanProvider(
                    PaimonCatalogProperties.of(Collections.emptyMap()), ops);
            for (String metadata : Arrays.asList(PAIMON_FILE_PATH_COL, PAIMON_ROW_POSITION_COL)) {
                PaimonTableHandle handle = new PaimonTableHandle(
                        "db", "events", Collections.emptyList(), Collections.emptyList());
                ConnectorScanRequest request = ConnectorScanRequest.builder(handle, Arrays.asList(
                        new PaimonColumnHandle("event_time", 1),
                        new PaimonColumnHandle(metadata, -1))).build();
                ConnectorSession session = sessionWithProps(Collections.emptyMap());
                if (legacy) {
                    Assertions.assertThrows(DorisConnectorException.class, () -> provider.planScan(session, request));
                    continue;
                }
                List<ConnectorScanRange> ranges = provider.planScan(session, request);
                Assertions.assertFalse(ranges.isEmpty());
                Assertions.assertTrue(ranges.stream().allMatch(range -> range.getPath().isPresent()),
                        "An added nullable LTZ column has no legacy timestamp bytes in historical files");
            }
        }
    }

    @Test
    public void fallbackMatchesLogicalPathsAcrossTopLevelRename(@TempDir Path warehouse) throws Exception {
        try (Catalog catalog = new FileSystemCatalog(LocalFileIO.create(),
                new org.apache.paimon.fs.Path(warehouse.toUri()))) {
            catalog.createDatabase("db", false);
            Identifier main = Identifier.create("db", "main");
            Identifier other = Identifier.create("db", "other");
            for (Identifier id : List.of(main, other)) {
                catalog.createTable(id, Schema.newBuilder().column("id", DataTypes.INT())
                        .column("old_payload", DataTypes.ROW(DataTypes.FIELD(2, "keep", DataTypes.INT()),
                                DataTypes.FIELD(3, "detail", DataTypes.ROW(DataTypes.FIELD(4, "a", DataTypes.INT())))))
                        .partitionKeys("id").build(), false);
            }
            BatchWriteBuilder writer = catalog.getTable(other).newBatchWriteBuilder();
            try (BatchTableWrite write = writer.newWrite(); BatchTableCommit commit = writer.newCommit()) {
                write.write(GenericRow.of(1, GenericRow.of(7, GenericRow.of(11))));
                commit.commit(write.prepareCommit());
            }
            for (Identifier id : List.of(main, other)) {
                catalog.alterTable(id, SchemaChange.addColumn(
                        new String[] {"old_payload", "detail", "b"}, DataTypes.INT(), null, null), false);
                catalog.alterTable(id, SchemaChange.dropColumn(new String[] {"old_payload", "detail", "a"}), false);
            }
            catalog.alterTable(main, SchemaChange.renameColumn("old_payload", "payload"), false);
            RecordingPaimonCatalogOps ops = new RecordingPaimonCatalogOps();
            ops.table = new FallbackReadFileStoreTable((FileStoreTable) catalog.getTable(main),
                    (FileStoreTable) catalog.getTable(other), true);
            PaimonScanPlanProvider provider = new PaimonScanPlanProvider(PaimonCatalogProperties.of(Map.of()), ops);
            PaimonTableHandle handle = new PaimonTableHandle("db", "main", List.of("id"), List.of());
            ConnectorColumnHandle keep = new PaimonColumnHandle("payload", 1)
                    .withLogicalReadPaths(Map.of(List.of("payload", "keep"), true));
            List<ConnectorScanRange> ranges = provider.planScan(sessionWithProps(Map.of("force_jni_scanner", "true")),
                    ConnectorScanRequest.builder(handle, List.of(keep)).build());
            List<Integer> values = new ArrayList<>();
            try (RecordReader<InternalRow> reader = ops.table.newReadBuilder().newRead()
                    .createReader(deserializeJniSplits(ranges))) {
                reader.forEachRemaining(row -> values.add(row.getRow(1, 2).getInt(0)));
            }
            Assertions.assertEquals(List.of(7), values);
        }
    }

    @Test
    public void fallbackAvroReadsUseTheWritingBranchHistory(@TempDir Path warehouse) throws Exception {
        try (Catalog catalog = new FileSystemCatalog(LocalFileIO.create(),
                new org.apache.paimon.fs.Path(warehouse.toUri()))) {
            catalog.createDatabase("db", false);
            Identifier main = Identifier.create("db", "main");
            Identifier other = Identifier.create("db", "other");
            for (Identifier id : Arrays.asList(main, other)) {
                catalog.createTable(id, Schema.newBuilder().column("id", DataTypes.INT())
                        .column("v", DataTypes.INT()).partitionKeys("id").option("file.format", "avro")
                        .build(), false);
            }
            // Schema 1 names the same field differently in the two histories.
            catalog.alterTable(main, SchemaChange.setOption("test.option", "1"), false);
            catalog.alterTable(other, SchemaChange.renameColumn("v", "old_v"), false);
            BatchWriteBuilder writer = catalog.getTable(other).newBatchWriteBuilder();
            try (BatchTableWrite write = writer.newWrite()) {
                write.write(GenericRow.of(1, 7));
                try (BatchTableCommit commit = writer.newCommit()) {
                    commit.commit(write.prepareCommit());
                }
            }
            catalog.alterTable(other, SchemaChange.renameColumn("old_v", "v"), false);
            RecordingPaimonCatalogOps ops = new RecordingPaimonCatalogOps();
            ops.table = new FallbackReadFileStoreTable((FileStoreTable) catalog.getTable(main),
                    (FileStoreTable) catalog.getTable(other), true);
            PaimonScanPlanProvider provider = new PaimonScanPlanProvider(
                    PaimonCatalogProperties.of(Collections.emptyMap()), ops);
            PaimonTableHandle handle = new PaimonTableHandle(
                    "db", "main", Collections.singletonList("id"), Collections.emptyList());
            List<ConnectorScanRange> ranges = provider.planScan(sessionWithProps(Collections.emptyMap()),
                    ConnectorScanRequest.builder(handle, Collections.singletonList(new PaimonColumnHandle("v", 1)))
                            .build());
            Assertions.assertEquals(1, ranges.size());
            Assertions.assertFalse(ranges.get(0).isNativeReadRange());
            List<Integer> values = new ArrayList<>();
            try (RecordReader<InternalRow> reader = ops.table.newReadBuilder().newRead()
                    .createReader(deserializeJniSplits(ranges))) {
                reader.forEachRemaining(row -> values.add(row.getInt(1)));
            }
            Assertions.assertEquals(Collections.singletonList(7), values);
        }
    }

    @Test
    public void fallbackTimestampRoutingTranslatesIndependentFieldIds(@TempDir Path warehouse) throws Exception {
        try (Catalog catalog = new FileSystemCatalog(LocalFileIO.create(),
                new org.apache.paimon.fs.Path(warehouse.toUri()))) {
            catalog.createDatabase("db", false);
            for (boolean crossFamily : new boolean[] {false, true}) {
                Identifier mainId = Identifier.create("db", "main_" + crossFamily);
                Identifier otherId = Identifier.create("db", "other_" + crossFamily);
                org.apache.paimon.types.DataType current = DataTypes.TIMESTAMP(0);
                org.apache.paimon.types.DataType historical = crossFamily
                        ? new org.apache.paimon.types.LocalZonedTimestampType(6) : DataTypes.TIMESTAMP(9);
                catalog.createTable(mainId, Schema.newBuilder().column("id", DataTypes.INT())
                        .column("ts", current).partitionKeys("id").build(), false);
                catalog.alterTable(mainId, Collections.singletonList(SchemaChange.dropColumn("ts")), false);
                catalog.alterTable(mainId, Collections.singletonList(SchemaChange.addColumn("ts", current)), false);
                catalog.createTable(otherId, Schema.newBuilder().column("id", DataTypes.INT())
                        .column("ts", historical).partitionKeys("id")
                        .option("file.format", crossFamily ? "parquet" : "orc").build(), false);
                // Align schema IDs while leaving the two branches' field IDs independent.
                catalog.alterTable(otherId, Collections.singletonList(SchemaChange.setOption("test.option", "1")),
                        false);
                catalog.alterTable(otherId, Collections.singletonList(SchemaChange.setOption("test.option", "2")),
                        false);
                FileStoreTable other = (FileStoreTable) catalog.getTable(otherId);
                BatchWriteBuilder writer = other.newBatchWriteBuilder();
                try (BatchTableWrite write = writer.newWrite()) {
                    write.write(GenericRow.of(7, org.apache.paimon.data.Timestamp.fromLocalDateTime(
                            java.time.LocalDateTime.of(2025, 1, 1, 0, 0, 1, 999999500))));
                    try (BatchTableCommit commit = writer.newCommit()) {
                        commit.commit(write.prepareCommit());
                    }
                }
                catalog.alterTable(otherId, Arrays.asList(
                        SchemaChange.updateColumnType("ts", current, true),
                        SchemaChange.renameColumn("ts", "branch_ts")), false);
                FileStoreTable main = (FileStoreTable) catalog.getTable(mainId);
                other = (FileStoreTable) catalog.getTable(otherId);
                Assertions.assertNotEquals(main.rowType().getFields().get(1).id(),
                        other.rowType().getFields().get(1).id());
                for (boolean wrappedFirst : new boolean[] {true, false}) {
                    FileStoreTable wrapped = wrappedFirst ? main : main.copy(Collections.singletonMap(
                            org.apache.paimon.CoreOptions.SCAN_PRIMARY_BRANCH.key(), "primary"));
                    Table pair = new FallbackReadFileStoreTable(wrapped, other, wrappedFirst);
                    RecordingPaimonCatalogOps ops = new RecordingPaimonCatalogOps();
                    ops.table = pair;
                    PaimonScanPlanProvider provider = new PaimonScanPlanProvider(
                            PaimonCatalogProperties.of(Collections.emptyMap()), ops);
                    PaimonTableHandle handle = new PaimonTableHandle(
                            "db", mainId.getObjectName(), Collections.singletonList("id"), Collections.emptyList());
                    ConnectorSession session = sessionWithProps(Collections.emptyMap());
                    List<ConnectorScanRange> ranges = provider.planScan(session,
                            ConnectorScanRequest.builder(handle,
                                    Collections.singletonList(new PaimonColumnHandle("ts", 1))).build());
                    Assertions.assertFalse(ranges.isEmpty());
                    Assertions.assertTrue(ranges.stream().noneMatch(range -> range.getPath().isPresent()),
                            "historical timestamp routing must use the selected branch field IDs");
                    ranges = provider.planScan(session, ConnectorScanRequest.builder(handle,
                            Collections.singletonList(new PaimonColumnHandle("id", 0)))
                            .filter(Optional.of(new org.apache.doris.connector.spi.pushdown.ConnectorIsNull(
                                    new ConnectorColumnRef("ts", ConnectorType.of("DATETIMEV2")), true))).build());
                    Assertions.assertFalse(ranges.isEmpty());
                    Assertions.assertTrue(ranges.stream().noneMatch(range -> range.getPath().isPresent()));
                    ranges = provider.planScan(session, ConnectorScanRequest.builder(handle,
                            Collections.singletonList(new PaimonColumnHandle("id", 0))).build());
                    Assertions.assertFalse(ranges.isEmpty());
                    Assertions.assertTrue(ranges.stream().allMatch(range -> range.getPath().isPresent()));
                }
            }
        }
    }

    @Test
    public void fallbackOrcUsesEachBranchOptionsAndSchemas(@TempDir Path warehouse) throws Exception {
        try (Catalog catalog = new FileSystemCatalog(LocalFileIO.create(),
                new org.apache.paimon.fs.Path(warehouse.toUri()))) {
            catalog.createDatabase("db", false);
            List<FileStoreTable> branches = new ArrayList<>();
            for (int branch = 0; branch < 2; branch++) {
                Identifier id = Identifier.create("db", "branch_" + branch);
                catalog.createTable(id, Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("event_time", new org.apache.paimon.types.LocalZonedTimestampType(6))
                        .partitionKeys("id").option("file.format", "orc")
                        .option(org.apache.paimon.format.OrcOptions.ORC_TIMESTAMP_LTZ_LEGACY_TYPE.key(),
                                String.valueOf(branch == 1))
                        .build(), false);
                if (branch == 1) {
                    // A fallback branch can own schema IDs that never existed on the primary branch.
                    catalog.alterTable(id, Collections.singletonList(SchemaChange.addColumn("unused", DataTypes.INT())),
                            false);
                    catalog.alterTable(id, Collections.singletonList(SchemaChange.dropColumn("unused")), false);
                } else {
                    catalog.alterTable(id, Collections.singletonList(SchemaChange.dropColumn("event_time")), false);
                    catalog.alterTable(id, Collections.singletonList(SchemaChange.addColumn("event_time",
                            new org.apache.paimon.types.LocalZonedTimestampType(6))), false);
                }
                FileStoreTable branchTable = (FileStoreTable) catalog.getTable(id);
                BatchWriteBuilder writer = branchTable.newBatchWriteBuilder();
                try (BatchTableWrite write = writer.newWrite()) {
                    write.write(GenericRow.of(branch, org.apache.paimon.data.Timestamp.fromEpochMillis(1000)));
                    try (BatchTableCommit commit = writer.newCommit()) {
                        commit.commit(write.prepareCommit());
                    }
                }
                branches.add(branchTable);
            }
            RecordingPaimonCatalogOps ops = new RecordingPaimonCatalogOps();
            ops.table = new org.apache.paimon.table.FallbackReadFileStoreTable(
                    branches.get(0), branches.get(1), true);
            PaimonScanPlanProvider provider = new PaimonScanPlanProvider(
                    PaimonCatalogProperties.of(Collections.emptyMap()), ops);
            PaimonTableHandle handle = new PaimonTableHandle(
                    "db", "branch_0", Collections.emptyList(), Collections.emptyList());
            List<ConnectorScanRange> ranges = provider.planScan(sessionWithProps(Collections.emptyMap()),
                    ConnectorScanRequest.builder(handle,
                            Collections.singletonList(new PaimonColumnHandle("event_time", 1))).build());
            Assertions.assertEquals(2, ranges.size());
            Assertions.assertEquals(1, ranges.stream().filter(range -> range.getPath().isPresent()).count());
            ranges = provider.planScan(sessionWithProps(Collections.emptyMap()),
                    ConnectorScanRequest.builder(handle,
                            Collections.singletonList(new PaimonColumnHandle("id", 0))).build());
            Assertions.assertEquals(2, ranges.size());
            Assertions.assertTrue(ranges.stream().allMatch(range -> range.getPath().isPresent()));
        }
    }

    @Test
    public void unusedLegacyOrcTimestampKeepsNativeMetadataScan(@TempDir Path warehouse) throws Exception {
        try (Catalog catalog = new FileSystemCatalog(LocalFileIO.create(),
                new org.apache.paimon.fs.Path(warehouse.toUri()))) {
            catalog.createDatabase("db", false);
            Identifier id = Identifier.create("db", "events");
            catalog.createTable(id, Schema.newBuilder()
                    .column("id", DataTypes.INT())
                    .column("event_time", new org.apache.paimon.types.LocalZonedTimestampType(6))
                    .option("file.format", "orc")
                    .option("orc.timestamp-ltz.legacy.type", "true")
                    .build(), false);
            Table table = catalog.getTable(id);
            BatchWriteBuilder builder = table.newBatchWriteBuilder();
            try (BatchTableWrite write = builder.newWrite()) {
                write.write(GenericRow.of(1, org.apache.paimon.data.Timestamp.fromEpochMillis(1000)));
                try (BatchTableCommit commit = builder.newCommit()) {
                    commit.commit(write.prepareCommit());
                }
            }
            RecordingPaimonCatalogOps ops = new RecordingPaimonCatalogOps();
            ops.table = table;
            PaimonScanPlanProvider provider = new PaimonScanPlanProvider(
                    PaimonCatalogProperties.of(Collections.emptyMap()), ops);
            PaimonTableHandle handle = new PaimonTableHandle(
                    "db", "events", Collections.emptyList(), Collections.emptyList());
            ConnectorSession session = sessionWithProps(Collections.emptyMap());
            List<ConnectorColumnHandle> metadataProjection = Arrays.asList(
                    new PaimonColumnHandle("id", 0), new PaimonColumnHandle(PAIMON_FILE_PATH_COL, -1));
            List<ConnectorScanRange> nativeRanges = provider.planScan(session,
                    ConnectorScanRequest.builder(handle, metadataProjection).build());
            Assertions.assertFalse(nativeRanges.isEmpty());
            Assertions.assertTrue(nativeRanges.stream().allMatch(range -> range.getPath().isPresent()));

            Map<String, String> rustProperties = new HashMap<>();
            rustProperties.put("enable_paimon_rust_reader", "true");
            rustProperties.put("enable_file_scanner_v2", "true");
            List<ConnectorScanRange> rustEnabledMetadataRanges = provider.planScan(
                    sessionWithProps(rustProperties),
                    ConnectorScanRequest.builder(handle, metadataProjection)
                            .backendCapabilities(Collections.singleton(
                                    PaimonRustReaderSelector.BACKEND_CAPABILITY))
                            .build());
            Assertions.assertTrue(rustEnabledMetadataRanges.stream()
                            .allMatch(range -> range.getPath().isPresent()),
                    "metadata columns must remain on the native reader when Rust is enabled");

            List<ConnectorScanRange> timestampRanges = provider.planScan(session,
                    ConnectorScanRequest.builder(handle,
                            Collections.singletonList(new PaimonColumnHandle("event_time", 1))).build());
            Assertions.assertFalse(timestampRanges.isEmpty());
            Assertions.assertTrue(timestampRanges.stream().noneMatch(range -> range.getPath().isPresent()));
            List<ConnectorScanRange> filterRanges = provider.planScan(session,
                    ConnectorScanRequest.builder(handle,
                            Collections.singletonList(new PaimonColumnHandle("id", 0)))
                    .filter(Optional.of(new org.apache.doris.connector.spi.pushdown.ConnectorIsNull(
                            new ConnectorColumnRef("event_time", ConnectorType.of("TIMESTAMPTZ", 6, -1)), true)))
                    .build());
            Assertions.assertFalse(filterRanges.isEmpty());
            Assertions.assertTrue(filterRanges.stream().noneMatch(range -> range.getPath().isPresent()));

            List<ConnectorScanRange> mixedRanges = provider.planScan(session,
                    ConnectorScanRequest.builder(handle, Arrays.asList(
                            new PaimonColumnHandle("event_time", 1),
                            new PaimonColumnHandle(PAIMON_FILE_PATH_COL, -1),
                            new PaimonColumnHandle("__paimon_row_index", -1))).build());
            Assertions.assertFalse(mixedRanges.isEmpty());
            Assertions.assertTrue(mixedRanges.stream().noneMatch(range -> range.getPath().isPresent()));

            // Historical files can retain a dropped LTZ column that the current scan never decodes.
            catalog.alterTable(id, Collections.singletonList(SchemaChange.dropColumn("event_time")), false);
            ops.table = catalog.getTable(id);
            List<ConnectorScanRange> historicalRanges = provider.planScan(session,
                    ConnectorScanRequest.builder(new PaimonTableHandle(
                            "db", "events", Collections.emptyList(), Collections.emptyList()), metadataProjection)
                    .build());
            Assertions.assertFalse(historicalRanges.isEmpty());
            Assertions.assertTrue(historicalRanges.stream().allMatch(range -> range.getPath().isPresent()));
        }
    }

    @Test
    public void nativeFileIsSubSplitWhenFileSplitSizeForcesIt(@TempDir Path warehouse) throws Exception {
        // An append-only (no-PK) table yields a native-eligible raw file; a small file_split_size forces
        // that single file to slice into >=2 contiguous sub-ranges end-to-end through planScan.
        try (Catalog catalog = new FileSystemCatalog(LocalFileIO.create(),
                new org.apache.paimon.fs.Path(warehouse.toUri()))) {
            catalog.createDatabase("db", false);
            Identifier id = Identifier.create("db", "t");
            catalog.createTable(id, Schema.newBuilder()
                    .column("id", DataTypes.INT())
                    .column("val", DataTypes.BIGINT())
                    .build(), false);   // no primary key -> append-only -> convertToRawFiles present
            Table table = catalog.getTable(id);
            BatchWriteBuilder wb = table.newBatchWriteBuilder();
            try (BatchTableWrite write = wb.newWrite()) {
                for (int i = 0; i < 200; i++) {
                    write.write(GenericRow.of(i, (long) i * 10));
                }
                List<CommitMessage> messages = write.prepareCommit();
                try (BatchTableCommit commit = wb.newCommit()) {
                    commit.commit(messages);
                }
            }

            // Precondition: exactly ONE native raw file, so the contiguous-tiling check is over one file.
            List<RawFile> rawFiles = new ArrayList<>();
            for (Split s : table.newReadBuilder().newScan().plan().splits()) {
                if (s instanceof DataSplit) {
                    ((DataSplit) s).convertToRawFiles().ifPresent(rawFiles::addAll);
                }
            }
            Assertions.assertEquals(1, rawFiles.size(),
                    "fixture precondition: append-only commit must yield exactly one native raw file");
            long fileLength = rawFiles.get(0).length();
            Assertions.assertTrue(fileLength > 0, "fixture raw file must be non-empty");
            long splitSize = Math.max(1L, fileLength / 3);   // ~3 sub-ranges

            RecordingPaimonCatalogOps ops = new RecordingPaimonCatalogOps();
            ops.table = table;
            PaimonScanPlanProvider provider = new PaimonScanPlanProvider(PaimonCatalogProperties.of(Collections.emptyMap()), ops);
            PaimonTableHandle handle = new PaimonTableHandle(
                    "db", "t", Collections.emptyList(), Collections.emptyList());
            List<ConnectorColumnHandle> noColumns = Collections.emptyList();

            // Small file_split_size -> the single native file MUST sub-split into >=2 contiguous ranges.
            // WHY: this is the whole fix — one scanner per large file becomes N parallel sub-ranges.
            // MUTATION: neuter computeFileSplitOffsets to a single whole-file range -> nativeRanges==1 -> red.
            ConnectorSession splitting = sessionWithProps(
                    Map.of("file_split_size", String.valueOf(splitSize), "enable_external_scan_task_reuse", "true"),
                    new TestStatementScope());
            List<ConnectorScanRange> ranges = provider.planScan(splitting,
                    ConnectorScanRequest.builder(handle, noColumns)
                    .countPushdown(false).build());
            List<ConnectorScanRange> nativeRanges = new ArrayList<>();
            for (ConnectorScanRange r : ranges) {
                if (r.getPath().isPresent()) {   // native ranges carry a file path; JNI ranges do not
                    nativeRanges.add(r);
                }
            }
            Assertions.assertTrue(nativeRanges.size() >= 2,
                    "a small file_split_size must sub-split the native file into >=2 ranges, got "
                            + nativeRanges.size());
            nativeRanges.sort(Comparator.comparingLong(ConnectorScanRange::getStart));
            long expectedStart = 0;
            for (ConnectorScanRange r : nativeRanges) {
                Assertions.assertEquals(expectedStart, r.getStart(),
                        "native sub-ranges must tile [0, fileLength) contiguously");
                Assertions.assertTrue(r.getLength() > 0, "every sub-range length must be positive");
                Assertions.assertEquals(fileLength, r.getFileSize(),
                        "every sub-range must report the WHOLE file size, not the sub-range length");
                expectedStart += r.getLength();
            }
            Assertions.assertEquals(fileLength, expectedStart,
                    "native sub-ranges must cover exactly [0, fileLength)");

            List<ConnectorScanRange> coarse = provider.planScan(splitting,
                    ConnectorScanRequest.builder(handle, noColumns).coarseSplitSize(fileLength * 2).build());
            Assertions.assertEquals(1, coarse.size());
            Assertions.assertEquals(fileLength * 2, coarse.get(0).getTargetSplitSize());
            Assertions.assertTrue(coarse.get(0).supportsBeSplitRefinement());

            ConnectorSession cappedSession = sessionWithProps(Map.of("max_file_split_num", "1"));
            List<ConnectorScanRange> capped = provider.planScan(cappedSession,
                    ConnectorScanRequest.builder(handle, noColumns).coarseSplitSize(splitSize).build());
            Assertions.assertEquals(1, capped.size(), "the count bound must survive coarse target selection");
            Assertions.assertEquals(0, capped.get(0).getStart());
            Assertions.assertEquals(fileLength, capped.get(0).getLength());

            // Contrast: with the default (large) split size the small file stays a SINGLE native range.
            List<ConnectorScanRange> whole = provider.planScan(sessionWithProps(Collections.emptyMap()),
                    ConnectorScanRequest.builder(handle, noColumns)
                    .build());
            long wholeNative = whole.stream().filter(r -> r.getPath().isPresent()).count();
            Assertions.assertEquals(1, wholeNative,
                    "with the default 32MB+ split size the small fixture file stays one native range");
        }
    }

    @Test
    public void avroRangesPreserveDeletionVectorAndBoundPrefixScans() {
        PaimonScanPlanProvider provider = new PaimonScanPlanProvider(
                PaimonCatalogProperties.of(new HashMap<>()), new RecordingPaimonCatalogOps(),
                new RecordingConnectorContext());
        RawFile file = new RawFile("oss://bkt/a/part.AVRO", 0L, 101L, 101L, "avro", 0L, 0L);
        DeletionFile dv = new DeletionFile("oss://bkt/a/index/dv.index", 8L, 16L, 4L);
        for (long target : new long[] {0, 1, 1024}) {
            List<PaimonScanRange> ranges = provider.buildNativeRanges(file, dv, "parquet",
                    Collections.emptyMap(), Collections.emptyMap(), target, 1024, 0);
            Assertions.assertEquals(target == 1 ? 2 : 1, ranges.size());
            long offset = 0;
            for (PaimonScanRange range : ranges) {
                Assertions.assertEquals(offset, range.getStart());
                Assertions.assertEquals("avro", range.getFileFormat());
                Assertions.assertFalse(range.supportsBeSplitRefinement());
                Assertions.assertNotNull(range.getProperties().get("paimon.deletion_file.path"));
                Assertions.assertEquals("8", range.getProperties().get("paimon.deletion_file.offset"));
                Assertions.assertEquals("16", range.getProperties().get("paimon.deletion_file.length"));
                offset += range.getLength();
            }
            Assertions.assertEquals(file.length(), offset);
        }
    }

    @Test
    public void buildNativeRangesAttachesSameDeletionVectorToEverySubRange() {
        RecordingConnectorContext ctx = new RecordingConnectorContext();
        PaimonScanPlanProvider provider = new PaimonScanPlanProvider(
                PaimonCatalogProperties.of(new HashMap<>()), new RecordingPaimonCatalogOps(), ctx);
        RawFile file = parquetRawFile("oss://bkt/a/part-0.parquet");
        DeletionFile dv = new DeletionFile("oss://bkt/a/index/dv-0.index", 8L, 16L, 4L);
        long target = Math.max(1L, file.length() / 3);   // force the file to sub-split into >=2 ranges

        List<PaimonScanRange> ranges = provider.buildNativeRanges(
                file, dv, "parquet", Collections.emptyMap(), Collections.emptyMap(), target, 64L * 1024 * 1024, 0);

        // WHY: the load-bearing correctness claim of FIX-NATIVE-SUBSPLIT — a paimon deletion vector is a
        // bitmap of GLOBAL file row positions, so EVERY sub-range of a DV-bearing file must carry the
        // same (unmodified) deletion file. If sub-ranges 2..N dropped it, their deleted rows would
        // reappear (merge-on-read corruption). MUTATION: attaching the DV only to the first (or last)
        // sub-range, or dropping it on sub-ranges -> a sub-range with a null/!= deletion_file.path -> red.
        Assertions.assertTrue(ranges.size() >= 2,
                "fixture must sub-split into >=2 ranges, got " + ranges.size());
        String expectedDv = ranges.get(0).getProperties().get("paimon.deletion_file.path");
        Assertions.assertNotNull(expectedDv,
                "the DV-bearing file's sub-ranges must carry a deletion file");
        for (PaimonScanRange r : ranges) {
            Assertions.assertEquals(expectedDv, r.getProperties().get("paimon.deletion_file.path"),
                    "every native sub-range must carry the same deletion vector (global-row-position DV)");
        }
    }

    @Test
    public void buildNativeRangesKeepsFileWholeWhenTargetNonPositive() {
        // Under COUNT(*) pushdown the native arm passes target size 0 so a native split that was NOT
        // siphoned to the count arm (no precomputed merged count) is kept WHOLE — legacy parity
        // (splittable=!applyCountPushdown). MUTATION: sub-splitting under count pushdown -> >1 range -> red.
        PaimonScanPlanProvider provider = new PaimonScanPlanProvider(
                PaimonCatalogProperties.of(new HashMap<>()), new RecordingPaimonCatalogOps());
        RawFile file = parquetRawFile("oss://bkt/a/part-0.parquet");

        List<PaimonScanRange> ranges = provider.buildNativeRanges(
                file, null, "parquet", Collections.emptyMap(), Collections.emptyMap(), 0L, 64L * 1024 * 1024, 0);

        Assertions.assertEquals(1, ranges.size(),
                "a non-positive target (COUNT(*) pushdown) must keep the file as one whole-file range");
        Assertions.assertEquals(0L, ranges.get(0).getStart());
        Assertions.assertEquals(file.length(), ranges.get(0).getLength(),
                "the whole-file range must span the entire file");
    }

    private static ConnectorSession sessionWithProps(Map<String, String> sessionProps) {
        return sessionWithProps(sessionProps, ConnectorStatementScope.NONE);
    }

    private static ConnectorSession sessionWithProps(
            Map<String, String> sessionProps, ConnectorStatementScope statementScope) {
        return sessionWithProps(sessionProps, statementScope, 0L);
    }

    private static ConnectorSession sessionWithProps(
            Map<String, String> sessionProps, ConnectorStatementScope statementScope, long catalogId) {
        return new ConnectorSession() {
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
                return "UTC";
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
                return sessionProps;
            }
        };
    }

    private static final class TestStatementScope implements ConnectorStatementScope {
        private final ConcurrentHashMap<String, Object> cache = new ConcurrentHashMap<>();
        private final Set<String> planningKeys = ConcurrentHashMap.newKeySet();

        @Override
        @SuppressWarnings("unchecked")
        public <T> T computeIfAbsent(String key, Supplier<T> loader) {
            return (T) cache.computeIfAbsent(key, ignored -> loader.get());
        }

        @Override
        public <T> T computeIfAbsentForPlanning(String key, Supplier<T> loader) {
            T value = computeIfAbsent(key, loader);
            planningKeys.add(key);
            return value;
        }

        @Override
        public void endPlanning() {
            planningKeys.forEach(cache::remove);
            planningKeys.clear();
        }

        /** Whether something was memoized under {@code key}, e.g. the statement reuse map. */
        boolean contains(String key) {
            return cache.containsKey(key);
        }
    }

    @Test
    public void isForceJniScannerEnabledReadsSessionProperty() {
        // FIX-FORCE-JNI-SCANNER (M-1): pins the EXACT session key ("force_jni_scanner", byte-identical to
        // SessionVariable.FORCE_JNI_SCANNER) and the default-false semantics. Both native sites (the split
        // router and the schema-evolution emit gate) hinge on reading this flag correctly. MUTATION: wrong
        // key, or defaulting true -> red.
        Assertions.assertTrue(PaimonScanPlanProvider.isForceJniScannerEnabled(
                sessionWithProps(Collections.singletonMap("force_jni_scanner", "true"))));
        Assertions.assertFalse(PaimonScanPlanProvider.isForceJniScannerEnabled(
                sessionWithProps(Collections.singletonMap("force_jni_scanner", "false"))));
        Assertions.assertFalse(PaimonScanPlanProvider.isForceJniScannerEnabled(
                sessionWithProps(Collections.emptyMap())), "absent flag must default to false");
        Assertions.assertFalse(PaimonScanPlanProvider.isForceJniScannerEnabled(null),
                "a null session must default to false");
    }

    @Test
    public void disabledScanReuseDoesNotDisableSplitTypeFiltering() {
        Map<String, String> sessionProperties = new HashMap<>();
        sessionProperties.put("enable_external_scan_task_reuse", "false");
        sessionProperties.put("ignore_split_type", "IGNORE_NATIVE");

        Assertions.assertEquals("IGNORE_NATIVE", PaimonScanPlanProvider.resolveIgnoreSplitType(
                sessionWithProps(sessionProperties)));
    }

    // ---------------------------------------------------------------------
    // FIX-REST-VENDED — per-table vended credentials overlaid as location.*
    // ---------------------------------------------------------------------

    @Test
    public void extractVendedTokenEmptyForNullAndNonRestFileIO() {
        // WHY: vended credentials must be attempted ONLY for REST tables (RESTTokenFileIO). A null
        // table, a table with no FileIO, and a table with a non-REST FileIO must ALL yield nothing —
        // never leak/attempt a token. MUTATION: vending for any FileIO type -> red. (The positive
        // RESTTokenFileIO branch needs a live REST stack -> covered by the fe-core bridge test + E2E.)
        Assertions.assertTrue(PaimonScanPlanProvider.extractVendedToken(null).isEmpty(),
                "a null table yields no vended token");

        FakePaimonTable nullFileIo = new FakePaimonTable(
                "t1", rowType("id"), Collections.emptyList(), Collections.emptyList());
        Assertions.assertTrue(PaimonScanPlanProvider.extractVendedToken(nullFileIo).isEmpty(),
                "a table with no FileIO yields no vended token");

        FakePaimonTable nonRest = new FakePaimonTable(
                "t1", rowType("id"), Collections.emptyList(), Collections.emptyList());
        nonRest.fileIO = LocalFileIO.create();   // a real, non-REST FileIO
        Assertions.assertTrue(PaimonScanPlanProvider.extractVendedToken(nonRest).isEmpty(),
                "a non-RESTTokenFileIO table must yield no vended token");
    }

    /** A ConnectorContext whose getStorageProperties() (typed fe-filesystem seam, P1-T04) and
     * vendStorageCredentials return fixed normalized maps. The engine's real StorageProperties
     * binding/normalization is exercised by the fe-core DefaultConnectorContextStoragePropsTest /
     * DefaultConnectorContextVendTest; here we pin the connector wiring (static creds sourced from
     * toBackendProperties().toMap(), overlay order, and that the raw catalog aliases are NOT shipped). */
    private static ConnectorContext scanContext(Map<String, String> backendStatic, Map<String, String> vended) {
        ConnectorStorageContext storage = new ConnectorStorageContext() {
            @Override
            public List<StorageProperties> getStorageProperties() {
                return backendStatic.isEmpty()
                        ? Collections.emptyList()
                        : Collections.singletonList(fakeBackendStorage(backendStatic));
            }

            @Override
            public Map<String, String> vendStorageCredentials(Map<String, String> raw) {
                return vended;
            }
        };
        return scanContext(storage);
    }

    private static ConnectorContext scanContext(ConnectorStorageContext storage) {
        return new ConnectorContext() {
            @Override
            public String getCatalogName() {
                return "c";
            }

            @Override
            public long getCatalogId() {
                return 0;
            }

            @Override
            public ConnectorStorageContext getStorageContext() {
                return storage;
            }
        };
    }

    /**
     * A fe-filesystem {@link StorageProperties} whose {@code toBackendProperties().toMap()} returns the
     * given BE-canonical map — mirrors how a real object-store binding (e.g. S3FileSystemProperties IS-A
     * {@link BackendStorageProperties}) hands BE creds to the connector. The connector consumes ONLY this
     * typed seam for static creds (P1-T04), so the fake exercises exactly that path. (HDFS has no typed BE
     * model in fe-filesystem yet, so a real HDFS catalog yields no entry here — see DV-004 / R-007.)
     */
    private static StorageProperties fakeBackendStorage(Map<String, String> beMap) {
        return fakeBackendStorage("fake", beMap);
    }

    private static StorageProperties fakeBackendStorage(String provider, Map<String, String> beMap) {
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
                return provider;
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

    @Test
    public void getScanNodePropertiesNormalizesStaticCreds() {
        FakePaimonTable table = new FakePaimonTable(
                "t1", rowType("id"), Collections.emptyList(), Collections.emptyList());
        PaimonTableHandle handle = new PaimonTableHandle(
                "db1", "t1", Collections.emptyList(), Collections.emptyList());
        handle.setPaimonTable(table);

        // The connector holds the RAW catalog aliases; the engine seam returns the BE-canonical map.
        Map<String, String> props = new HashMap<>();
        props.put("s3.access_key", "raw-ak");
        props.put("s3.secret_key", "raw-sk");

        Map<String, String> backendStatic = new HashMap<>();
        backendStatic.put("AWS_ACCESS_KEY", "ak");
        backendStatic.put("AWS_SECRET_KEY", "sk");
        backendStatic.put("AWS_ENDPOINT", "ep");

        PaimonScanPlanProvider provider = new PaimonScanPlanProvider(
                PaimonCatalogProperties.of(props), new RecordingPaimonCatalogOps(),
                scanContext(backendStatic, Collections.emptyMap()));

        Map<String, String> scanProps = provider.getScanNodeProperties(
                null, handle, Collections.emptyList(), Optional.empty());

        // WHY (BLOCKER B-9): BE's native (FILE_S3) reader understands ONLY AWS_* keys. The connector
        // must ship the engine-normalized canonical creds under location.*, NOT the raw catalog aliases
        // (s3.access_key/…) which BE cannot read (403 on a private bucket). MUTATION: re-introducing the
        // raw passthrough -> location.s3.access_key present / location.AWS_ACCESS_KEY absent -> red.
        Assertions.assertEquals("ak", scanProps.get("location.AWS_ACCESS_KEY"));
        Assertions.assertEquals("sk", scanProps.get("location.AWS_SECRET_KEY"));
        Assertions.assertEquals("ep", scanProps.get("location.AWS_ENDPOINT"));
        Assertions.assertFalse(scanProps.containsKey("location.s3.access_key"),
                "the raw catalog alias must NOT reach BE (that is the B-9 bug)");
        Assertions.assertFalse(scanProps.containsKey("location.s3.secret_key"),
                "the raw catalog alias must NOT reach BE (that is the B-9 bug)");
    }

    @Test
    public void getScanNodePropertiesOverlaysVendedCreds() {
        FakePaimonTable table = new FakePaimonTable(
                "t1", rowType("id"), Collections.emptyList(), Collections.emptyList());
        PaimonTableHandle handle = new PaimonTableHandle(
                "db1", "t1", Collections.emptyList(), Collections.emptyList());
        handle.setPaimonTable(table);

        // Static (engine-normalized) creds; vended (REST per-table) creds collide on AWS_ACCESS_KEY /
        // AWS_ENDPOINT and must WIN (legacy precedence: vended overlays static).
        Map<String, String> backendStatic = new HashMap<>();
        backendStatic.put("AWS_ACCESS_KEY", "static-ak");
        backendStatic.put("AWS_ENDPOINT", "static-ep");

        Map<String, String> vended = new HashMap<>();
        vended.put("AWS_ACCESS_KEY", "vended-ak");
        vended.put("AWS_SECRET_KEY", "vended-sk");
        vended.put("AWS_TOKEN", "vended-tok");
        vended.put("AWS_ENDPOINT", "vended-ep");

        PaimonScanPlanProvider provider = new PaimonScanPlanProvider(
                PaimonCatalogProperties.of(new HashMap<>()), new RecordingPaimonCatalogOps(), scanContext(backendStatic, vended));

        Map<String, String> scanProps = provider.getScanNodeProperties(
                null, handle, Collections.emptyList(), Optional.empty());

        // WHY (BLOCKER): native-reader REST tables must receive normalized vended AWS_* creds under
        // location.*; without them BE hits the object store with no credentials (403). Vended overlays
        // static (legacy precedence). MUTATION: no overlay loop / context not threaded -> AWS_* absent
        // -> red; overlaying static AFTER vended -> the colliding location.AWS_ACCESS_KEY/ENDPOINT keep
        // the static value -> red.
        Assertions.assertEquals("vended-ak", scanProps.get("location.AWS_ACCESS_KEY"));
        Assertions.assertEquals("vended-sk", scanProps.get("location.AWS_SECRET_KEY"));
        Assertions.assertEquals("vended-tok", scanProps.get("location.AWS_TOKEN"));
        Assertions.assertEquals("vended-ep", scanProps.get("location.AWS_ENDPOINT"),
                "vended creds must overlay (win over) the static location key on collision");
    }

    @Test
    public void getScanNodePropertiesNoContextNoStorageProps() {
        FakePaimonTable table = new FakePaimonTable(
                "t1", rowType("id"), Collections.emptyList(), Collections.emptyList());
        PaimonTableHandle handle = new PaimonTableHandle(
                "db1", "t1", Collections.emptyList(), Collections.emptyList());
        handle.setPaimonTable(table);

        Map<String, String> props = new HashMap<>();
        props.put("s3.access_key", "raw-ak");
        // 2-arg ctor -> context == null (the offline harness path).
        PaimonScanPlanProvider provider = new PaimonScanPlanProvider(PaimonCatalogProperties.of(props), new RecordingPaimonCatalogOps());

        Map<String, String> scanProps = provider.getScanNodeProperties(
                null, handle, Collections.emptyList(), Optional.empty());

        // WHY: the connector cannot normalize static creds without the engine seam, so with no context
        // (offline only — production always wires one) it emits NO storage props — never the broken raw
        // aliases that BE cannot read. MUTATION: NPE on null context, or re-adding the raw passthrough
        // -> location.s3.access_key present -> red.
        Assertions.assertFalse(scanProps.containsKey("location.s3.access_key"),
                "no context -> the raw alias must not be shipped to BE");
        Assertions.assertFalse(scanProps.containsKey("location.AWS_ACCESS_KEY"),
                "no context -> no normalized overlay");
    }

    @Test
    public void customOssEndpointRetainsProviderForScanAndVectorRouting(@TempDir Path warehouse) throws Exception {
        DataSplit split = buildRealDataSplit(warehouse);
        TableSchema schema = new TableSchema(0, List.of(DataTypes.FIELD(0, "id", DataTypes.INT().notNull()),
                DataTypes.FIELD(1, "val", DataTypes.BIGINT())), 1, List.of(), List.of("id"),
                Map.of("bucket", "1"), "");
        FileStoreTable table = FileStoreTableFactory.create(LocalFileIO.create(),
                new org.apache.paimon.fs.Path("oss://bucket/table"), schema, CatalogEnvironment.empty());
        ConnectorSession session = sessionWithProps(Map.of("enable_paimon_rust_reader", "true",
                "enable_file_scanner_v2", "true"));
        // Both providers serialize the same Jindo class and custom host without a DLS suffix.
        Map<String, String> backend = Map.of("fs.oss.endpoint", "custom.example.org",
                "fs.oss.impl", "com.aliyun.jindodata.oss.JindoOssFileSystem");
        for (String name : List.of("OSS", "OSS_HDFS")) {
            ConnectorContext context = scanContextWithStorage(List.of(fakeBackendStorage(name, backend)));
            PaimonScanPlanProvider provider = new PaimonScanPlanProvider(
                    PaimonCatalogProperties.of(Map.of()), new RecordingPaimonCatalogOps(), context);
            PaimonRustReaderSelector selector = new PaimonRustReaderSelector(session, true, table,
                    provider.rustStorageProperties(), false, false, false);
            Assertions.assertEquals("OSS".equals(name), selector.canRead(split), name);
            Assertions.assertEquals("OSS".equals(name), selector.canPlanVectorSearch(), name);
        }
    }

    @Test
    public void getScanNodePropertiesSkipsStoragePropsWithoutBackendMappingAndMergesRest() {
        FakePaimonTable table = new FakePaimonTable(
                "t1", rowType("id"), Collections.emptyList(), Collections.emptyList());
        PaimonTableHandle handle = new PaimonTableHandle(
                "db1", "t1", Collections.emptyList(), Collections.emptyList());
        handle.setPaimonTable(table);

        Map<String, String> beMap = new HashMap<>();
        beMap.put("AWS_ACCESS_KEY", "ak");
        beMap.put("AWS_ENDPOINT", "ep");
        // A typed list mixing a backend WITHOUT a BE model (toBackendProperties() empty — the real HDFS
        // case, see DV-004/R-007) and a real object-store backend. Exercises the two facets the single-entry
        // tests miss: the .ifPresent skip and the multi-entry putAll merge.
        List<StorageProperties> storage =
                Arrays.asList(fakeStorageWithoutBackend(), fakeBackendStorage(beMap));

        PaimonScanPlanProvider provider = new PaimonScanPlanProvider(
                PaimonCatalogProperties.of(new HashMap<>()), new RecordingPaimonCatalogOps(), scanContextWithStorage(storage));

        Map<String, String> scanProps = provider.getScanNodeProperties(
                null, handle, Collections.emptyList(), Optional.empty());

        // WHY: a StorageProperties with no BE model (Optional.empty()) must be SKIPPED, never crash, while
        // a real object-store entry alongside it still ships its AWS_* under location.* (the merge loop).
        // MUTATION: .ifPresent -> .get()/.orElseThrow() -> NoSuchElementException on the empty entry -> red;
        // dropping the iteration / merge -> location.AWS_ACCESS_KEY absent -> red.
        Assertions.assertEquals("ak", scanProps.get("location.AWS_ACCESS_KEY"));
        Assertions.assertEquals("ep", scanProps.get("location.AWS_ENDPOINT"));
    }

    /** A ConnectorContext whose getStorageProperties() returns the given typed list verbatim (no vended). */
    private static ConnectorContext scanContextWithStorage(List<StorageProperties> storage) {
        ConnectorStorageContext storageContext = new ConnectorStorageContext() {
            @Override
            public List<StorageProperties> getStorageProperties() {
                return storage;
            }
        };
        return new ConnectorContext() {
            @Override
            public String getCatalogName() {
                return "c";
            }

            @Override
            public long getCatalogId() {
                return 0;
            }

            @Override
            public ConnectorStorageContext getStorageContext() {
                return storageContext;
            }
        };
    }

    /** A fe-filesystem {@link StorageProperties} with NO backend model — toBackendProperties() defaults to
     * Optional.empty() (the real HDFS case: HdfsFileSystemProvider has no typed BE binding, DV-004/R-007). */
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

    // ---- FIX-JDBC-DRIVER-URL (B-8a): BE-bound driver_url resolution + paimon.jdbc.* alias ----

    /** A ConnectorContext whose getEnvironment() returns a fixed map (for jdbc_drivers_dir resolution). */
    private static ConnectorContext envContext(Map<String, String> env) {
        return new ConnectorContext() {
            @Override
            public String getCatalogName() {
                return "c";
            }

            @Override
            public long getCatalogId() {
                return 0;
            }

            @Override
            public Map<String, String> getEnvironment() {
                return env;
            }
        };
    }

    @Test
    public void backendOptionsResolveBareDriverUrl() {
        Map<String, String> props = new HashMap<>();
        props.put("paimon.catalog.type", "jdbc");
        props.put("jdbc.driver_url", "mysql.jar");
        props.put("jdbc.driver_class", "com.mysql.cj.jdbc.Driver");
        PaimonScanPlanProvider provider = new PaimonScanPlanProvider(
                PaimonCatalogProperties.of(props), new RecordingPaimonCatalogOps(),
                envContext(Collections.singletonMap("jdbc_drivers_dir", "/opt/drivers")));

        Map<String, String> opts = provider.getBackendPaimonOptions();

        // WHY (BLOCKER B-8a): BE does new URL(value) (JdbcDriverUtils.registerDriver); a bare
        // "mysql.jar" throws MalformedURLException, so FE must ship a full scheme-bearing URL.
        // MUTATION: forwarding the raw value -> "mysql.jar" (no scheme) -> red.
        Assertions.assertEquals("file:///opt/drivers/mysql.jar", opts.get("jdbc.driver_url"));
        Assertions.assertEquals("com.mysql.cj.jdbc.Driver", opts.get("jdbc.driver_class"));
    }

    @Test
    public void backendOptionsHonorPaimonJdbcAlias() {
        Map<String, String> props = new HashMap<>();
        props.put("paimon.catalog.type", "jdbc");
        props.put("paimon.jdbc.driver_url", "mysql.jar");
        props.put("paimon.jdbc.driver_class", "com.mysql.cj.jdbc.Driver");
        PaimonScanPlanProvider provider = new PaimonScanPlanProvider(
                PaimonCatalogProperties.of(props), new RecordingPaimonCatalogOps(),
                envContext(Collections.singletonMap("jdbc_drivers_dir", "/opt/drivers")));

        Map<String, String> opts = provider.getBackendPaimonOptions();

        // WHY (BLOCKER B-8a): the startsWith("jdbc.") filter drops the paimon.jdbc.* alias form
        // entirely, so BE never receives the driver. The fix reads either alias and emits the
        // canonical jdbc.* key (BE PaimonJdbcDriverUtils accepts both). MUTATION: dropping the alias
        // -> driver_url/class absent -> red.
        Assertions.assertEquals("file:///opt/drivers/mysql.jar", opts.get("jdbc.driver_url"));
        Assertions.assertEquals("com.mysql.cj.jdbc.Driver", opts.get("jdbc.driver_class"));
        Assertions.assertFalse(opts.containsKey("paimon.jdbc.driver_url"),
                "the raw paimon.jdbc.* alias key must not be shipped to BE");
    }

    @Test
    public void backendOptionsResolveWhenBothAliasesSet() {
        Map<String, String> props = new HashMap<>();
        props.put("paimon.catalog.type", "jdbc");
        // Both alias forms present with DIFFERENT values. PaimonJdbcMetaStoreProperties declares the
        // driver_url aliases as {paimon.jdbc.driver_url, jdbc.driver_url}, and declaration order is
        // priority order -> the paimon.jdbc.* value wins (legacy priority).
        props.put("paimon.jdbc.driver_url", "postgres.jar");
        props.put("jdbc.driver_url", "mysql.jar");
        props.put("paimon.jdbc.driver_class", "org.postgresql.Driver");
        props.put("jdbc.driver_class", "com.mysql.cj.jdbc.Driver");
        PaimonScanPlanProvider provider = new PaimonScanPlanProvider(
                PaimonCatalogProperties.of(props), new RecordingPaimonCatalogOps(),
                envContext(Collections.singletonMap("jdbc_drivers_dir", "/opt/drivers")));

        Map<String, String> opts = provider.getBackendPaimonOptions();

        // WHY: the forwarding loop copies the raw jdbc.driver_url="mysql.jar"; the explicit
        // alias-aware put must OVERRIDE it with the resolved paimon.jdbc.* value (priority parity),
        // and the raw mysql.jar must NOT leak through. MUTATION: dropping the override (or flipping
        // the alias priority) -> jdbc.driver_url ends as the raw/wrong "mysql.jar" -> red.
        Assertions.assertEquals("file:///opt/drivers/postgres.jar", opts.get("jdbc.driver_url"));
        Assertions.assertEquals("org.postgresql.Driver", opts.get("jdbc.driver_class"));
        Assertions.assertFalse(opts.values().contains("mysql.jar"),
                "the raw lower-priority alias value must not survive in the BE options");
    }

    @Test
    public void backendOptionsResolveAPaddedDriverUrl() {
        Map<String, String> props = new HashMap<>();
        props.put("paimon.catalog.type", "jdbc");
        props.put("paimon.jdbc.driver_url", "  mysql.jar  ");
        props.put("paimon.jdbc.driver_class", "  com.mysql.cj.jdbc.Driver  ");
        PaimonScanPlanProvider provider = new PaimonScanPlanProvider(
                PaimonCatalogProperties.of(props), new RecordingPaimonCatalogOps(),
                envContext(Collections.singletonMap("jdbc_drivers_dir", "/opt/drivers")));

        Map<String, String> opts = provider.getBackendPaimonOptions();

        // WHY: these two keys are what the BE turns into a real URL and a real Class.forName. Reading
        // them from the bound jdbc properties (rather than re-scanning the raw map) means a padded value
        // is trimmed before it is resolved -- otherwise BE gets "file:///opt/drivers/  mysql.jar  " and
        // fails at load time with an error naming neither the property nor the padding.
        // MUTATION: forwarding the raw value -> the resolved url keeps the spaces -> red.
        Assertions.assertEquals("file:///opt/drivers/mysql.jar", opts.get("jdbc.driver_url"));
        Assertions.assertEquals("com.mysql.cj.jdbc.Driver", opts.get("jdbc.driver_class"));
    }

    @Test
    public void backendOptionsPreserveSchemeBearingDriverUrl() {
        Map<String, String> props = new HashMap<>();
        props.put("paimon.catalog.type", "jdbc");
        props.put("jdbc.driver_url", "file:///custom/path/mysql.jar");
        props.put("jdbc.driver_class", "com.mysql.cj.jdbc.Driver");
        PaimonScanPlanProvider provider = new PaimonScanPlanProvider(
                PaimonCatalogProperties.of(props), new RecordingPaimonCatalogOps(), envContext(Collections.emptyMap()));

        // A value already carrying a scheme is shipped unchanged (no double-prefixing).
        Assertions.assertEquals("file:///custom/path/mysql.jar",
                provider.getBackendPaimonOptions().get("jdbc.driver_url"));
    }

    @Test
    public void backendOptionsEmptyForNonJdbcFlavor() {
        Map<String, String> props = new HashMap<>();
        props.put("paimon.catalog.type", "filesystem");
        props.put("jdbc.driver_url", "mysql.jar");
        PaimonScanPlanProvider provider = new PaimonScanPlanProvider(
                PaimonCatalogProperties.of(props), new RecordingPaimonCatalogOps(), envContext(Collections.emptyMap()));

        // Regression guard: the driver_url logic must not leak into non-JDBC flavors.
        Assertions.assertTrue(provider.getBackendPaimonOptions().isEmpty());
    }

    @Test
    public void backendOptionsForwardJniIoManagerRegardlessOfMetastore() {
        Map<String, String> props = new HashMap<>();
        // filesystem (non-jdbc) metastore: the common Paimon primary-key merge-read case #65332
        // targets. The three JNI IOManager options MUST still reach BE.
        props.put("paimon.catalog.type", "filesystem");
        props.put("paimon.jni.enable_jni_io_manager", "true");
        props.put("paimon.jni.io_manager.tmp_dir", "/tmp/doris-paimon");
        props.put("paimon.jni.io_manager.impl_class", "org.example.CustomIOManager");
        PaimonScanPlanProvider provider = new PaimonScanPlanProvider(
                PaimonCatalogProperties.of(props), new RecordingPaimonCatalogOps(), envContext(Collections.emptyMap()));

        Map<String, String> opts = provider.getBackendPaimonOptions();

        // WHY (#65332): BE's PaimonJniScanner spills through the Paimon IOManager only when FE ships
        // jni.enable_jni_io_manager (BE re-adds the paimon. prefix). Before the fix a non-jdbc
        // catalog returned emptyMap(), so the flag never reached BE and primary-key merge reads
        // could OOM. The "paimon." connector prefix must be stripped exactly once.
        // WHY these exact names (#65955): the namespace moved paimon.doris.* -> paimon.jni.* on BOTH
        // sides simultaneously, and BE (paimon_jni_reader.cpp / PaimonJniScanner.ENABLE_JNI_IO_MANAGER)
        // now reads ONLY paimon.jni.*. Keeping the old spelling here compiles and merges cleanly but
        // silently disables the IOManager — so the literals are the contract, not an implementation detail.
        // MUTATION: gating the JNI collection behind the jdbc check, dropping the prefix strip, or
        // reverting any key to doris.* -> keys absent/misnamed -> red.
        Assertions.assertEquals("true", opts.get("jni.enable_jni_io_manager"));
        Assertions.assertEquals("/tmp/doris-paimon", opts.get("jni.io_manager.tmp_dir"));
        Assertions.assertEquals("org.example.CustomIOManager", opts.get("jni.io_manager.impl_class"));
        Assertions.assertEquals(3, opts.size());
    }

    @Test
    public void backendOptionsDropRetiredFileReaderAsyncOptOut() {
        Map<String, String> props = new HashMap<>();
        props.put("paimon.catalog.type", "filesystem");
        props.put("paimon.jni.enable_file_reader_async", "false");
        PaimonScanPlanProvider provider = new PaimonScanPlanProvider(
                PaimonCatalogProperties.of(props), new RecordingPaimonCatalogOps(), envContext(Collections.emptyMap()));

        Map<String, String> opts = provider.getBackendPaimonOptions();

        // WHY (#65365 -> #65955): the opt-out was forwarded while BE's PaimonJniScanner still applied
        // table.copy(buildTableOptions(..)); #65955 deleted that override wholesale, so the key is now
        // consumed by nobody and the equivalent knob is the catalog-level table option
        // "paimon.table-option.file-reader-async-threshold" (PaimonTableOptions). Forwarding a key BE
        // ignores would advertise an opt-out that silently does nothing.
        // MUTATION: re-adding jni.enable_file_reader_async to BACKEND_PAIMON_JNI_OPTIONS (e.g. a future
        // rebase re-porting #65365) -> non-empty -> red.
        Assertions.assertTrue(opts.isEmpty());
    }

    // ---- FIX-SCHEMA-EVOLUTION (B-1a): native-reader schema dictionary ----

    @Test
    public void buildSchemaInfoCarriesFieldIdsNamesAndScalarTag() {
        // WHY (B-1a): BE matches file<->table columns BY paimon field id; the id+name on each top-level
        // field are the join keys. Scalars carry a single placeholder tag because BE reads type.type only
        // as a nested-vs-scalar discriminator. MUTATION: dropping setId/setName -> ids/names absent -> BE
        // can't field-id-match -> falls back to by-name (the silent wrong-rows bug).
        List<DataField> fields = Arrays.asList(
                new DataField(7, "id", DataTypes.INT()),
                new DataField(9, "name", DataTypes.STRING()));

        TSchema schema = PaimonScanPlanProvider.buildSchemaInfo(3L, fields, false);

        Assertions.assertEquals(3L, schema.getSchemaId());
        List<TFieldPtr> top = schema.getRootField().getFields();
        Assertions.assertEquals(2, top.size());
        Assertions.assertEquals(7, top.get(0).getFieldPtr().getId());
        Assertions.assertEquals("id", top.get(0).getFieldPtr().getName());
        Assertions.assertEquals(TPrimitiveType.STRING, top.get(0).getFieldPtr().getType().getType());
        Assertions.assertEquals(9, top.get(1).getFieldPtr().getId());
        Assertions.assertEquals("name", top.get(1).getFieldPtr().getName());
    }

    @Test
    public void buildSchemaInfoCarriesTimestampSemantics() {
        List<DataField> fields = Arrays.asList(
                new DataField(7, "ts", DataTypes.TIMESTAMP(9)),
                new DataField(8, "ts_ltz", DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(9)),
                new DataField(9, "nested", DataTypes.ROW(DataTypes.FIELD(10, "events",
                        DataTypes.ARRAY(DataTypes.MAP(DataTypes.STRING(), DataTypes.ROW(
                                DataTypes.FIELD(11, "at", DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(9)))))))),
                new DataField(12, "id", DataTypes.INT()));

        List<TFieldPtr> top = PaimonScanPlanProvider.buildSchemaInfo(3L, fields, false)
                .getRootField().getFields();

        // Paimon writes high-precision TIMESTAMP and TIMESTAMP_LTZ with the same unannotated INT96 encoding, so the
        // flag must be set, false for the wall clock and true for the instant; a wall-clock check alone also passes
        // when the flag is missing.
        TField wallClock = top.get(0).getFieldPtr();
        Assertions.assertTrue(wallClock.isSetTimestampIsAdjustedToUtc());
        Assertions.assertFalse(wallClock.isTimestampIsAdjustedToUtc());
        TField instant = top.get(1).getFieldPtr();
        Assertions.assertTrue(instant.isSetTimestampIsAdjustedToUtc());
        Assertions.assertTrue(instant.isTimestampIsAdjustedToUtc());
        // The same holds for a timestamp nested in ROW, ARRAY, MAP and ROW (branch-4.x #68441).
        TField nested = top.get(2).getFieldPtr().getNestedField().getStructField().getFields().get(0).getFieldPtr()
                .getNestedField().getArrayField().getItemField().getFieldPtr()
                .getNestedField().getMapField().getValueField().getFieldPtr()
                .getNestedField().getStructField().getFields().get(0).getFieldPtr();
        Assertions.assertEquals("at", nested.getName());
        Assertions.assertTrue(nested.isSetTimestampIsAdjustedToUtc());
        Assertions.assertTrue(nested.isTimestampIsAdjustedToUtc());
        // Other columns carry no flag.
        Assertions.assertFalse(top.get(3).getFieldPtr().isSetTimestampIsAdjustedToUtc());
    }

    @Test
    public void doesNotUseHiveParquetInt96TimeZone() {
        Assertions.assertFalse(
                new PaimonScanPlanProvider(PaimonCatalogProperties.of(Collections.emptyMap()), null)
                        .usesHiveParquetInt96TimeZone());
    }

    @Test
    public void buildSchemaInfoNestedShapesAndStructChildIds() {
        // WHY (B-1a): the e2e case is a struct-field rename, so STRUCT children MUST carry their own
        // paimon ids/names; ARRAY/MAP/STRUCT tags must be exact (BE checks them); array element / map kv
        // are matched structurally (no id). MUTATION: wrong nesting tag or missing struct-child id -> BE
        // SCHEMA_ERROR or by-name fallback inside nested types.
        DataType struct = DataTypes.ROW(
                DataTypes.FIELD(10, "f1", DataTypes.INT()),
                DataTypes.FIELD(11, "f2", DataTypes.STRING()));
        List<DataField> fields = Arrays.asList(
                new DataField(1, "arr", DataTypes.ARRAY(DataTypes.INT())),
                new DataField(2, "m", DataTypes.MAP(DataTypes.STRING(), DataTypes.INT())),
                new DataField(3, "s", struct));

        List<TFieldPtr> top = PaimonScanPlanProvider.buildSchemaInfo(0L, fields, false)
                .getRootField().getFields();

        TField arr = top.get(0).getFieldPtr();
        Assertions.assertEquals(TPrimitiveType.ARRAY, arr.getType().getType());
        Assertions.assertEquals(1, arr.getId());
        TField elem = arr.getNestedField().getArrayField().getItemField().getFieldPtr();
        Assertions.assertEquals(TPrimitiveType.STRING, elem.getType().getType());
        Assertions.assertFalse(elem.isSetId(), "array element is matched structurally, not by id");

        TField map = top.get(1).getFieldPtr();
        Assertions.assertEquals(TPrimitiveType.MAP, map.getType().getType());
        Assertions.assertNotNull(map.getNestedField().getMapField().getKeyField().getFieldPtr());
        Assertions.assertNotNull(map.getNestedField().getMapField().getValueField().getFieldPtr());

        TField st = top.get(2).getFieldPtr();
        Assertions.assertEquals(TPrimitiveType.STRUCT, st.getType().getType());
        List<TFieldPtr> sub = st.getNestedField().getStructField().getFields();
        Assertions.assertEquals(10, sub.get(0).getFieldPtr().getId());
        Assertions.assertEquals("f1", sub.get(0).getFieldPtr().getName());
        Assertions.assertEquals(11, sub.get(1).getFieldPtr().getId());
        Assertions.assertEquals("f2", sub.get(1).getFieldPtr().getName());
    }

    @Test
    public void schemaEvolutionRoundTripAppliesCurrentAndHistory() {
        // WHY (B-1a): end-to-end transport — getScanNodeProperties serializes the dictionary, the bridge
        // hands it to populateScanLevelParams which sets current_schema_id + history_schema_info on the
        // real params. The rename a->new_a keeps field id 0 stable across schema versions, so BE reads the
        // renamed column instead of NULL. MUTATION: applySchemaEvolutionParam not copying the fields ->
        // params unset -> BE !__isset.history_schema_info -> by-name fallback -> silent wrong rows.
        TSchema current = PaimonScanPlanProvider.buildSchemaInfo(
                -1L, Arrays.asList(new DataField(0, "new_a", DataTypes.INT())), true);
        TSchema schema0 = PaimonScanPlanProvider.buildSchemaInfo(
                0L, Arrays.asList(new DataField(0, "a", DataTypes.INT())), false);
        TSchema schema1 = PaimonScanPlanProvider.buildSchemaInfo(
                1L, Arrays.asList(new DataField(0, "new_a", DataTypes.INT())), false);
        List<TSchema> history = new ArrayList<>(Arrays.asList(current, schema0, schema1));

        String encoded = PaimonScanPlanProvider.encodeSchemaEvolution(-1L, history);
        TFileScanRangeParams params = new TFileScanRangeParams();
        PaimonScanPlanProvider.applySchemaEvolutionParam(params, encoded);

        Assertions.assertTrue(params.isSetCurrentSchemaId());
        Assertions.assertEquals(-1L, params.getCurrentSchemaId());
        Assertions.assertEquals(3, params.getHistorySchemaInfo().size());
        // id 0 is stable across the rename -> by-id match (rename-safe), not by-name (NULL).
        Assertions.assertEquals(0, params.getHistorySchemaInfo().get(1)
                .getRootField().getFields().get(0).getFieldPtr().getId());
        Assertions.assertEquals("a", params.getHistorySchemaInfo().get(1)
                .getRootField().getFields().get(0).getFieldPtr().getName());
        Assertions.assertEquals(0, params.getHistorySchemaInfo().get(2)
                .getRootField().getFields().get(0).getFieldPtr().getId());
        Assertions.assertEquals("new_a", params.getHistorySchemaInfo().get(2)
                .getRootField().getFields().get(0).getFieldPtr().getName());
    }

    @Test
    public void metadataColumnsAreExcludedFromSchemaEvolutionAndFenceBackendVersion(@TempDir Path warehouse)
            throws Exception {
        try (Catalog catalog = new FileSystemCatalog(LocalFileIO.create(),
                new org.apache.paimon.fs.Path(warehouse.toUri()))) {
            FileStoreTable base = createSingleSchemaTable(catalog);
            RecordingPaimonCatalogOps ops = new RecordingPaimonCatalogOps();
            ops.table = base;
            PaimonScanPlanProvider provider = new PaimonScanPlanProvider(
                    PaimonCatalogProperties.of(Collections.emptyMap()), ops);
            PaimonTableHandle handle = plainHandle();

            List<ConnectorColumnHandle> metadataOnly = Collections.singletonList(
                    new PaimonColumnHandle(PAIMON_FILE_PATH_COL, -1));
            Map<String, String> metadataOnlyProps = provider.getScanNodeProperties(
                    null, handle, metadataOnly, Optional.empty());
            Assertions.assertEquals("Current Paimon metadata column semantics",
                    metadataOnlyProps.get(ScanNodePropertyKeys.REQUIRED_CURRENT_BACKEND_SEMANTICS));
            Assertions.assertNotNull(metadataOnlyProps.get("paimon.schema_evolution"),
                    "metadata-only scans must still carry a valid physical schema dictionary");

            List<ConnectorColumnHandle> mixed = Arrays.asList(
                    new PaimonColumnHandle("id", 0),
                    new PaimonColumnHandle(PAIMON_ROW_POSITION_COL, -1));
            Map<String, String> mixedProps = provider.getScanNodeProperties(
                    null, handle, mixed, Optional.empty());
            Assertions.assertEquals("Current Paimon metadata column semantics",
                    mixedProps.get(ScanNodePropertyKeys.REQUIRED_CURRENT_BACKEND_SEMANTICS));
            Assertions.assertNotNull(mixedProps.get("paimon.schema_evolution"),
                    "mixed scans must build the schema dictionary from physical columns only");
        }
    }

    @Test
    public void serializedTableReachesScanLevelParams() {
        // WHY: BE's paimon JNI reader aborts the scan when serialized_table is unset ("missing
        // serialized_table ... possibly caused by FE/BE version mismatch"), so losing this field fails
        // every paimon query outright rather than degrading it. The value used to travel through a
        // generically named SPI method the engine called back into (getSerializedTable(props), which just
        // read the key this provider had written itself); it is now put on the thrift here, inside the
        // scan-level params hook this provider already owns. MUTATION: drop the params.setSerializedTable
        // call in populateScanLevelParams -> isSetSerializedTable() false -> red.
        FakePaimonTable table = new FakePaimonTable(
                "t1", rowType("id"), Collections.emptyList(), Collections.emptyList());
        PaimonTableHandle handle = new PaimonTableHandle(
                "db1", "t1", Collections.emptyList(), Collections.emptyList());
        handle.setPaimonTable(table);
        PaimonScanPlanProvider provider = new PaimonScanPlanProvider(
                PaimonCatalogProperties.of(new HashMap<>()), new RecordingPaimonCatalogOps(),
                scanContext(Collections.emptyMap(), Collections.emptyMap()));

        Map<String, String> scanProps = provider.getScanNodeProperties(
                null, handle, Collections.emptyList(), Optional.empty());
        TFileScanRangeParams params = new TFileScanRangeParams();
        provider.populateScanLevelParams(params, scanProps);

        Assertions.assertTrue(params.isSetSerializedTable(),
                "the serialized paimon table must reach the scan-level thrift params");
        Assertions.assertEquals(scanProps.get("paimon.serialized_table"), params.getSerializedTable());
        Assertions.assertTrue(params.isSetSerializedTableCacheKey());
        Assertions.assertFalse(params.getSerializedTableCacheKey().isEmpty());

        TFileScanRangeParams repeatedParams = new TFileScanRangeParams();
        provider.populateScanLevelParams(repeatedParams, scanProps);
        Assertions.assertEquals(params.getSerializedTableCacheKey(),
                repeatedParams.getSerializedTableCacheKey());
    }

    @Test
    public void buildSchemaInfoLowercasesTopLevelButPreservesNestedNames() {
        // WHY (BLOCKER): the -1/current entry is the BE table-side StructNode key; BE keys it VERBATIM and
        // the native reader looks up the LOWERCASE Doris slot name, so a mixed-case column ("MyCol") must
        // be lowercased ("mycol") or BE throws std::out_of_range — regressing even never-evolved reads.
        // But nested struct field names must stay paimon-cased (legacy is asymmetric: parseSchema lowers
        // top-level, paimonTypeToDorisType keeps nested). MUTATION: no toLowerCase -> "MyCol" key -> crash;
        // lowercasing nested too -> "innerfield" diverges from legacy.
        DataType struct = DataTypes.ROW(DataTypes.FIELD(5, "InnerField", DataTypes.INT()));
        List<DataField> fields = Arrays.asList(
                new DataField(0, "MyCol", DataTypes.INT()),
                new DataField(1, "S", struct));

        List<TFieldPtr> top = PaimonScanPlanProvider.buildSchemaInfo(-1L, fields, true)
                .getRootField().getFields();

        Assertions.assertEquals("mycol", top.get(0).getFieldPtr().getName(), "top-level name lowercased");
        Assertions.assertEquals("s", top.get(1).getFieldPtr().getName(), "top-level name lowercased");
        // nested struct child keeps its paimon casing (legacy parity; matched downstream via to_lower).
        Assertions.assertEquals("InnerField", top.get(1).getFieldPtr()
                .getNestedField().getStructField().getFields().get(0).getFieldPtr().getName(),
                "nested struct field name must stay paimon-cased");

        // historical entries are fully paimon-cased (the file-side value, BE looks up by id then to_lowers).
        List<TFieldPtr> hist = PaimonScanPlanProvider.buildSchemaInfo(0L, fields, false)
                .getRootField().getFields();
        Assertions.assertEquals("MyCol", hist.get(0).getFieldPtr().getName(),
                "historical entry keeps paimon casing");
    }

    @Test
    public void selectCurrentSchemaFieldsCarriesAddColumnAfterSnapshot() {
        // WHY (CI 969249 crash): the -1/current entry MUST contain every requested scan slot, or BE's
        // children_column_exists (table_schema_change_helper.h:166) DCHECK-aborts the whole BE. A paimon
        // ALTER TABLE ADD COLUMN bumps the table schema WITHOUT a new snapshot, so the resolved
        // (snapshot-pinned) table.schema() can lag the latest schema the FE slots come from. Building the
        // -1 entry from the resolved schema alone (the old code) dropped the added column -> crash. Keying
        // off the requested columns + a fresh-latest fallback carries it with its REAL field id (so newer
        // files that DO have it still read data; older files fill NULL). MUTATION: drop the latest fallback
        // -> "name" missing from the result -> the production DCHECK abort.
        List<DataField> resolved = Arrays.asList(new DataField(0, "id", DataTypes.INT()));
        List<DataField> latest = Arrays.asList(
                new DataField(0, "id", DataTypes.INT()),
                new DataField(1, "name", DataTypes.STRING()));

        List<DataField> current = PaimonScanPlanProvider.selectCurrentSchemaFields(
                resolved, latest, Arrays.asList("id", "name"));

        Assertions.assertEquals(2, current.size());
        Assertions.assertEquals("id", current.get(0).name());
        Assertions.assertEquals(0, current.get(0).id());
        Assertions.assertEquals("name", current.get(1).name(), "added column must be present (no crash)");
        Assertions.assertEquals(1, current.get(1).id(), "added column carries its real latest field id");
    }

    @Test
    public void selectCurrentSchemaFieldsResolvedWinsOnNameCollisionForTimeTravelRename() {
        // WHY: a time-travel read pins an OLD snapshot whose schema has the pre-rename name; the FE slots
        // use that pinned name. The -1 entry must key by the pinned name + pinned field id so BE matches
        // the file's field id. The resolved (pinned) schema must therefore WIN over the latest (renamed)
        // schema on a name collision, and the pinned old name must resolve in the pinned schema BEFORE the
        // latest fallback is consulted. MUTATION: prefer latest -> "full_name" keyed -> the pinned-name
        // slot "fullname" misses children -> crash / NULL.
        List<DataField> pinned = Arrays.asList(new DataField(5, "fullname", DataTypes.STRING()));
        List<DataField> latest = Arrays.asList(new DataField(5, "full_name", DataTypes.STRING()));

        List<DataField> current = PaimonScanPlanProvider.selectCurrentSchemaFields(
                pinned, latest, Arrays.asList("fullname"));

        Assertions.assertEquals(1, current.size());
        Assertions.assertEquals("fullname", current.get(0).name(), "pinned name wins for time travel");
        Assertions.assertEquals(5, current.get(0).id());
    }

    @Test
    public void selectCurrentSchemaFieldsFailsLoudOnUnknownRequestedColumn() {
        // WHY (Rule 12 / fail loud): a requested slot absent from BOTH the resolved and latest schema is a
        // genuine FE/connector inconsistency; surface it as a clean per-query failure rather than silently
        // dropping it (which would re-create the BE children mismatch). MUTATION: silent skip -> crash.
        List<DataField> resolved = Arrays.asList(new DataField(0, "id", DataTypes.INT()));
        Assertions.assertThrows(RuntimeException.class, () ->
                PaimonScanPlanProvider.selectCurrentSchemaFields(
                        resolved, Collections.emptyList(), Arrays.asList("id", "ghost")));
    }

    @Test
    public void selectCurrentSchemaFieldsEmptyColumnsReturnsResolved() {
        // WHY: a count-only scan projects no slots, so there is nothing to mismatch; fall back to the
        // resolved schema's fields verbatim (no behavior change for that path).
        List<DataField> resolved = Arrays.asList(
                new DataField(0, "id", DataTypes.INT()),
                new DataField(1, "name", DataTypes.STRING()));

        Assertions.assertSame(resolved, PaimonScanPlanProvider.selectCurrentSchemaFields(
                resolved, Collections.emptyList(), Collections.emptyList()));
    }

    @Test
    public void getScanNodePropertiesSkipsSchemaEvolutionForNonFileStoreTable() {
        // WHY: only paimon FileStoreTables take the native path; sys-tables / fakes read via JNI and never
        // consult history_schema_info. The FileStoreTable guard must skip them (and not NPE / CCE).
        // MUTATION: dropping the guard -> ClassCastException / a wrong dictionary emitted for a JNI scan.
        FakePaimonTable table = new FakePaimonTable(
                "t1", rowType("id"), Collections.emptyList(), Collections.emptyList());
        PaimonTableHandle handle = new PaimonTableHandle(
                "db1", "t1", Collections.emptyList(), Collections.emptyList());
        handle.setPaimonTable(table);
        PaimonScanPlanProvider provider = new PaimonScanPlanProvider(
                PaimonCatalogProperties.of(new HashMap<>()), new RecordingPaimonCatalogOps());

        Map<String, String> scanProps = provider.getScanNodeProperties(
                null, handle, Collections.emptyList(), Optional.empty());

        Assertions.assertFalse(scanProps.containsKey("paimon.schema_evolution"),
                "non-DataTable (JNI path) must not emit the native schema dictionary");
    }

    // ==================== FIX-A1: split weight (FE BE-assignment proportional weight) ====================

    @Test
    public void scanRangeBuilderDefaultsTargetSplitSizeToSentinel() {
        // A range built WITHOUT a denominator reports the -1 SPI sentinel (so PluginDrivenSplit keeps
        // standard()); selfSplitWeight defaults to a real 0 (a valid empty-file/sys weight). A range WITH
        // both round-trips them. MUTATION: defaulting targetSplitSize to 0 -> a 0 denominator -> red.
        PaimonScanRange noWeight = new PaimonScanRange.Builder().build();
        Assertions.assertEquals(-1L, noWeight.getTargetSplitSize(),
                "targetSplitSize default must be the -1 sentinel, not 0 (0 is an invalid denominator)");

        PaimonScanRange weighted = new PaimonScanRange.Builder()
                .selfSplitWeight(7L).targetSplitSize(99L).build();
        Assertions.assertEquals(7L, weighted.getSelfSplitWeight());
        Assertions.assertEquals(99L, weighted.getTargetSplitSize());
    }

    @Test
    public void buildNativeRangeSetsProportionalWeightFromLengthAndDv() {
        // Legacy PaimonSplit(LocationPath,...).selfSplitWeight = sub-range length, += deletionFile.length()
        // when a DV is attached (PaimonSplit:72,112). The native FE weight reproduces that and carries the
        // scan-level denominator. MUTATION: dropping the native .selfSplitWeight(...) -> weight 0 -> red.
        PaimonScanPlanProvider provider = new PaimonScanPlanProvider(
                PaimonCatalogProperties.of(new HashMap<>()), new RecordingPaimonCatalogOps());
        RawFile file = parquetRawFile("/data/part-0.parquet");
        DeletionFile dv = new DeletionFile("/data/dv-0.index", 8L, 16L, 4L);

        PaimonScanRange withDv = provider.buildNativeRange(
                file, dv, "parquet", Collections.emptyMap(), Collections.emptyMap(), 0L, 64L, 64 * MB, 0);
        Assertions.assertEquals(64L + dv.length(), withDv.getSelfSplitWeight(),
                "native weight = sub-range length + the deletion-vector length");
        Assertions.assertEquals(64 * MB, withDv.getTargetSplitSize(),
                "native range must carry the weight denominator");

        PaimonScanRange noDv = provider.buildNativeRange(
                file, null, "parquet", Collections.emptyMap(), Collections.emptyMap(), 0L, 70L, 64 * MB, 0);
        Assertions.assertEquals(70L, noDv.getSelfSplitWeight(),
                "a DV-less native range weight is just the sub-range length");
    }

    @Test
    public void buildNativeRangesThreadsDenominatorDistinctFromFileSplitTarget() {
        // Positional-swap guard: the file-split target and the weight denominator are two adjacent long
        // params. Splitting must follow the FILE-SPLIT target while every sub-range carries the DENOMINATOR.
        // MUTATION: swapping the two args -> wrong split count AND wrong targetSplitSize -> red.
        PaimonScanPlanProvider provider = new PaimonScanPlanProvider(
                PaimonCatalogProperties.of(new HashMap<>()), new RecordingPaimonCatalogOps());
        RawFile file = parquetRawFile("/data/part-0.parquet");        // length 100
        long fileSplitTarget = Math.max(1L, file.length() / 3);       // 33 -> >=2 sub-ranges
        long denominator = 64 * MB;                                   // numerically distinct from 33

        List<PaimonScanRange> ranges = provider.buildNativeRanges(
                file, null, "parquet", Collections.emptyMap(), Collections.emptyMap(),
                fileSplitTarget, denominator, 0);

        Assertions.assertEquals(
                PaimonScanPlanProvider.computeFileSplitOffsets(file.length(), fileSplitTarget).size(),
                ranges.size(),
                "sub-splitting must follow the file-split target, not the denominator");
        Assertions.assertTrue(ranges.size() >= 2, "fixture must sub-split into >=2 ranges");
        for (PaimonScanRange r : ranges) {
            Assertions.assertEquals(denominator, r.getTargetSplitSize(),
                    "every native sub-range must carry the weight denominator");
        }
    }

    @Test
    public void buildNativeRangesCarriesDenominatorEvenWhenFileSplitSizeZero() {
        // Under COUNT(*) pushdown the file-split size is 0 (whole-file range), but the denominator is
        // computed independently, so the single range still gets a positive denominator (non-standard
        // weight) and the whole-file length as its weight.
        PaimonScanPlanProvider provider = new PaimonScanPlanProvider(
                PaimonCatalogProperties.of(new HashMap<>()), new RecordingPaimonCatalogOps());
        RawFile file = parquetRawFile("/data/part-0.parquet");

        List<PaimonScanRange> ranges = provider.buildNativeRanges(
                file, null, "parquet", Collections.emptyMap(), Collections.emptyMap(), 0L, 64 * MB, 0);

        Assertions.assertEquals(1, ranges.size(), "a non-positive target keeps the file whole");
        Assertions.assertEquals(64 * MB, ranges.get(0).getTargetSplitSize(),
                "a whole-file (count-pushdown) range still carries the weight denominator");
        Assertions.assertEquals(file.length(), ranges.get(0).getSelfSplitWeight(),
                "the whole-file range weight is the full file length");
    }

    @Test
    public void resolveSplitWeightDenominatorMatchesLegacyFormula() {
        // Legacy getFileSplitSize()>0 ? getFileSplitSize() : getMaxSplitSize() (PaimonScanNode:499);
        // getMaxSplitSize() = max_file_split_size, default 64MB.
        Map<String, String> withSplitSize = new HashMap<>();
        withSplitSize.put("file_split_size", "1234");
        Assertions.assertEquals(1234L,
                PaimonScanPlanProvider.resolveSplitWeightDenominator(sessionWithProps(withSplitSize)),
                "file_split_size>0 is used as the denominator");

        Assertions.assertEquals(64 * MB,
                PaimonScanPlanProvider.resolveSplitWeightDenominator(sessionWithProps(Collections.emptyMap())),
                "unset file_split_size falls back to max_file_split_size (64MB default)");

        Map<String, String> withMax = new HashMap<>();
        withMax.put("max_file_split_size", "777");
        Assertions.assertEquals(777L,
                PaimonScanPlanProvider.resolveSplitWeightDenominator(sessionWithProps(withMax)),
                "unset file_split_size uses the configured max_file_split_size");
    }

    // ============= FIX-B-R2-be: memoize the schema-evolution dict's per-schema-id reads =============

    /** A real single-schema (schema_id=0) keyed FileStoreTable under the @TempDir warehouse. */
    private static FileStoreTable createSingleSchemaTable(Catalog catalog) throws Exception {
        catalog.createDatabase("db", false);
        Identifier id = Identifier.create("db", "t");
        catalog.createTable(id, Schema.newBuilder()
                .column("id", DataTypes.INT())
                .column("name", DataTypes.STRING())
                .primaryKey("id")
                .option("bucket", "1")
                .build(), false);
        return (FileStoreTable) catalog.getTable(id);
    }

    private static PaimonTableHandle plainHandle() {
        return new PaimonTableHandle("db", "t", Collections.emptyList(), Collections.emptyList());
    }

    @Test
    public void schemaEvolutionDictPopulatesSharedMemo(@TempDir Path warehouse) throws Exception {
        try (Catalog catalog = new FileSystemCatalog(LocalFileIO.create(),
                new org.apache.paimon.fs.Path(warehouse.toUri()))) {
            FileStoreTable base = createSingleSchemaTable(catalog);
            RecordingPaimonCatalogOps ops = new RecordingPaimonCatalogOps();
            ops.table = base;
            PaimonTableHandle handle = plainHandle();
            PaimonSchemaAtMemo memo = new PaimonSchemaAtMemo(PaimonSchemaAtMemo.DEFAULT_MAX_SIZE);
            PaimonScanPlanProvider provider =
                    new PaimonScanPlanProvider(PaimonCatalogProperties.of(Collections.emptyMap()), ops, null, memo);

            provider.getScanNodeProperties(null, handle, Collections.emptyList(), Optional.empty());

            // WHY: the K committed-schema reads of the dict build (listAllIds loop) must go through the
            // shared memo so repeated scans don't re-read the schema files (FIX-B-R2-be); the -1 current
            // entry does NOT (it reads the live table). K=1 for a fresh single-schema table. MUTATION:
            // reading schemaManager.schema(id) directly -> memo never populated -> size 0 -> red.
            int k = base.schemaManager().listAllIds().size();
            Assertions.assertEquals(1, k, "a fresh table has exactly one committed schema (id 0)");
            Assertions.assertEquals(k, memo.size(),
                    "every committed-schema read in the dict build must populate the shared memo");
        }
    }

    @Test
    public void schemaEvolutionDictReadsFromMemoOnHit(@TempDir Path warehouse) throws Exception {
        try (Catalog catalog = new FileSystemCatalog(LocalFileIO.create(),
                new org.apache.paimon.fs.Path(warehouse.toUri()))) {
            FileStoreTable base = createSingleSchemaTable(catalog);
            PaimonTableHandle handle = plainHandle();

            // The real (unseeded) dict.
            RecordingPaimonCatalogOps opsReal = new RecordingPaimonCatalogOps();
            opsReal.table = base;
            String encodedReal = new PaimonScanPlanProvider(PaimonCatalogProperties.of(Collections.emptyMap()), opsReal, null,
                    new PaimonSchemaAtMemo(PaimonSchemaAtMemo.DEFAULT_MAX_SIZE))
                    .getScanNodeProperties(null, handle, Collections.emptyList(), Optional.empty())
                    .get("paimon.schema_evolution");

            // Pre-seed a SHARED memo for (handle, schema 0) with a SENTINEL whose fields differ from the
            // real schema, so a cache HIT is positively observable in the emitted dict.
            PaimonSchemaAtMemo seeded = new PaimonSchemaAtMemo(PaimonSchemaAtMemo.DEFAULT_MAX_SIZE);
            seeded.getOrLoad(handle, 0L, () -> new PaimonCatalogOps.PaimonSchemaSnapshot(
                    Collections.singletonList(new DataField(0, "sentinel_from_memo", DataTypes.INT())),
                    Collections.emptyList(), Collections.emptyList()));
            RecordingPaimonCatalogOps opsSeeded = new RecordingPaimonCatalogOps();
            opsSeeded.table = base;
            String encodedSeeded = new PaimonScanPlanProvider(PaimonCatalogProperties.of(Collections.emptyMap()), opsSeeded, null, seeded)
                    .getScanNodeProperties(null, handle, Collections.emptyList(), Optional.empty())
                    .get("paimon.schema_evolution");

            // WHY: the dict build must RETURN the cached value for schema 0 (skip the real
            // schemaManager.schema(0) read), so the seeded sentinel field surfaces in the dict and the
            // encoded string differs from the unseeded real dict. MUTATION: reading directly (bypassing the
            // memo) -> the seed is ignored -> encodedSeeded == encodedReal -> red.
            Assertions.assertNotNull(encodedReal);
            Assertions.assertNotEquals(encodedReal, encodedSeeded,
                    "a pre-seeded memo entry must surface in the dict, proving the build read from the memo");
        }
    }

    @Test
    public void schemaEvolutionDictByteIdenticalWithMemo(@TempDir Path warehouse) throws Exception {
        try (Catalog catalog = new FileSystemCatalog(LocalFileIO.create(),
                new org.apache.paimon.fs.Path(warehouse.toUri()))) {
            FileStoreTable base = createSingleSchemaTable(catalog);
            PaimonTableHandle handle = plainHandle();

            RecordingPaimonCatalogOps opsA = new RecordingPaimonCatalogOps();
            opsA.table = base;
            // 2-arg ctor: fresh per-instance memo => first build is a direct read => pre-fix behavior.
            String encodedA = new PaimonScanPlanProvider(PaimonCatalogProperties.of(Collections.emptyMap()), opsA)
                    .getScanNodeProperties(null, handle, Collections.emptyList(), Optional.empty())
                    .get("paimon.schema_evolution");

            RecordingPaimonCatalogOps opsB = new RecordingPaimonCatalogOps();
            opsB.table = base;
            // 4-arg ctor with a shared memo (first build is also a direct read, then cached).
            String encodedB = new PaimonScanPlanProvider(PaimonCatalogProperties.of(Collections.emptyMap()), opsB, null,
                    new PaimonSchemaAtMemo(PaimonSchemaAtMemo.DEFAULT_MAX_SIZE))
                    .getScanNodeProperties(null, handle, Collections.emptyList(), Optional.empty())
                    .get("paimon.schema_evolution");

            // WHY: the memo changes only HOW fields are read, never WHAT is emitted -> the dict must be
            // byte-identical to the non-memo path (no order/dedup/membership change -> zero BE-crash
            // surface). MUTATION: the memo altering the emitted entries -> encodedA != encodedB -> red.
            Assertions.assertNotNull(encodedA);
            Assertions.assertEquals(encodedA, encodedB,
                    "the memoized dict must be byte-identical to the non-memo (pre-fix) emission");
        }
    }

    @Test
    public void schemaEvolutionDictSkippedUnderForceJniLeavesMemoEmpty(@TempDir Path warehouse) throws Exception {
        try (Catalog catalog = new FileSystemCatalog(LocalFileIO.create(),
                new org.apache.paimon.fs.Path(warehouse.toUri()))) {
            FileStoreTable base = createSingleSchemaTable(catalog);

            // (a) a force-jni handle (binlog): the whole dict is gated off, so the memo must stay empty.
            RecordingPaimonCatalogOps ops = new RecordingPaimonCatalogOps();
            ops.sysTable = base;
            ops.table = base;
            PaimonTableHandle binlog = PaimonTableHandle.forSystemTable("db", "t", "binlog", true);
            PaimonSchemaAtMemo memo = new PaimonSchemaAtMemo(PaimonSchemaAtMemo.DEFAULT_MAX_SIZE);
            Map<String, String> props = new PaimonScanPlanProvider(PaimonCatalogProperties.of(Collections.emptyMap()), ops, null, memo)
                    .getScanNodeProperties(null, binlog, Collections.emptyList(), Optional.empty());
            Assertions.assertFalse(props.containsKey("paimon.schema_evolution"),
                    "a force-jni handle skips the schema dict");
            Assertions.assertEquals(0, memo.size(),
                    "force-jni must not consult/populate the schema memo (guards a read moved above the gate)");

            // (b) force_jni_scanner=true session on a plain handle: same gate.
            RecordingPaimonCatalogOps ops2 = new RecordingPaimonCatalogOps();
            ops2.table = base;
            PaimonSchemaAtMemo memo2 = new PaimonSchemaAtMemo(PaimonSchemaAtMemo.DEFAULT_MAX_SIZE);
            Map<String, String> props2 = new PaimonScanPlanProvider(PaimonCatalogProperties.of(Collections.emptyMap()), ops2, null, memo2)
                    .getScanNodeProperties(
                            sessionWithProps(Collections.singletonMap("force_jni_scanner", "true")),
                            plainHandle(), Collections.emptyList(), Optional.empty());
            Assertions.assertFalse(props2.containsKey("paimon.schema_evolution"));
            Assertions.assertEquals(0, memo2.size());
        }
    }

    @Test
    public void getScanPlanProviderInjectsSharedSchemaMemo(@TempDir Path warehouse) {
        Map<String, String> props = new HashMap<>();
        props.put("warehouse", warehouse.toUri().toString());
        PaimonConnector connector = new PaimonConnector(props, new RecordingConnectorContext());
        PaimonScanPlanProvider p1 = (PaimonScanPlanProvider) connector.getScanPlanProvider();
        PaimonScanPlanProvider p2 = (PaimonScanPlanProvider) connector.getScanPlanProvider();

        // WHY: the cross-scan memo benefit hinges on getScanPlanProvider() injecting the connector's SHARED
        // memo (the 4-arg ctor). MUTATION: dropping the schemaAtMemo arg -> each provider gets a fresh memo
        // -> not the same instance -> red (and the fix would silently no-op cross-scan memoization).
        Assertions.assertSame(p1.schemaAtMemoForTest(), p2.schemaAtMemoForTest(),
                "getScanPlanProvider() must inject the connector's shared schema memo, not a fresh one");
    }
}
