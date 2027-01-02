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
import org.apache.doris.connector.spi.ConnectorType;
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.handle.WriteOperation;
import org.apache.doris.connector.spi.mvcc.ConnectorMvccSnapshot;
import org.apache.doris.connector.spi.pushdown.ConnectorAnd;
import org.apache.doris.connector.spi.pushdown.ConnectorBetween;
import org.apache.doris.connector.spi.pushdown.ConnectorColumnRef;
import org.apache.doris.connector.spi.pushdown.ConnectorComparison;
import org.apache.doris.connector.spi.pushdown.ConnectorIn;
import org.apache.doris.connector.spi.pushdown.ConnectorIsNull;
import org.apache.doris.connector.spi.pushdown.ConnectorLiteral;
import org.apache.doris.connector.spi.pushdown.ConnectorPredicate;
import org.apache.doris.connector.spi.scan.ConnectorScanRequest;
import org.apache.doris.thrift.TFileContent;
import org.apache.doris.thrift.TIcebergColumnStats;
import org.apache.doris.thrift.TIcebergCommitData;

import org.apache.iceberg.AppendFiles;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.DeleteFiles;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileMetadata;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.InternalData;
import org.apache.iceberg.IsolationLevel;
import org.apache.iceberg.MetadataUpdate;
import org.apache.iceberg.Metrics;
import org.apache.iceberg.PartitionData;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.RowDelta;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.deletes.PositionDelete;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.exceptions.CommitStateUnknownException;
import org.apache.iceberg.exceptions.NotFoundException;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.DeleteSchemaUtil;
import org.apache.iceberg.io.FileAppender;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.io.PositionOutputStream;
import org.apache.iceberg.transforms.Transforms;
import org.apache.iceberg.types.Conversions;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.apache.thrift.TException;
import org.apache.thrift.TSerializer;
import org.apache.thrift.protocol.TBinaryProtocol;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.nio.ByteBuffer;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Pins {@link IcebergConnectorTransaction}: the T03 skeleton (single SDK transaction held through the
 * {@link IcebergCatalogOps} seam, the round-trip of all {@link TIcebergCommitData} fields, the data/delete-split
 * {@code getUpdateCnt}) AND the T04 op selection (begin* guards + {@code commit()} dispatch onto
 * AppendFiles / ReplacePartitions / OverwriteFiles / RowDelta, ported from legacy {@code IcebergTransaction}).
 *
 * <p>Mirrors the no-Mockito, real-{@link InMemoryCatalog} style of {@code IcebergScanPlanProviderTest}.
 * The commit-validation suite (T05), sink (T06) and capability dispatch (T07) are out of scope here —
 * the RowDelta built here intentionally carries no conflict-detection validation (T05 adds it).</p>
 */
public class IcebergConnectorTransactionTest {

    private static final Schema SCHEMA = new Schema(
            Types.NestedField.required(1, "id", Types.IntegerType.get()),
            Types.NestedField.optional(2, "name", Types.StringType.get()));
    private static final Schema PART_SCHEMA = new Schema(
            Types.NestedField.required(1, "id", Types.IntegerType.get()),
            Types.NestedField.required(2, "region", Types.StringType.get()));
    // A floating identity partition column, the only shape that can carry a NaN partition value.
    private static final Schema FLOAT_PART_SCHEMA = new Schema(
            Types.NestedField.required(1, "id", Types.IntegerType.get()),
            Types.NestedField.required(2, "d", Types.DoubleType.get()));

    private static InMemoryCatalog freshCatalog() {
        InMemoryCatalog catalog = new InMemoryCatalog();
        catalog.initialize("test", Collections.emptyMap());
        catalog.createNamespace(Namespace.of("db1"));
        return catalog;
    }

    private static Map<String, String> props(String... kv) {
        Map<String, String> m = new HashMap<>();
        for (int i = 0; i + 1 < kv.length; i += 2) {
            m.put(kv[i], kv[i + 1]);
        }
        return m;
    }

    private static RecordingIcebergCatalogOps opsReturning(Table table) {
        RecordingIcebergCatalogOps ops = new RecordingIcebergCatalogOps();
        ops.table = table;
        return ops;
    }

    // Stands in for the raw location planWrite registers for the sink it builds; every fragment fed to a
    // transaction from txnFor lives under it.
    private static final String COMMIT_LOCATION = "s3://b";

    private static IcebergConnectorTransaction txnFor(RecordingIcebergCatalogOps ops, RecordingConnectorContext ctx) {
        IcebergConnectorTransaction txn = new IcebergConnectorTransaction(42L, ops, ctx);
        txn.addCommitLocation(COMMIT_LOCATION);
        return txn;
    }

    // The overwrite tests below predate the static default (iceberg_partition_overwrite_mode defaults to
    // 'static'), so the shared session carries an explicit 'dynamic' and keeps exercising the dynamic path;
    // overwriteDefaultsToWholeTable pins the deployed default instead.
    private static final ConnectorSession SESSION = sessionWithOverwriteMode("dynamic");
    private static final ConnectorSession DEFAULT_SESSION = new FakeWriteSession("UTC");
    private static final ConnectorSession STATIC_SESSION = sessionWithOverwriteMode("static");

    private static ConnectorSession sessionWithOverwriteMode(String mode) {
        return new FakeWriteSession("UTC",
                Collections.singletonMap("iceberg_partition_overwrite_mode", mode));
    }

    private static IcebergWriteContext insertCtx() {
        return new IcebergWriteContext(WriteOperation.INSERT, false, Collections.emptyMap(), Optional.empty());
    }

    private static IcebergWriteContext insertToBranch(String branch) {
        return new IcebergWriteContext(
                WriteOperation.INSERT, false, Collections.emptyMap(), Optional.of(branch));
    }

    private static IcebergWriteContext overwriteCtx() {
        return new IcebergWriteContext(WriteOperation.OVERWRITE, true, Collections.emptyMap(), Optional.empty());
    }

    private static IcebergWriteContext overwriteToBranch(String branch) {
        return new IcebergWriteContext(
                WriteOperation.OVERWRITE, true, Collections.emptyMap(), Optional.of(branch));
    }

    private static IcebergWriteContext overwriteCtxPinned(long readSnapshotId) {
        // A resolved empty read also uses -1, so the explicit flag preserves it as an OCC fence.
        return new IcebergWriteContext(WriteOperation.OVERWRITE, true, Collections.emptyMap(), Optional.empty(),
                readSnapshotId, true);
    }

    private static IcebergWriteContext overwriteStaticCtx(Table table, Map<String, String> staticValues) {
        IcebergWriteSchemaContext schemaContext =
                IcebergWriteSchemaContext.create(table, table.name(), Optional.empty(), false, false);
        return new IcebergWriteContext(
                WriteOperation.OVERWRITE, true, staticValues, Optional.empty(), -1L, schemaContext);
    }

    private static IcebergWriteContext deleteCtx() {
        return new IcebergWriteContext(WriteOperation.DELETE, false, Collections.emptyMap(), Optional.empty());
    }

    private static IcebergWriteContext mergeCtx() {
        return new IcebergWriteContext(WriteOperation.MERGE, false, Collections.emptyMap(), Optional.empty());
    }

    private static IcebergWriteContext rewriteCtx() {
        return new IcebergWriteContext(WriteOperation.REWRITE, false, Collections.emptyMap(), Optional.empty());
    }

    private static IcebergWriteContext deleteCtxPinned(long readSnapshotId) {
        return new IcebergWriteContext(
                WriteOperation.DELETE, false, Collections.emptyMap(), Optional.empty(), readSnapshotId, true);
    }

    private static IcebergWriteContext mergeCtxPinned(long readSnapshotId) {
        return new IcebergWriteContext(
                WriteOperation.MERGE, false, Collections.emptyMap(), Optional.empty(), readSnapshotId, true);
    }

    /**
     * The data files of the table's current snapshot — the connector-side equivalent of the rewrite planner's
     * {@code RewriteDataGroup.getDataFiles()} ({@code FileScanTask.file()}), i.e. the original files a rewrite
     * group hands to {@code updateRewriteFiles} as files-to-delete.
     */
    private static List<DataFile> currentDataFiles(Table table) {
        List<DataFile> files = new ArrayList<>();
        try (CloseableIterable<FileScanTask> tasks = table.newScan().planFiles()) {
            for (FileScanTask t : tasks) {
                files.add(t.file());
            }
        } catch (IOException e) {
            throw new AssertionError(e);
        }
        return files;
    }

    private static DataFile onlyAddedDataFile(Table table) {
        List<DataFile> files = new ArrayList<>();
        table.currentSnapshot().addedDataFiles(table.io()).forEach(files::add);
        Assertions.assertEquals(1, files.size());
        return files.get(0);
    }

    private static DataFile dataFile(PartitionSpec spec, String path, long records) {
        return DataFiles.builder(spec)
                .withPath(path)
                .withFileSizeInBytes(1024)
                .withRecordCount(records)
                .withFormat(FileFormat.PARQUET)
                .build();
    }

    /** A data file placed into a concrete partition (e.g. {@code "region=us"}) so partition-scoped
     *  conflict detection can discriminate it. */
    private static DataFile partitionedDataFile(PartitionSpec spec, String path, long records, String partitionPath) {
        return DataFiles.builder(spec)
                .withPath(path)
                .withFileSizeInBytes(1024)
                .withRecordCount(records)
                .withFormat(FileFormat.PARQUET)
                .withPartitionPath(partitionPath)
                .build();
    }

    /** A data (or delete) commit fragment serialized exactly as BE would send it. */
    private static byte[] commitBytes(TIcebergCommitData data) {
        try {
            return new TSerializer(new TBinaryProtocol.Factory()).serialize(data);
        } catch (TException e) {
            throw new AssertionError(e);
        }
    }

    private static TIcebergCommitData dataItem(long affectedRows, long rowCount, TFileContent content) {
        TIcebergCommitData d = new TIcebergCommitData();
        d.setFilePath(COMMIT_LOCATION + "/db/t/f.parquet");
        d.setRowCount(rowCount);
        if (affectedRows >= 0) {
            d.setAffectedRows(affectedRows);
        }
        if (content != null) {
            d.setFileContent(content);
        }
        return d;
    }

    private static TIcebergCommitData dataFileItem(String path, long rowCount, long fileSize) {
        TIcebergCommitData d = new TIcebergCommitData();
        d.setFilePath(path);
        d.setRowCount(rowCount);
        d.setFileSize(fileSize);
        d.setFileContent(TFileContent.DATA);
        return d;
    }

    private static TIcebergCommitData dataFileItem(String path, long rowCount, long fileSize, List<String> partVals) {
        TIcebergCommitData d = dataFileItem(path, rowCount, fileSize);
        d.setPartitionValues(partVals);
        return d;
    }

    private static TIcebergCommitData positionDeleteItem(String path, long rowCount, String referencedDataFile) {
        TIcebergCommitData d = new TIcebergCommitData();
        d.setFilePath(path);
        d.setRowCount(rowCount);
        d.setFileSize(512);
        d.setFileContent(TFileContent.POSITION_DELETES);
        d.setReferencedDataFilePath(referencedDataFile);
        return d;
    }

    private static Snapshot reloadCurrentSnapshot(InMemoryCatalog catalog, TableIdentifier id) {
        return catalog.loadTable(id).currentSnapshot();
    }

    /** Writer metadata pinned from {@code table} at bind time, as the write planner hands it to beginWrite. */
    private static IcebergWriteContext pinnedCtx(WriteOperation operation, Table table) {
        return new IcebergWriteContext(operation, operation == WriteOperation.OVERWRITE, Collections.emptyMap(),
                Optional.empty(), -1L, false,
                IcebergWriteSchemaContext.create(table, table.name(), Optional.empty(), false, false));
    }

    /** {@code table} behind operations that count metadata refreshes; opening an SDK transaction refreshes once. */
    private static Table countingRefreshes(Table table, AtomicInteger refreshes) {
        TableOperations operations = ((HasTableOperations) table).operations();
        return new BaseTable((TableOperations) Proxy.newProxyInstance(TableOperations.class.getClassLoader(),
                new Class<?>[] {TableOperations.class}, (proxy, method, args) -> {
                    if ("refresh".equals(method.getName())) {
                        refreshes.incrementAndGet();
                    }
                    return invokeUnwrapped(operations, method, args);
                }), table.name());
    }

    /**
     * A write table over {@code operations} that runs {@code concurrentChange} once, while the SDK transaction stages
     * its snapshot: after the commit-time preflight, before the final metadata swap replays the staged update. The
     * change may repoint {@code operations}, as a catalog that resolves the name to a replacement table does.
     */
    private static Table stagingTable(String name, AtomicReference<TableOperations> operations,
            Runnable concurrentChange) {
        return new BaseTable(stagingOperations(operations, concurrentChange, new AtomicBoolean()), name);
    }

    private static TableOperations stagingOperations(AtomicReference<TableOperations> operations,
            Runnable concurrentChange, AtomicBoolean changed) {
        return (TableOperations) Proxy.newProxyInstance(TableOperations.class.getClassLoader(),
                new Class<?>[] {TableOperations.class}, (proxy, method, args) -> {
                    if ("temp".equals(method.getName())) {
                        // An SDK transaction stages its pending updates on temporary operations.
                        TableOperations temp = (TableOperations) invokeUnwrapped(operations.get(), method, args);
                        return stagingOperations(new AtomicReference<>(temp), concurrentChange, changed);
                    }
                    if ("newSnapshotId".equals(method.getName()) && changed.compareAndSet(false, true)) {
                        concurrentChange.run();
                    }
                    return invokeUnwrapped(operations.get(), method, args);
                });
    }

    private static Object invokeUnwrapped(Object target, Method method, Object[] args) throws Throwable {
        try {
            return method.invoke(target, args);
        } catch (InvocationTargetException e) {
            throw e.getCause();
        }
    }

    // ─────────────────── addCommitData: all-field TBinaryProtocol round-trip (T03, regression) ───────────────────

    @Test
    public void addCommitDataRoundTripsAllFields() {
        TIcebergColumnStats stats = new TIcebergColumnStats();
        stats.putToColumnSizes(1, 100L);
        stats.putToValueCounts(1, 10L);
        stats.putToNullValueCounts(1, 2L);
        stats.putToNanValueCounts(1, 0L);
        stats.putToLowerBounds(1, ByteBuffer.wrap(new byte[] {1}));
        stats.putToUpperBounds(1, ByteBuffer.wrap(new byte[] {9}));

        TIcebergCommitData d = new TIcebergCommitData();
        d.setFilePath("s3://b/db/t/f.parquet");
        d.setRowCount(123L);
        d.setFileSize(4096L);
        d.setFileContent(TFileContent.POSITION_DELETES);
        d.setPartitionValues(Arrays.asList("a", "b"));
        d.setReferencedDataFiles(Arrays.asList("d1"));
        d.setColumnStats(stats);
        d.setEqualityFieldIds(Arrays.asList(1, 2));
        d.setReferencedDataFilePath("s3://b/db/t/d1.parquet");
        d.setPartitionSpecId(7);
        d.setPartitionDataJson("{\"p\":1}");
        d.setContentOffset(64L);
        d.setContentSizeInBytes(256L);
        d.setAffectedRows(99L);
        d.setSplitOffsets(Arrays.asList(4L, 512L));
        d.setPartitionValuesIsNull(Arrays.asList(false, true));
        d.setDeleteOnlyRows(2L);

        IcebergConnectorTransaction txn = txnFor(opsReturning(null), new RecordingConnectorContext());
        txn.addCommitData(commitBytes(d));

        List<TIcebergCommitData> acc = txn.getCommitDataList();
        Assertions.assertEquals(1, acc.size());
        Assertions.assertEquals(d, acc.get(0),
                "every TIcebergCommitData field (and the nested TIcebergColumnStats) "
                        + "must survive the TBinaryProtocol round-trip into the accumulator");
    }

    @Test
    public void addCommitDataAccumulatesInOrder() {
        IcebergConnectorTransaction txn = txnFor(opsReturning(null), new RecordingConnectorContext());
        txn.addCommitData(commitBytes(dataItem(1L, 1L, TFileContent.DATA)));
        txn.addCommitData(commitBytes(dataItem(2L, 2L, TFileContent.DATA)));
        Assertions.assertEquals(2, txn.getCommitDataList().size());
        Assertions.assertEquals(1L, txn.getCommitDataList().get(0).getAffectedRows());
        Assertions.assertEquals(2L, txn.getCommitDataList().get(1).getAffectedRows());
    }

    @Test
    public void addCommitDataFailsLoudOnMalformedBytes() {
        IcebergConnectorTransaction txn = txnFor(opsReturning(null), new RecordingConnectorContext());
        Assertions.assertThrows(DorisConnectorException.class,
                () -> txn.addCommitData(new byte[] {(byte) 0xDE, (byte) 0xAD, (byte) 0xBE, (byte) 0xEF}));
    }

    // ─────────────────── addCommitData: files must be reported under a location a sink carries ───────────────────

    private static IcebergConnectorTransaction txnCommittingUnder(String... locations) {
        IcebergConnectorTransaction txn =
                new IcebergConnectorTransaction(42L, opsReturning(null), new RecordingConnectorContext());
        for (String location : locations) {
            txn.addCommitLocation(location);
        }
        return txn;
    }

    @Test
    public void addCommitDataAcceptsFilesUnderEveryRegisteredLocation() {
        // One location without and one with a trailing '/': write.data.path is taken verbatim.
        IcebergConnectorTransaction txn = txnCommittingUnder("oss://b/db/t/data", "oss://b/db/t2/data/");
        txn.addCommitData(commitBytes(dataFileItem("oss://b/db/t/data/id=1/f.parquet", 1L, 64L)));
        txn.addCommitData(commitBytes(
                positionDeleteItem("oss://b/db/t2/data/delete_pos_1.parquet", 1L, "oss://b/db/t2/data/f.parquet")));
        Assertions.assertEquals(2, txn.getCommitDataList().size());
    }

    @Test
    public void addCommitDataRejectsTheNormalizedAddressBeWroteTheFileAt() {
        // BE writes an oss:// table through s3://; reporting that form records a file no other engine opens.
        IcebergConnectorTransaction txn = txnCommittingUnder("oss://b/db/t/data");
        DorisConnectorException ex = Assertions.assertThrows(DorisConnectorException.class,
                () -> txn.addCommitData(commitBytes(positionDeleteItem(
                        "s3://b/db/t/data/delete_pos_1.parquet", 1L, "oss://b/db/t/data/f.parquet"))));
        Assertions.assertTrue(ex.getMessage().contains("s3://b/db/t/data/delete_pos_1.parquet"), ex.getMessage());
        Assertions.assertTrue(ex.getMessage().contains("oss://b/db/t/data"), ex.getMessage());
        Assertions.assertTrue(txn.getCommitDataList().isEmpty(), "a rejected fragment must not be accumulated");
    }

    @Test
    public void addCommitDataRejectsASiblingDirectorySharingTheLocationPrefix() {
        IcebergConnectorTransaction txn = txnCommittingUnder("oss://b/db/t/data");
        Assertions.assertThrows(DorisConnectorException.class,
                () -> txn.addCommitData(commitBytes(dataFileItem("oss://b/db/t/data_old/f.parquet", 1L, 64L))));
    }

    @Test
    public void addCommitDataRejectsAFragmentWithoutAPathOrBeforeAnySinkWasPlanned() {
        IcebergConnectorTransaction planned = txnCommittingUnder("oss://b/db/t/data");
        Assertions.assertThrows(DorisConnectorException.class,
                () -> planned.addCommitData(commitBytes(dataItem(1L, 1L, TFileContent.DATA).setFilePath(null))));
        IcebergConnectorTransaction unplanned = txnCommittingUnder();
        Assertions.assertThrows(DorisConnectorException.class,
                () -> unplanned.addCommitData(commitBytes(dataFileItem("oss://b/db/t/data/f.parquet", 1L, 64L))));
    }

    @Test
    public void addCommitLocationRejectsAnEmptyLocation() {
        IcebergConnectorTransaction txn = txnCommittingUnder();
        Assertions.assertThrows(DorisConnectorException.class, () -> txn.addCommitLocation(""));
        Assertions.assertThrows(DorisConnectorException.class, () -> txn.addCommitLocation(null));
    }

    // ─────────────────── getUpdateCnt: data/delete split, affectedRows priority (T03, regression) ───────────────────

    @Test
    public void getUpdateCntSumsDataRows() {
        IcebergConnectorTransaction txn = txnFor(opsReturning(null), new RecordingConnectorContext());
        txn.addCommitData(commitBytes(dataItem(5L, 5L, TFileContent.DATA)));
        txn.addCommitData(commitBytes(dataItem(7L, 7L, TFileContent.DATA)));
        Assertions.assertEquals(12L, txn.getUpdateCnt());
    }

    @Test
    public void getUpdateCntFallsBackToRowCountWhenAffectedRowsUnset() {
        IcebergConnectorTransaction txn = txnFor(opsReturning(null), new RecordingConnectorContext());
        txn.addCommitData(commitBytes(dataItem(-1L, 8L, TFileContent.DATA)));
        Assertions.assertEquals(8L, txn.getUpdateCnt());
    }

    @Test
    public void getUpdateCntPrefersAffectedRowsOverRowCount() {
        IcebergConnectorTransaction txn = txnFor(opsReturning(null), new RecordingConnectorContext());
        txn.addCommitData(commitBytes(dataItem(3L, 999L, TFileContent.DATA)));
        Assertions.assertEquals(3L, txn.getUpdateCnt());
    }

    @Test
    public void getUpdateCntReturnsDeleteRowsWhenNoDataRows() {
        IcebergConnectorTransaction txn = txnFor(opsReturning(null), new RecordingConnectorContext());
        txn.addCommitData(commitBytes(dataItem(4L, 4L, TFileContent.POSITION_DELETES)));
        txn.addCommitData(commitBytes(dataItem(6L, 6L, TFileContent.DELETION_VECTOR)));
        Assertions.assertEquals(10L, txn.getUpdateCnt());
    }

    @Test
    public void getUpdateCntDoesNotDoubleCountDeletesWhenDataRowsPresent() {
        IcebergConnectorTransaction txn = txnFor(opsReturning(null), new RecordingConnectorContext());
        txn.addCommitData(commitBytes(dataItem(5L, 5L, TFileContent.DATA)));
        txn.addCommitData(commitBytes(dataItem(5L, 5L, TFileContent.POSITION_DELETES)));
        Assertions.assertEquals(5L, txn.getUpdateCnt());
    }

    @Test
    public void getUpdateCntUsesActionScopedDeleteRowsWithoutDoubleCountingUpdates() {
        IcebergConnectorTransaction txn = txnFor(opsReturning(null), new RecordingConnectorContext());
        txn.addCommitData(commitBytes(dataItem(7L, 7L, TFileContent.DATA)));
        // row_count models the merged DV cardinality; it must not contribute to statement rows.
        TIcebergCommitData deletes = dataItem(7L, 99L, TFileContent.DELETION_VECTOR);
        deletes.setFilePath(COMMIT_LOCATION + "/db/t/deletes.puffin");
        deletes.setDeleteOnlyRows(2L);
        txn.addCommitData(commitBytes(deletes));
        Assertions.assertEquals(9L, txn.getUpdateCnt());

        TIcebergCommitData moreDeletes = dataItem(4L, 100L, TFileContent.DELETION_VECTOR);
        moreDeletes.setFilePath(COMMIT_LOCATION + "/db/t/other-deletes.puffin");
        moreDeletes.setDeleteOnlyRows(3L);
        txn.addCommitData(commitBytes(moreDeletes));
        Assertions.assertEquals(12L, txn.getUpdateCnt());
    }

    @Test
    public void getUpdateCntKeepsLegacyUpdateCountForNewBe() {
        IcebergConnectorTransaction txn = txnFor(opsReturning(null), new RecordingConnectorContext());
        txn.addCommitData(commitBytes(dataItem(5L, 5L, TFileContent.DATA)));
        TIcebergCommitData deletes = dataItem(5L, 5L, TFileContent.POSITION_DELETES);
        deletes.setDeleteOnlyRows(0L);
        txn.addCommitData(commitBytes(deletes));
        Assertions.assertEquals(5L, txn.getUpdateCnt());
    }

    @Test
    public void getUpdateCntUsesDeleteOnlyRowsForDeleteOnlyMerge() {
        IcebergConnectorTransaction txn = txnFor(opsReturning(null), new RecordingConnectorContext());
        TIcebergCommitData deletes = dataItem(3L, 99L, TFileContent.DELETION_VECTOR);
        deletes.setDeleteOnlyRows(3L);
        txn.addCommitData(commitBytes(deletes));
        Assertions.assertEquals(3L, txn.getUpdateCnt());
    }

    @Test
    public void getUpdateCntPreservesMixedVersionDeleteOnlyProducers() {
        IcebergConnectorTransaction txn = txnFor(opsReturning(null), new RecordingConnectorContext());
        txn.addCommitData(commitBytes(dataItem(2L, 2L, TFileContent.POSITION_DELETES)));
        TIcebergCommitData markedDeletes = dataItem(3L, 3L, TFileContent.POSITION_DELETES);
        markedDeletes.setDeleteOnlyRows(3L);
        txn.addCommitData(commitBytes(markedDeletes));
        Assertions.assertEquals(5L, txn.getUpdateCnt());
    }

    @Test
    public void getUpdateCntIsZeroForEmptyTransaction() {
        IcebergConnectorTransaction txn = txnFor(opsReturning(null), new RecordingConnectorContext());
        Assertions.assertEquals(0L, txn.getUpdateCnt());
    }

    // ─────────────────── identity / profile (T03, regression) ───────────────────

    @Test
    public void carriesTransactionIdAndIcebergProfileLabel() {
        IcebergConnectorTransaction txn = new IcebergConnectorTransaction(
                7777L, opsReturning(null), new RecordingConnectorContext());
        Assertions.assertEquals(7777L, txn.getTransactionId());
        Assertions.assertEquals("ICEBERG", txn.profileLabel());
    }

    // ─────────────────── beginWrite: SDK txn opened through seam + auth (T03, now op-aware) ───────────────────

    @Test
    public void beginWriteOpensSdkTransactionThroughAuthWrappedSeam() {
        InMemoryCatalog catalog = freshCatalog();
        Table table = catalog.createTable(
                TableIdentifier.of("db1", "t1"), SCHEMA, PartitionSpec.unpartitioned());
        RecordingIcebergCatalogOps ops = opsReturning(table);
        RecordingConnectorContext ctx = new RecordingConnectorContext();
        IcebergConnectorTransaction txn = txnFor(ops, ctx);

        txn.beginWrite(SESSION, "db1", "t1", insertCtx());

        Assertions.assertEquals(1, ctx.authCount, "loadTable + newTransaction must run INSIDE executeAuthenticated");
        Assertions.assertTrue(ops.log.contains("loadTable:db1.t1"));
        Assertions.assertNotNull(txn.getTransaction(), "SDK transaction must be opened");
        Assertions.assertSame(table, txn.getTable());
    }

    @Test
    public void beginWriteFailsLoudWhenLoadTableThrows() {
        RecordingIcebergCatalogOps ops = new RecordingIcebergCatalogOps();
        ops.throwOnLoadTable = true;
        IcebergConnectorTransaction txn = txnFor(ops, new RecordingConnectorContext());
        Assertions.assertThrows(DorisConnectorException.class,
                () -> txn.beginWrite(SESSION, "db1", "t1", insertCtx()));
    }

    @Test
    public void beginWriteRunsLoadTableInsideAuthenticator() {
        RecordingIcebergCatalogOps ops = opsReturning(null);
        RecordingConnectorContext ctx = new RecordingConnectorContext();
        ctx.failAuth = true;
        IcebergConnectorTransaction txn = txnFor(ops, ctx);
        Assertions.assertThrows(DorisConnectorException.class,
                () -> txn.beginWrite(SESSION, "db1", "t1", insertCtx()));
        Assertions.assertFalse(ops.log.contains("loadTable:db1.t1"),
                "loadTable must not run when the authenticator throws first");
    }

    @Test
    public void closeRejectsAndReleasesWriteLeasePublishedAfterBlockedLoad() throws Exception {
        InMemoryCatalog catalog = freshCatalog();
        Table table = catalog.createTable(
                TableIdentifier.of("db1", "t1"), SCHEMA, PartitionSpec.unpartitioned());
        CountDownLatch loadStarted = new CountDownLatch(1);
        CountDownLatch allowLoad = new CountDownLatch(1);
        IcebergCatalogOps blockingOps = (IcebergCatalogOps) Proxy.newProxyInstance(
                IcebergCatalogOps.class.getClassLoader(),
                new Class<?>[] {IcebergCatalogOps.class},
                (proxy, method, args) -> {
                    if (method.getName().equals("loadTable")) {
                        loadStarted.countDown();
                        Assertions.assertTrue(allowLoad.await(10, TimeUnit.SECONDS));
                        return table;
                    }
                    throw new UnsupportedOperationException(method.getName());
                });
        IcebergCatalogResourceTracker tracker = new IcebergCatalogResourceTracker();
        IcebergConnectorTransaction txn = new IcebergConnectorTransaction(
                42L, blockingOps, new RecordingConnectorContext(), tracker, null);
        AtomicReference<Throwable> beginFailure = new AtomicReference<>();
        Thread beginThread = new Thread(() -> {
            try {
                txn.beginWrite(SESSION, "db1", "t1", insertCtx());
            } catch (Throwable t) {
                beginFailure.set(t);
            }
        }, "blocked-iceberg-begin");

        beginThread.start();
        Assertions.assertTrue(loadStarted.await(10, TimeUnit.SECONDS));
        txn.close();
        allowLoad.countDown();
        beginThread.join(10_000);

        Assertions.assertFalse(beginThread.isAlive());
        Assertions.assertInstanceOf(DorisConnectorException.class, beginFailure.get());
        Assertions.assertNull(txn.getTransaction(), "a load that loses to close must not publish its SDK transaction");
        AtomicInteger generationCleanup = new AtomicInteger();
        tracker.close(generationCleanup::incrementAndGet);
        Assertions.assertEquals(1, generationCleanup.get(),
                "the losing load must release its retained catalog generation locally");
    }

    // ─────────────────── begin* guards (T04) ───────────────────

    @Test
    public void beginDeleteRejectsFormatVersion1Table() {
        InMemoryCatalog catalog = freshCatalog();
        Table table = catalog.createTable(TableIdentifier.of("db1", "t1"), SCHEMA,
                PartitionSpec.unpartitioned(), props("format-version", "1"));
        IcebergConnectorTransaction txn = txnFor(opsReturning(table), new RecordingConnectorContext());
        // DELETE needs position deletes -> format-version >= 2 (legacy IcebergTransaction.beginDelete:291).
        Assertions.assertThrows(DorisConnectorException.class,
                () -> txn.beginWrite(SESSION, "db1", "t1", deleteCtx()));
    }

    @Test
    public void beginMergeRejectsFormatVersion1Table() {
        InMemoryCatalog catalog = freshCatalog();
        Table table = catalog.createTable(TableIdentifier.of("db1", "t1"), SCHEMA,
                PartitionSpec.unpartitioned(), props("format-version", "1"));
        IcebergConnectorTransaction txn = txnFor(opsReturning(table), new RecordingConnectorContext());
        Assertions.assertThrows(DorisConnectorException.class,
                () -> txn.beginWrite(SESSION, "db1", "t1", mergeCtx()));
    }

    @Test
    public void beginInsertRejectsBranchThatIsATag() {
        InMemoryCatalog catalog = freshCatalog();
        TableIdentifier id = TableIdentifier.of("db1", "t1");
        Table table = catalog.createTable(id, SCHEMA, PartitionSpec.unpartitioned());
        // Seed a snapshot so a tag can be created, then tag it.
        table.newAppend().appendFile(dataFile(table.spec(), "s3://b/db1/t1/seed.parquet", 1L)).commit();
        Table reloaded = catalog.loadTable(id);
        reloaded.manageSnapshots().createTag("mytag", reloaded.currentSnapshot().snapshotId()).commit();

        IcebergConnectorTransaction txn = txnFor(opsReturning(catalog.loadTable(id)), new RecordingConnectorContext());
        // A tag cannot be a target for producing snapshots (legacy beginInsert:156).
        Assertions.assertThrows(DorisConnectorException.class,
                () -> txn.beginWrite(SESSION, "db1", "t1", insertToBranch("mytag")));
    }

    @Test
    public void beginInsertRejectsUnknownBranch() {
        InMemoryCatalog catalog = freshCatalog();
        Table table = catalog.createTable(TableIdentifier.of("db1", "t1"), SCHEMA, PartitionSpec.unpartitioned());
        IcebergConnectorTransaction txn = txnFor(opsReturning(table), new RecordingConnectorContext());
        Assertions.assertThrows(DorisConnectorException.class,
                () -> txn.beginWrite(SESSION, "db1", "t1", insertToBranch("nope")));
    }

    @Test
    public void beginDeleteCapturesBaseSnapshotId() {
        InMemoryCatalog catalog = freshCatalog();
        TableIdentifier id = TableIdentifier.of("db1", "t1");
        Table table = catalog.createTable(id, SCHEMA, PartitionSpec.unpartitioned(), props("format-version", "2"));
        table.newAppend().appendFile(dataFile(table.spec(), "s3://b/db1/t1/seed.parquet", 3L)).commit();
        Table reloaded = catalog.loadTable(id);
        long expected = reloaded.currentSnapshot().snapshotId();

        IcebergConnectorTransaction txn = txnFor(opsReturning(reloaded), new RecordingConnectorContext());
        txn.beginWrite(SESSION, "db1", "t1", deleteCtx());

        // T05 consumes baseSnapshotId for validateFromSnapshot; T04 only captures it at begin time.
        Assertions.assertEquals(Long.valueOf(expected), txn.getBaseSnapshotId());
    }

    @Test
    public void beginDeleteHonorsPinnedReadSnapshotOverCurrent() {
        // [SHOULD-2] / Fix B: the write must anchor baseSnapshotId at the statement's READ snapshot
        // (the MVCC pin the scan used, S_read), not at a fresh re-read of the current snapshot (S_write).
        // WHY: option-D's commit-time removeDeletes re-derives from baseSnapshotId, while BE unions the
        // scan-time (S_read) old deletes into the new DV. If baseSnapshotId drifted to a newer current
        // snapshot, a concurrent delete file landing in (S_read, S_write] would be removed-but-not-unioned
        // and its rows would silently resurrect (the iceberg OCC anchored at S_write cannot catch it).
        InMemoryCatalog catalog = freshCatalog();
        TableIdentifier id = TableIdentifier.of("db1", "t1");
        Table table = catalog.createTable(id, SCHEMA, PartitionSpec.unpartitioned(), props("format-version", "2"));
        table.newAppend().appendFile(dataFile(table.spec(), "s3://b/db1/t1/seed.parquet", 1L)).commit();
        long readSnapshot = catalog.loadTable(id).currentSnapshot().snapshotId();
        // A concurrent writer advances the table past the read snapshot before begin-write reloads it.
        Table reloaded = catalog.loadTable(id);
        reloaded.newAppend().appendFile(dataFile(reloaded.spec(), "s3://b/db1/t1/concurrent.parquet", 2L)).commit();
        long current = catalog.loadTable(id).currentSnapshot().snapshotId();
        Assertions.assertNotEquals(readSnapshot, current, "test must advance the table past the read snapshot");

        IcebergConnectorTransaction txn = txnFor(opsReturning(catalog.loadTable(id)), new RecordingConnectorContext());
        txn.beginWrite(SESSION, "db1", "t1", deleteCtxPinned(readSnapshot));

        Assertions.assertEquals(Long.valueOf(readSnapshot), txn.getBaseSnapshotId(),
                "DELETE must anchor baseSnapshotId at the pinned read snapshot, not the current snapshot");
    }

    @Test
    public void beginMergeHonorsPinnedReadSnapshotOverCurrent() {
        // Same as the DELETE arm for MERGE/UPDATE (RowDelta path): the OR-capability must be honored on
        // both arms, so the pin is exercised independently for MERGE.
        InMemoryCatalog catalog = freshCatalog();
        TableIdentifier id = TableIdentifier.of("db1", "t1");
        Table table = catalog.createTable(id, SCHEMA, PartitionSpec.unpartitioned(), props("format-version", "2"));
        table.newAppend().appendFile(dataFile(table.spec(), "s3://b/db1/t1/seed.parquet", 1L)).commit();
        long readSnapshot = catalog.loadTable(id).currentSnapshot().snapshotId();
        Table reloaded = catalog.loadTable(id);
        reloaded.newAppend().appendFile(dataFile(reloaded.spec(), "s3://b/db1/t1/concurrent.parquet", 2L)).commit();
        long current = catalog.loadTable(id).currentSnapshot().snapshotId();
        Assertions.assertNotEquals(readSnapshot, current, "test must advance the table past the read snapshot");

        IcebergConnectorTransaction txn = txnFor(opsReturning(catalog.loadTable(id)), new RecordingConnectorContext());
        txn.beginWrite(SESSION, "db1", "t1", mergeCtxPinned(readSnapshot));

        Assertions.assertEquals(Long.valueOf(readSnapshot), txn.getBaseSnapshotId(),
                "MERGE must anchor baseSnapshotId at the pinned read snapshot, not the current snapshot");
    }

    @Test
    public void beginDeletePreservesExplicitEmptyReadSnapshot() {
        InMemoryCatalog catalog = freshCatalog();
        TableIdentifier id = TableIdentifier.of("db1", "t1");
        Table table = catalog.createTable(id, SCHEMA, PartitionSpec.unpartitioned(), props("format-version", "2"));
        table.newAppend().appendFile(
                dataFile(table.spec(), "s3://b/db1/t1/concurrent.parquet", 1L)).commit();

        IcebergConnectorTransaction txn = txnFor(
                opsReturning(catalog.loadTable(id)), new RecordingConnectorContext());
        txn.beginWrite(SESSION, "db1", "t1", deleteCtxPinned(-1L));

        Assertions.assertEquals(Long.valueOf(-1L), txn.getBaseSnapshotId(),
                "an explicit empty read is an OCC fence, not an absent pin");
    }

    @Test
    public void beginInsertDoesNotCaptureBaseSnapshotId() {
        InMemoryCatalog catalog = freshCatalog();
        TableIdentifier id = TableIdentifier.of("db1", "t1");
        Table table = catalog.createTable(id, SCHEMA, PartitionSpec.unpartitioned());
        table.newAppend().appendFile(dataFile(table.spec(), "s3://b/db1/t1/seed.parquet", 1L)).commit();

        IcebergConnectorTransaction txn = txnFor(opsReturning(catalog.loadTable(id)), new RecordingConnectorContext());
        txn.beginWrite(SESSION, "db1", "t1", insertCtx());
        Assertions.assertNull(txn.getBaseSnapshotId(), "INSERT must not pin a base snapshot (append, not RowDelta)");
    }

    // ─────────────────── commit: op selection (T04) ───────────────────

    @Test
    public void insertAppendsDataFiles() {
        InMemoryCatalog catalog = freshCatalog();
        TableIdentifier id = TableIdentifier.of("db1", "t1");
        Table table = catalog.createTable(id, SCHEMA, PartitionSpec.unpartitioned(),
                props("write.format.default", "parquet"));
        IcebergConnectorTransaction txn = txnFor(opsReturning(table), new RecordingConnectorContext());

        txn.beginWrite(SESSION, "db1", "t1", insertCtx());
        txn.addCommitData(commitBytes(dataFileItem("s3://b/db1/t1/f1.parquet", 10L, 2048L)));
        Assertions.assertNull(reloadCurrentSnapshot(catalog, id), "nothing visible before commit()");

        txn.commit();

        Snapshot snap = reloadCurrentSnapshot(catalog, id);
        Assertions.assertNotNull(snap);
        Assertions.assertEquals("append", snap.operation());
        Assertions.assertEquals("1", snap.summary().get("added-data-files"));
    }

    @Test
    public void dataFilesDefaultToUnsortedWithoutABoundFileSortOrder() {
        for (WriteOperation operation : Arrays.asList(
                WriteOperation.INSERT, WriteOperation.OVERWRITE, WriteOperation.REWRITE)) {
            InMemoryCatalog catalog = freshCatalog();
            TableIdentifier id = TableIdentifier.of("db1", "t1");
            Table table = catalog.createTable(id, SCHEMA, PartitionSpec.unpartitioned(),
                    props("format-version", "2", "write.format.default", "parquet"));
            table.replaceSortOrder().asc("id").commit();
            table.newAppend().appendFile(dataFile(table.spec(), "s3://b/db1/t1/seed.parquet", 1L)).commit();
            IcebergConnectorTransaction txn = txnFor(opsReturning(table), new RecordingConnectorContext());

            txn.beginWrite(SESSION, "db1", "t1",
                    operation == WriteOperation.REWRITE ? rewriteCtx() : pinnedCtx(operation, table));
            if (operation == WriteOperation.REWRITE) {
                txn.updateRewriteFiles(currentDataFiles(table));
            }
            txn.addCommitData(commitBytes(dataFileItem("s3://b/db1/t1/new.parquet", 1L, 1024L)));
            txn.commit();

            Table committed = catalog.loadTable(id);
            Assertions.assertTrue(committed.sortOrder().isSorted());
            Assertions.assertEquals(Integer.valueOf(0), onlyAddedDataFile(committed).sortOrderId(),
                    operation + " must not claim the table order without a complete bound sorting plan");
        }
    }

    @Test
    public void dataFilesUseBoundFileSortOrderAfterDefaultOrderEvolution() {
        for (WriteOperation operation : Arrays.asList(
                WriteOperation.INSERT, WriteOperation.OVERWRITE, WriteOperation.REWRITE)) {
            InMemoryCatalog catalog = freshCatalog();
            TableIdentifier id = TableIdentifier.of("db1", "t1");
            Table table = catalog.createTable(id, SCHEMA, PartitionSpec.unpartitioned(),
                    props("format-version", "2", "write.format.default", "parquet"));
            table.replaceSortOrder().asc("id").commit();
            SortOrder fileSortOrder = table.sortOrder();
            table.newAppend().appendFile(dataFile(table.spec(), "s3://b/db1/t1/seed.parquet", 1L)).commit();
            IcebergConnectorTransaction txn = txnFor(opsReturning(table), new RecordingConnectorContext());

            txn.beginWrite(SESSION, "db1", "t1",
                    operation == WriteOperation.REWRITE ? rewriteCtx() : pinnedCtx(operation, table));
            // Model the complete sorting plan recorded before the sink starts writing files.
            txn.bindFileSortOrder(fileSortOrder);
            if (operation == WriteOperation.REWRITE) {
                txn.updateRewriteFiles(currentDataFiles(table));
            }
            catalog.loadTable(id).replaceSortOrder().desc("name").commit();
            txn.addCommitData(commitBytes(dataFileItem("s3://b/db1/t1/new.parquet", 1L, 1024L)));
            txn.commit();

            Table committed = catalog.loadTable(id);
            Assertions.assertNotEquals(fileSortOrder.orderId(), committed.sortOrder().orderId());
            Assertions.assertEquals(Integer.valueOf(fileSortOrder.orderId()),
                    onlyAddedDataFile(committed).sortOrderId(),
                    operation + " must describe the executed order instead of the new table default");
        }
    }

    @Test
    public void rowLevelDataFilesUseBoundUnsortedOrderOnSortedTables() {
        for (WriteOperation operation : Arrays.asList(WriteOperation.UPDATE, WriteOperation.MERGE)) {
            InMemoryCatalog catalog = freshCatalog();
            TableIdentifier id = TableIdentifier.of("db1", "t1");
            Table table = catalog.createTable(id, SCHEMA, PartitionSpec.unpartitioned(),
                    props("format-version", "2", "write.format.default", "parquet"));
            table.replaceSortOrder().asc("id").commit();
            table.newAppend().appendFile(dataFile(table.spec(), "s3://b/db1/t1/seed.parquet", 1L)).commit();
            IcebergConnectorTransaction txn = txnFor(opsReturning(table), new RecordingConnectorContext());

            txn.beginWrite(SESSION, "db1", "t1", pinnedCtx(operation, table));
            txn.bindFileSortOrder(SortOrder.unsorted());
            txn.addCommitData(commitBytes(dataFileItem("s3://b/db1/t1/new.parquet", 1L, 1024L)));
            txn.commit();

            Table committed = catalog.loadTable(id);
            Assertions.assertTrue(committed.sortOrder().isSorted());
            Assertions.assertEquals(Integer.valueOf(0), onlyAddedDataFile(committed).sortOrderId(),
                    operation + " must not claim a table order that its data writer did not execute");
        }
    }

    @Test
    public void insertToBranchCommitsOnBranch() {
        InMemoryCatalog catalog = freshCatalog();
        TableIdentifier id = TableIdentifier.of("db1", "t1");
        Table table = catalog.createTable(id, SCHEMA, PartitionSpec.unpartitioned());
        table.newAppend().appendFile(dataFile(table.spec(), "s3://b/db1/t1/seed.parquet", 1L)).commit();
        Table reloaded = catalog.loadTable(id);
        reloaded.manageSnapshots().createBranch("b1", reloaded.currentSnapshot().snapshotId()).commit();

        IcebergConnectorTransaction txn = txnFor(opsReturning(catalog.loadTable(id)), new RecordingConnectorContext());
        txn.beginWrite(SESSION, "db1", "t1", insertToBranch("b1"));
        txn.addCommitData(commitBytes(dataFileItem("s3://b/db1/t1/f1.parquet", 5L, 1024L)));
        txn.commit();

        Table after = catalog.loadTable(id);
        // The branch advanced past the seed snapshot; main stayed on the seed.
        long branchSnap = after.snapshot(after.refs().get("b1").snapshotId()).snapshotId();
        Assertions.assertNotEquals(after.currentSnapshot().snapshotId(), branchSnap,
                "the append must land on branch b1, not on main");
    }

    @Test
    public void insertCommitUsesStatementPinnedWriterMetadata() {
        // Files written against the pinned writer metadata are committed with that spec, sort order and format,
        // even though a spec, sort-order and format change the fences admit landed before beginWrite.
        InMemoryCatalog catalog = freshCatalog();
        TableIdentifier id = TableIdentifier.of("db1", "t1");
        Schema schema = new Schema(
                Types.NestedField.required(1, "id", Types.IntegerType.get()),
                Types.NestedField.optional(2, "age", Types.IntegerType.get()));
        Table table = catalog.createTable(id, schema, PartitionSpec.builderFor(schema).identity("id").build(),
                props("format-version", "2", "write.format.default", "orc"));
        table.replaceSortOrder().asc("age").commit();
        int pinnedSpecId = table.spec().specId();
        int pinnedSortOrderId = table.sortOrder().orderId();
        IcebergWriteContext ctx = pinnedCtx(WriteOperation.INSERT, table);
        table.updateSpec().removeField("id").commit();
        table.replaceSortOrder().desc("id").commit();
        table.updateProperties().set("write.format.default", "parquet").commit();
        IcebergConnectorTransaction txn = txnFor(opsReturning(table), new RecordingConnectorContext());

        txn.beginWrite(SESSION, "db1", "t1", ctx);
        txn.bindFileSortOrder(ctx.getWriteSchemaContext().getSortOrder());
        txn.addCommitData(commitBytes(
                dataFileItem("s3://b/db1/t1/id=7/f1.orc", 1L, 1024L, Collections.singletonList("7"))));
        txn.commit();

        Table committed = catalog.loadTable(id);
        List<DataFile> added = new ArrayList<>();
        committed.currentSnapshot().addedDataFiles(committed.io()).forEach(added::add);
        Assertions.assertEquals(1, added.size());
        DataFile file = added.get(0);
        Assertions.assertNotEquals(pinnedSpecId, committed.spec().specId(), "the live spec must have moved on");
        Assertions.assertEquals(pinnedSpecId, file.specId());
        Assertions.assertEquals(Integer.valueOf(7), file.partition().get(0, Integer.class));
        Assertions.assertEquals(Integer.valueOf(pinnedSortOrderId), file.sortOrderId());
        Assertions.assertEquals(FileFormat.ORC, file.format());
    }

    @Test
    public void overwriteDynamicReplacesPartitions() {
        InMemoryCatalog catalog = freshCatalog();
        TableIdentifier id = TableIdentifier.of("db1", "t1");
        PartitionSpec spec = PartitionSpec.builderFor(PART_SCHEMA).identity("region").build();
        Table table = catalog.createTable(id, PART_SCHEMA, spec, props("write.format.default", "parquet"));
        IcebergConnectorTransaction txn = txnFor(opsReturning(table), new RecordingConnectorContext());

        txn.beginWrite(SESSION, "db1", "t1", overwriteCtx());
        txn.addCommitData(commitBytes(
                dataFileItem("s3://b/db1/t1/region=us/f1.parquet", 4L, 1024L, Collections.singletonList("us"))));
        txn.commit();

        Snapshot snap = reloadCurrentSnapshot(catalog, id);
        Assertions.assertNotNull(snap);
        // ReplacePartitions produces an overwrite snapshot with the new data file.
        Assertions.assertEquals("overwrite", snap.operation());
        Assertions.assertEquals("1", snap.summary().get("added-data-files"));
    }

    @Test
    public void overwriteDefaultsToWholeTable() {
        InMemoryCatalog catalog = freshCatalog();
        TableIdentifier id = TableIdentifier.of("db1", "t1");
        PartitionSpec spec = PartitionSpec.builderFor(PART_SCHEMA).identity("region").build();
        Table table = catalog.createTable(id, PART_SCHEMA, spec, props("write.format.default", "parquet"));
        table.newAppend().appendFile(partitionedDataFile(spec,
                "s3://b/db1/t1/region=us/seed.parquet", 1L, "region=us")).commit();

        // No session property at all: the deployed default (static) is a whole-table overwrite, so the
        // untouched 'us' partition is cleared together with everything else.
        IcebergConnectorTransaction txn = txnFor(opsReturning(catalog.loadTable(id)), new RecordingConnectorContext());
        txn.beginWrite(DEFAULT_SESSION, "db1", "t1", overwriteCtx());
        txn.addCommitData(commitBytes(
                dataFileItem("s3://b/db1/t1/region=eu/f1.parquet", 1L, 1024L, Collections.singletonList("eu"))));
        txn.commit();

        List<DataFile> files = currentDataFiles(catalog.loadTable(id));
        Assertions.assertEquals(1, files.size(), files.toString());
        Assertions.assertTrue(files.get(0).path().toString().contains("region=eu"),
                files.get(0).path().toString());
    }

    @Test
    public void overwriteStaticClearsTheWholeTable() {
        InMemoryCatalog catalog = freshCatalog();
        TableIdentifier id = TableIdentifier.of("db1", "t1");
        PartitionSpec spec = PartitionSpec.builderFor(PART_SCHEMA).identity("region").build();
        Table table = catalog.createTable(id, PART_SCHEMA, spec, props("write.format.default", "parquet"));
        table.newAppend().appendFile(partitionedDataFile(spec,
                "s3://b/db1/t1/region=us/seed.parquet", 1L, "region=us")).commit();

        // An explicit 'static' is the same whole-table overwrite as the default (Spark's static mode).
        IcebergConnectorTransaction txn = txnFor(opsReturning(catalog.loadTable(id)), new RecordingConnectorContext());
        txn.beginWrite(STATIC_SESSION, "db1", "t1", overwriteCtx());
        txn.addCommitData(commitBytes(
                dataFileItem("s3://b/db1/t1/region=eu/f1.parquet", 1L, 1024L, Collections.singletonList("eu"))));
        txn.commit();

        Assertions.assertEquals(1, currentDataFiles(catalog.loadTable(id)).size());
    }

    @Test
    public void overwriteDynamicKeepsOtherPartitions() {
        InMemoryCatalog catalog = freshCatalog();
        TableIdentifier id = TableIdentifier.of("db1", "t1");
        PartitionSpec spec = PartitionSpec.builderFor(PART_SCHEMA).identity("region").build();
        Table table = catalog.createTable(id, PART_SCHEMA, spec, props("write.format.default", "parquet"));
        table.newAppend().appendFile(partitionedDataFile(spec,
                "s3://b/db1/t1/region=us/seed.parquet", 1L, "region=us")).commit();

        // iceberg_partition_overwrite_mode=dynamic: only the written partition is replaced, so the 'us' seed
        // survives (Hive-compatible, Spark's partitionOverwriteMode=dynamic).
        IcebergConnectorTransaction txn = txnFor(opsReturning(catalog.loadTable(id)), new RecordingConnectorContext());
        txn.beginWrite(SESSION, "db1", "t1", overwriteCtx());
        txn.addCommitData(commitBytes(
                dataFileItem("s3://b/db1/t1/region=eu/f1.parquet", 1L, 1024L, Collections.singletonList("eu"))));
        txn.commit();

        Assertions.assertEquals(2, currentDataFiles(catalog.loadTable(id)).size());
    }

    @Test
    public void overwriteDynamicRejectsConcurrentDataInReplacedPartition() {
        InMemoryCatalog catalog = freshCatalog();
        TableIdentifier id = TableIdentifier.of("db1", "t1");
        PartitionSpec spec = PartitionSpec.builderFor(PART_SCHEMA).identity("region").build();
        Table table = catalog.createTable(id, PART_SCHEMA, spec, props("write.format.default", "parquet"));
        table.newAppend().appendFile(partitionedDataFile(spec,
                "s3://b/db1/t1/region=us/seed.parquet", 1L, "region=us")).commit();

        IcebergConnectorTransaction txn = txnFor(opsReturning(catalog.loadTable(id)), new RecordingConnectorContext());
        txn.beginWrite(SESSION, "db1", "t1", overwriteCtx());
        Table concurrent = catalog.loadTable(id);
        concurrent.newAppend().appendFile(partitionedDataFile(spec,
                "s3://b/db1/t1/region=us/concurrent.parquet", 1L, "region=us")).commit();
        txn.addCommitData(commitBytes(
                dataFileItem("s3://b/db1/t1/region=us/replacement.parquet", 2L, 1024L,
                        Collections.singletonList("us"))));

        Assertions.assertThrows(DorisConnectorException.class, txn::commit,
                "dynamic overwrite must not silently replace data committed after its base snapshot");
    }

    @Test
    public void overwriteDynamicRejectsDataCommittedBetweenScanAndBegin() {
        InMemoryCatalog catalog = freshCatalog();
        TableIdentifier id = TableIdentifier.of("db1", "t1");
        PartitionSpec spec = PartitionSpec.builderFor(PART_SCHEMA).identity("region").build();
        Table table = catalog.createTable(id, PART_SCHEMA, spec, props("write.format.default", "parquet"));
        table.newAppend().appendFile(partitionedDataFile(spec,
                "s3://b/db1/t1/region=us/seed.parquet", 1L, "region=us")).commit();
        long readSnapshotId = table.currentSnapshot().snapshotId();
        table.newAppend().appendFile(partitionedDataFile(spec,
                "s3://b/db1/t1/region=us/between-scan-and-begin.parquet", 1L, "region=us")).commit();

        IcebergConnectorTransaction txn = txnFor(
                opsReturning(catalog.loadTable(id)), new RecordingConnectorContext());
        txn.beginWrite(SESSION, "db1", "t1", overwriteCtxPinned(readSnapshotId));
        txn.addCommitData(commitBytes(
                dataFileItem("s3://b/db1/t1/region=us/replacement.parquet", 2L, 1024L,
                        Collections.singletonList("us"))));

        Assertions.assertThrows(DorisConnectorException.class, txn::commit);
    }

    @Test
    public void overwriteRejectsFirstSnapshotCommittedAfterEmptyRead() {
        InMemoryCatalog catalog = freshCatalog();
        TableIdentifier id = TableIdentifier.of("db1", "t1");
        Table table = catalog.createTable(id, SCHEMA, PartitionSpec.unpartitioned(),
                props("write.format.default", "parquet"));
        table.newAppend().appendFile(dataFile(table.spec(),
                "s3://b/db1/t1/between-scan-and-begin.parquet", 1L)).commit();
        IcebergConnectorTransaction txn = txnFor(
                opsReturning(catalog.loadTable(id)), new RecordingConnectorContext());

        Assertions.assertThrows(DorisConnectorException.class,
                () -> txn.beginWrite(SESSION, "db1", "t1", overwriteCtxPinned(-1L)));
    }

    @Test
    public void overwriteRejectsFirstSnapshotCommittedAfterBeginFromEmptyRead() {
        InMemoryCatalog catalog = freshCatalog();
        TableIdentifier id = TableIdentifier.of("db1", "t1");
        Table table = catalog.createTable(id, SCHEMA, PartitionSpec.unpartitioned(),
                props("write.format.default", "parquet"));
        IcebergConnectorTransaction txn = txnFor(
                opsReturning(catalog.loadTable(id)), new RecordingConnectorContext());
        txn.beginWrite(SESSION, "db1", "t1", overwriteCtxPinned(-1L));
        Assertions.assertEquals(-1L, txn.getBaseSnapshotId(),
                "the empty-read generation must remain the transaction OCC fence");

        table.newAppend().appendFile(dataFile(table.spec(),
                "s3://b/db1/t1/after-begin.parquet", 1L)).commit();

        Assertions.assertThrows(DorisConnectorException.class, txn::commit);
    }

    @Test
    public void overwriteRejectsFirstSnapshotCommittedDuringTransactionRefresh() {
        InMemoryCatalog catalog = freshCatalog();
        TableIdentifier id = TableIdentifier.of("db1", "t1");
        Table loaded = catalog.createTable(id, SCHEMA, PartitionSpec.unpartitioned(),
                props("write.format.default", "parquet"));
        TableOperations operations = ((HasTableOperations) loaded).operations();
        AtomicBoolean injected = new AtomicBoolean();
        Table racing = new BaseTable((TableOperations) Proxy.newProxyInstance(TableOperations.class.getClassLoader(),
                new Class<?>[] {TableOperations.class}, (proxy, method, args) -> {
                    // Inject at the SDK refresh boundary, including transactions opened through guarded operations.
                    if ("refresh".equals(method.getName()) && injected.compareAndSet(false, true)) {
                        Table concurrent = catalog.loadTable(id);
                        concurrent.newAppend().appendFile(dataFile(concurrent.spec(),
                                "s3://b/db1/t1/during-refresh.parquet", 1L)).commit();
                    }
                    return invokeUnwrapped(operations, method, args);
                }), loaded.name());
        IcebergConnectorTransaction txn = txnFor(
                opsReturning(racing), new RecordingConnectorContext());

        txn.beginWrite(SESSION, "db1", "t1", overwriteCtxPinned(-1L));
        Assertions.assertTrue(injected.get(), "The first snapshot must commit during transaction refresh");
        txn.addCommitData(commitBytes(dataFileItem(
                "s3://b/db1/t1/replacement.parquet", 1L, 1024L, Collections.emptyList())));

        Assertions.assertThrows(DorisConnectorException.class, txn::commit);
    }

    @Test
    public void overwriteBranchUsesTheSnapshotReadFromThatBranch() {
        InMemoryCatalog catalog = freshCatalog();
        TableIdentifier id = TableIdentifier.of("db1", "t1");
        PartitionSpec spec = PartitionSpec.builderFor(PART_SCHEMA).identity("region").build();
        Table table = catalog.createTable(id, PART_SCHEMA, spec, props("write.format.default", "parquet"));
        table.newAppend().appendFile(partitionedDataFile(spec,
                "s3://b/db1/t1/region=us/seed.parquet", 1L, "region=us")).commit();
        long readSnapshotId = table.currentSnapshot().snapshotId();
        table.manageSnapshots().createBranch("b1", readSnapshotId).commit();
        table.newAppend().toBranch("b1").appendFile(partitionedDataFile(spec,
                "s3://b/db1/t1/region=us/between-scan-and-begin.parquet", 1L, "region=us")).commit();

        IcebergConnectorTransaction txn = txnFor(
                opsReturning(catalog.loadTable(id)), new RecordingConnectorContext());
        txn.beginWrite(SESSION, "db1", "t1",
                new IcebergWriteContext(WriteOperation.OVERWRITE, true, Collections.emptyMap(),
                        Optional.of("b1"), readSnapshotId));
        txn.addCommitData(commitBytes(
                dataFileItem("s3://b/db1/t1/region=us/replacement.parquet", 2L, 1024L,
                        Collections.singletonList("us"))));

        Assertions.assertThrows(DorisConnectorException.class, txn::commit);
    }

    @Test
    public void overwriteEmptyUnpartitionedClearsTable() {
        InMemoryCatalog catalog = freshCatalog();
        TableIdentifier id = TableIdentifier.of("db1", "t1");
        Table table = catalog.createTable(id, SCHEMA, PartitionSpec.unpartitioned(),
                props("write.format.default", "parquet"));
        table.newAppend().appendFile(dataFile(table.spec(), "s3://b/db1/t1/old.parquet", 9L)).commit();

        IcebergConnectorTransaction txn = txnFor(opsReturning(catalog.loadTable(id)), new RecordingConnectorContext());
        // INSERT OVERWRITE ... SELECT * FROM empty: no commit data, unpartitioned -> table is emptied.
        txn.beginWrite(SESSION, "db1", "t1", overwriteCtx());
        txn.commit();

        Snapshot snap = reloadCurrentSnapshot(catalog, id);
        // An OverwriteFiles that only removes files (no adds) is labelled "delete" by iceberg, not "overwrite".
        Assertions.assertEquals("delete", snap.operation());
        Assertions.assertEquals("1", snap.summary().get("deleted-data-files"),
                "the existing data file must be removed (table cleared)");
    }

    @Test
    public void overwriteEmptyUnpartitionedBranchClearsOnlyBranchFiles() {
        InMemoryCatalog catalog = freshCatalog();
        TableIdentifier id = TableIdentifier.of("db1", "t1");
        Table table = catalog.createTable(id, SCHEMA, PartitionSpec.unpartitioned(),
                props("write.format.default", "parquet"));
        DataFile seed = dataFile(table.spec(), "s3://b/db1/t1/seed.parquet", 9L);
        table.newAppend().appendFile(seed).commit();
        table.manageSnapshots().createBranch("b1", table.currentSnapshot().snapshotId()).commit();
        DataFile mainOnly = dataFile(table.spec(), "s3://b/db1/t1/main.parquet", 5L);
        table.newAppend().appendFile(mainOnly).commit();

        IcebergConnectorTransaction txn = txnFor(
                opsReturning(catalog.loadTable(id)), new RecordingConnectorContext());
        txn.beginWrite(SESSION, "db1", "t1", overwriteToBranch("b1"));
        txn.commit();

        Table after = catalog.loadTable(id);
        List<DataFile> mainFiles = currentDataFiles(after);
        Assertions.assertEquals(new HashSet<>(Arrays.asList(seed.path(), mainOnly.path())),
                mainFiles.stream().map(DataFile::path).collect(java.util.stream.Collectors.toSet()),
                "empty branch overwrite must leave main untouched");
        try (CloseableIterable<FileScanTask> branchTasks = after.newScan().useRef("b1").planFiles()) {
            Assertions.assertFalse(branchTasks.iterator().hasNext(),
                    "empty branch overwrite must delete the branch files, not main's files");
        } catch (IOException e) {
            throw new AssertionError(e);
        }
    }

    @Test
    public void overwriteEmptyUnpartitionedRejectsDataCommittedBetweenScanAndBegin() {
        InMemoryCatalog catalog = freshCatalog();
        TableIdentifier id = TableIdentifier.of("db1", "t1");
        Table table = catalog.createTable(id, SCHEMA, PartitionSpec.unpartitioned(),
                props("write.format.default", "parquet"));
        table.newAppend().appendFile(dataFile(table.spec(), "s3://b/db1/t1/seed.parquet", 1L)).commit();
        long readSnapshotId = table.currentSnapshot().snapshotId();
        table.newAppend().appendFile(dataFile(table.spec(),
                "s3://b/db1/t1/between-scan-and-begin.parquet", 1L)).commit();

        IcebergConnectorTransaction txn = txnFor(
                opsReturning(catalog.loadTable(id)), new RecordingConnectorContext());
        txn.beginWrite(SESSION, "db1", "t1", overwriteCtxPinned(readSnapshotId));

        Assertions.assertThrows(DorisConnectorException.class, txn::commit);
    }

    @Test
    public void insertCommitsNullForV1VoidPartitionFields() {
        // A v1 table replaces a dropped partition field with void(region) and may drop region afterwards; Spark
        // keeps writing it. MUTATION: pinning an unpartitioned stand-in for the void-only spec -> commit rejects the
        // pinned spec; checking the source of the void field -> create rejects the dropped region -> red.
        for (boolean identityCategory : new boolean[] {false, true}) {
            InMemoryCatalog catalog = freshCatalog();
            TableIdentifier id = TableIdentifier.of("db1", "t1");
            Schema schema = new Schema(
                    Types.NestedField.required(1, "id", Types.IntegerType.get()),
                    Types.NestedField.optional(2, "region", Types.StringType.get()),
                    Types.NestedField.optional(3, "category", Types.StringType.get()));
            PartitionSpec.Builder spec = PartitionSpec.builderFor(schema).identity("region");
            if (identityCategory) {
                spec.identity("category");
            }
            Table table = catalog.createTable(id, schema, spec.build(), props("format-version", "1"));
            table.updateSpec().removeField("region").commit();
            table.updateSchema().deleteColumn("region").commit();

            IcebergWriteSchemaContext schemaContext =
                    IcebergWriteSchemaContext.create(table, table.name(), Optional.empty(), false, false);
            IcebergConnectorTransaction txn = txnFor(opsReturning(table), new RecordingConnectorContext());
            txn.beginWrite(SESSION, "db1", "t1", new IcebergWriteContext(
                    WriteOperation.INSERT, false, Collections.emptyMap(), Optional.empty(), -1L, schemaContext));
            // BE writes a void-only spec as unpartitioned and reports NULL for a void field of a partitioned one.
            txn.addCommitData(commitBytes(identityCategory
                    ? dataFileItem("s3://b/db1/t1/region=null/category=x/f1.parquet", 2L, 1024L,
                            Arrays.asList("null", "x"))
                    : dataFileItem("s3://b/db1/t1/f1.parquet", 2L, 1024L)));
            txn.commit();

            List<DataFile> files = currentDataFiles(catalog.loadTable(id));
            Assertions.assertEquals(1, files.size());
            Assertions.assertEquals(table.spec().specId(), files.get(0).specId());
            Assertions.assertNull(files.get(0).partition().get(0, Object.class));
            if (identityCategory) {
                Assertions.assertEquals("x", files.get(0).partition().get(1, String.class));
            }
        }
    }

    @Test
    public void overwriteStaticPartitionUsesRowFilter() {
        InMemoryCatalog catalog = freshCatalog();
        TableIdentifier id = TableIdentifier.of("db1", "t1");
        PartitionSpec spec = PartitionSpec.builderFor(PART_SCHEMA).identity("region").build();
        Table table = catalog.createTable(id, PART_SCHEMA, spec, props("write.format.default", "parquet"));
        IcebergConnectorTransaction txn = txnFor(opsReturning(table), new RecordingConnectorContext());

        // INSERT OVERWRITE ... PARTITION(region='us') -> OverwriteFiles.overwriteByRowFilter(region == 'us').
        txn.beginWrite(SESSION, "db1", "t1",
                overwriteStaticCtx(table, Collections.singletonMap("region", "us")));
        txn.addCommitData(commitBytes(
                dataFileItem("s3://b/db1/t1/region=us/f1.parquet", 4L, 1024L, Collections.singletonList("us"))));
        txn.commit();

        Snapshot snap = reloadCurrentSnapshot(catalog, id);
        Assertions.assertEquals("overwrite", snap.operation());
        Assertions.assertEquals("1", snap.summary().get("added-data-files"));
    }

    @Test
    public void overwriteStaticPartitionFiltersOnTheSourceColumnOfARenamedIdentityField() {
        // ADD PARTITION KEY id AS id_identity: the write planner hands the commit the partition FIELD key
        // ("id_identity"), and the row filter must still be built on the SOURCE column ("id") — the column the
        // identity value is derived from, and what Spark's static-partition overwrite filters on. The retained
        // partition proves the filter did not widen (a field-name expression would fail to bind instead).
        // MUTATION: evaluating the filter on the field name -> iceberg binder rejects "id_identity" -> red.
        InMemoryCatalog catalog = freshCatalog();
        TableIdentifier id = TableIdentifier.of("db1", "t1");
        Schema schema = new Schema(
                Types.NestedField.required(1, "id", Types.IntegerType.get()),
                Types.NestedField.optional(2, "value", Types.StringType.get()));
        PartitionSpec spec = PartitionSpec.builderFor(schema).identity("id", "id_identity").build();
        Table table = catalog.createTable(id, schema, spec, props("write.format.default", "parquet"));
        table.newAppend().appendFile(partitionedDataFile(spec,
                "s3://b/db1/t1/id_identity=1/seed.parquet", 1L, "id_identity=1")).commit();

        IcebergConnectorTransaction txn = txnFor(opsReturning(catalog.loadTable(id)),
                new RecordingConnectorContext());
        txn.beginWrite(SESSION, "db1", "t1",
                overwriteStaticCtx(table, Collections.singletonMap("id_identity", "2")));
        txn.addCommitData(commitBytes(dataFileItem(
                "s3://b/db1/t1/id_identity=2/f1.parquet", 1L, 1024L, Collections.singletonList("2"))));
        txn.commit();

        List<DataFile> remaining = currentDataFiles(catalog.loadTable(id));
        Assertions.assertEquals(2, remaining.size(), remaining.toString());
        Assertions.assertTrue(remaining.stream().anyMatch(
                        f -> f.path().toString().contains("id_identity=1")),
                "the untouched partition must survive: " + remaining);
        Assertions.assertTrue(remaining.stream().anyMatch(
                        f -> f.path().toString().contains("id_identity=2")),
                "the overwritten partition must be added: " + remaining);
    }

    @Test
    public void overwriteEmptyStaticPartitionClearsOnlyThatPartition() {
        InMemoryCatalog catalog = freshCatalog();
        TableIdentifier id = TableIdentifier.of("db1", "t1");
        PartitionSpec spec = PartitionSpec.builderFor(PART_SCHEMA).identity("region").build();
        Table table = catalog.createTable(id, PART_SCHEMA, spec, props("write.format.default", "parquet"));
        table.newAppend()
                .appendFile(partitionedDataFile(spec, "s3://b/db1/t1/region=us/seed.parquet", 1L, "region=us"))
                .appendFile(partitionedDataFile(spec, "s3://b/db1/t1/region=eu/seed.parquet", 1L, "region=eu"))
                .commit();

        // INSERT OVERWRITE ... PARTITION(region='us') of a source with no rows: no commit data, and the 'us'
        // partition is still replaced with nothing while the 'eu' file stays.
        IcebergConnectorTransaction txn = txnFor(opsReturning(catalog.loadTable(id)), new RecordingConnectorContext());
        txn.beginWrite(SESSION, "db1", "t1",
                overwriteStaticCtx(catalog.loadTable(id), Collections.singletonMap("region", "us")));
        txn.commit();

        List<DataFile> files = currentDataFiles(catalog.loadTable(id));
        Assertions.assertEquals(1, files.size(), files.toString());
        Assertions.assertTrue(files.get(0).path().toString().contains("region=eu"),
                files.get(0).path().toString());
    }

    @Test
    public void promotedDateStaticOverwriteRejectsUnsafeRetainedBounds() {
        InMemoryCatalog catalog = freshCatalog();
        TableIdentifier id = TableIdentifier.of("db1", "t1");
        Schema schema = new Schema(Types.NestedField.optional(1, "ts", Types.DateType.get()));
        Table table = catalog.createTable(id, schema, PartitionSpec.unpartitioned(), props("format-version", "3"));
        Map<Integer, java.nio.ByteBuffer> bounds = Collections.singletonMap(1,
                org.apache.iceberg.types.Conversions.toByteBuffer(Types.DateType.get(), 19724));
        table.newAppend().appendFile(DataFiles.builder(table.spec())
                .withPath("s3://bucket/retained-date.parquet").withFileSizeInBytes(100).withRecordCount(1)
                .withMetrics(new org.apache.iceberg.Metrics(1L, null, null, null, null, bounds, bounds))
                .withFormat(FileFormat.PARQUET).build()).commit();
        org.apache.iceberg.TableOperations ops = ((org.apache.iceberg.HasTableOperations) table).operations();
        org.apache.iceberg.TableMetadata base = ops.current();
        ops.commit(base, org.apache.iceberg.TableMetadata.buildFrom(base).setCurrentSchema(new Schema(
                Types.NestedField.optional(1, "ts", Types.TimestampNanoType.withoutZone())), 1).build());
        table.refresh();
        table.updateSpec().addField("ts").commit();
        long snapshotId = table.currentSnapshot().snapshotId();
        IcebergConnectorTransaction txn = txnFor(opsReturning(table), new RecordingConnectorContext());
        txn.beginWrite(SESSION, "db1", "t1", overwriteStaticCtx(table, Collections.singletonMap("ts", "2024-01-02")));
        txn.addCommitData(commitBytes(dataFileItem("s3://b/replacement.parquet", 1L, 100L,
                Collections.singletonList("2024-01-02 00:00:00.000000000"))));
        // DATE metrics are days, so silently committing a nanos equality would retain the old file.
        DorisConnectorException ex = Assertions.assertThrows(DorisConnectorException.class, txn::commit);
        Assertions.assertTrue(ex.getMessage().contains("historical DATE bounds"), ex.getMessage());
        table.refresh();
        Assertions.assertEquals(snapshotId, table.currentSnapshot().snapshotId());
    }

    @Test
    public void dateOnlyNanosecondStaticOverwriteKeepsAdjacentPartition() {
        InMemoryCatalog catalog = freshCatalog();
        TableIdentifier id = TableIdentifier.of("db1", "t1");
        Schema schema = new Schema(Types.NestedField.optional(1, "ts", Types.TimestampNanoType.withoutZone()));
        PartitionSpec spec = PartitionSpec.builderFor(schema).identity("ts").build();
        Table table = catalog.createTable(id, schema, spec, props("format-version", "3"));
        long midnight = 1704067200000000000L;
        for (long nanos : new long[] {midnight, midnight + 1}) {
            PartitionData partition = new PartitionData(spec.partitionType());
            partition.set(0, nanos);
            table.newAppend().appendFile(DataFiles.builder(spec)
                    .withPath("s3://bucket/" + nanos + ".parquet").withFileSizeInBytes(1024)
                    .withRecordCount(1).withPartition(partition).withFormat(FileFormat.PARQUET).build()).commit();
        }
        IcebergConnectorTransaction txn = txnFor(opsReturning(table), new RecordingConnectorContext());
        txn.beginWrite(SESSION, "db1", "t1", overwriteStaticCtx(table, Collections.singletonMap("ts", "2024-01-01")));
        txn.addCommitData(commitBytes(dataFileItem("s3://b/replacement.parquet", 1L, 1024L,
                Collections.singletonList("2024-01-01 00:00:00.000000000"))));
        txn.commit();
        List<DataFile> remaining = currentDataFiles(catalog.loadTable(id));
        Assertions.assertEquals(2, remaining.size());
        Assertions.assertTrue(remaining.stream().anyMatch(file -> file.partition().get(0, Long.class) == midnight + 1));
        Assertions.assertTrue(remaining.stream().anyMatch(file -> file.path().toString().endsWith("replacement.parquet")));
    }

    @Test
    public void offsetNanosecondStaticOverwriteKeepsAdjacentPartition() {
        InMemoryCatalog catalog = freshCatalog();
        TableIdentifier id = TableIdentifier.of("db1", "t1");
        Schema schema = new Schema(Types.NestedField.optional(1, "ts", Types.TimestampNanoType.withoutZone()));
        PartitionSpec spec = PartitionSpec.builderFor(schema).identity("ts").build();
        Table table = catalog.createTable(id, schema, spec, props("format-version", "3"));
        long midnight = 1704067200000000000L;
        for (long nanos : new long[] {midnight, midnight - 8 * 3600_000_000_000L}) {
            PartitionData partition = new PartitionData(spec.partitionType());
            partition.set(0, nanos);
            table.newAppend().appendFile(DataFiles.builder(spec)
                    .withPath("s3://bucket/" + nanos + ".parquet").withFileSizeInBytes(1024)
                    .withRecordCount(1).withPartition(partition).withFormat(FileFormat.PARQUET).build()).commit();
        }
        IcebergConnectorTransaction txn = txnFor(opsReturning(table), new RecordingConnectorContext());
        txn.beginWrite(SESSION, "db1", "t1",
                overwriteStaticCtx(table, Collections.singletonMap("ts", "2024-01-01 00:00:00+08:00")));
        txn.addCommitData(commitBytes(dataFileItem("s3://b/replacement.parquet", 1L, 1024L,
                Collections.singletonList("2023-12-31 16:00:00.000000000"))));
        txn.commit();
        List<DataFile> remaining = currentDataFiles(catalog.loadTable(id));
        Assertions.assertEquals(2, remaining.size());
        Assertions.assertTrue(remaining.stream().anyMatch(file -> file.partition().get(0, Long.class) == midnight));
        Assertions.assertTrue(remaining.stream().anyMatch(file -> file.path().toString().endsWith("replacement.parquet")));
    }

    @Test
    public void overwriteStaticPartitionRejectsUnmatchedPartitionField() {
        InMemoryCatalog catalog = freshCatalog();
        TableIdentifier id = TableIdentifier.of("db1", "t1");
        PartitionSpec spec = PartitionSpec.builderFor(PART_SCHEMA).identity("region").build();
        Table table = catalog.createTable(id, PART_SCHEMA, spec,
                props("write.format.default", "parquet"));
        IcebergWriteContext boundContext = overwriteStaticCtx(
                table, Collections.singletonMap("region", "us"));
        table.updateSpec().renameField("region", "renamed_region").commit();
        IcebergConnectorTransaction txn = txnFor(
                opsReturning(catalog.loadTable(id)), new RecordingConnectorContext());

        DorisConnectorException ex = Assertions.assertThrows(
                DorisConnectorException.class,
                () -> txn.beginWrite(SESSION, "db1", "t1", boundContext));
        Assertions.assertTrue(ex.getMessage().contains("partition spec changed"),
                "a stale static overwrite must fail at begin before it can degrade to an always-true filter");
    }

    @Test
    public void staticOverwriteRejectsConcurrentCurrentSpecReplacementBeforeOpening() {
        // The pinned spec is still retained with its definition, but it is no longer the current spec: an overwrite
        // must fail before an SDK transaction opens instead of replacing data through a superseded spec.
        InMemoryCatalog catalog = freshCatalog();
        TableIdentifier id = TableIdentifier.of("db1", "t1");
        Table table = catalog.createTable(id, PART_SCHEMA,
                PartitionSpec.builderFor(PART_SCHEMA).identity("region").build(), props("format-version", "2"));
        IcebergWriteContext boundContext = overwriteStaticCtx(table, Collections.singletonMap("region", "us"));
        table.updateSpec().removeField("region").addField("id").commit();
        AtomicInteger refreshes = new AtomicInteger();
        IcebergConnectorTransaction txn = txnFor(
                opsReturning(countingRefreshes(catalog.loadTable(id), refreshes)), new RecordingConnectorContext());

        DorisConnectorException ex = Assertions.assertThrows(DorisConnectorException.class,
                () -> txn.beginWrite(SESSION, "db1", "t1", boundContext));
        Assertions.assertTrue(ex.getMessage().contains("current partition spec changed during overwrite planning"),
                ex.getMessage());
        Assertions.assertTrue(ex.getMessage().contains("retry the statement"), ex.getMessage());
        Assertions.assertEquals(0, refreshes.get(), "the overwrite must be rejected before a transaction opens");
        Assertions.assertNull(reloadCurrentSnapshot(catalog, id));
    }

    @Test
    public void dynamicOverwriteRejectsPartitionedToUnpartitionedSpecDriftAtCommit() {
        // Dropping the last partition field after beginWrite must fail the overwrite at commit, whether or not the
        // statement wrote files; neither path may replace or clear data through the superseded partitioned spec.
        assertDynamicOverwriteRejectsUnpartitionedSpecDrift(true);
        assertDynamicOverwriteRejectsUnpartitionedSpecDrift(false);
    }

    private static void assertDynamicOverwriteRejectsUnpartitionedSpecDrift(boolean writesFiles) {
        InMemoryCatalog catalog = freshCatalog();
        TableIdentifier id = TableIdentifier.of("db1", "t1");
        Table table = catalog.createTable(id, PART_SCHEMA,
                PartitionSpec.builderFor(PART_SCHEMA).identity("region").build(), props("format-version", "2"));
        IcebergConnectorTransaction txn = txnFor(opsReturning(table), new RecordingConnectorContext());
        txn.beginWrite(SESSION, "db1", "t1", pinnedCtx(WriteOperation.OVERWRITE, table));
        if (writesFiles) {
            txn.addCommitData(commitBytes(dataFileItem(
                    "s3://b/db1/t1/region=us/f1.parquet", 1L, 1024L, Collections.singletonList("us"))));
        }

        table.updateSpec().removeField("region").commit();

        DorisConnectorException ex = Assertions.assertThrows(DorisConnectorException.class, txn::commit);
        Assertions.assertTrue(ex.getMessage().contains("current partition spec changed"), ex.getMessage());
        Assertions.assertTrue(ex.getMessage().contains("retry the statement"), ex.getMessage());
        Assertions.assertNull(reloadCurrentSnapshot(catalog, id), "writesFiles=" + writesFiles);
    }

    @Test
    public void overwriteStaticNullBinaryKeyReplacesOnlyTheNullPartition() {
        // A NULL static key must become key IS NULL for full and hybrid specs; matching bytes or text
        // instead would replace the wrong partition.
        for (org.apache.iceberg.types.Type keyType : Arrays.asList(
                Types.BinaryType.get(), Types.FixedType.ofLength(16), Types.UUIDType.get())) {
            for (boolean hybrid : new boolean[] {false, true}) {
                InMemoryCatalog catalog = freshCatalog();
                TableIdentifier id = TableIdentifier.of("db1", "t1");
                Schema schema = new Schema(Types.NestedField.optional(1, "key", keyType),
                        Types.NestedField.optional(2, "region", Types.StringType.get()));
                PartitionSpec.Builder builder = PartitionSpec.builderFor(schema).identity("key");
                if (hybrid) {
                    builder.identity("region");
                }
                PartitionSpec spec = builder.build();
                Table table = catalog.createTable(id, schema, spec, props("write.format.default", "parquet"));
                Object nonNullKey = keyType.typeId() == org.apache.iceberg.types.Type.TypeID.UUID
                        ? java.util.UUID.fromString("00112233-4455-6677-8899-aabbccddeeff")
                        : ByteBuffer.wrap(new byte[16]);
                table.newAppend()
                        .appendFile(binaryKeyFile(spec, "s3://b/db1/t1/null-key.parquet", null))
                        .appendFile(binaryKeyFile(spec, "s3://b/db1/t1/non-null-key.parquet", nonNullKey))
                        .commit();

                IcebergConnectorTransaction txn = txnFor(
                        opsReturning(catalog.loadTable(id)), new RecordingConnectorContext());
                txn.beginWrite(SESSION, "db1", "t1",
                        overwriteStaticCtx(table, Collections.singletonMap("key", null)));
                txn.addCommitData(commitBytes(dataFileItem("s3://b/db1/t1/replacement.parquet", 1L, 1024L,
                        hybrid ? Arrays.asList("null", "us") : Collections.singletonList("null"))));
                txn.commit();

                Set<String> live = new HashSet<>();
                for (DataFile file : currentDataFiles(catalog.loadTable(id))) {
                    live.add(file.path().toString());
                }
                Assertions.assertEquals(new HashSet<>(Arrays.asList(
                        "s3://b/db1/t1/non-null-key.parquet", "s3://b/db1/t1/replacement.parquet")),
                        live, keyType + " hybrid=" + hybrid);
            }
        }
    }

    private static DataFile binaryKeyFile(PartitionSpec spec, String path, Object key) {
        org.apache.iceberg.PartitionData partition = new org.apache.iceberg.PartitionData(spec.partitionType());
        partition.set(0, key);
        if (spec.fields().size() > 1) {
            partition.set(1, "us");
        }
        return DataFiles.builder(spec)
                .withPath(path)
                .withFileSizeInBytes(1024)
                .withRecordCount(1)
                .withFormat(FileFormat.PARQUET)
                .withPartition(partition)
                .build();
    }

    @Test
    public void overwriteStaticRejectsConcurrentDataInTargetPartition() {
        InMemoryCatalog catalog = freshCatalog();
        TableIdentifier id = TableIdentifier.of("db1", "t1");
        PartitionSpec spec = PartitionSpec.builderFor(PART_SCHEMA).identity("region").build();
        Table table = catalog.createTable(id, PART_SCHEMA, spec, props("write.format.default", "parquet"));
        table.newAppend().appendFile(partitionedDataFile(spec,
                "s3://b/db1/t1/region=us/seed.parquet", 1L, "region=us")).commit();

        IcebergConnectorTransaction txn = txnFor(opsReturning(catalog.loadTable(id)), new RecordingConnectorContext());
        txn.beginWrite(SESSION, "db1", "t1",
                overwriteStaticCtx(table, Collections.singletonMap("region", "us")));
        Table concurrent = catalog.loadTable(id);
        concurrent.newAppend().appendFile(partitionedDataFile(spec,
                "s3://b/db1/t1/region=us/concurrent.parquet", 1L, "region=us")).commit();
        txn.addCommitData(commitBytes(
                dataFileItem("s3://b/db1/t1/region=us/replacement.parquet", 2L, 1024L,
                        Collections.singletonList("us"))));

        Assertions.assertThrows(DorisConnectorException.class, txn::commit,
                "static overwrite must reject concurrent data matching its target partition filter");
    }

    @Test
    public void overwriteStaticRejectsDataCommittedBetweenScanAndBegin() {
        InMemoryCatalog catalog = freshCatalog();
        TableIdentifier id = TableIdentifier.of("db1", "t1");
        PartitionSpec spec = PartitionSpec.builderFor(PART_SCHEMA).identity("region").build();
        Table table = catalog.createTable(id, PART_SCHEMA, spec, props("write.format.default", "parquet"));
        table.newAppend().appendFile(partitionedDataFile(spec,
                "s3://b/db1/t1/region=us/seed.parquet", 1L, "region=us")).commit();
        long readSnapshotId = table.currentSnapshot().snapshotId();
        table.newAppend().appendFile(partitionedDataFile(spec,
                "s3://b/db1/t1/region=us/between-scan-and-begin.parquet", 1L, "region=us")).commit();

        IcebergConnectorTransaction txn = txnFor(
                opsReturning(catalog.loadTable(id)), new RecordingConnectorContext());
        txn.beginWrite(SESSION, "db1", "t1",
                new IcebergWriteContext(WriteOperation.OVERWRITE, true,
                        Collections.singletonMap("region", "us"), Optional.empty(), readSnapshotId));
        txn.addCommitData(commitBytes(
                dataFileItem("s3://b/db1/t1/region=us/replacement.parquet", 2L, 1024L,
                        Collections.singletonList("us"))));

        Assertions.assertThrows(DorisConnectorException.class, txn::commit);
    }

    @Test
    public void deleteWritesRowDeltaDeleteFiles() {
        InMemoryCatalog catalog = freshCatalog();
        TableIdentifier id = TableIdentifier.of("db1", "t1");
        Table table = catalog.createTable(id, SCHEMA, PartitionSpec.unpartitioned(), props("format-version", "2"));
        IcebergConnectorTransaction txn = txnFor(opsReturning(table), new RecordingConnectorContext());

        txn.beginWrite(SESSION, "db1", "t1", deleteCtx());
        txn.addCommitData(commitBytes(
                positionDeleteItem("s3://b/db1/t1/del.parquet", 3L, "s3://b/db1/t1/data.parquet")));
        txn.commit();

        Snapshot snap = reloadCurrentSnapshot(catalog, id);
        Assertions.assertNotNull(snap);
        Assertions.assertEquals("1", snap.summary().get("added-delete-files"),
                "DELETE must add a position-delete file via RowDelta");
    }

    @Test
    public void mergeWritesRowDeltaDataAndDeleteFiles() {
        InMemoryCatalog catalog = freshCatalog();
        TableIdentifier id = TableIdentifier.of("db1", "t1");
        Table table = catalog.createTable(id, SCHEMA, PartitionSpec.unpartitioned(), props("format-version", "2"));
        IcebergConnectorTransaction txn = txnFor(opsReturning(table), new RecordingConnectorContext());

        txn.beginWrite(SESSION, "db1", "t1", mergeCtx());
        txn.addCommitData(commitBytes(dataFileItem("s3://b/db1/t1/new.parquet", 2L, 1024L)));
        txn.addCommitData(commitBytes(
                positionDeleteItem("s3://b/db1/t1/del.parquet", 2L, "s3://b/db1/t1/old.parquet")));
        txn.commit();

        Snapshot snap = reloadCurrentSnapshot(catalog, id);
        Assertions.assertNotNull(snap);
        Assertions.assertEquals("1", snap.summary().get("added-data-files"));
        Assertions.assertEquals("1", snap.summary().get("added-delete-files"));
    }

    @Test
    public void emptyInsertCommitsWithoutThrowing() {
        InMemoryCatalog catalog = freshCatalog();
        TableIdentifier id = TableIdentifier.of("db1", "t1");
        Table table = catalog.createTable(id, SCHEMA, PartitionSpec.unpartitioned());
        IcebergConnectorTransaction txn = txnFor(opsReturning(table), new RecordingConnectorContext());

        txn.beginWrite(SESSION, "db1", "t1", insertCtx());
        // No commit data -> empty append; legacy still commits the (empty) transaction.
        Assertions.assertDoesNotThrow(txn::commit);
    }

    @Test
    public void emptyDeleteCommitsWithoutAddingDeleteFiles() {
        InMemoryCatalog catalog = freshCatalog();
        TableIdentifier id = TableIdentifier.of("db1", "t1");
        Table table = catalog.createTable(id, SCHEMA, PartitionSpec.unpartitioned(), props("format-version", "2"));
        IcebergConnectorTransaction txn = txnFor(opsReturning(table), new RecordingConnectorContext());

        txn.beginWrite(SESSION, "db1", "t1", deleteCtx());
        // No delete commit data -> no RowDelta is built (legacy early-return), but commit() still flushes.
        Assertions.assertDoesNotThrow(txn::commit);
        Assertions.assertNull(reloadCurrentSnapshot(catalog, id), "an empty delete must not create a snapshot");
    }

    @Test
    public void commitWithoutBeginFailsLoud() {
        IcebergConnectorTransaction txn = txnFor(opsReturning(null), new RecordingConnectorContext());
        Assertions.assertThrows(DorisConnectorException.class, txn::commit);
    }

    @Test
    public void rollbackWithoutBeginAndCloseAreNoOps() {
        IcebergConnectorTransaction txn = txnFor(opsReturning(null), new RecordingConnectorContext());
        Assertions.assertDoesNotThrow(() -> {
            txn.rollback();
            txn.close();
        });
    }

    @Test
    public void rollbackDeletesReportedFilesAndClearsCommitData() throws IOException {
        InMemoryCatalog catalog = freshCatalog();
        TableIdentifier id = TableIdentifier.of("db1", "t1");
        Table table = catalog.createTable(id, SCHEMA, PartitionSpec.unpartitioned());
        String path = "s3://b/db1/t1/uncommitted.parquet";
        OutputFile output = table.io().newOutputFile(path);
        try (PositionOutputStream stream = output.create()) {
            stream.write(1);
        }
        Assertions.assertTrue(table.io().newInputFile(path).exists());

        IcebergConnectorTransaction txn =
                txnFor(opsReturning(table), new RecordingConnectorContext());
        txn.beginWrite(SESSION, "db1", "t1", insertCtx());
        txn.addCommitData(commitBytes(dataFileItem(path, 1L, 1L)));

        txn.rollback();

        Assertions.assertThrows(NotFoundException.class,
                () -> table.io().newInputFile(path).exists(),
                "rollback must delete data files reported by completed BE fragments");
        Assertions.assertTrue(txn.getCommitDataList().isEmpty(),
                "rollback must not leave fragments that a later lifecycle call could commit");
        txn.close();
    }

    @Test
    public void beginWriteRejectsReplacementExposedByTransactionRefresh() {
        InMemoryCatalog catalog = freshCatalog();
        TableIdentifier id = TableIdentifier.of("db1", "t1");
        Table original = catalog.createTable(id, SCHEMA, PartitionSpec.unpartitioned(),
                props("format-version", "2"));
        String originalIdentity = IcebergWritePlanProvider.writeMetadataIdentity(original);
        catalog.dropTable(id, false);
        Table replacement = catalog.createTable(id, SCHEMA, PartitionSpec.unpartitioned(),
                props("format-version", "2"));
        AtomicReference<Table> delegate = new AtomicReference<>(original);
        Table refreshingTable = (Table) Proxy.newProxyInstance(Table.class.getClassLoader(),
                new Class<?>[] {Table.class}, (proxy, method, args) -> {
                    if ("newTransaction".equals(method.getName())) {
                        delegate.set(replacement);
                    }
                    try {
                        return method.invoke(delegate.get(), args);
                    } catch (InvocationTargetException e) {
                        throw e.getCause();
                    }
                });
        IcebergConnectorTransaction txn = txnFor(opsReturning(refreshingTable), new RecordingConnectorContext());
        IcebergWriteContext ctx = new IcebergWriteContext(WriteOperation.INSERT, false,
                Collections.emptyMap(), Optional.empty(), -1L, false, originalIdentity);

        DorisConnectorException ex = Assertions.assertThrows(DorisConnectorException.class,
                () -> txn.beginWrite(SESSION, "db1", "t1", ctx));
        Assertions.assertTrue(ex.getMessage().contains("write metadata changed"),
                "a replacement exposed by newTransaction refresh must not become the write baseline");
    }

    @Test
    public void beginWriteRejectsPinnedSchemaSkewBeforeOpeningInsertOrMergeTransaction() {
        // A schema commit between binding and beginWrite is rejected from the loaded metadata, before an SDK
        // transaction refreshes the table and could become the conflict baseline of the stale plan.
        InMemoryCatalog catalog = freshCatalog();
        TableIdentifier id = TableIdentifier.of("db1", "t1");
        Table table = catalog.createTable(id, SCHEMA, PartitionSpec.unpartitioned(), props("format-version", "2"));
        List<IcebergWriteContext> contexts = Arrays.asList(
                pinnedCtx(WriteOperation.INSERT, table), pinnedCtx(WriteOperation.MERGE, table));
        table.updateSchema().addColumn("added_after_binding", Types.IntegerType.get()).commit();

        for (IcebergWriteContext ctx : contexts) {
            AtomicInteger refreshes = new AtomicInteger();
            IcebergConnectorTransaction txn = txnFor(
                    opsReturning(countingRefreshes(catalog.loadTable(id), refreshes)),
                    new RecordingConnectorContext());
            DorisConnectorException ex = Assertions.assertThrows(DorisConnectorException.class,
                    () -> txn.beginWrite(SESSION, "db1", "t1", ctx));
            Assertions.assertTrue(ex.getMessage().contains("schema changed during write planning"), ex.getMessage());
            Assertions.assertTrue(ex.getMessage().contains("retry the statement"), ex.getMessage());
            Assertions.assertEquals(0, refreshes.get(), ctx.getWriteOperation() + " opened a transaction");
        }
        Assertions.assertNull(reloadCurrentSnapshot(catalog, id));
    }

    @Test
    public void beginWriteRejectsRecreatedTableForInsertOverwriteAndMerge() {
        // A same-name DROP/CREATE after binding fails INSERT, OVERWRITE and MERGE on the pinned table UUID before a
        // transaction opens, so the replacement never becomes the baseline for rows bound against the old table.
        InMemoryCatalog catalog = freshCatalog();
        TableIdentifier id = TableIdentifier.of("db1", "t1");
        Table original = catalog.createTable(id, SCHEMA, PartitionSpec.unpartitioned(), props("format-version", "2"));
        List<IcebergWriteContext> contexts = Arrays.asList(pinnedCtx(WriteOperation.INSERT, original),
                pinnedCtx(WriteOperation.OVERWRITE, original), pinnedCtx(WriteOperation.MERGE, original));
        catalog.dropTable(id, false);
        Table replacement = catalog.createTable(id, SCHEMA, PartitionSpec.unpartitioned(),
                props("format-version", "2"));

        for (IcebergWriteContext ctx : contexts) {
            AtomicInteger refreshes = new AtomicInteger();
            IcebergConnectorTransaction txn = txnFor(
                    opsReturning(countingRefreshes(replacement, refreshes)), new RecordingConnectorContext());
            DorisConnectorException ex = Assertions.assertThrows(DorisConnectorException.class,
                    () -> txn.beginWrite(SESSION, "db1", "t1", ctx));
            Assertions.assertTrue(ex.getMessage().contains("identity changed"), ex.getMessage());
            Assertions.assertEquals(0, refreshes.get(), ctx.getWriteOperation() + " opened a transaction");
        }
        Assertions.assertNull(reloadCurrentSnapshot(catalog, id));
    }

    @ParameterizedTest
    @CsvSource({"before_commit,4,false", "staging,4,false", "cas,4,false",
            "before_commit,3,false", "staging,3,false", "cas,3,false",
            "before_commit,3,true", "staging,3,true", "cas,3,true"})
    void distributedRewriteFencesFormatOrEncryptionChangesThroughCommitReplay(
            String phase, int targetVersion, boolean encryptionChange) throws Exception {
        InMemoryCatalog catalog = freshCatalog();
        TableIdentifier id = TableIdentifier.of("db1", "format%race");
        Table table = catalog.createTable(id, SCHEMA, PartitionSpec.unpartitioned(),
                "s3://b/db1/t1", props("format-version", "3"));
        String original = "s3://b/data/original.parquet";
        String replacement = "s3://b/data/replacement.parquet";
        table.newFastAppend().appendFile(dataFile(table.spec(), original, 5L)).commit();
        long snapshot = table.currentSnapshot().snapshotId();
        Table concurrent = catalog.loadTable(id);
        AtomicBoolean changed = new AtomicBoolean();
        Runnable change = () -> {
            Assertions.assertFalse(changed.getAndSet(true));
            org.apache.iceberg.UpdateProperties update = concurrent.updateProperties()
                    .set("test.concurrent-commit", "true");
            if (encryptionChange) {
                update.set(TableProperties.ENCRYPTION_TABLE_KEY, "fixture-master-key");
            } else {
                update.set(TableProperties.FORMAT_VERSION, Integer.toString(targetVersion));
            }
            update.commit();
        };
        TableOperations realOps = ((HasTableOperations) table).operations();
        Set<String> originalManifests = table.currentSnapshot().allManifests(table.io()).stream()
                .map(org.apache.iceberg.ManifestFile::path).collect(java.util.stream.Collectors.toSet());
        List<String> stagedMetadata = new ArrayList<>();
        Table writeTable = table;
        if ("staging".equals(phase)) {
            writeTable = stagingTable(table.name(), new AtomicReference<>(realOps), change);
        } else if ("cas".equals(phase)) {
            writeTable = new BaseTable((TableOperations) Proxy.newProxyInstance(TableOperations.class.getClassLoader(),
                    new Class<?>[] {TableOperations.class}, (proxy, method, args) -> {
                        if ("commit".equals(method.getName()) && !changed.get()) {
                            org.apache.iceberg.Snapshot staged = ((org.apache.iceberg.TableMetadata) args[1])
                                    .currentSnapshot();
                            stagedMetadata.add(staged.manifestListLocation());
                            staged.allManifests(realOps.io()).stream()
                                    .map(org.apache.iceberg.ManifestFile::path)
                                    .filter(path -> !originalManifests.contains(path)).forEach(stagedMetadata::add);
                            change.run();
                        }
                        return invokeUnwrapped(realOps, method, args);
                    }), table.name());
        }
        IcebergConnectorTransaction txn = txnFor(opsReturning(writeTable), new RecordingConnectorContext());
        // Distributed rewrite intentionally has no schema context; format fencing must be independent of it.
        txn.beginWrite(SESSION, "db1", id.name(), rewriteCtx());
        txn.addCommitData(commitBytes(dataFileItem(replacement, 5L, 100L)));
        txn.registerRewriteSourceFiles(Collections.singleton(original));
        if ("before_commit".equals(phase)) {
            change.run();
        }
        if (targetVersion == 4 || encryptionChange) {
            DorisConnectorException failure = Assertions.assertThrows(DorisConnectorException.class, txn::commit);
            Assertions.assertTrue(failure.getMessage().contains(encryptionChange ? "WRITE_UNAVAILABLE" : "format"),
                    failure.getMessage());
            Assertions.assertEquals(snapshot, reloadCurrentSnapshot(catalog, id).snapshotId());
            Assertions.assertEquals(Collections.singleton(original), currentDataFiles(catalog.loadTable(id)).stream()
                    .map(DataFile::location).collect(java.util.stream.Collectors.toSet()));
            if ("cas".equals(phase)) {
                Assertions.assertTrue(stagedMetadata.size() >= 2, "A real staged manifest and list must be checked");
                for (String path : stagedMetadata) {
                    Assertions.assertFalse(((org.apache.iceberg.inmemory.InMemoryFileIO) realOps.io()).fileExists(path),
                            "Definite precommit rejection must clean staged metadata: " + path);
                }
                for (String path : originalManifests) {
                    Assertions.assertTrue(realOps.io().newInputFile(path).exists());
                }
            }
        } else {
            txn.commit();
            Assertions.assertNotEquals(snapshot, reloadCurrentSnapshot(catalog, id).snapshotId());
            Assertions.assertEquals(Collections.singleton(replacement), currentDataFiles(catalog.loadTable(id)).stream()
                    .map(DataFile::location).collect(java.util.stream.Collectors.toSet()));
        }
        Assertions.assertTrue(changed.get());
        Assertions.assertEquals(targetVersion, IcebergWriterHelper.getFormatVersion(catalog.loadTable(id)));
        Assertions.assertEquals("true", catalog.loadTable(id).properties().get("test.concurrent-commit"));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void formatGuardsDoNotAddCatalogRefreshesToSuccessfulCommits(boolean procedure) {
        List<Integer> counts = new ArrayList<>();
        for (boolean guarded : new boolean[] {false, true}) {
            InMemoryCatalog catalog = freshCatalog();
            Table table = catalog.createTable(TableIdentifier.of("db1", "refresh_count"), SCHEMA,
                    PartitionSpec.unpartitioned(), props("format-version", "3"));
            DataFile source = dataFile(table.spec(), "s3://bucket/data/source.parquet", 5L);
            table.newFastAppend().appendFile(source).commit();
            table.newFastAppend().appendFile(dataFile(table.spec(), "s3://bucket/data/second.parquet", 5L)).commit();
            AtomicInteger refreshes = new AtomicInteger();
            Table counted = countingRefreshes(table, refreshes);
            if (procedure) {
                if (guarded) {
                    new IcebergProcedureOps(Collections.emptyMap(), opsReturning(counted), null).execute(null,
                            new IcebergTableHandle("db1", "refresh_count"), "rewrite_manifests",
                            Collections.emptyMap(), null, Collections.emptyList());
                } else {
                    new org.apache.doris.connector.iceberg.action.RewriteManifestExecutor().execute(counted, null);
                }
            } else {
                org.apache.iceberg.Transaction transaction = guarded
                        ? IcebergConnectorTransaction.openTransaction(counted, new RecordingConnectorContext(),
                                null, false, null, null) : counted.newTransaction();
                transaction.newRewrite().deleteFile(source)
                        .addFile(dataFile(table.spec(), "s3://bucket/data/replacement.parquet", 5L)).commit();
                refreshes.set(0);
                transaction.commitTransaction();
            }
            counts.add(refreshes.get());
            Assertions.assertEquals(2, currentDataFiles(table).size());
        }
        Assertions.assertEquals(counts.get(0), counts.get(1),
                "Format validation must reuse SDK refresh/CAS retries without another catalog RPC");
    }

    @Test
    public void commitReplayRejectsRequiredSchemaChangeStagedBeforeTheMetadataSwap() {
        // A required column added while the commit stages its snapshot passes the commit preflight. The final
        // metadata swap re-validates the replayed update and must reject it rather than publish files without it.
        InMemoryCatalog catalog = freshCatalog();
        TableIdentifier id = TableIdentifier.of("db1", "t1");
        Table table = catalog.createTable(id, SCHEMA, PartitionSpec.unpartitioned(), props("format-version", "2"));
        Table writeTable = stagingTable(table.name(),
                new AtomicReference<>(((HasTableOperations) table).operations()),
                () -> addRequiredColumn(catalog, id, "required_after_staging"));
        IcebergConnectorTransaction txn = txnFor(opsReturning(writeTable), new RecordingConnectorContext());

        txn.beginWrite(SESSION, "db1", "t1", pinnedCtx(WriteOperation.INSERT, table));
        txn.addCommitData(commitBytes(dataFileItem("s3://b/db1/t1/f1.parquet", 1L, 1024L)));
        DorisConnectorException ex = Assertions.assertThrows(DorisConnectorException.class, txn::commit);

        assertRejectedAfterStagedSchemaChange(catalog, id, ex);
    }

    @Test
    public void mergeCommitReplayRejectsRequiredSchemaChangeStagedBeforeTheMetadataSwap() throws Exception {
        // The same metadata-swap fence covers the RowDelta a MERGE stages for its data and position-delete files.
        InMemoryCatalog catalog = freshCatalog();
        TableIdentifier id = TableIdentifier.of("db1", "t1");
        Table table = catalog.createTable(id, SCHEMA, PartitionSpec.unpartitioned(), props("format-version", "2"));
        Table writeTable = stagingTable(table.name(),
                new AtomicReference<>(((HasTableOperations) table).operations()),
                () -> addRequiredColumn(catalog, id, "required_after_staging"));
        IcebergConnectorTransaction txn = txnFor(opsReturning(writeTable), new RecordingConnectorContext());

        txn.beginWrite(SESSION, "db1", "t1", pinnedCtx(WriteOperation.MERGE, table));
        String location = "s3://b/" + UUID.randomUUID() + "/";
        String replacement = location + "new.parquet";
        String delete = location + "del.parquet";
        createReportedFile(table, replacement);
        createReportedFile(table, delete);
        txn.addCommitData(commitBytes(dataFileItem(replacement, 2L, 1024L)));
        txn.addCommitData(commitBytes(positionDeleteItem(delete, 2L, location + "old.parquet")));
        DorisConnectorException ex = Assertions.assertThrows(DorisConnectorException.class, txn::commit);

        assertRejectedAfterStagedSchemaChange(catalog, id, ex);
        assertReportedFileDeleted(table, replacement);
        assertReportedFileDeleted(table, delete);
    }

    private static void addRequiredColumn(InMemoryCatalog catalog, TableIdentifier id, String column) {
        catalog.loadTable(id).updateSchema().allowIncompatibleChanges()
                .addRequiredColumn(column, Types.IntegerType.get()).commit();
    }

    private static void assertRejectedAfterStagedSchemaChange(InMemoryCatalog catalog, TableIdentifier id,
            DorisConnectorException ex) {
        Assertions.assertTrue(ex.getMessage().contains("schema changed during write planning"), ex.getMessage());
        Assertions.assertTrue(ex.getMessage().contains("retry the statement"), ex.getMessage());
        Table current = catalog.loadTable(id);
        Assertions.assertNotNull(current.schema().findField("required_after_staging"),
                "the schema change must land while the commit stages its snapshot");
        Assertions.assertNull(current.currentSnapshot(), "the staged update must not be published");
    }

    @Test
    public void commitRejectsTableReplacementStagedBeforeTheMetadataSwap() {
        // A same-name DROP/CREATE while the commit stages its snapshot must not let the staged files land in the
        // replacement: the metadata swap re-reads the current metadata and fences the pinned table identity.
        InMemoryCatalog catalog = freshCatalog();
        TableIdentifier id = TableIdentifier.of("db1", "t1");
        Table table = catalog.createTable(id, SCHEMA, PartitionSpec.unpartitioned(), props("format-version", "2"));
        UUID originalUuid = table.uuid();
        AtomicReference<TableOperations> operations =
                new AtomicReference<>(((HasTableOperations) table).operations());
        AtomicReference<Table> replacement = new AtomicReference<>();
        Table writeTable = stagingTable(table.name(), operations, () -> {
            catalog.dropTable(id, false);
            replacement.set(catalog.createTable(id, SCHEMA, PartitionSpec.unpartitioned(),
                    props("format-version", "2")));
            // A catalog that does not compare UUIDs on refresh (e.g. a Hadoop catalog) now resolves the replacement.
            operations.set(((HasTableOperations) replacement.get()).operations());
        });
        IcebergConnectorTransaction txn = txnFor(opsReturning(writeTable), new RecordingConnectorContext());

        txn.beginWrite(SESSION, "db1", "t1", pinnedCtx(WriteOperation.INSERT, table));
        txn.addCommitData(commitBytes(dataFileItem("s3://b/db1/t1/f1.parquet", 1L, 1024L)));
        DorisConnectorException ex = Assertions.assertThrows(DorisConnectorException.class, txn::commit);

        Assertions.assertTrue(ex.getMessage().contains("identity changed"), ex.getMessage());
        Assertions.assertNotEquals(originalUuid, replacement.get().uuid());
        Assertions.assertNull(reloadCurrentSnapshot(catalog, id), "the replacement must not receive staged files");
    }

    // ─────────────────── commit-time conflict-detection validation suite (T05) ───────────────────

    @Test
    public void deleteDetectsConcurrentDataFileConflict() {
        InMemoryCatalog catalog = freshCatalog();
        TableIdentifier id = TableIdentifier.of("db1", "t1");
        Table table = catalog.createTable(id, SCHEMA, PartitionSpec.unpartitioned(), props("format-version", "2"));
        // seed snapshot S1 with one data file
        table.newAppend().appendFile(dataFile(table.spec(), "s3://b/db1/t1/seed.parquet", 5L)).commit();

        IcebergConnectorTransaction txn = txnFor(opsReturning(catalog.loadTable(id)), new RecordingConnectorContext());
        txn.beginWrite(SESSION, "db1", "t1", deleteCtx()); // baseSnapshotId pinned to S1

        // A concurrent writer appends a NEW data file -> snapshot S2, AFTER our transaction pinned S1.
        catalog.loadTable(id).newAppend()
                .appendFile(dataFile(table.spec(), "s3://b/db1/t1/concurrent.parquet", 7L)).commit();

        txn.addCommitData(commitBytes(
                positionDeleteItem("s3://b/db1/t1/del.parquet", 2L, "s3://b/db1/t1/seed.parquet")));

        // validateFromSnapshot(S1) + serializable validateNoConflictingDataFiles detect the concurrent append.
        // Under T04 (no validation suite) this DELETE would silently win; the suite makes it fail loud.
        Assertions.assertThrows(DorisConnectorException.class, txn::commit,
                "a concurrent data-file append since the base snapshot must be detected as a conflict");
    }

    @Test
    public void mergeFromResolvedEmptySnapshotRejectsConcurrentFirstAppend() throws Exception {
        InMemoryCatalog catalog = freshCatalog();
        TableIdentifier id = TableIdentifier.of("db1", "t1");
        Table empty = catalog.createTable(id, SCHEMA, PartitionSpec.unpartitioned(),
                props("format-version", "2", "write.format.default", "parquet"));
        RecordingIcebergCatalogOps ops = opsReturning(empty);
        RecordingConnectorContext context = new RecordingConnectorContext();
        IcebergConnectorMetadata metadata = new IcebergConnectorMetadata(ops, IcebergCatalogProperties.of(Collections.emptyMap()), context);

        CountDownLatch mergeReadResolved = new CountDownLatch(1);
        CountDownLatch concurrentInsertCommitted = new CountDownLatch(1);
        AtomicReference<Throwable> insertFailure = new AtomicReference<>();
        Thread concurrentInsert = new Thread(() -> {
            try {
                if (!mergeReadResolved.await(10, TimeUnit.SECONDS)) {
                    throw new AssertionError("MERGE read barrier was not reached");
                }
                catalog.loadTable(id).newAppend()
                        .appendFile(dataFile(PartitionSpec.unpartitioned(),
                                "s3://b/db1/t1/concurrent.parquet", 1L))
                        .commit();
            } catch (Throwable t) {
                insertFailure.set(t);
            } finally {
                concurrentInsertCommitted.countDown();
            }
        }, "iceberg-concurrent-first-append");
        concurrentInsert.start();

        ConnectorMvccSnapshot snapshot = metadata.beginQuerySnapshot(null,
                new IcebergTableHandle("db1", "t1")).orElseThrow(AssertionError::new);
        IcebergTableHandle emptyRead = (IcebergTableHandle) metadata.applySnapshot(
                null, new IcebergTableHandle("db1", "t1"), snapshot);
        mergeReadResolved.countDown();
        Assertions.assertTrue(concurrentInsertCommitted.await(10, TimeUnit.SECONDS));
        concurrentInsert.join();
        Assertions.assertNull(insertFailure.get(), "the concurrent INSERT must commit at the barrier");

        ops.table = catalog.loadTable(id);
        IcebergScanPlanProvider scanProvider = new IcebergScanPlanProvider(IcebergCatalogProperties.of(Collections.emptyMap()), ops);
        Assertions.assertTrue(scanProvider.planScan(null,
                ConnectorScanRequest.builder(emptyRead, Collections.emptyList()).build()).isEmpty(),
                "MERGE must keep reading the empty snapshot after the concurrent INSERT");

        IcebergConnectorTransaction merge = txnFor(ops, context);
        merge.beginWrite(SESSION, "db1", "t1", new IcebergWriteContext(
                WriteOperation.MERGE, false, Collections.emptyMap(), Optional.empty(),
                emptyRead.getSnapshotId(), emptyRead.isSnapshotResolved()));
        merge.addCommitData(commitBytes(dataFileItem("s3://b/db1/t1/merge.parquet", 1L, 1024L)));

        Assertions.assertThrows(DorisConnectorException.class, merge::commit,
                "RowDelta must validate from table creation and reject the first concurrent append");
        List<DataFile> committedFiles = currentDataFiles(catalog.loadTable(id));
        Assertions.assertEquals(1, committedFiles.size(), "the failed MERGE must not add a duplicate row file");
        Assertions.assertEquals("s3://b/db1/t1/concurrent.parquet",
                committedFiles.get(0).path().toString());
    }

    @ParameterizedTest
    @CsvSource({
            "MERGE,default,eu,id,true,false,true",
            "MERGE,serializable,eu,id,true,false,true",
            "MERGE,serializable,eu,all,true,false,true",
            "MERGE,serializable,us,id,true,false,true",
            "MERGE,snapshot,eu,id,true,false,false",
            "MERGE,snapshot,us,id,true,false,false",
            "MERGE,serializable,eu,region,true,false,false",
            "MERGE,serializable,us,region,true,false,true",
            "MERGE,serializable,none,id,true,false,false",
            "MERGE,serializable,eu,id,false,false,true",
            "MERGE,serializable,eu,region,false,false,false",
            "MERGE,serializable,us,region,false,false,true",
            "MERGE,snapshot,us,region,false,false,false",
            "UPDATE,default,eu,id,true,false,true",
            "UPDATE,serializable,eu,id,true,false,true",
            "UPDATE,serializable,eu,all,true,false,true",
            "UPDATE,serializable,us,id,true,false,true",
            "UPDATE,snapshot,eu,id,true,false,false",
            "UPDATE,snapshot,us,id,true,false,false",
            "UPDATE,serializable,eu,region,true,false,false",
            "UPDATE,serializable,us,region,true,false,true",
            "UPDATE,serializable,none,id,true,false,false",
            "DELETE,default,eu,id,true,false,true",
            "DELETE,serializable,eu,id,true,false,true",
            "DELETE,serializable,eu,all,true,false,true",
            "DELETE,serializable,us,id,true,false,true",
            "DELETE,snapshot,eu,id,true,false,false",
            "DELETE,snapshot,us,id,true,false,false",
            "DELETE,serializable,eu,region,true,false,false",
            "DELETE,serializable,us,region,true,false,true",
            "DELETE,serializable,none,id,true,false,false",
            "MERGE,serializable,eu,id,true,true,true",
            "MERGE,serializable,eu,region,true,true,false",
            "MERGE,snapshot,eu,id,true,true,true",
            "MERGE,snapshot,eu,region,true,true,false",
            "MERGE,snapshot,eu,id,false,true,true",
            "MERGE,serializable,eu,deleteOnly,true,false,true",
            "MERGE,snapshot,eu,deleteOnly,true,false,false",
            "MERGE,snapshot,eu,deleteOnly,true,true,true",
            "UPDATE,serializable,eu,id,true,true,true",
            "UPDATE,serializable,eu,region,true,true,false",
            "UPDATE,snapshot,eu,id,true,true,true",
            "UPDATE,snapshot,eu,region,true,true,false",
            "DELETE,serializable,eu,all,true,true,true",
            "DELETE,snapshot,eu,all,true,true,true",
            "DELETE,serializable,eu,id,true,true,false",
            "DELETE,serializable,eu,region,true,true,false",
            "DELETE,snapshot,eu,id,true,true,false",
            "DELETE,snapshot,eu,region,true,true,false"
    })
    public void rowLevelWritesValidateTargetScope(WriteOperation operation, String isolation,
            String concurrentPartition, String predicate, boolean hasDeletes, boolean concurrentDelete,
            boolean expectConflict) throws Exception {
        PartitionSpec spec = PartitionSpec.builderFor(PART_SCHEMA).identity("region").build();
        InMemoryCatalog catalog = freshCatalog();
        TableIdentifier id = TableIdentifier.of("db1", "t1");
        Map<String, String> properties = props("format-version", "2", "write.format.default", "parquet");
        if (!"default".equals(isolation)) {
            properties.put("write." + operation.name().toLowerCase(Locale.ROOT) + ".isolation-level", isolation);
        }
        Table table = catalog.createTable(id, PART_SCHEMA, spec, properties);
        String location = "s3://b/" + UUID.randomUUID() + "/";
        String seed = location + "region=us/seed.parquet";
        String replacement = location + "region=us/replacement.parquet";
        String concurrent = location + "concurrent.parquet";
        String other = location + "region=eu/other.parquet";
        String deletePath = location + "region=us/delete.parquet";
        boolean hasData = operation != WriteOperation.DELETE && !"deleteOnly".equals(predicate);
        createReportedFile(table, seed);
        table.newAppend().appendFile(partitionedDataFile(spec, seed, 1L, "region=us")).commit();

        if (concurrentDelete) {
            table.newAppend().appendFile(partitionedDataFile(spec, other, 1L, "region=eu")).commit();
        }
        IcebergConnectorTransaction txn = txnFor(opsReturning(table), new RecordingConnectorContext());
        try {
            txn.beginWrite(SESSION, "db1", "t1", new IcebergWriteContext(
                    operation, false, Collections.emptyMap(), Optional.empty(),
                    table.currentSnapshot().snapshotId()));
            if ("region".equals(predicate)) {
                txn.applyWriteConstraint(new ConnectorPredicate(new ConnectorComparison(
                        ConnectorComparison.Operator.EQ,
                        new ConnectorColumnRef("region", ConnectorType.of("STRING")),
                        new ConnectorLiteral(ConnectorType.of("STRING"), "us"))));
            } else if ("id".equals(predicate)) {
                ConnectorComparison filter = new ConnectorComparison(ConnectorComparison.Operator.GT,
                        new ConnectorColumnRef("id", ConnectorType.of("INT")),
                        new ConnectorLiteral(ConnectorType.of("INT"), 0));
                txn.applyWriteConstraint(operation == WriteOperation.DELETE
                        ? ConnectorPredicate.forRowLocalDelete(filter) : new ConnectorPredicate(filter));
            }
            // Interleave independent transactions deterministically: read, concurrent write, commit.
            Set<String> expectedFiles = new HashSet<>(Collections.singleton(seed));
            if (concurrentDelete) {
                expectedFiles.add(other);
                PartitionData partition = new PartitionData(spec.partitionType());
                partition.set(0, "eu");
                DeleteFile concurrentDeletes = FileMetadata.deleteFileBuilder(spec).ofPositionDeletes()
                        .withPath(concurrent).withFormat(FileFormat.PARQUET)
                        .withFileSizeInBytes(128L).withRecordCount(1L).withPartition(partition)
                        .withReferencedDataFile(other).build();
                catalog.loadTable(id).newRowDelta().addDeletes(concurrentDeletes).commit();
            } else if (!"none".equals(concurrentPartition)) {
                catalog.loadTable(id).newAppend().appendFile(partitionedDataFile(
                        spec, concurrent, 1L, "region=" + concurrentPartition)).commit();
                expectedFiles.add(concurrent);
            }
            long beforeCommit = catalog.loadTable(id).currentSnapshot().snapshotId();
            if (hasData) {
                TIcebergCommitData data = dataFileItem(replacement, 1L, 1024L);
                data.setPartitionValues(Collections.singletonList("us"));
                // BE data fragments omit partition_spec_id; delete fragments carry it.
                createReportedFile(table, replacement);
                txn.addCommitData(commitBytes(data));
            }
            if (hasDeletes) {
                TIcebergCommitData delete = positionDeleteItem(deletePath, 1L, seed);
                delete.setPartitionValues(Collections.singletonList("us"));
                delete.setPartitionSpecId(spec.specId());
                createReportedFile(table, deletePath);
                txn.addCommitData(commitBytes(delete));
            }

            if (expectConflict) {
                DorisConnectorException failure = Assertions.assertThrows(DorisConnectorException.class, txn::commit);
                Assertions.assertTrue(failure.getMessage().contains(concurrentDelete
                        ? "Found new conflicting delete files" : "Found conflicting files"), failure.getMessage());
                Assertions.assertEquals(beforeCommit, reloadCurrentSnapshot(catalog, id).snapshotId(),
                        "a rejected row-level write must not publish a snapshot");
                if (hasData) {
                    assertReportedFileDeleted(table, replacement);
                }
                if (hasDeletes) {
                    assertReportedFileDeleted(table, deletePath);
                }
            } else {
                txn.commit();
                Snapshot snapshot = reloadCurrentSnapshot(catalog, id);
                Assertions.assertNotEquals(beforeCommit, snapshot.snapshotId());
                if (hasData) {
                    expectedFiles.add(replacement);
                    Assertions.assertEquals("1", snapshot.summary().get("added-data-files"));
                    Assertions.assertTrue(table.io().newInputFile(replacement).exists());
                }
                if (hasDeletes) {
                    Assertions.assertEquals("1", snapshot.summary().get("added-delete-files"));
                    Assertions.assertTrue(table.io().newInputFile(deletePath).exists());
                }
            }
            Set<String> actualFiles = new HashSet<>();
            for (DataFile file : currentDataFiles(catalog.loadTable(id))) {
                actualFiles.add(file.path().toString());
            }
            Assertions.assertEquals(expectedFiles, actualFiles);
            Assertions.assertTrue(table.io().newInputFile(seed).exists(), "cleanup must preserve existing data");
        } finally {
            txn.close();
        }
    }

    @ParameterizedTest
    @CsvSource({"serializable,true,delete", "snapshot,true,delete", "serializable,false,delete",
            "snapshot,false,delete", "snapshot,true,update", "snapshot,true,equality",
            "serializable,true,equality", "serializable,true,same", "serializable,true,orc",
            "serializable,true,lateOverlap"})
    public void concurrentV2DeletesOnOneFileRequireIndependentSelection(String isolation, boolean rowLocal,
            String concurrent) throws Exception {
        InMemoryCatalog catalog = freshCatalog();
        TableIdentifier id = TableIdentifier.of("db1", "positions");
        Table table = catalog.createTable(id, SCHEMA, PartitionSpec.unpartitioned(),
                props("format-version", "2", "write.delete.isolation-level", isolation));
        String location = "s3://b/" + UUID.randomUUID() + "/";
        String data = location + "data.parquet";
        String ours = location + "ours.parquet";
        String other = location + "other.parquet";
        table.newAppend().appendFile(dataFile(table.spec(), data, 3L)).commit();
        IcebergConnectorTransaction txn = txnFor(opsReturning(table), new RecordingConnectorContext());
        try {
            txn.beginWrite(SESSION, "db1", "positions", deleteCtxPinned(table.currentSnapshot().snapshotId()));
            // Even a target filter does not prove independence. A join can also supply one.
            ConnectorComparison filter = new ConnectorComparison(ConnectorComparison.Operator.EQ,
                    new ConnectorColumnRef("id", ConnectorType.of("INT")),
                    new ConnectorLiteral(ConnectorType.of("INT"), 2));
            txn.applyWriteConstraint(rowLocal
                    ? ConnectorPredicate.forRowLocalDelete(filter) : new ConnectorPredicate(filter));
            TIcebergCommitData report = positionDeleteItem(ours, 1L, data);
            report.setFileSize(writePositions(table, ours, data, 1L));
            txn.addCommitData(commitBytes(report));
            RowDelta delta = catalog.loadTable(id).newRowDelta();
            FileMetadata.Builder builder = FileMetadata.deleteFileBuilder(table.spec()).withPath(other)
                    .withFormat(FileFormat.PARQUET).withFileSizeInBytes(128L).withRecordCount(1L);
            if ("equality".equals(concurrent)) {
                builder.ofEqualityDeletes(1);
            } else if ("orc".equals(concurrent)) {
                // No internal ORC reader. A potential overlap must fail validation without opening the file.
                builder.ofPositionDeletes().withReferencedDataFile(data).withFormat(FileFormat.ORC);
            } else if ("lateOverlap".equals(concurrent)) {
                String avro = location + "other.avro";
                builder.ofPositionDeletes().withPath(avro).withFormat(FileFormat.AVRO).withRecordCount(2L)
                        .withFileSizeInBytes(writePositions(table, avro, data, 0L, 1L));
                other = avro;
            } else {
                long pos = "delete".equals(concurrent) ? 2L : 1L;
                builder.ofPositionDeletes().withReferencedDataFile(data)
                        .withFileSizeInBytes(writePositions(table, other, data, pos));
            }
            if ("update".equals(concurrent)) {
                delta.addRows(dataFile(table.spec(), location + "replacement.parquet", 1L));
            }
            delta.addDeletes(builder.build()).commit();
            boolean independent = rowLocal && "delete".equals(concurrent);
            if (independent) {
                txn.commit();
            } else {
                DorisConnectorException ex = Assertions.assertThrows(DorisConnectorException.class, txn::commit);
                Assertions.assertTrue(ex.getMessage().contains("Found new conflicting delete files"), ex.getMessage());
            }
            Set<String> deletes = new HashSet<>();
            try (CloseableIterable<FileScanTask> tasks = catalog.loadTable(id).newScan().planFiles()) {
                for (FileScanTask task : tasks) {
                    if (!data.equals(task.file().location())) {
                        Assertions.assertEquals(location + "replacement.parquet", task.file().location());
                        Assertions.assertEquals("update", concurrent);
                    }
                    task.deletes().forEach(file -> deletes.add(file.location()));
                }
            }
            Assertions.assertEquals(independent ? Set.of(ours, other) : Set.of(other), deletes);
        } finally {
            txn.close();
        }
    }

    private static long writePositions(Table table, String path, String data, long... positions) throws IOException {
        FileFormat format = FileFormat.fromFileName(path);
        try (FileAppender<StructLike> writer = InternalData.write(format, table.io().newOutputFile(path))
                .schema(DeleteSchemaUtil.pathPosSchema()).named("delete").build()) {
            for (long pos : positions) {
                writer.add(PositionDelete.create().set(data, pos));
            }
        }
        return table.io().newInputFile(path).getLength();
    }

    @ParameterizedTest
    @CsvSource({"DELETE,true", "UPDATE,true", "MERGE,true", "DELETE,false", "UPDATE,false", "MERGE,false"})
    public void equalityDeleteCanExcludeOnlyOnItsKeys(WriteOperation operation, boolean payload) {
        InMemoryCatalog catalog = freshCatalog();
        TableIdentifier id = TableIdentifier.of("db1", "equality");
        Table table = catalog.createTable(id, SCHEMA, PartitionSpec.unpartitioned(),
                props("format-version", "2", "write.delete.isolation-level", "snapshot",
                        "write.update.isolation-level", "snapshot", "write.merge.isolation-level", "snapshot"));
        String location = "s3://b/" + UUID.randomUUID() + "/";
        String data = location + "seed.parquet";
        table.newAppend().appendFile(dataFile(table.spec(), data, 2L)).commit();
        IcebergConnectorTransaction txn = txnFor(opsReturning(table), new RecordingConnectorContext());
        try {
            txn.beginWrite(SESSION, "db1", "equality", new IcebergWriteContext(operation, false,
                    Collections.emptyMap(), Optional.empty(), table.currentSnapshot().snapshotId()));
            ConnectorComparison filter = new ConnectorComparison(ConnectorComparison.Operator.EQ,
                    new ConnectorColumnRef("id", ConnectorType.of("INT")), ConnectorLiteral.ofInt(2));
            txn.applyWriteConstraint(operation == WriteOperation.DELETE
                    ? ConnectorPredicate.forRowLocalDelete(filter) : new ConnectorPredicate(filter));
            txn.addCommitData(commitBytes(positionDeleteItem(location + "ours.parquet", 1L, data)));
            if (operation != WriteOperation.DELETE) {
                txn.addCommitData(commitBytes(dataFileItem(location + "out.parquet", 1L, 128L)));
            }
            // The physical id=1 disqualifies id=2 only if id is actually an equality key.
            Map<Integer, ByteBuffer> bounds = Map.of(1, Conversions.toByteBuffer(Types.IntegerType.get(), 1));
            DeleteFile equality = FileMetadata.deleteFileBuilder(table.spec()).ofEqualityDeletes(payload ? 2 : 1)
                    .withPath(location + "eq.parquet").withFileSizeInBytes(128L)
                    .withMetrics(new Metrics(1L, null, null, null, null, bounds, bounds)).build();
            catalog.loadTable(id).newRowDelta().addDeletes(equality)
                    .addRows(dataFile(table.spec(), location + "replacement.parquet", 1L)).commit();
            if (payload) {
                DorisConnectorException ex = Assertions.assertThrows(DorisConnectorException.class, txn::commit);
                Assertions.assertTrue(ex.getMessage().contains("Found new conflicting delete files"), ex.getMessage());
            } else {
                txn.commit();
            }
        } finally {
            txn.close();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void promotedPartitionReadsOldDeleteManifest(boolean overlap) {
        InMemoryCatalog catalog = freshCatalog();
        TableIdentifier id = TableIdentifier.of("db1", "promoted_deletes");
        PartitionSpec spec = PartitionSpec.builderFor(SCHEMA).identity("id").build();
        Table table = catalog.createTable(id, SCHEMA, spec,
                props("format-version", "2", "write.delete.isolation-level", "snapshot"));
        String location = "s3://b/" + UUID.randomUUID() + "/";
        Type type = Types.IntegerType.get();
        DataFile seed = integralDataFile(spec, type, 10, location + "seed.parquet");
        DataFile other = integralDataFile(spec, type, 20, location + "other.parquet");
        table.newFastAppend().appendFile(seed).appendFile(other).commit();
        long read = table.currentSnapshot().snapshotId();
        table.manageSnapshots().createBranch("old_writer", read).commit();
        table.newRowDelta().toBranch("old_writer")
                .addDeletes(positionDelete(spec, overlap ? seed : other, location + "old.parquet"))
                .addRows(integralDataFile(spec, type, overlap ? 10 : 20, location + "new.parquet")).commit();
        table.updateSchema().updateColumn("id", Types.LongType.get()).commit();
        IcebergConnectorTransaction txn = txnFor(opsReturning(table), new RecordingConnectorContext());
        try {
            txn.beginWrite(SESSION, "db1", "promoted_deletes", deleteCtxPinned(read));
            txn.applyWriteConstraint(ConnectorPredicate.forRowLocalDelete(new ConnectorComparison(
                    ConnectorComparison.Operator.EQ, new ConnectorColumnRef("id", ConnectorType.of("BIGINT")),
                    ConnectorLiteral.ofLong(10L))));
            TIcebergCommitData delete = positionDeleteItem(location + "ours.parquet", 1L, seed.location());
            delete.setPartitionSpecId(spec.specId());
            delete.setPartitionValues(Collections.singletonList("10"));
            txn.addCommitData(commitBytes(delete));
            catalog.loadTable(id).manageSnapshots().fastForwardBranch("main", "old_writer").commit();
            if (overlap) {
                DorisConnectorException ex = Assertions.assertThrows(DorisConnectorException.class, txn::commit);
                Assertions.assertTrue(ex.getMessage().contains("Found new conflicting delete files"), ex.getMessage());
            } else {
                txn.commit();
            }
        } finally {
            txn.close();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void independentPositionAndConcurrentUpdateAreCheckedSeparately(boolean overlap) {
        InMemoryCatalog catalog = freshCatalog();
        TableIdentifier id = TableIdentifier.of("db1", "mixed");
        PartitionSpec spec = PartitionSpec.builderFor(SCHEMA).identity("id").build();
        Table table = catalog.createTable(id, SCHEMA, spec,
                props("format-version", "2", "write.delete.isolation-level", "snapshot"));
        String location = "s3://b/" + UUID.randomUUID() + "/";
        Type type = Types.IntegerType.get();
        DataFile seed = integralDataFile(spec, type, 1, location + "seed.parquet");
        DataFile other = integralDataFile(spec, type, 2, location + "other.parquet");
        table.newFastAppend().appendFile(seed).appendFile(other).commit();
        IcebergConnectorTransaction txn = txnFor(opsReturning(table), new RecordingConnectorContext());
        try {
            txn.beginWrite(SESSION, "db1", "mixed", deleteCtxPinned(table.currentSnapshot().snapshotId()));
            txn.applyWriteConstraint(ConnectorPredicate.forRowLocalDelete(new ConnectorComparison(
                    ConnectorComparison.Operator.EQ, new ConnectorColumnRef("id", ConnectorType.of("INT")),
                    ConnectorLiteral.ofInt(1))));
            TIcebergCommitData delete = positionDeleteItem(location + "ours.parquet", 1L, seed.location());
            delete.setPartitionSpecId(spec.specId());
            delete.setPartitionValues(Collections.singletonList("1"));
            txn.addCommitData(commitBytes(delete));
            Table concurrent = catalog.loadTable(id);
            concurrent.newRowDelta().addDeletes(positionDelete(spec, seed, location + "pure.parquet")).commit();
            concurrent.newRowDelta().addDeletes(positionDelete(
                    spec, overlap ? seed : other, location + "update.parquet"))
                    .addRows(integralDataFile(spec, type, overlap ? 1 : 2, location + "new.parquet")).commit();
            if (overlap) {
                DorisConnectorException ex = Assertions.assertThrows(DorisConnectorException.class, txn::commit);
                Assertions.assertTrue(ex.getMessage().contains("Found new conflicting delete files"), ex.getMessage());
            } else {
                txn.commit();
                Assertions.assertEquals("3", reloadCurrentSnapshot(catalog, id).summary().get("total-delete-files"));
            }
        } finally {
            txn.close();
        }
    }

    private static DeleteFile positionDelete(PartitionSpec spec, DataFile data, String path) {
        return FileMetadata.deleteFileBuilder(spec).ofPositionDeletes().withPath(path)
                .withPartition(data.partition()).withFileSizeInBytes(128L).withRecordCount(1L)
                .withReferencedDataFile(data.location()).build();
    }

    @ParameterizedTest
    @ValueSource(strings = {"serializable", "snapshot"})
    public void deleteCannotReplaceConcurrentDeletionVector(String isolation) {
        InMemoryCatalog catalog = freshCatalog();
        TableIdentifier id = TableIdentifier.of("db1", "dv");
        PartitionSpec spec = PartitionSpec.unpartitioned();
        Table table = catalog.createTable(id, SCHEMA, spec,
                props("format-version", "3", "write.delete.isolation-level", isolation));
        String location = "s3://b/" + UUID.randomUUID() + "/";
        String data = location + "data.parquet";
        table.newAppend().appendFile(dataFile(spec, data, 10L)).commit();
        IcebergConnectorTransaction txn = txnFor(opsReturning(table), new RecordingConnectorContext());
        try {
            txn.beginWrite(SESSION, "db1", "dv", deleteCtxPinned(table.currentSnapshot().snapshotId()));
            txn.applyWriteConstraint(ConnectorPredicate.forRowLocalDelete(null));
            TIcebergCommitData delete = positionDeleteItem(location + "ours.puffin", 1L, data);
            delete.setFileContent(TFileContent.DELETION_VECTOR);
            delete.setContentOffset(0L);
            delete.setContentSizeInBytes(64L);
            txn.addCommitData(commitBytes(delete));
            catalog.loadTable(id).newRowDelta()
                    .addDeletes(deletionVector(spec, location + "theirs.puffin", data, 0L, 64L)).commit();
            long competing = reloadCurrentSnapshot(catalog, id).snapshotId();
            DorisConnectorException ex = Assertions.assertThrows(DorisConnectorException.class, txn::commit);
            Assertions.assertTrue(ex.getMessage().contains("Found new conflicting delete files"), ex.getMessage());
            Assertions.assertEquals(competing, reloadCurrentSnapshot(catalog, id).snapshotId());
        } finally {
            txn.close();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void intTruncateRecognizesMatchingPartitionFromWideArithmetic(boolean useIn) {
        Schema schema = new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get()));
        PartitionSpec spec = PartitionSpec.builderFor(schema).truncate("id", 1_800_000_000).build();
        InMemoryCatalog catalog = freshCatalog();
        TableIdentifier id = TableIdentifier.of("db1", "wide");
        Table table = catalog.createTable(id, schema, spec, props("format-version", "2"));
        String location = "s3://b/" + UUID.randomUUID() + "/";
        // floor(500000000 / 1800000000) * 1800000000 = 0. Do not use the SDK INT transform here.
        PartitionData partition = new PartitionData(spec.partitionType());
        partition.set(0, 0);
        DataFile seed = DataFiles.builder(spec).withPath(location + "seed.parquet").withPartition(partition)
                .withFileSizeInBytes(1024L).withRecordCount(1L).build();
        table.newFastAppend().appendFile(seed).commit();
        IcebergConnectorTransaction txn = txnFor(opsReturning(table), new RecordingConnectorContext());
        try {
            txn.beginWrite(SESSION, "db1", "wide", deleteCtxPinned(table.currentSnapshot().snapshotId()));
            ConnectorColumnRef column = new ConnectorColumnRef("id", ConnectorType.of("INT"));
            ConnectorLiteral match = ConnectorLiteral.ofInt(500_000_000);
            txn.applyWriteConstraint(new ConnectorPredicate(useIn
                    ? new ConnectorIn(column, Arrays.asList(match, ConnectorLiteral.ofInt(1_800_000_001)), false)
                    : new ConnectorComparison(ConnectorComparison.Operator.EQ, column, match)));
            TIcebergCommitData delete = positionDeleteItem(location + "del.parquet", 1L, seed.location());
            delete.setPartitionSpecId(spec.specId());
            delete.setPartitionValues(Collections.singletonList("0"));
            txn.addCommitData(commitBytes(delete));
            catalog.loadTable(id).newFastAppend().appendFile(DataFiles.builder(spec).copy(seed)
                    .withPath(location + "concurrent.parquet").build()).commit();
            DorisConnectorException failure = Assertions.assertThrows(DorisConnectorException.class, txn::commit);
            Assertions.assertTrue(failure.getMessage().contains("Found conflicting files"), failure.getMessage());
        } finally {
            txn.close();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void failedPublicationRechecksNewAndReusedSpecIds(boolean reuse) throws Exception {
        Type type = Types.IntegerType.get();
        Schema schema = new Schema(Types.NestedField.required(1, "id", type));
        PartitionSpec initial = PartitionSpec.builderFor(schema).identity("id").build();
        InMemoryCatalog catalog = freshCatalog();
        TableIdentifier id = TableIdentifier.of("db1", "retry");
        Table table = catalog.createTable(id, schema, initial, props("format-version", "2"));
        String location = "s3://b/" + UUID.randomUUID() + "/";
        DataFile seed = integralDataFile(initial, type, -1, location + "seed.parquet");
        table.newFastAppend().appendFile(seed).commit();
        TableOperations ops = ((HasTableOperations) table).operations();
        if (reuse) {
            ops.commit(ops.current(), ops.current().addPartitionSpec(
                    PartitionSpec.builderFor(schema).bucket("id", 8).build()));
            table.refresh();
            Assertions.assertEquals(Set.of(0, 1), table.specs().keySet());
        }
        AtomicInteger attempts = new AtomicInteger();
        AtomicReference<Snapshot> competing = new AtomicReference<>();
        TableOperations racing = (TableOperations) Proxy.newProxyInstance(
                TableOperations.class.getClassLoader(), new Class<?>[] {TableOperations.class},
                (proxy, method, args) -> {
                    if ("commit".equals(method.getName()) && attempts.incrementAndGet() == 1) {
                        Table other = catalog.loadTable(id);
                        TableOperations writer = ((HasTableOperations) other).operations();
                        if (reuse) {
                            TableMetadata.Builder builder = TableMetadata.buildFrom(writer.current());
                            new MetadataUpdate.RemovePartitionSpecs(Set.of(1)).applyTo(builder);
                            writer.commit(writer.current(), builder.build());
                        }
                        writer.commit(writer.current(), writer.current().addPartitionSpec(
                                PartitionSpec.builderFor(schema).truncate("id", 10).build()));
                        other.refresh();
                        Assertions.assertEquals(0, other.spec().specId());
                        PartitionSpec added = other.specs().get(1);
                        Assertions.assertEquals("truncate[10]", added.fields().get(0).transform().toString());
                        other.newFastAppend().appendFile(integralDataFile(
                                added, type, Integer.MIN_VALUE, location + "matching.parquet")).commit();
                        competing.set(other.currentSnapshot());
                    }
                    // The real catalog rejects the stale first CAS, then Iceberg replays the staged RowDelta.
                    return invokeUnwrapped(ops, method, args);
                });
        IcebergConnectorTransaction txn = txnFor(opsReturning(new BaseTable(racing, table.name())),
                new RecordingConnectorContext());
        try {
            txn.beginWrite(SESSION, "db1", "retry", deleteCtxPinned(table.currentSnapshot().snapshotId()));
            txn.applyWriteConstraint(new ConnectorPredicate(new ConnectorComparison(ConnectorComparison.Operator.LT,
                    new ConnectorColumnRef("id", ConnectorType.of("INT")), ConnectorLiteral.ofInt(0))));
            String path = location + "del.parquet";
            createReportedFile(table, path);
            TIcebergCommitData delete = positionDeleteItem(path, 1L, seed.location());
            delete.setPartitionSpecId(initial.specId());
            delete.setPartitionValues(Collections.singletonList("-1"));
            txn.addCommitData(commitBytes(delete));
            DorisConnectorException failure = Assertions.assertThrows(DorisConnectorException.class, txn::commit);
            Assertions.assertTrue(failure.getMessage().contains("Found conflicting files"), failure.getMessage());
            Assertions.assertEquals(1, attempts.get(), "retry must fail validation before a second CAS");
            Assertions.assertEquals(competing.get().snapshotId(), reloadCurrentSnapshot(catalog, id).snapshotId());
            Assertions.assertTrue(table.io().newInputFile(path).exists(), "publication was attempted");
        } finally {
            txn.close();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void promotedTruncateRejectsOldWriterAfterRead(boolean useIn) {
        Schema schema = new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get()));
        PartitionSpec original = PartitionSpec.builderFor(schema).truncate("id", 10).build();
        InMemoryCatalog catalog = freshCatalog();
        TableIdentifier id = TableIdentifier.of("db1", "promoted");
        Table table = catalog.createTable(id, schema, original, props("format-version", "2"));
        String location = "s3://b/" + UUID.randomUUID() + "/";
        // Stage an INT manifest before promotion. At MIN_VALUE truncate[10] wraps to 2147483646,
        // while the same literal projected through the LONG spec maps to -2147483650.
        AppendFiles pending = catalog.loadTable(id).newFastAppend().appendFile(
                integralDataFile(original, Types.IntegerType.get(), Integer.MIN_VALUE, location + "old.parquet"));
        pending.apply();
        table.updateSchema().updateColumn("id", Types.LongType.get()).commit();
        DataFile seed = integralDataFile(table.spec(), Types.LongType.get(),
                useIn ? 1 : Integer.MIN_VALUE, location + "seed.parquet");
        table.newFastAppend().appendFile(seed).commit();
        IcebergConnectorTransaction txn = txnFor(opsReturning(table), new RecordingConnectorContext());
        try {
            txn.beginWrite(SESSION, "db1", "promoted", deleteCtxPinned(table.currentSnapshot().snapshotId()));
            ConnectorType type = ConnectorType.of("BIGINT");
            ConnectorColumnRef column = new ConnectorColumnRef("id", type);
            ConnectorLiteral min = new ConnectorLiteral(type, (long) Integer.MIN_VALUE);
            txn.applyWriteConstraint(new ConnectorPredicate(useIn
                    ? new ConnectorIn(column, Arrays.asList(min, new ConnectorLiteral(type, 1L)), false)
                    : new ConnectorComparison(ConnectorComparison.Operator.EQ, column, min)));
            TIcebergCommitData delete = positionDeleteItem(location + "del.parquet", 1L, seed.location());
            delete.setPartitionSpecId(table.spec().specId());
            delete.setPartitionValues(Collections.singletonList(seed.partition().get(0, Object.class).toString()));
            txn.addCommitData(commitBytes(delete));
            pending.commit();
            long competing = reloadCurrentSnapshot(catalog, id).snapshotId();
            DorisConnectorException ex = Assertions.assertThrows(DorisConnectorException.class, txn::commit);
            Assertions.assertTrue(ex.getMessage().contains("Found conflicting files"), ex.getMessage());
            Assertions.assertEquals(competing, reloadCurrentSnapshot(catalog, id).snapshotId());
        } finally {
            txn.close();
        }
    }

    @ParameterizedTest
    @CsvSource({"INT,5,false", "BIGINT,5,false", "INT,-5,true", "BIGINT,-5,true"})
    public void orderedPredicateKeepsDisjointIdentityPartitions(String typeName, long other, boolean conflict) {
        Type type = "INT".equals(typeName) ? Types.IntegerType.get() : Types.LongType.get();
        Schema schema = new Schema(Types.NestedField.required(1, "id", type));
        PartitionSpec spec = PartitionSpec.builderFor(schema).identity("id").build();
        InMemoryCatalog catalog = freshCatalog();
        TableIdentifier id = TableIdentifier.of("db1", "ranges");
        Table table = catalog.createTable(id, schema, spec, props("format-version", "2"));
        String location = "s3://b/" + UUID.randomUUID() + "/";
        DataFile seed = integralDataFile(spec, type, -1, location + "seed.parquet");
        table.newFastAppend().appendFile(seed).commit();
        IcebergConnectorTransaction txn = txnFor(opsReturning(table), new RecordingConnectorContext());
        try {
            txn.beginWrite(SESSION, "db1", "ranges", deleteCtxPinned(table.currentSnapshot().snapshotId()));
            txn.applyWriteConstraint(new ConnectorPredicate(new ConnectorComparison(ConnectorComparison.Operator.LT,
                    new ConnectorColumnRef("id", ConnectorType.of(typeName)), ConnectorLiteral.ofInt(0))));
            TIcebergCommitData delete = positionDeleteItem(location + "del.parquet", 1L, seed.location());
            delete.setPartitionSpecId(spec.specId());
            delete.setPartitionValues(Collections.singletonList("-1"));
            txn.addCommitData(commitBytes(delete));
            catalog.loadTable(id).newFastAppend().appendFile(
                    integralDataFile(spec, type, other, location + "concurrent.parquet")).commit();
            long competing = reloadCurrentSnapshot(catalog, id).snapshotId();
            if (conflict) {
                DorisConnectorException ex = Assertions.assertThrows(DorisConnectorException.class, txn::commit);
                Assertions.assertTrue(ex.getMessage().contains("Found conflicting files"), ex.getMessage());
                Assertions.assertEquals(competing, reloadCurrentSnapshot(catalog, id).snapshotId());
            } else {
                txn.commit();
                Assertions.assertEquals(competing, reloadCurrentSnapshot(catalog, id).parentId());
            }
        } finally {
            txn.close();
        }
    }

    @ParameterizedTest
    @CsvSource({
            "INT,minimum,current,UPDATE", "BIGINT,minimum,current,UPDATE",
            "INT,regular,current,UPDATE", "BIGINT,regular,current,UPDATE",
            "INT,none,current,UPDATE", "BIGINT,none,current,UPDATE",
            "INT,minimum,retired,UPDATE", "BIGINT,minimum,retired,UPDATE",
            "INT,minimum,late,UPDATE", "BIGINT,minimum,late,UPDATE",
            "INT,minimum,current,DELETE", "BIGINT,minimum,current,DELETE",
            "INT,minimum,current,MERGE", "BIGINT,minimum,current,MERGE"
    })
    public void integralRangeConflictsIncludeAllPartitionSpecs(String typeName, String concurrentValue,
            String specChange, WriteOperation operation) throws Exception {
        Type type = "INT".equals(typeName) ? Types.IntegerType.get() : Types.LongType.get();
        Schema schema = new Schema(Types.NestedField.required(1, "id", type));
        PartitionSpec initialSpec = "late".equals(specChange)
                ? PartitionSpec.builderFor(schema).identity("id").build()
                : PartitionSpec.builderFor(schema).truncate("id", 10).build();
        InMemoryCatalog catalog = freshCatalog();
        TableIdentifier id = TableIdentifier.of("db1", "integral_range");
        Table table = catalog.createTable(id, schema, initialSpec, props("format-version", "2"));
        String location = "s3://b/" + UUID.randomUUID() + "/";
        DataFile seed = integralDataFile(initialSpec, type, -1, location + "seed.parquet");
        createReportedFile(table, seed.location());
        table.newFastAppend().appendFile(seed).commit();
        if ("retired".equals(specChange)) {
            table.updateSpec().removeField(initialSpec.fields().get(0).name()).addField("id").commit();
        }
        PartitionSpec writeSpec = table.spec();
        AtomicReference<Snapshot> competingSnapshot = new AtomicReference<>();
        Runnable append = () -> {
            Table concurrent = catalog.loadTable(id);
            PartitionSpec appendSpec = initialSpec;
            if ("late".equals(specChange)) {
                concurrent.updateSpec().removeField("id").addField(Expressions.truncate("id", 10)).commit();
                appendSpec = concurrent.spec();
            }
            long value = "regular".equals(concurrentValue) ? -21
                    : ("INT".equals(typeName) ? Integer.MIN_VALUE : Long.MIN_VALUE);
            concurrent.newFastAppend().appendFile(integralDataFile(
                    appendSpec, type, value, location + "concurrent.parquet")).commit();
            competingSnapshot.set(concurrent.currentSnapshot());
        };
        Table writeTable = "late".equals(specChange)
                ? stagingTable(table.name(), new AtomicReference<>(((HasTableOperations) table).operations()), append)
                : table;
        IcebergConnectorTransaction txn = txnFor(opsReturning(writeTable), new RecordingConnectorContext());
        txn.beginWrite(SESSION, "db1", "integral_range", new IcebergWriteContext(operation, false,
                Collections.emptyMap(), Optional.empty(), table.currentSnapshot().snapshotId(), false,
                IcebergWriteSchemaContext.create(table, table.name(), Optional.empty(), false, false)));
        txn.applyWriteConstraint(new ConnectorPredicate(new ConnectorComparison(ConnectorComparison.Operator.LT,
                new ConnectorColumnRef("id", ConnectorType.of(typeName)),
                new ConnectorLiteral(ConnectorType.of(typeName), 0))));
        String replacement = location + "replacement.parquet";
        String deletePath = location + "delete.parquet";
        if (operation != WriteOperation.DELETE) {
            TIcebergCommitData data = dataFileItem(replacement, 1L, 1024L);
            data.setPartitionValues(Collections.singletonList(
                    integralDataFile(writeSpec, type, -1, replacement).partition().get(0, Object.class).toString()));
            createReportedFile(table, replacement);
            txn.addCommitData(commitBytes(data));
        }
        TIcebergCommitData delete = positionDeleteItem(deletePath, 1L, seed.location());
        delete.setPartitionSpecId(initialSpec.specId());
        delete.setPartitionValues(Collections.singletonList(seed.partition().get(0, Object.class).toString()));
        createReportedFile(table, deletePath);
        txn.addCommitData(commitBytes(delete));
        if (!"none".equals(concurrentValue) && !"late".equals(specChange)) {
            append.run();
        }
        try {
            if ("none".equals(concurrentValue)) {
                txn.commit();
                Assertions.assertTrue(table.io().newInputFile(replacement).exists());
                Assertions.assertTrue(table.io().newInputFile(deletePath).exists());
                Assertions.assertEquals("1", reloadCurrentSnapshot(catalog, id).summary().get("added-data-files"));
            } else {
                DorisConnectorException failure = Assertions.assertThrows(DorisConnectorException.class, txn::commit);
                Assertions.assertTrue(failure.getMessage().contains("Found conflicting files"), failure.getMessage());
                Assertions.assertNotNull(competingSnapshot.get());
                Assertions.assertEquals(competingSnapshot.get().snapshotId(),
                        reloadCurrentSnapshot(catalog, id).snapshotId());
                assertReportedFileDeleted(table, deletePath);
                if (operation != WriteOperation.DELETE) {
                    assertReportedFileDeleted(table, replacement);
                }
            }
            Assertions.assertTrue(table.io().newInputFile(seed.location()).exists());
        } finally {
            txn.close();
        }
    }

    @ParameterizedTest
    @CsvSource({"false,false", "false,true", "true,false", "true,true"})
    public void timestampRestrictionDistinguishesConcurrentPartitions(boolean zoned, boolean matching)
            throws Exception {
        Schema schema = new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get()),
                Types.NestedField.required(2, "event_time", zoned
                        ? Types.TimestampType.withZone() : Types.TimestampType.withoutZone()));
        PartitionSpec spec = PartitionSpec.builderFor(schema).identity("event_time").build();
        InMemoryCatalog catalog = freshCatalog();
        TableIdentifier id = TableIdentifier.of("db1", "timestamp_scope");
        Table table = catalog.createTable(id, schema, spec, props("format-version", "2"));
        LocalDateTime time = LocalDateTime.of(2025, 1, 1, 0, 0);
        String location = "s3://b/" + UUID.randomUUID() + "/";
        String seed = location + "seed.parquet";
        String deletePath = location + "delete.parquet";
        createReportedFile(table, seed);
        table.newFastAppend().appendFile(timestampDataFile(spec, seed, time)).commit();
        IcebergConnectorTransaction txn = txnFor(opsReturning(table), new RecordingConnectorContext());
        txn.beginWrite(SESSION, "db1", "timestamp_scope", new IcebergWriteContext(WriteOperation.DELETE,
                false, Collections.emptyMap(), Optional.empty(), table.currentSnapshot().snapshotId()));
        ConnectorType timestampType = ConnectorType.of(zoned ? "TIMESTAMPTZ" : "DATETIMEV2");
        ConnectorComparison timePredicate = new ConnectorComparison(ConnectorComparison.Operator.EQ,
                new ConnectorColumnRef("event_time", timestampType), new ConnectorLiteral(timestampType, time));
        ConnectorComparison idPredicate = new ConnectorComparison(ConnectorComparison.Operator.EQ,
                new ConnectorColumnRef("id", ConnectorType.of("INT")), ConnectorLiteral.ofInt(1));
        txn.applyWriteConstraint(new ConnectorPredicate(new ConnectorAnd(Arrays.asList(timePredicate, idPredicate))));
        Table concurrent = catalog.loadTable(id);
        concurrent.newFastAppend().appendFile(timestampDataFile(spec, location + "concurrent.parquet",
                matching ? time : time.plusDays(1))).commit();
        long competingSnapshot = concurrent.currentSnapshot().snapshotId();
        TIcebergCommitData delete = positionDeleteItem(deletePath, 1L, seed);
        delete.setPartitionSpecId(spec.specId());
        delete.setPartitionValues(Collections.singletonList("2025-01-01 00:00:00" + (zoned ? "+00:00" : "")));
        createReportedFile(table, deletePath);
        txn.addCommitData(commitBytes(delete));
        try {
            if (matching) {
                DorisConnectorException failure = Assertions.assertThrows(DorisConnectorException.class, txn::commit);
                Assertions.assertTrue(failure.getMessage().contains("Found conflicting files"), failure.getMessage());
                Assertions.assertEquals(competingSnapshot, reloadCurrentSnapshot(catalog, id).snapshotId());
                assertReportedFileDeleted(table, deletePath);
            } else {
                txn.commit();
                Assertions.assertNotEquals(competingSnapshot, reloadCurrentSnapshot(catalog, id).snapshotId());
                Assertions.assertEquals("1", reloadCurrentSnapshot(catalog, id).summary().get("added-delete-files"));
                Assertions.assertTrue(table.io().newInputFile(deletePath).exists());
            }
            Assertions.assertTrue(table.io().newInputFile(seed).exists());
        } finally {
            txn.close();
        }
    }

    private static DataFile timestampDataFile(PartitionSpec spec, String path, LocalDateTime value) {
        PartitionData partition = new PartitionData(spec.partitionType());
        partition.set(0, value.toEpochSecond(ZoneOffset.UTC) * 1_000_000L + value.getNano() / 1000L);
        return DataFiles.builder(spec).withPath(path).withPartition(partition)
                .withFileSizeInBytes(1024L).withRecordCount(2L).build();
    }

    private static DataFile integralDataFile(PartitionSpec spec, Type type, long value, String path) {
        Number rowValue;
        if (type.typeId() == Type.TypeID.INTEGER) {
            rowValue = (int) value;
        } else {
            rowValue = value;
        }
        PartitionData partition = new PartitionData(spec.partitionType());
        partition.set(0, spec.fields().get(0).transform().isIdentity() ? rowValue
                : Transforms.<Number>truncate(10).bind(type).apply(rowValue));
        return DataFiles.builder(spec).withPath(path).withPartition(partition)
                .withFileSizeInBytes(1024L).withRecordCount(1L).build();
    }

    private static void createReportedFile(Table table, String path) throws IOException {
        try (PositionOutputStream stream = table.io().newOutputFile(path).create()) {
            stream.write(1);
        }
        Assertions.assertTrue(table.io().newInputFile(path).exists());
    }

    private static void assertReportedFileDeleted(Table table, String path) {
        Assertions.assertThrows(NotFoundException.class, () -> table.io().newInputFile(path).exists(),
                "a definite rejection must clean the reported file: " + path);
    }

    @ParameterizedTest
    @EnumSource(value = WriteOperation.class, names = {"DELETE", "UPDATE", "MERGE"})
    public void rowLevelWritesRejectMissingReferencedFiles(WriteOperation operation) throws Exception {
        InMemoryCatalog catalog = freshCatalog();
        TableIdentifier id = TableIdentifier.of("db1", "t1");
        Table table = catalog.createTable(id, SCHEMA, PartitionSpec.unpartitioned(),
                props("format-version", "2", "write." + operation.name().toLowerCase(Locale.ROOT)
                        + ".isolation-level", "snapshot"));
        String location = "s3://b/" + UUID.randomUUID() + "/";
        String seed = location + "seed.parquet";
        String delete = location + "delete.parquet";
        String replacement = location + "replacement.parquet";
        table.newAppend().appendFile(dataFile(table.spec(), seed, 1L)).commit();
        IcebergConnectorTransaction txn = txnFor(opsReturning(table), new RecordingConnectorContext());
        try {
            txn.beginWrite(SESSION, "db1", "t1", new IcebergWriteContext(
                    operation, false, Collections.emptyMap(), Optional.empty(),
                    table.currentSnapshot().snapshotId()));
            createReportedFile(table, delete);
            txn.addCommitData(commitBytes(positionDeleteItem(delete, 1L, seed)));
            if (operation != WriteOperation.DELETE) {
                createReportedFile(table, replacement);
                txn.addCommitData(commitBytes(dataFileItem(replacement, 1L, 1L)));
            }
            catalog.loadTable(id).newDelete().deleteFile(seed).commit();
            long beforeCommit = catalog.loadTable(id).currentSnapshot().snapshotId();

            DorisConnectorException failure = Assertions.assertThrows(DorisConnectorException.class, txn::commit);
            Assertions.assertTrue(failure.getMessage().contains("Cannot commit, missing data files:"), failure.getMessage());
            Assertions.assertEquals(beforeCommit, reloadCurrentSnapshot(catalog, id).snapshotId());
            Assertions.assertTrue(currentDataFiles(catalog.loadTable(id)).isEmpty());
            assertReportedFileDeleted(table, delete);
            if (operation != WriteOperation.DELETE) {
                assertReportedFileDeleted(table, replacement);
            }
        } finally {
            txn.close();
        }
    }

    @ParameterizedTest
    @CsvSource({"DELETE,true,0", "DELETE,false,0", "DELETE,false,1",
            "UPDATE,true,0", "UPDATE,false,0", "UPDATE,false,1",
            "MERGE,true,0", "MERGE,false,0", "MERGE,false,1"})
    public void rowLevelWritesKeepFilesAfterPublicationAttempt(WriteOperation operation,
            boolean unknown, int retries) throws Exception {
        InMemoryCatalog catalog = freshCatalog();
        TableIdentifier id = TableIdentifier.of("db1", "t1");
        Table table = catalog.createTable(id, SCHEMA, PartitionSpec.unpartitioned(),
                props("format-version", "2", "commit.retry.num-retries", String.valueOf(retries)));
        String location = "s3://b/" + UUID.randomUUID() + "/";
        String seed = location + "seed.parquet";
        String delete = location + "delete.parquet";
        String replacement = location + "replacement.parquet";
        table.newAppend().appendFile(dataFile(table.spec(), seed, 1L)).commit();
        TableOperations realOps = ((HasTableOperations) table).operations();
        AtomicInteger attempts = new AtomicInteger();
        AtomicReference<Snapshot> publishedSnapshot = new AtomicReference<>();
        AtomicReference<List<DataFile>> publishedDataFiles = new AtomicReference<>();
        TableOperations lostResponseOps = (TableOperations) Proxy.newProxyInstance(
                TableOperations.class.getClassLoader(), new Class<?>[] {TableOperations.class},
                (proxy, method, args) -> {
                    if ("commit".equals(method.getName())) {
                        attempts.incrementAndGet();
                        invokeUnwrapped(realOps, method, args);
                        // Capture publication before a simulated definite failure lets SDK cleanup run.
                        Table published = catalog.loadTable(id);
                        publishedSnapshot.set(published.currentSnapshot());
                        publishedDataFiles.set(currentDataFiles(published));
                        if (unknown) {
                            throw new CommitStateUnknownException(new IOException("lost commit response"));
                        }
                        throw new CommitFailedException("lost commit response");
                    }
                    return invokeUnwrapped(realOps, method, args);
                });
        IcebergConnectorTransaction txn = txnFor(opsReturning(new BaseTable(lostResponseOps, table.name())),
                new RecordingConnectorContext());
        try {
            txn.beginWrite(SESSION, "db1", "t1", new IcebergWriteContext(
                    operation, false, Collections.emptyMap(), Optional.empty(),
                    table.currentSnapshot().snapshotId()));
            createReportedFile(table, delete);
            txn.addCommitData(commitBytes(positionDeleteItem(delete, 1L, seed)));
            if (operation != WriteOperation.DELETE) {
                createReportedFile(table, replacement);
                txn.addCommitData(commitBytes(dataFileItem(replacement, 1L, 1L)));
            }
            Assertions.assertThrows(DorisConnectorException.class, txn::commit);
            Assertions.assertTrue(attempts.get() > 0, "the metadata publication was actually attempted");
            Assertions.assertTrue(table.io().newInputFile(delete).exists());
            if (operation != WriteOperation.DELETE) {
                Assertions.assertTrue(table.io().newInputFile(replacement).exists());
                Assertions.assertTrue(publishedDataFiles.get().stream()
                        .anyMatch(file -> replacement.equals(file.path().toString())));
            }
            Assertions.assertEquals("1", publishedSnapshot.get().summary().get("added-delete-files"));
        } finally {
            txn.close();
        }
    }

    @Test
    public void deleteFromExplicitEmptySnapshotDetectsFirstConcurrentCommit() {
        InMemoryCatalog catalog = freshCatalog();
        TableIdentifier id = TableIdentifier.of("db1", "t1");
        Table table = catalog.createTable(id, SCHEMA, PartitionSpec.unpartitioned(), props("format-version", "2"));
        IcebergConnectorTransaction txn = txnFor(opsReturning(table), new RecordingConnectorContext());
        txn.beginWrite(SESSION, "db1", "t1", deleteCtxPinned(-1L));

        catalog.loadTable(id).newAppend().appendFile(
                dataFile(table.spec(), "s3://b/db1/t1/concurrent.parquet", 7L)).commit();
        txn.addCommitData(commitBytes(positionDeleteItem(
                "s3://b/db1/t1/del.parquet", 1L, "s3://b/db1/t1/concurrent.parquet")));

        Assertions.assertThrows(DorisConnectorException.class, txn::commit,
                "validateFromSnapshot(-1) must reject the first snapshot committed after an empty read");
    }

    @Test
    public void deletePassesValidationSuiteWhenNoConcurrentChange() {
        InMemoryCatalog catalog = freshCatalog();
        TableIdentifier id = TableIdentifier.of("db1", "t1");
        Table table = catalog.createTable(id, SCHEMA, PartitionSpec.unpartitioned(), props("format-version", "2"));
        table.newAppend().appendFile(dataFile(table.spec(), "s3://b/db1/t1/seed.parquet", 5L)).commit();

        IcebergConnectorTransaction txn = txnFor(opsReturning(catalog.loadTable(id)), new RecordingConnectorContext());
        txn.beginWrite(SESSION, "db1", "t1", deleteCtx());
        txn.addCommitData(commitBytes(
                positionDeleteItem("s3://b/db1/t1/del.parquet", 2L, "s3://b/db1/t1/seed.parquet")));
        txn.commit();

        Snapshot snap = reloadCurrentSnapshot(catalog, id);
        Assertions.assertEquals("1", snap.summary().get("added-delete-files"),
                "with no concurrent change the full validation suite passes and the delete commits");
    }

    @Test
    public void deletePartitionPredicateExcludesOnlyNonMatchingConcurrentFiles() {
        PartitionSpec spec = PartitionSpec.builderFor(PART_SCHEMA).identity("region").build();
        Assertions.assertDoesNotThrow(() -> runPartitionedDelete(spec, "us", "eu"),
                "the query predicate region='us' excludes an append to region='eu'");
        Assertions.assertThrows(DorisConnectorException.class, () -> runPartitionedDelete(spec, "us", "us"),
                "a concurrent append matching region='us' must conflict");
    }

    @Test
    public void deleteNullStringPartitionDetectsConflictsWithBitmapAndJson() {
        for (boolean json : new boolean[] {false, true}) {
            Assertions.assertThrows(DorisConnectorException.class, () -> runNullStringPartitionDelete(json, "null"),
                    "a concurrent append to the literal null partition must conflict");
            Assertions.assertDoesNotThrow(() -> runNullStringPartitionDelete(json, null),
                    "a concurrent append to the SQL NULL partition must remain outside the filter");
        }
    }

    private static void runNullStringPartitionDelete(boolean json, String concurrentValue) throws IOException {
        PartitionSpec spec = PartitionSpec.builderFor(PART_SCHEMA).identity("region").build();
        InMemoryCatalog catalog = freshCatalog();
        TableIdentifier id = TableIdentifier.of("db1", "t1");
        Table table = catalog.createTable(id, PART_SCHEMA, spec, props("format-version", "2"));
        PartitionData partition = new PartitionData(spec.partitionType());
        partition.set(0, "null");
        String seedPath = "s3://b/db1/t1/seed.parquet";
        table.newAppend().appendFile(DataFiles.builder(spec).withPath(seedPath).withFileSizeInBytes(128L)
                .withRecordCount(5L).withFormat(FileFormat.PARQUET).withPartition(partition).build()).commit();
        IcebergConnectorTransaction txn = txnFor(opsReturning(catalog.loadTable(id)), new RecordingConnectorContext());
        txn.beginWrite(SESSION, "db1", "t1", deleteCtx());
        txn.applyWriteConstraint(new ConnectorPredicate(new ConnectorComparison(
                ConnectorComparison.Operator.EQ,
                new ConnectorColumnRef("region", ConnectorType.of("STRING")),
                new ConnectorLiteral(ConnectorType.of("STRING"), "null"))));

        partition.set(0, concurrentValue);
        catalog.loadTable(id).newAppend().appendFile(DataFiles.builder(spec)
                .withPath("s3://b/db1/t1/concurrent.parquet").withFileSizeInBytes(128L)
                .withRecordCount(1L).withFormat(FileFormat.PARQUET).withPartition(partition).build()).commit();
        TIcebergCommitData del = positionDeleteItem("s3://b/db1/t1/del.parquet", 1L, seedPath);
        del.setPartitionSpecId(spec.specId());
        if (json) {
            del.setPartitionDataJson("[\"null\"]");
        } else {
            del.setPartitionValues(Collections.singletonList("null"));
            del.setPartitionValuesIsNull(Collections.singletonList(false));
        }
        txn.addCommitData(commitBytes(del));
        txn.commit();
        int matchedDeletes = 0;
        try (CloseableIterable<FileScanTask> tasks = catalog.loadTable(id).newScan().planFiles()) {
            for (FileScanTask task : tasks) {
                if (seedPath.equals(task.file().path().toString())) {
                    for (DeleteFile delete : task.deletes()) {
                        if (del.getFilePath().equals(delete.path().toString())) {
                            Assertions.assertEquals("null", delete.partition().get(0, String.class));
                            matchedDeletes++;
                        }
                    }
                }
            }
        }
        Assertions.assertEquals(1, matchedDeletes, "the literal-null delete must apply to the seed file");
        txn.close();
    }

    @Test
    public void deleteWithoutPredicateDetectsConcurrentAppendAcrossBuckets() {
        // With no target predicate, every partition remains in the validation scope.
        PartitionSpec spec = PartitionSpec.builderFor(PART_SCHEMA).bucket("region", 4).build();
        InMemoryCatalog catalog = freshCatalog();
        TableIdentifier id = TableIdentifier.of("db1", "t1");
        Table table = catalog.createTable(id, PART_SCHEMA, spec, props("format-version", "2"));
        String seedPath = "s3://b/db1/t1/region_bucket=0/seed.parquet";
        table.newAppend().appendFile(partitionedDataFile(spec, seedPath, 5L, "region_bucket=0")).commit();

        IcebergConnectorTransaction txn = txnFor(opsReturning(catalog.loadTable(id)), new RecordingConnectorContext());
        txn.beginWrite(SESSION, "db1", "t1", deleteCtx());
        catalog.loadTable(id).newAppend().appendFile(partitionedDataFile(spec,
                "s3://b/db1/t1/region_bucket=1/concurrent.parquet", 7L, "region_bucket=1")).commit();

        TIcebergCommitData del = positionDeleteItem("s3://b/db1/t1/region_bucket=0/del.parquet", 2L, seedPath);
        del.setPartitionValues(Collections.singletonList("0"));
        del.setPartitionSpecId(spec.specId());
        txn.addCommitData(commitBytes(del));

        Assertions.assertThrows(DorisConnectorException.class, txn::commit,
                "an unconstrained DELETE must detect the concurrent append in another bucket");
    }

    @Test
    public void deleteOnNaNIdentityPartitionCommits() {
        // A NaN cannot be an iceberg literal (Literals.from throws "Cannot create expression literal from NaN"),
        // yet parsePartitionValueFromString deliberately turns BE's "nan" into Double.NaN, so narrowing conflict
        // detection to the touched partition used to abort the whole DELETE before validation even ran. iceberg
        // expresses it as isNaN instead.
        PartitionSpec spec = PartitionSpec.builderFor(FLOAT_PART_SCHEMA).identity("d").build();
        InMemoryCatalog catalog = freshCatalog();
        TableIdentifier id = TableIdentifier.of("db1", "t1");
        Table table = catalog.createTable(id, FLOAT_PART_SCHEMA, spec, props("format-version", "2"));
        String seedPath = "s3://b/db1/t1/d=NaN/seed.parquet";
        table.newAppend().appendFile(partitionedDataFile(spec, seedPath, 5L, "d=NaN")).commit();

        IcebergConnectorTransaction txn = txnFor(opsReturning(catalog.loadTable(id)), new RecordingConnectorContext());
        txn.beginWrite(SESSION, "db1", "t1", deleteCtx());
        TIcebergCommitData del = positionDeleteItem("s3://b/db1/t1/d=NaN/del.parquet", 2L, seedPath);
        del.setPartitionValues(Collections.singletonList("nan"));
        del.setPartitionSpecId(spec.specId());
        txn.addCommitData(commitBytes(del));
        txn.commit();

        Snapshot snap = reloadCurrentSnapshot(catalog, id);
        Assertions.assertEquals("1", snap.summary().get("added-delete-files"),
                "a delete touching a NaN identity partition must commit, not fail on the partition literal");
    }

    @Test
    public void deleteOnNaNIdentityPartitionStillDetectsConcurrentConflict() {
        // The target predicate must include NaN according to Doris comparison semantics.
        PartitionSpec spec = PartitionSpec.builderFor(FLOAT_PART_SCHEMA).identity("d").build();
        InMemoryCatalog catalog = freshCatalog();
        TableIdentifier id = TableIdentifier.of("db1", "t1");
        Table table = catalog.createTable(id, FLOAT_PART_SCHEMA, spec, props("format-version", "2"));
        String seedPath = "s3://b/db1/t1/d=NaN/seed.parquet";
        table.newAppend().appendFile(partitionedDataFile(spec, seedPath, 5L, "d=NaN")).commit();

        IcebergConnectorTransaction txn = txnFor(opsReturning(catalog.loadTable(id)), new RecordingConnectorContext());
        txn.beginWrite(SESSION, "db1", "t1", deleteCtx());
        // DELETE ... WHERE d > 5 -- in Doris that is true for a NaN row, which is why the NaN partition is
        // the one being deleted from.
        txn.applyWriteConstraint(new ConnectorPredicate(new ConnectorComparison(
                ConnectorComparison.Operator.GT,
                new ConnectorColumnRef("d", ConnectorType.of("UNKNOWN")),
                new ConnectorLiteral(ConnectorType.of("DOUBLE"), 5.0d))));
        // A concurrent append into the very partition being deleted from must be a conflict.
        catalog.loadTable(id).newAppend().appendFile(partitionedDataFile(spec,
                "s3://b/db1/t1/d=NaN/concurrent.parquet", 7L, "d=NaN")).commit();

        TIcebergCommitData del = positionDeleteItem("s3://b/db1/t1/d=NaN/del.parquet", 2L, seedPath);
        del.setPartitionValues(Collections.singletonList("nan"));
        del.setPartitionSpecId(spec.specId());
        txn.addCommitData(commitBytes(del));

        DorisConnectorException ex = Assertions.assertThrows(DorisConnectorException.class, txn::commit,
                "a concurrent append into the deleted NaN partition must be detected as a conflict");
        Assertions.assertTrue(ex.getMessage().contains("is_nan"),
                "the target predicate must retain its NaN arm in conflict validation: "
                        + ex.getMessage());
    }

    @Test
    public void deleteOnNaNIdentityPartitionExcludesNonMatchingPartition() {
        // The other side of the same narrowing: a concurrent append into d=1.0 does not match `d > 5` under
        // Doris semantics either, so it must NOT be reported as a conflict. Together with the test above this
        // proves the NaN predicate narrows rather than degrading to always-true or always-false.
        PartitionSpec spec = PartitionSpec.builderFor(FLOAT_PART_SCHEMA).identity("d").build();
        InMemoryCatalog catalog = freshCatalog();
        TableIdentifier id = TableIdentifier.of("db1", "t1");
        Table table = catalog.createTable(id, FLOAT_PART_SCHEMA, spec, props("format-version", "2"));
        String seedPath = "s3://b/db1/t1/d=NaN/seed.parquet";
        table.newAppend().appendFile(partitionedDataFile(spec, seedPath, 5L, "d=NaN")).commit();

        IcebergConnectorTransaction txn = txnFor(opsReturning(catalog.loadTable(id)), new RecordingConnectorContext());
        txn.beginWrite(SESSION, "db1", "t1", deleteCtx());
        txn.applyWriteConstraint(new ConnectorPredicate(new ConnectorComparison(
                ConnectorComparison.Operator.GT,
                new ConnectorColumnRef("d", ConnectorType.of("UNKNOWN")),
                new ConnectorLiteral(ConnectorType.of("DOUBLE"), 5.0d))));
        catalog.loadTable(id).newAppend().appendFile(partitionedDataFile(spec,
                "s3://b/db1/t1/d=1.0/concurrent.parquet", 7L, "d=1.0")).commit();

        TIcebergCommitData del = positionDeleteItem("s3://b/db1/t1/d=NaN/del.parquet", 2L, seedPath);
        del.setPartitionValues(Collections.singletonList("nan"));
        del.setPartitionSpecId(spec.specId());
        txn.addCommitData(commitBytes(del));
        txn.commit();

        Snapshot snap = reloadCurrentSnapshot(catalog, id);
        Assertions.assertEquals("1", snap.summary().get("added-delete-files"),
                "an append into a partition the DELETE does not match must not block the commit");
    }

    @Test
    public void staticOverwriteIntoNaNPartitionCommits() {
        // The same literal, reached from INSERT OVERWRITE ... PARTITION(d='nan') -> buildPartitionFilter.
        PartitionSpec spec = PartitionSpec.builderFor(FLOAT_PART_SCHEMA).identity("d").build();
        InMemoryCatalog catalog = freshCatalog();
        TableIdentifier id = TableIdentifier.of("db1", "t1");
        Table table = catalog.createTable(id, FLOAT_PART_SCHEMA, spec, props("write.format.default", "parquet"));
        IcebergConnectorTransaction txn = txnFor(opsReturning(table), new RecordingConnectorContext());

        txn.beginWrite(SESSION, "db1", "t1", overwriteStaticCtx(table, Collections.singletonMap("d", "nan")));
        txn.addCommitData(commitBytes(dataFileItem("s3://b/db1/t1/d=NaN/f1.parquet", 4L, 1024L,
                Collections.singletonList("nan"))));
        txn.commit();

        Snapshot snap = reloadCurrentSnapshot(catalog, id);
        Assertions.assertEquals("overwrite", snap.operation());
        Assertions.assertEquals("1", snap.summary().get("added-data-files"));
    }

    @Test
    public void resolveIsolationLevelUsesOperationDefaultsAndStandardKeyPrecedence() {
        InMemoryCatalog catalog = freshCatalog();
        IcebergConnectorTransaction txn = txnFor(opsReturning(null), new RecordingConnectorContext());
        Table defaults = catalog.createTable(TableIdentifier.of("db1", "defaults"),
                SCHEMA, PartitionSpec.unpartitioned());
        Table legacy = catalog.createTable(TableIdentifier.of("db1", "legacy"),
                SCHEMA, PartitionSpec.unpartitioned(), props("delete_isolation_level", "snapshot"));
        Table standard = catalog.createTable(TableIdentifier.of("db1", "standard"),
                SCHEMA, PartitionSpec.unpartitioned(), props(
                        "delete_isolation_level", "invalid",
                        TableProperties.DELETE_ISOLATION_LEVEL, "snapshot",
                        TableProperties.UPDATE_ISOLATION_LEVEL, "serializable",
                        TableProperties.MERGE_ISOLATION_LEVEL, "SNAPSHOT"));
        Table override = catalog.createTable(TableIdentifier.of("db1", "override"),
                SCHEMA, PartitionSpec.unpartitioned(), props(
                        "delete_isolation_level", "snapshot",
                        TableProperties.DELETE_ISOLATION_LEVEL, "serializable",
                        TableProperties.UPDATE_ISOLATION_LEVEL, "serializable",
                        TableProperties.MERGE_ISOLATION_LEVEL, "serializable"));
        for (WriteOperation operation : Arrays.asList(
                WriteOperation.DELETE, WriteOperation.UPDATE, WriteOperation.MERGE)) {
            Assertions.assertEquals(IsolationLevel.SERIALIZABLE, txn.resolveIsolationLevel(defaults, operation));
            Assertions.assertEquals(IsolationLevel.SNAPSHOT, txn.resolveIsolationLevel(legacy, operation));
            Assertions.assertEquals(IsolationLevel.SERIALIZABLE, txn.resolveIsolationLevel(override, operation));
        }
        Assertions.assertEquals(IsolationLevel.SNAPSHOT, txn.resolveIsolationLevel(standard, WriteOperation.DELETE));
        Assertions.assertEquals(IsolationLevel.SERIALIZABLE, txn.resolveIsolationLevel(standard, WriteOperation.UPDATE));
        Assertions.assertEquals(IsolationLevel.SNAPSHOT, txn.resolveIsolationLevel(standard, WriteOperation.MERGE));
        Table invalid = catalog.createTable(TableIdentifier.of("db1", "invalid"),
                SCHEMA, PartitionSpec.unpartitioned(), props("delete_isolation_level", "snapshot",
                        TableProperties.UPDATE_ISOLATION_LEVEL, "invalid"));
        Assertions.assertEquals(IsolationLevel.SNAPSHOT, txn.resolveIsolationLevel(invalid, WriteOperation.DELETE));
        Assertions.assertEquals(IsolationLevel.SNAPSHOT, txn.resolveIsolationLevel(invalid, WriteOperation.MERGE));
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> txn.resolveIsolationLevel(invalid, WriteOperation.UPDATE));
    }

    @Test
    public void legacySnapshotIsolationCommitsConcurrentAppendsForEveryRowOperation() throws Exception {
        for (WriteOperation operation : Arrays.asList(
                WriteOperation.DELETE, WriteOperation.UPDATE, WriteOperation.MERGE)) {
            InMemoryCatalog catalog = freshCatalog();
            TableIdentifier id = TableIdentifier.of("db1", "legacy");
            Table table = catalog.createTable(id, SCHEMA, PartitionSpec.unpartitioned(),
                    props("format-version", "2", "delete_isolation_level", "snapshot"));
            String seed = "s3://b/db1/legacy/seed.parquet";
            String appended = "s3://b/db1/legacy/appended.parquet";
            String replacement = "s3://b/db1/legacy/replacement.parquet";
            table.newAppend().appendFile(dataFile(table.spec(), seed, 5L)).commit();
            IcebergConnectorTransaction txn = txnFor(opsReturning(table), new RecordingConnectorContext());
            txn.beginWrite(SESSION, "db1", "legacy", new IcebergWriteContext(
                    operation, false, Collections.emptyMap(), Optional.empty()));
            catalog.loadTable(id).newAppend().appendFile(dataFile(table.spec(), appended, 7L)).commit();
            long appendSnapshot = catalog.loadTable(id).currentSnapshot().snapshotId();
            txn.addCommitData(commitBytes(positionDeleteItem("s3://b/db1/legacy/delete.parquet", 2L, seed)));
            if (operation != WriteOperation.DELETE) {
                txn.addCommitData(commitBytes(dataFileItem(replacement, 2L, 1024L)));
            }

            txn.commit();

            Table committed = catalog.loadTable(id);
            Assertions.assertNotEquals(appendSnapshot, committed.currentSnapshot().snapshotId());
            Assertions.assertEquals("1", committed.currentSnapshot().summary().get("added-delete-files"));
            Set<String> paths = new HashSet<>();
            for (DataFile file : currentDataFiles(committed)) {
                paths.add(file.path().toString());
            }
            Set<String> expected = new HashSet<>(Arrays.asList(seed, appended));
            if (operation != WriteOperation.DELETE) {
                expected.add(replacement);
                Assertions.assertEquals("1", committed.currentSnapshot().summary().get("added-data-files"));
            }
            Assertions.assertEquals(expected, paths, "the row delta must publish without losing the append");
            txn.close();
        }
    }

    @Test
    public void invalidIsolationFailsBeginAndReleasesRetainedCatalogResources() {
        for (String property : Arrays.asList(TableProperties.DELETE_ISOLATION_LEVEL,
                TableProperties.UPDATE_ISOLATION_LEVEL, TableProperties.MERGE_ISOLATION_LEVEL,
                "delete_isolation_level")) {
            InMemoryCatalog catalog = freshCatalog();
            Table table = catalog.createTable(TableIdentifier.of("db1", "invalid"),
                    SCHEMA, PartitionSpec.unpartitioned(), props("format-version", "2", property, "invalid"));
            WriteOperation operation = TableProperties.UPDATE_ISOLATION_LEVEL.equals(property)
                    ? WriteOperation.UPDATE : TableProperties.MERGE_ISOLATION_LEVEL.equals(property)
                            ? WriteOperation.MERGE : WriteOperation.DELETE;
            IcebergCatalogResourceTracker tracker = new IcebergCatalogResourceTracker();
            IcebergConnectorTransaction txn = new IcebergConnectorTransaction(
                    42L, opsReturning(table), new RecordingConnectorContext(), tracker);

            DorisConnectorException ex = Assertions.assertThrows(DorisConnectorException.class,
                    () -> txn.beginWrite(SESSION, "db1", "invalid", new IcebergWriteContext(
                            operation, false, Collections.emptyMap(), Optional.empty())));

            Assertions.assertTrue(ex.getMessage().contains("Invalid isolation level: invalid"));
            Assertions.assertNull(txn.getTransaction(), "failed begin must not publish the SDK transaction");
            Assertions.assertNull(txn.getTable());
            Assertions.assertTrue(txn.getCommitDataList().isEmpty());
            AtomicInteger cleanup = new AtomicInteger();
            tracker.close(cleanup::incrementAndGet);
            Assertions.assertEquals(1, cleanup.get(), "failed begin must release both local tracked-table leases");
            txn.close();
            Assertions.assertEquals(1, cleanup.get(), "close must not retain or release the failed lease twice");
        }
    }

    @Test
    public void beginWriteResolvesIsolationFromOpenedTransactionMetadata() {
        InMemoryCatalog catalog = freshCatalog();
        Table table = catalog.createTable(TableIdentifier.of("db1", "refreshed"),
                SCHEMA, PartitionSpec.unpartitioned(), props("format-version", "2",
                        TableProperties.DELETE_ISOLATION_LEVEL, "snapshot"));
        AtomicInteger opens = new AtomicInteger();
        Table refreshing = (Table) Proxy.newProxyInstance(Table.class.getClassLoader(), new Class<?>[] {Table.class},
                (proxy, method, args) -> {
                    if ("newTransaction".equals(method.getName())) {
                        if (opens.incrementAndGet() == 1) {
                            table.updateProperties().set(TableProperties.DELETE_ISOLATION_LEVEL, "invalid").commit();
                        }
                    }
                    try {
                        return method.invoke(table, args);
                    } catch (InvocationTargetException e) {
                        throw e.getCause();
                    }
                });
        IcebergConnectorTransaction txn = txnFor(opsReturning(refreshing), new RecordingConnectorContext());

        DorisConnectorException ex = Assertions.assertThrows(DorisConnectorException.class,
                () -> txn.beginWrite(SESSION, "db1", "refreshed", deleteCtx()));

        Assertions.assertEquals(1, opens.get());
        Assertions.assertTrue(ex.getMessage().contains("Invalid isolation level: invalid"));
        Assertions.assertNull(txn.getTransaction());
        table.updateProperties().set(TableProperties.DELETE_ISOLATION_LEVEL, "snapshot").commit();
        // A failed begin must also release the begin-once guard, so the same transaction can be prepared again.
        txn.beginWrite(SESSION, "db1", "refreshed", deleteCtx());
        Assertions.assertNotNull(txn.getTransaction());
        txn.close();
    }

    @Test
    public void rowLevelIsolationSelectionStaysFixedAfterBegin() throws Exception {
        for (String initial : Arrays.asList("snapshot", "serializable")) {
            InMemoryCatalog catalog = freshCatalog();
            TableIdentifier id = TableIdentifier.of("db1", "fixed");
            Table table = catalog.createTable(id, SCHEMA, PartitionSpec.unpartitioned(), props(
                    "format-version", "2", TableProperties.UPDATE_ISOLATION_LEVEL, initial));
            String seed = "s3://b/db1/fixed/seed.parquet";
            table.newAppend().appendFile(dataFile(table.spec(), seed, 5L)).commit();
            IcebergConnectorTransaction txn = txnFor(opsReturning(table), new RecordingConnectorContext());
            txn.beginWrite(SESSION, "db1", "fixed", new IcebergWriteContext(
                    WriteOperation.UPDATE, false, Collections.emptyMap(), Optional.empty()));
            // Change even the SDK transaction table's properties: commit must use the parsed begin-time enum.
            txn.getTransaction().table().updateProperties().set(TableProperties.UPDATE_ISOLATION_LEVEL,
                    "snapshot".equals(initial) ? "invalid" : "snapshot").commit();
            catalog.loadTable(id).newAppend()
                    .appendFile(dataFile(table.spec(), "s3://b/db1/fixed/appended.parquet", 7L)).commit();
            txn.addCommitData(commitBytes(positionDeleteItem("s3://b/db1/fixed/delete.parquet", 2L, seed)));
            txn.addCommitData(commitBytes(dataFileItem("s3://b/db1/fixed/replacement.parquet", 2L, 1024L)));

            if ("snapshot".equals(initial)) {
                txn.commit();
                Assertions.assertEquals("1", reloadCurrentSnapshot(catalog, id).summary().get("added-delete-files"));
            } else {
                Assertions.assertThrows(DorisConnectorException.class, txn::commit,
                        "begin-time serializable isolation must still reject the concurrent append");
            }
            txn.close();
        }
    }

    @Test
    public void nonRowLevelBeginDoesNotParseRowLevelIsolation() {
        InMemoryCatalog catalog = freshCatalog();
        Table table = catalog.createTable(TableIdentifier.of("db1", "other"),
                SCHEMA, PartitionSpec.unpartitioned(), props("format-version", "2",
                        "delete_isolation_level", "invalid",
                        TableProperties.DELETE_ISOLATION_LEVEL, "invalid",
                        TableProperties.UPDATE_ISOLATION_LEVEL, "invalid",
                        TableProperties.MERGE_ISOLATION_LEVEL, "invalid"));
        for (WriteOperation operation : Arrays.asList(
                WriteOperation.INSERT, WriteOperation.OVERWRITE, WriteOperation.REWRITE)) {
            IcebergConnectorTransaction txn = txnFor(opsReturning(table), new RecordingConnectorContext());
            txn.beginWrite(SESSION, "db1", "other", new IcebergWriteContext(
                    operation, operation == WriteOperation.OVERWRITE, Collections.emptyMap(), Optional.empty()));
            Assertions.assertNotNull(txn.getTransaction());
            txn.close();
        }
    }

    @Test
    public void deleteSnapshotIsolationSkipsConcurrentDataFileValidation() {
        // parity: at write.delete.isolation-level=snapshot (non-serializable) validateNoConflictingDataFiles is NOT
        // applied, so a concurrent data-file append since the base snapshot does NOT fail the delete — the inverse
        // of deleteDetectsConcurrentDataFileConflict (which runs at the default serializable level).
        InMemoryCatalog catalog = freshCatalog();
        TableIdentifier id = TableIdentifier.of("db1", "t1");
        Table table = catalog.createTable(id, SCHEMA, PartitionSpec.unpartitioned(),
                props("format-version", "2", TableProperties.DELETE_ISOLATION_LEVEL, "snapshot"));
        table.newAppend().appendFile(dataFile(table.spec(), "s3://b/db1/t1/seed.parquet", 5L)).commit();

        IcebergConnectorTransaction txn = txnFor(opsReturning(catalog.loadTable(id)), new RecordingConnectorContext());
        txn.beginWrite(SESSION, "db1", "t1", deleteCtx());
        catalog.loadTable(id).newAppend()
                .appendFile(dataFile(table.spec(), "s3://b/db1/t1/concurrent.parquet", 7L)).commit();
        txn.addCommitData(commitBytes(
                positionDeleteItem("s3://b/db1/t1/del.parquet", 2L, "s3://b/db1/t1/seed.parquet")));

        Assertions.assertDoesNotThrow(txn::commit,
                "snapshot isolation skips validateNoConflictingDataFiles -> the concurrent append is not a conflict");
    }

    @Test
    public void collectReferencedDataFilesKeepsOnlyDeleteFragments() {
        IcebergConnectorTransaction txn = txnFor(opsReturning(null), new RecordingConnectorContext());

        TIcebergCommitData dataFrag = dataFileItem("s3://b/db1/t1/data.parquet", 3L, 1024L); // DATA -> ignored
        TIcebergCommitData posDelete = new TIcebergCommitData();
        posDelete.setFilePath("s3://b/db1/t1/pos.parquet");
        posDelete.setFileContent(TFileContent.POSITION_DELETES);
        posDelete.setReferencedDataFilePath("s3://b/db1/t1/ref-by-path.parquet");
        posDelete.setReferencedDataFiles(Arrays.asList("s3://b/db1/t1/ref-list.parquet", ""));

        List<String> refs = txn.collectReferencedDataFiles(Arrays.asList(dataFrag, posDelete));

        Assertions.assertEquals(
                Arrays.asList("s3://b/db1/t1/ref-list.parquet", "s3://b/db1/t1/ref-by-path.parquet"), refs,
                "only POSITION_DELETES/DELETION_VECTOR fragments contribute referenced files; "
                        + "both referenced_data_files (non-empty) and referenced_data_file_path are kept");
    }

    @Test
    public void shouldRewritePreviousDeleteFilesGatesOnFormatVersion3() {
        InMemoryCatalog catalog = freshCatalog();

        Table v2 = catalog.createTable(TableIdentifier.of("db1", "v2"), SCHEMA,
                PartitionSpec.unpartitioned(), props("format-version", "2"));
        IcebergConnectorTransaction t2 = txnFor(opsReturning(v2), new RecordingConnectorContext());
        t2.beginWrite(SESSION, "db1", "v2", deleteCtx());
        Assertions.assertFalse(t2.shouldRewritePreviousDeleteFiles(), "format-version 2 has no DV rewrite");

        Table v3 = catalog.createTable(TableIdentifier.of("db1", "v3"), SCHEMA,
                PartitionSpec.unpartitioned(), props("format-version", "3"));
        IcebergConnectorTransaction t3 = txnFor(opsReturning(v3), new RecordingConnectorContext());
        t3.beginWrite(SESSION, "db1", "v3", deleteCtx());
        Assertions.assertTrue(t3.shouldRewritePreviousDeleteFiles(), "format-version 3 enables DV rewrite");
    }

    @Test
    public void collectRewrittenDeleteFilesOnlyForTouchedDataFiles() {
        // The re-derive is keyed by the data files this commit touched (referencedDataFilePath): the existing DV
        // of a data file the commit did NOT touch must not be returned (nor removeDeletes-ed).
        InMemoryCatalog catalog = freshCatalog();
        TableIdentifier id = TableIdentifier.of("db1", "t1");
        PartitionSpec spec = PartitionSpec.unpartitioned();
        String data1 = "s3://b/db1/t1/data-1.parquet";
        String data2 = "s3://b/db1/t1/data-2.parquet";
        Table table = catalog.createTable(id, SCHEMA, spec, props("format-version", "3"));
        table.newAppend()
                .appendFile(dataFile(spec, data1, 10L))
                .appendFile(dataFile(spec, data2, 10L))
                .commit();
        table.newRowDelta()
                .addDeletes(deletionVector(spec, "s3://b/db1/t1/dv-1.puffin", data1, 0L, 64L))
                .addDeletes(deletionVector(spec, "s3://b/db1/t1/dv-2.puffin", data2, 0L, 64L))
                .commit();

        IcebergConnectorTransaction txn =
                txnFor(opsReturning(catalog.loadTable(id)), new RecordingConnectorContext());
        txn.beginWrite(SESSION, "db1", "t1", deleteCtx());

        // Only data-1 is touched by this commit.
        List<DeleteFile> rewritten = txn.collectRewrittenDeleteFiles(
                Collections.singletonList(positionDeleteItem("s3://b/db1/t1/new-del.puffin", 1L, data1)));

        Assertions.assertEquals(1, rewritten.size(), "only the touched data file's existing delete is collected");
        Assertions.assertEquals("s3://b/db1/t1/dv-1.puffin", rewritten.get(0).path().toString());
    }

    @Test
    public void collectRewrittenDeleteFilesKeepsDistinctDeletionVectorsSharingOnePuffin() {
        // DV-T04 parity preserved under the re-derive: buildDeleteFileDedupKey keys PUFFIN deletion vectors by
        // path#contentOffset#contentSizeInBytes, NOT the bare path. Two DVs packed into the SAME puffin file (one
        // per data file, distinct offset/size) must BOTH survive — keying by bare path would silently merge them
        // and drop one data file's DV from removeDeletes.
        InMemoryCatalog catalog = freshCatalog();
        TableIdentifier id = TableIdentifier.of("db1", "t1");
        PartitionSpec spec = PartitionSpec.unpartitioned();
        String data1 = "s3://b/db1/t1/data-1.parquet";
        String data2 = "s3://b/db1/t1/data-2.parquet";
        String puffin = "s3://b/db1/t1/deletes.puffin";
        Table table = catalog.createTable(id, SCHEMA, spec, props("format-version", "3"));
        table.newAppend()
                .appendFile(dataFile(spec, data1, 10L))
                .appendFile(dataFile(spec, data2, 10L))
                .commit();
        table.newRowDelta()
                .addDeletes(deletionVector(spec, puffin, data1, 0L, 64L))
                .addDeletes(deletionVector(spec, puffin, data2, 64L, 80L))
                .commit();

        IcebergConnectorTransaction txn =
                txnFor(opsReturning(catalog.loadTable(id)), new RecordingConnectorContext());
        txn.beginWrite(SESSION, "db1", "t1", deleteCtx());

        List<DeleteFile> rewritten = txn.collectRewrittenDeleteFiles(Arrays.asList(
                positionDeleteItem("s3://b/db1/t1/new-1.puffin", 1L, data1),
                positionDeleteItem("s3://b/db1/t1/new-2.puffin", 1L, data2)));

        Assertions.assertEquals(2, rewritten.size(),
                "two DVs in one puffin file with distinct (offset,size) are both kept (key includes offset/size)");
    }

    @Test
    public void collectRewrittenDeleteFilesRemovesBothLegacyAndDeletionVectorForUpgradedTable() {
        // Intentional divergence from Trino, locked in: on a v2->v3 upgraded table where one data file carries
        // BOTH a legacy file-scoped position delete AND a deletion vector, BOTH must be returned (and removed).
        // Doris's BE unions the old positions from both kinds into the new DV, so both old files are superseded;
        // Trino instead suppresses the legacy file once a DV exists. A regression toward the Trino behavior
        // (dropping the legacy file) would return 1 here.
        InMemoryCatalog catalog = freshCatalog();
        TableIdentifier id = TableIdentifier.of("db1", "t1");
        PartitionSpec spec = PartitionSpec.unpartitioned();
        String data1 = "s3://b/db1/t1/data-1.parquet";
        Table table = catalog.createTable(id, SCHEMA, spec, props("format-version", "2"));
        table.newAppend().appendFile(dataFile(spec, data1, 10L)).commit();
        // v2: a legacy parquet file-scoped position delete for data-1.
        table.newRowDelta().addDeletes(fileScopedDelete(spec, "s3://b/db1/t1/legacy.parquet", data1)).commit();
        // upgrade to v3, then add a deletion vector for the SAME data file (both survive in the delete manifests).
        catalog.loadTable(id).updateProperties().set("format-version", "3").commit();
        catalog.loadTable(id).newRowDelta()
                .addDeletes(deletionVector(spec, "s3://b/db1/t1/dv.puffin", data1, 0L, 64L))
                .commit();

        IcebergConnectorTransaction txn =
                txnFor(opsReturning(catalog.loadTable(id)), new RecordingConnectorContext());
        txn.beginWrite(SESSION, "db1", "t1", deleteCtx());

        List<DeleteFile> rewritten = txn.collectRewrittenDeleteFiles(
                Collections.singletonList(positionDeleteItem("s3://b/db1/t1/new-del.puffin", 1L, data1)));

        Assertions.assertEquals(2, rewritten.size(),
                "both the legacy file-scoped delete and the deletion vector for the touched data file are removed "
                        + "(Doris's BE unions both into the new DV; unlike Trino which suppresses the legacy file)");
    }

    @Test
    public void collectRewrittenDeleteFilesEmptyWhenCommitCarriesNoReferencedDataFile() {
        // The keystone is TIcebergCommitData.referencedDataFilePath; a delete fragment without it contributes no
        // touched data file, so nothing is re-derived (mirrors a data-only fragment).
        InMemoryCatalog catalog = freshCatalog();
        TableIdentifier id = TableIdentifier.of("db1", "t1");
        PartitionSpec spec = PartitionSpec.unpartitioned();
        String data1 = "s3://b/db1/t1/data-1.parquet";
        Table table = catalog.createTable(id, SCHEMA, spec, props("format-version", "3"));
        table.newAppend().appendFile(dataFile(spec, data1, 10L)).commit();
        table.newRowDelta()
                .addDeletes(deletionVector(spec, "s3://b/db1/t1/dv-1.puffin", data1, 0L, 64L))
                .commit();

        IcebergConnectorTransaction txn =
                txnFor(opsReturning(catalog.loadTable(id)), new RecordingConnectorContext());
        txn.beginWrite(SESSION, "db1", "t1", deleteCtx());

        TIcebergCommitData noRef = new TIcebergCommitData();
        noRef.setFilePath("s3://b/db1/t1/new-del.puffin");
        noRef.setRowCount(1L);
        noRef.setFileContent(TFileContent.POSITION_DELETES);

        Assertions.assertTrue(txn.collectRewrittenDeleteFiles(Collections.singletonList(noRef)).isEmpty(),
                "a delete fragment with no referencedDataFilePath touches no data file -> nothing to rewrite");
    }

    @Test
    public void collectRewrittenDeleteFilesReDerivesFromBaseSnapshotManifest() {
        // Trino-style commit-time re-derive (option D): the old file-scoped delete files to removeDeletes are
        // read from the base snapshot's delete manifests (metadata-only), keyed by the data-file paths the
        // commit touched (TIcebergCommitData.referencedDataFilePath) — NOT from any scan-time map.
        InMemoryCatalog catalog = freshCatalog();
        TableIdentifier id = TableIdentifier.of("db1", "t1");
        PartitionSpec spec = PartitionSpec.unpartitioned();
        String dataPath = "s3://b/db1/t1/data-1.parquet";
        Table table = catalog.createTable(id, SCHEMA, spec, props("format-version", "3"));
        table.newAppend().appendFile(dataFile(spec, dataPath, 10L)).commit();
        // Seed an existing file-scoped deletion vector for the data file into the snapshot beginWrite will pin.
        table.newRowDelta()
                .addDeletes(deletionVector(spec, "s3://b/db1/t1/old.puffin", dataPath, 0L, 64L))
                .commit();

        IcebergConnectorTransaction txn =
                txnFor(opsReturning(catalog.loadTable(id)), new RecordingConnectorContext());
        txn.beginWrite(SESSION, "db1", "t1", deleteCtx());

        List<DeleteFile> rewritten = txn.collectRewrittenDeleteFiles(
                Collections.singletonList(positionDeleteItem("s3://b/db1/t1/new-del.puffin", 1L, dataPath)));

        Assertions.assertEquals(1, rewritten.size(),
                "the existing file-scoped delete for the touched data file is re-derived from the base snapshot");
        Assertions.assertEquals("s3://b/db1/t1/old.puffin", rewritten.get(0).path().toString());
    }

    @Test
    public void applyWriteConstraintConvertedLazilyAtCommit() {
        InMemoryCatalog catalog = freshCatalog();
        PartitionSpec spec = PartitionSpec.builderFor(PART_SCHEMA).identity("region").build();
        Table table = catalog.createTable(TableIdentifier.of("db1", "t1"), PART_SCHEMA, spec);

        IcebergConnectorTransaction txn = txnFor(opsReturning(table), new RecordingConnectorContext());
        // O5-2: a target-only neutral predicate region = 'us'.
        ConnectorComparison eq = new ConnectorComparison(ConnectorComparison.Operator.EQ,
                new ConnectorColumnRef("region", ConnectorType.of("UNKNOWN")),
                new ConnectorLiteral(ConnectorType.of("VARCHAR"), "us"));
        txn.applyWriteConstraint(new ConnectorPredicate(eq));

        Optional<Expression> expr = txn.buildWriteConstraintExpression(table);
        Assertions.assertTrue(expr.isPresent(), "the stashed write constraint is converted at commit time");
        Assertions.assertEquals(Expressions.equal("region", "us").toString(), expr.get().toString(),
                "applyWriteConstraint converts the neutral predicate via IcebergPredicateConverter");
    }

    @Test
    public void buildWriteConstraintExpressionEmptyWhenNoConstraint() {
        InMemoryCatalog catalog = freshCatalog();
        Table table = catalog.createTable(TableIdentifier.of("db1", "t1"), SCHEMA, PartitionSpec.unpartitioned());
        IcebergConnectorTransaction txn = txnFor(opsReturning(table), new RecordingConnectorContext());

        Assertions.assertFalse(txn.buildWriteConstraintExpression(table).isPresent(),
                "no applyWriteConstraint -> no conflict-detection query filter");

        txn.applyWriteConstraint(new ConnectorPredicate(null));
        Assertions.assertFalse(txn.buildWriteConstraintExpression(table).isPresent(),
                "a null inner expression -> empty");
    }

    @Test
    public void buildWriteConstraintUsesConflictMatrixNotScanMatrix() {
        // T07b: the O5-2 path must convert in conflict mode, whose matrix differs from scan pushdown.
        // IS NULL / BETWEEN are *dropped* by scan pushdown but *pushed* for conflict detection; their
        // presence here proves buildWriteConstraintExpression selects conflict mode.
        InMemoryCatalog catalog = freshCatalog();
        Table table = catalog.createTable(
                TableIdentifier.of("db1", "t1"), PART_SCHEMA, PartitionSpec.unpartitioned());
        IcebergConnectorTransaction txn = txnFor(opsReturning(table), new RecordingConnectorContext());

        txn.applyWriteConstraint(new ConnectorPredicate(
                new ConnectorIsNull(new ConnectorColumnRef("region", ConnectorType.of("UNKNOWN")), false)));
        Assertions.assertEquals(Expressions.isNull("region").toString(),
                txn.buildWriteConstraintExpression(table).map(Expression::toString).orElse(null));

        txn.applyWriteConstraint(new ConnectorPredicate(new ConnectorBetween(
                new ConnectorColumnRef("region", ConnectorType.of("STRING")),
                new ConnectorLiteral(ConnectorType.of("STRING"), "a"),
                new ConnectorLiteral(ConnectorType.of("STRING"), "z"))));
        Assertions.assertEquals(
                Expressions.and(Expressions.greaterThanOrEqual("region", "a"), Expressions.lessThanOrEqual("region", "z"))
                        .toString(),
                txn.buildWriteConstraintExpression(table).map(Expression::toString).orElse(null));
    }

    @Test
    public void buildWriteConstraintAndsMultipleConjuncts() {
        // A top-level ConnectorAnd (as the extractor produces for >1 target conjunct) is flattened and
        // re-ANDed; each conjunct is converted in conflict mode (the IS NULL arm would be dropped by scan).
        InMemoryCatalog catalog = freshCatalog();
        Table table = catalog.createTable(
                TableIdentifier.of("db1", "t1"), PART_SCHEMA, PartitionSpec.unpartitioned());
        IcebergConnectorTransaction txn = txnFor(opsReturning(table), new RecordingConnectorContext());

        ConnectorComparison eq = new ConnectorComparison(ConnectorComparison.Operator.EQ,
                new ConnectorColumnRef("region", ConnectorType.of("UNKNOWN")),
                new ConnectorLiteral(ConnectorType.of("VARCHAR"), "us"));
        ConnectorIsNull isNull = new ConnectorIsNull(
                new ConnectorColumnRef("id", ConnectorType.of("UNKNOWN")), false);
        txn.applyWriteConstraint(new ConnectorPredicate(new ConnectorAnd(java.util.Arrays.asList(eq, isNull))));

        Expression expected = Expressions.and(Expressions.equal("region", "us"), Expressions.isNull("id"));
        Assertions.assertEquals(expected.toString(),
                txn.buildWriteConstraintExpression(table).map(Expression::toString).orElse(null));
    }

    // ─────────────────── rewrite_data_files: WriteOperation.REWRITE variant (P6.4-T06, dormant) ───────────────────

    @Test
    public void rewriteCapturesStartingSnapshotIdAtBegin() {
        InMemoryCatalog catalog = freshCatalog();
        TableIdentifier id = TableIdentifier.of("db1", "t1");
        Table table = catalog.createTable(id, SCHEMA, PartitionSpec.unpartitioned());
        table.newAppend().appendFile(dataFile(table.spec(), "s3://b/db1/t1/seed.parquet", 3L)).commit();
        Table reloaded = catalog.loadTable(id);
        long expected = reloaded.currentSnapshot().snapshotId();

        IcebergConnectorTransaction txn = txnFor(opsReturning(reloaded), new RecordingConnectorContext());
        txn.beginWrite(SESSION, "db1", "t1", rewriteCtx());

        // legacy IcebergTransaction.beginRewrite:187-188 captures the current snapshot for the commit-time
        // validateFromSnapshot OCC anchor; REWRITE does NOT pin baseSnapshotId (that drives the RowDelta path).
        Assertions.assertEquals(expected, txn.getStartingSnapshotId());
        Assertions.assertNull(txn.getBaseSnapshotId(), "REWRITE uses startingSnapshotId, not baseSnapshotId");
    }

    @Test
    public void rewriteOnEmptyTableCapturesSentinelStartingSnapshot() {
        InMemoryCatalog catalog = freshCatalog();
        Table table = catalog.createTable(TableIdentifier.of("db1", "t1"), SCHEMA, PartitionSpec.unpartitioned());
        IcebergConnectorTransaction txn = txnFor(opsReturning(table), new RecordingConnectorContext());
        txn.beginWrite(SESSION, "db1", "t1", rewriteCtx());
        // No current snapshot -> -1L sentinel passed verbatim to validateFromSnapshot (legacy beginRewrite:188).
        Assertions.assertEquals(-1L, txn.getStartingSnapshotId());
    }

    @Test
    public void beginWriteIsBeginOnceForSharedRewriteTransaction() {
        // A distributed rewrite runs N per-group writes that SHARE one transaction; each group's plan-time
        // sink planWrite calls beginWrite again (concurrently). The begin-once guard must load the table +
        // open the SDK transaction + pin the OCC snapshot EXACTLY ONCE; the rest are no-ops.
        InMemoryCatalog catalog = freshCatalog();
        TableIdentifier id = TableIdentifier.of("db1", "t1");
        Table table = catalog.createTable(id, SCHEMA, PartitionSpec.unpartitioned());
        table.newAppend().appendFile(dataFile(table.spec(), "s3://b/db1/t1/seed.parquet", 3L)).commit();
        Table reloaded = catalog.loadTable(id);
        long expected = reloaded.currentSnapshot().snapshotId();
        RecordingIcebergCatalogOps ops = opsReturning(reloaded);
        RecordingConnectorContext ctx = new RecordingConnectorContext();
        IcebergConnectorTransaction txn = txnFor(ops, ctx);

        txn.beginWrite(SESSION, "db1", "t1", rewriteCtx());
        Object firstSdkTxn = txn.getTransaction();
        int authAfterFirst = ctx.authCount;
        long loadsAfterFirst = ops.log.stream().filter("loadTable:db1.t1"::equals).count();

        // Subsequent concurrent group writes must reuse the shared state, not rebuild it.
        txn.beginWrite(SESSION, "db1", "t1", rewriteCtx());
        txn.beginWrite(SESSION, "db1", "t1", rewriteCtx());

        Assertions.assertSame(firstSdkTxn, txn.getTransaction(), "shared SDK transaction must not be rebuilt");
        Assertions.assertEquals(authAfterFirst, ctx.authCount, "begin-once: no extra auth-wrapped begins");
        Assertions.assertEquals(loadsAfterFirst, ops.log.stream().filter("loadTable:db1.t1"::equals).count(),
                "begin-once: the table must be loaded exactly once");
        Assertions.assertEquals(expected, txn.getStartingSnapshotId(), "OCC anchor must stay pinned to S1");
    }

    @Test
    public void sharedRewriteGroupsCannotReplaceTheBoundFileSortOrder() {
        InMemoryCatalog catalog = freshCatalog();
        TableIdentifier id = TableIdentifier.of("db1", "t1");
        Table table = catalog.createTable(id, SCHEMA, PartitionSpec.unpartitioned(),
                props("format-version", "2", "write.format.default", "parquet"));
        table.replaceSortOrder().asc("id").commit();
        SortOrder fileSortOrder = table.sortOrder();
        table.newAppend().appendFile(dataFile(table.spec(), "s3://b/db1/t1/seed.parquet", 2L)).commit();
        IcebergConnectorTransaction txn = txnFor(opsReturning(table), new RecordingConnectorContext());

        txn.beginWrite(SESSION, "db1", "t1", rewriteCtx());
        txn.bindFileSortOrder(fileSortOrder);
        txn.updateRewriteFiles(currentDataFiles(table));
        txn.addCommitData(commitBytes(dataFileItem("s3://b/db1/t1/group1.parquet", 1L, 1024L)));

        txn.beginWrite(SESSION, "db1", "t1", rewriteCtx());
        SortOrder sameOrder = SortOrder.builderFor(SCHEMA)
                .withOrderId(fileSortOrder.orderId()).asc("id").build();
        Assertions.assertDoesNotThrow(() -> txn.bindFileSortOrder(sameOrder));
        txn.addCommitData(commitBytes(dataFileItem("s3://b/db1/t1/group2.parquet", 1L, 1024L)));

        SortOrder differentId = SortOrder.builderFor(SCHEMA)
                .withOrderId(fileSortOrder.orderId() + 1).asc("id").build();
        SortOrder differentDefinition = SortOrder.builderFor(SCHEMA)
                .withOrderId(fileSortOrder.orderId()).desc("id").build();
        Assertions.assertThrows(IllegalStateException.class, () -> txn.bindFileSortOrder(differentId));
        Assertions.assertThrows(IllegalStateException.class, () -> txn.bindFileSortOrder(differentDefinition));
        Assertions.assertDoesNotThrow(() -> txn.bindFileSortOrder(fileSortOrder),
                "a rejected group must not replace the order already bound for earlier fragments");
        txn.commit();

        List<DataFile> files = currentDataFiles(catalog.loadTable(id));
        Assertions.assertEquals(2, files.size());
        for (DataFile file : files) {
            Assertions.assertEquals(Integer.valueOf(fileSortOrder.orderId()), file.sortOrderId());
        }
    }

    @Test
    public void registerRewriteSourceFilesBeforeBeginFailsLoud() {
        // registerRewriteSourceFiles re-derives the source files from the table at the pinned snapshot, both
        // loaded by beginWrite. The driver must register only AFTER a group's write began the transaction;
        // calling it before begin must fail loud, not NPE on table.newScan().
        InMemoryCatalog catalog = freshCatalog();
        Table table = catalog.createTable(TableIdentifier.of("db1", "t1"), SCHEMA, PartitionSpec.unpartitioned());
        IcebergConnectorTransaction txn = txnFor(opsReturning(table), new RecordingConnectorContext());

        DorisConnectorException ex = Assertions.assertThrows(DorisConnectorException.class,
                () -> txn.registerRewriteSourceFiles(new HashSet<>(Arrays.asList("s3://b/db1/t1/x.parquet"))));
        Assertions.assertTrue(ex.getMessage().contains("before the rewrite transaction began"),
                "must fail loud with the begin-ordering message, got: " + ex.getMessage());
    }

    @Test
    public void rewriteCommitsReplaceDeletingOldAddingNew() {
        InMemoryCatalog catalog = freshCatalog();
        TableIdentifier id = TableIdentifier.of("db1", "t1");
        Table table = catalog.createTable(id, SCHEMA, PartitionSpec.unpartitioned(),
                props("write.format.default", "parquet"));
        // Seed two small data files — the bin-packed group to compact.
        table.newAppend()
                .appendFile(dataFile(table.spec(), "s3://b/db1/t1/old1.parquet", 5L))
                .appendFile(dataFile(table.spec(), "s3://b/db1/t1/old2.parquet", 7L))
                .commit();
        Table reloaded = catalog.loadTable(id);
        List<DataFile> oldFiles = currentDataFiles(reloaded);
        Assertions.assertEquals(2, oldFiles.size());

        IcebergConnectorTransaction txn = txnFor(opsReturning(reloaded), new RecordingConnectorContext());
        txn.beginWrite(SESSION, "db1", "t1", rewriteCtx());
        txn.updateRewriteFiles(oldFiles);                       // files-to-delete (planner FileScanTask.file())
        // BE reports one new compacted data file (same commitDataList channel INSERT uses).
        txn.addCommitData(commitBytes(dataFileItem("s3://b/db1/t1/compacted.parquet", 12L, 2048L)));
        long beforeCommit = reloadCurrentSnapshot(catalog, id).snapshotId();

        txn.commit();

        Assertions.assertNotEquals(beforeCommit, reloadCurrentSnapshot(catalog, id).snapshotId(),
                "commit() must produce a new snapshot");

        Snapshot snap = reloadCurrentSnapshot(catalog, id);
        Assertions.assertNotNull(snap);
        Assertions.assertEquals("replace", snap.operation(),
                "RewriteFiles (newRewrite) produces a replace snapshot, not append/overwrite");
        Assertions.assertEquals("2", snap.summary().get("deleted-data-files"));
        Assertions.assertEquals("1", snap.summary().get("added-data-files"));
    }

    @Test
    public void rewriteDeleteOnlyStillCommitsReplace() {
        // The both-empty skip is the AND (filesToDelete.isEmpty() && filesToAdd.isEmpty(), port :391 /
        // legacy updateManifestAfterRewrite:248). A delete-only rewrite (files to delete, no new files added)
        // has filesToDelete non-empty AND filesToAdd empty, so the skip MUST NOT fire — an &&->|| mutation
        // would short-circuit on the empty filesToAdd and silently drop the deletes, leaving the snapshot
        // unchanged. The assertNotEquals below goes RED under that mutation.
        InMemoryCatalog catalog = freshCatalog();
        TableIdentifier id = TableIdentifier.of("db1", "t1");
        Table table = catalog.createTable(id, SCHEMA, PartitionSpec.unpartitioned(),
                props("write.format.default", "parquet"));
        table.newAppend()
                .appendFile(dataFile(table.spec(), "s3://b/db1/t1/old1.parquet", 5L))
                .appendFile(dataFile(table.spec(), "s3://b/db1/t1/old2.parquet", 7L))
                .commit();
        Table reloaded = catalog.loadTable(id);
        List<DataFile> oldFiles = currentDataFiles(reloaded);
        Assertions.assertEquals(2, oldFiles.size());

        IcebergConnectorTransaction txn = txnFor(opsReturning(reloaded), new RecordingConnectorContext());
        txn.beginWrite(SESSION, "db1", "t1", rewriteCtx());
        txn.updateRewriteFiles(oldFiles);                       // files-to-delete; NO commit data -> filesToAdd empty
        long beforeSnapshotId = reloadCurrentSnapshot(catalog, id).snapshotId();

        txn.commit();

        long afterSnapshotId = reloadCurrentSnapshot(catalog, id).snapshotId();
        Assertions.assertNotEquals(beforeSnapshotId, afterSnapshotId,
                "a delete-only rewrite must still produce a new snapshot (&& skip, not ||)");

        Snapshot snap = reloadCurrentSnapshot(catalog, id);
        Assertions.assertNotNull(snap);
        // RewriteFiles always reports "replace", even when only deleting.
        Assertions.assertEquals("replace", snap.operation());
        Assertions.assertEquals("2", snap.summary().get("deleted-data-files"));
        Assertions.assertNull(snap.summary().get("added-data-files"),
                "no new files were added -> the summary carries no added-data-files key");
    }

    @Test
    public void rewriteFailsLoudWhenRewrittenFileRemovedConcurrently() {
        InMemoryCatalog catalog = freshCatalog();
        TableIdentifier id = TableIdentifier.of("db1", "t1");
        Table table = catalog.createTable(id, SCHEMA, PartitionSpec.unpartitioned(),
                props("write.format.default", "parquet"));
        table.newAppend().appendFile(dataFile(table.spec(), "s3://b/db1/t1/old.parquet", 5L)).commit();
        Table reloaded = catalog.loadTable(id);
        List<DataFile> oldFiles = currentDataFiles(reloaded);

        IcebergConnectorTransaction txn = txnFor(opsReturning(reloaded), new RecordingConnectorContext());
        txn.beginWrite(SESSION, "db1", "t1", rewriteCtx());     // pins startingSnapshotId = S1
        txn.updateRewriteFiles(oldFiles);

        // A concurrent writer removes the very file we are about to rewrite, advancing the table past S1.
        DeleteFiles concurrent = catalog.loadTable(id).newDelete();
        oldFiles.forEach(f -> concurrent.deleteFile(f.path()));
        concurrent.commit();

        txn.addCommitData(commitBytes(dataFileItem("s3://b/db1/t1/compacted.parquet", 5L, 2048L)));

        // commit() runs newRewrite().validateFromSnapshot(S1).deleteFile(old).commit(); the concurrent removal of a
        // rewritten file is a conflict -> the SDK throws -> the connector wraps it as DorisConnectorException.
        Assertions.assertThrows(DorisConnectorException.class, txn::commit,
                "rewriting a data file removed since the pinned snapshot must fail loud");
    }

    @Test
    public void rewriteDetectsConcurrentDeleteOnRewrittenFile() {
        // A concurrent writer adds a position-delete file targeting the very data file we are rewriting. The
        // rewrite must fail loud rather than silently drop that concurrent delete (a data-loss bug). This pins
        // the conflict-detection BEHAVIOR of the REWRITE commit. NOTE (verified by mutation check): the throw is
        // raised by iceberg's RewriteFiles machinery from the transaction's begin-time base snapshot, so it does
        // NOT isolate the explicit validateFromSnapshot(startingSnapshotId) line — removing that line keeps this
        // test green. The explicit call is a byte-faithful legacy port; its distinct cross-refresh value is not
        // distinguishable in a single-process offline test (P6.6 docker/concurrent gate). See task record.
        InMemoryCatalog catalog = freshCatalog();
        TableIdentifier id = TableIdentifier.of("db1", "t1");
        Table table = catalog.createTable(id, SCHEMA, PartitionSpec.unpartitioned(),
                props("format-version", "2", "write.format.default", "parquet"));
        table.newAppend().appendFile(dataFile(table.spec(), "s3://b/db1/t1/old.parquet", 5L)).commit();
        Table reloaded = catalog.loadTable(id);
        List<DataFile> oldFiles = currentDataFiles(reloaded);

        IcebergConnectorTransaction txn = txnFor(opsReturning(reloaded), new RecordingConnectorContext());
        txn.beginWrite(SESSION, "db1", "t1", rewriteCtx());     // pins startingSnapshotId = S1
        txn.updateRewriteFiles(oldFiles);

        // Concurrent RowDelta adds a position-delete for the rewritten data file, advancing the table past S1.
        // The data file itself still exists, so this is detectable ONLY via the from-S1 conflict validation.
        catalog.loadTable(id).newRowDelta()
                .addDeletes(fileScopedDelete(table.spec(), "s3://b/db1/t1/del.parquet", "s3://b/db1/t1/old.parquet"))
                .commit();

        txn.addCommitData(commitBytes(dataFileItem("s3://b/db1/t1/compacted.parquet", 5L, 2048L)));

        Assertions.assertThrows(DorisConnectorException.class, txn::commit,
                "validateFromSnapshot must detect the new delete added to a rewritten data file since the pin");
    }

    @Test
    public void rewriteWithNoFilesSkipsRewriteOpButStillCommits() {
        InMemoryCatalog catalog = freshCatalog();
        TableIdentifier id = TableIdentifier.of("db1", "t1");
        Table table = catalog.createTable(id, SCHEMA, PartitionSpec.unpartitioned());
        table.newAppend().appendFile(dataFile(table.spec(), "s3://b/db1/t1/seed.parquet", 1L)).commit();
        Table reloaded = catalog.loadTable(id);
        long before = reloaded.currentSnapshot().snapshotId();

        IcebergConnectorTransaction txn = txnFor(opsReturning(reloaded), new RecordingConnectorContext());
        txn.beginWrite(SESSION, "db1", "t1", rewriteCtx());
        // No files to delete + no new files -> updateManifestAfterRewrite early-returns (legacy :248-251);
        // the (empty) SDK transaction still commits without throwing.
        Assertions.assertDoesNotThrow(txn::commit);
        Assertions.assertEquals(before, reloadCurrentSnapshot(catalog, id).snapshotId(),
                "an empty rewrite must not create a new snapshot");
    }

    @Test
    public void rewriteCountAndSizeAccessorsReflectDeletedAndAddedFiles() {
        InMemoryCatalog catalog = freshCatalog();
        TableIdentifier id = TableIdentifier.of("db1", "t1");
        Table table = catalog.createTable(id, SCHEMA, PartitionSpec.unpartitioned(),
                props("write.format.default", "parquet"));
        table.newAppend()
                .appendFile(dataFile(table.spec(), "s3://b/db1/t1/old1.parquet", 5L))
                .appendFile(dataFile(table.spec(), "s3://b/db1/t1/old2.parquet", 7L))
                .commit();
        Table reloaded = catalog.loadTable(id);
        List<DataFile> oldFiles = currentDataFiles(reloaded);

        IcebergConnectorTransaction txn = txnFor(opsReturning(reloaded), new RecordingConnectorContext());
        txn.beginWrite(SESSION, "db1", "t1", rewriteCtx());
        txn.updateRewriteFiles(oldFiles);
        // filesToDelete is populated at updateRewriteFiles time; each dataFile() helper is 1024 bytes.
        Assertions.assertEquals(2, txn.getFilesToDeleteCount());
        Assertions.assertEquals(2048L, txn.getFilesToDeleteSize());

        txn.addCommitData(commitBytes(dataFileItem("s3://b/db1/t1/compacted.parquet", 12L, 4096L)));
        // filesToAdd is populated DURING commit (convertCommitDataToFilesToAdd), NOT at addCommitData: the
        // fragment is buffered on commitDataList and only materialized into filesToAdd inside commitRewriteTxn.
        // An early-materialization mutation (folding convertCommitDataToFilesToAdd into addCommitData) would
        // make these pre-commit reads non-zero, turning these assertions RED.
        Assertions.assertEquals(0, txn.getFilesToAddCount(),
                "filesToAdd materialized DURING commit, not at addCommitData");
        Assertions.assertEquals(0L, txn.getFilesToAddSize());
        // filesToAdd is populated DURING commit (convertCommitDataToFilesToAdd) — the legacy executor reads
        // getFilesToAddCount only AFTER finishRewrite, so these reads must be post-commit.
        txn.commit();
        Assertions.assertEquals(1, txn.getFilesToAddCount());
        Assertions.assertEquals(4096L, txn.getFilesToAddSize());
    }

    @Test
    public void updateRewriteFilesAccumulatesAcrossCalls() {
        InMemoryCatalog catalog = freshCatalog();
        TableIdentifier id = TableIdentifier.of("db1", "t1");
        Table table = catalog.createTable(id, SCHEMA, PartitionSpec.unpartitioned());
        table.newAppend()
                .appendFile(dataFile(table.spec(), "s3://b/db1/t1/a.parquet", 1L))
                .appendFile(dataFile(table.spec(), "s3://b/db1/t1/b.parquet", 1L))
                .commit();
        List<DataFile> files = currentDataFiles(catalog.loadTable(id));

        IcebergConnectorTransaction txn = txnFor(opsReturning(catalog.loadTable(id)), new RecordingConnectorContext());
        txn.beginWrite(SESSION, "db1", "t1", rewriteCtx());
        // legacy updateRewriteFiles is called once per bin-packed group; the connector accumulates across calls.
        txn.updateRewriteFiles(Collections.singletonList(files.get(0)));
        txn.updateRewriteFiles(Collections.singletonList(files.get(1)));
        Assertions.assertEquals(2, txn.getFilesToDeleteCount());
    }

    @Test
    public void registerRewriteSourceFilesResolvesRawPathsToFilesToDelete() {
        // The neutral SPI hands the connector only RAW String paths (fe-core cannot pass DataFile); the
        // connector re-derives the matching DataFiles from the table at the pinned snapshot. Register a SUBSET
        // (2 of 3 committed files) to prove it matches BY PATH, not "delete everything".
        InMemoryCatalog catalog = freshCatalog();
        TableIdentifier id = TableIdentifier.of("db1", "t1");
        Table table = catalog.createTable(id, SCHEMA, PartitionSpec.unpartitioned(),
                props("write.format.default", "parquet"));
        table.newAppend()
                .appendFile(dataFile(table.spec(), "s3://b/db1/t1/old1.parquet", 5L))
                .appendFile(dataFile(table.spec(), "s3://b/db1/t1/old2.parquet", 7L))
                .appendFile(dataFile(table.spec(), "s3://b/db1/t1/keep.parquet", 9L))
                .commit();
        Table reloaded = catalog.loadTable(id);

        IcebergConnectorTransaction txn = txnFor(opsReturning(reloaded), new RecordingConnectorContext());
        txn.beginWrite(SESSION, "db1", "t1", rewriteCtx());
        txn.registerRewriteSourceFiles(new HashSet<>(Arrays.asList(
                "s3://b/db1/t1/old1.parquet", "s3://b/db1/t1/old2.parquet")));

        // Resolved exactly the two registered files (1024 bytes each), leaving keep.parquet untouched.
        Assertions.assertEquals(2, txn.getFilesToDeleteCount());
        Assertions.assertEquals(2048L, txn.getFilesToDeleteSize());
    }

    @Test
    public void registerRewriteSourceFilesRunsRederiveInsideAuthenticator() {
        // The pinned-snapshot re-derive reads the manifest list + manifests (remote IO on kerberized HDFS /
        // lazy-client S3), so it must run under executeAuthenticated like commit()'s manifest scan — a bare
        // planFiles() here reproduces the scan-planning SASL rejection on kerberized deployments.
        InMemoryCatalog catalog = freshCatalog();
        TableIdentifier id = TableIdentifier.of("db1", "t1");
        Table table = catalog.createTable(id, SCHEMA, PartitionSpec.unpartitioned(),
                props("write.format.default", "parquet"));
        table.newAppend().appendFile(dataFile(table.spec(), "s3://b/db1/t1/old1.parquet", 5L)).commit();
        RecordingConnectorContext ctx = new RecordingConnectorContext();
        IcebergConnectorTransaction txn = txnFor(opsReturning(catalog.loadTable(id)), ctx);
        txn.beginWrite(SESSION, "db1", "t1", rewriteCtx());
        int authAfterBegin = ctx.authCount;

        txn.registerRewriteSourceFiles(new HashSet<>(Arrays.asList("s3://b/db1/t1/old1.parquet")));

        Assertions.assertEquals(authAfterBegin + 1, ctx.authCount,
                "the planFiles re-derive must run INSIDE executeAuthenticated");
        Assertions.assertEquals(1, txn.getFilesToDeleteCount());
    }

    @Test
    public void registerRewriteSourceFilesFailsLoudWhenAuthenticatorThrows() {
        InMemoryCatalog catalog = freshCatalog();
        TableIdentifier id = TableIdentifier.of("db1", "t1");
        Table table = catalog.createTable(id, SCHEMA, PartitionSpec.unpartitioned(),
                props("write.format.default", "parquet"));
        table.newAppend().appendFile(dataFile(table.spec(), "s3://b/db1/t1/old1.parquet", 5L)).commit();
        RecordingConnectorContext ctx = new RecordingConnectorContext();
        IcebergConnectorTransaction txn = txnFor(opsReturning(catalog.loadTable(id)), ctx);
        txn.beginWrite(SESSION, "db1", "t1", rewriteCtx());
        // failAuth throws WITHOUT invoking the task, so a passing test proves the re-derive sits INSIDE the
        // authenticator (nothing gets registered), not merely next to it.
        ctx.failAuth = true;

        Assertions.assertThrows(DorisConnectorException.class, () ->
                txn.registerRewriteSourceFiles(new HashSet<>(Arrays.asList("s3://b/db1/t1/old1.parquet"))));
        Assertions.assertEquals(0, txn.getFilesToDeleteCount(),
                "no source files may be registered when the authenticator rejects");
    }

    @Test
    public void registerRewriteSourceFilesFailsLoudOnUnmatchedPath() {
        InMemoryCatalog catalog = freshCatalog();
        TableIdentifier id = TableIdentifier.of("db1", "t1");
        Table table = catalog.createTable(id, SCHEMA, PartitionSpec.unpartitioned(),
                props("write.format.default", "parquet"));
        table.newAppend().appendFile(dataFile(table.spec(), "s3://b/db1/t1/old1.parquet", 5L)).commit();
        Table reloaded = catalog.loadTable(id);

        IcebergConnectorTransaction txn = txnFor(opsReturning(reloaded), new RecordingConnectorContext());
        txn.beginWrite(SESSION, "db1", "t1", rewriteCtx());
        // A path absent at the pinned snapshot (stale plan / table moved since planning) must fail loud rather
        // than silently delete fewer files than the engine intended.
        Assertions.assertThrows(DorisConnectorException.class, () ->
                txn.registerRewriteSourceFiles(new HashSet<>(Arrays.asList("s3://b/db1/t1/ghost.parquet"))));
    }

    @Test
    public void registerRewriteSourceFilesEmptyIsNoOp() {
        InMemoryCatalog catalog = freshCatalog();
        TableIdentifier id = TableIdentifier.of("db1", "t1");
        Table table = catalog.createTable(id, SCHEMA, PartitionSpec.unpartitioned(),
                props("write.format.default", "parquet"));
        table.newAppend().appendFile(dataFile(table.spec(), "s3://b/db1/t1/old1.parquet", 5L)).commit();
        Table reloaded = catalog.loadTable(id);

        IcebergConnectorTransaction txn = txnFor(opsReturning(reloaded), new RecordingConnectorContext());
        txn.beginWrite(SESSION, "db1", "t1", rewriteCtx());
        txn.registerRewriteSourceFiles(Collections.emptySet());
        Assertions.assertEquals(0, txn.getFilesToDeleteCount(), "an empty registration is a no-op");
    }

    @Test
    public void registerRewriteSourceFilesThenCommitReplacesAndReportsAddedCount() {
        // End-to-end via the neutral SPI: register source paths -> re-derive -> commit RewriteFiles. Mirrors
        // rewriteCommitsReplaceDeletingOldAddingNew but through registerRewriteSourceFiles, and asserts the
        // neutral getRewriteAddedDataFilesCount() reports the BE-added file post-commit (the one rewrite stat
        // the engine driver cannot compute from its planning groups).
        InMemoryCatalog catalog = freshCatalog();
        TableIdentifier id = TableIdentifier.of("db1", "t1");
        Table table = catalog.createTable(id, SCHEMA, PartitionSpec.unpartitioned(),
                props("write.format.default", "parquet"));
        table.newAppend()
                .appendFile(dataFile(table.spec(), "s3://b/db1/t1/old1.parquet", 5L))
                .appendFile(dataFile(table.spec(), "s3://b/db1/t1/old2.parquet", 7L))
                .commit();
        Table reloaded = catalog.loadTable(id);

        IcebergConnectorTransaction txn = txnFor(opsReturning(reloaded), new RecordingConnectorContext());
        txn.beginWrite(SESSION, "db1", "t1", rewriteCtx());
        txn.registerRewriteSourceFiles(new HashSet<>(Arrays.asList(
                "s3://b/db1/t1/old1.parquet", "s3://b/db1/t1/old2.parquet")));
        txn.addCommitData(commitBytes(dataFileItem("s3://b/db1/t1/compacted.parquet", 12L, 4096L)));

        txn.commit();

        Snapshot snap = reloadCurrentSnapshot(catalog, id);
        Assertions.assertEquals("replace", snap.operation());
        Assertions.assertEquals("2", snap.summary().get("deleted-data-files"));
        Assertions.assertEquals("1", snap.summary().get("added-data-files"));
        Assertions.assertEquals(1, txn.getRewriteAddedDataFilesCount(),
                "the neutral SPI reports the post-commit added-data-files count for the driver's result row");
    }

    /** Commits DELETE WHERE region = deleteRegion after an independent append. */
    private static void runPartitionedDelete(PartitionSpec spec, String deleteRegion, String concurrentRegion) {
        InMemoryCatalog catalog = freshCatalog();
        TableIdentifier id = TableIdentifier.of("db1", "t1");
        Table table = catalog.createTable(id, PART_SCHEMA, spec, props("format-version", "2"));
        String seedPath = "s3://b/db1/t1/region=" + deleteRegion + "/seed.parquet";
        table.newAppend().appendFile(partitionedDataFile(spec, seedPath, 5L, "region=" + deleteRegion)).commit();

        IcebergConnectorTransaction txn = txnFor(opsReturning(catalog.loadTable(id)), new RecordingConnectorContext());
        txn.beginWrite(SESSION, "db1", "t1", deleteCtx());

        txn.applyWriteConstraint(new ConnectorPredicate(new ConnectorComparison(
                ConnectorComparison.Operator.EQ,
                new ConnectorColumnRef("region", ConnectorType.of("STRING")),
                new ConnectorLiteral(ConnectorType.of("STRING"), deleteRegion))));

        catalog.loadTable(id).newAppend().appendFile(partitionedDataFile(spec,
                "s3://b/db1/t1/region=" + concurrentRegion + "/concurrent.parquet", 7L,
                "region=" + concurrentRegion)).commit();

        TIcebergCommitData del =
                positionDeleteItem("s3://b/db1/t1/region=" + deleteRegion + "/del.parquet", 2L, seedPath);
        del.setPartitionValues(Collections.singletonList(deleteRegion));
        del.setPartitionSpecId(spec.specId());
        txn.addCommitData(commitBytes(del));
        txn.commit();
    }

    /** Builds an old, file-scoped deletion-vector (PUFFIN) {@link DeleteFile} keyed by path#offset#size. */
    private static DeleteFile deletionVector(PartitionSpec spec, String path, String referencedDataFile,
            long contentOffset, long contentSize) {
        return FileMetadata.deleteFileBuilder(spec)
                .ofPositionDeletes()
                .withPath(path)
                .withFormat(FileFormat.PUFFIN)
                .withFileSizeInBytes(128L)
                .withRecordCount(1L)
                .withReferencedDataFile(referencedDataFile)
                .withContentOffset(contentOffset)
                .withContentSizeInBytes(contentSize)
                .build();
    }

    /** Builds an old, file-scoped position-delete {@link DeleteFile} (referenced -> ContentFileUtil.isFileScoped). */
    private static DeleteFile fileScopedDelete(PartitionSpec spec, String path, String referencedDataFile) {
        return FileMetadata.deleteFileBuilder(spec)
                .ofPositionDeletes()
                .withPath(path)
                .withFormat(FileFormat.PARQUET)
                .withFileSizeInBytes(64L)
                .withRecordCount(1L)
                .withReferencedDataFile(referencedDataFile)
                .build();
    }

    /** Minimal {@link ConnectorSession} exposing a time zone (for partition-timestamp parsing); no Mockito. */
    private static final class FakeWriteSession implements ConnectorSession {
        private final String timeZone;
        private final Map<String, String> properties;

        FakeWriteSession(String timeZone) {
            this(timeZone, Collections.emptyMap());
        }

        FakeWriteSession(String timeZone, Map<String, String> properties) {
            this.timeZone = timeZone;
            this.properties = properties == null ? Collections.emptyMap() : properties;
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
        public <T> T getProperty(String name, Class<T> type) {
            String value = properties.get(name);
            return value == null ? null : type.cast(value);
        }

        @Override
        public long getCatalogId() {
            return 0;
        }

        @Override
        public String getCatalogName() {
            return "test";
        }

        @Override
        public Map<String, String> getCatalogProperties() {
            return Collections.emptyMap();
        }
    }
}
