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

package org.apache.doris.fluss;

import org.apache.fluss.client.table.Table;
import org.apache.fluss.client.table.scanner.ScanRecord;
import org.apache.fluss.client.table.scanner.SortMergeReader;
import org.apache.fluss.client.table.scanner.batch.BatchScanner;
import org.apache.fluss.client.table.scanner.log.LogScanner;
import org.apache.fluss.client.table.scanner.log.ScanRecords;
import org.apache.fluss.memory.MemorySegment;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.record.ChangeType;
import org.apache.fluss.record.LogRecord;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.row.KeyValueRow;
import org.apache.fluss.row.encode.KeyEncoder;
import org.apache.fluss.types.RowType;
import org.apache.fluss.utils.CloseableIterator;
import org.apache.fluss.utils.IOUtils;
import org.apache.fluss.utils.Preconditions;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.LockSupport;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import javax.annotation.Nullable;

/**
 * Fluss's bounded primary-key reader with construction-time resource ownership made explicit.
 *
 * <p>Fluss 1.0 creates the asynchronous snapshot reader before it creates and subscribes the log
 * reader. If that later operation fails, its public constructor never returns and therefore no
 * caller can close the snapshot reader. Keep this compatibility copy until the pinned Fluss client
 * provides failure-atomic construction itself.
 */
final class SafeKvSnapshotAndLogBatchScanner implements BatchScanner {

    private final TableBucket tableBucket;
    private final long logStoppingOffset;
    private final int[] keyIndexesInScanRow;
    @Nullable private final int[] adjustProjectedFields;
    private final Comparator<InternalRow> primaryKeyComparator;
    private final Map<InternalRow, KeyValueRow> logRows;

    @Nullable private final PublicationGuardedBatchScanner snapshotScanner;
    @Nullable private final FlussLogScanner logScanner;
    private long nextLogOffset;

    private boolean logScanFinished;
    private boolean finished;
    private boolean closed;

    @Nullable private CloseableIterator<LogRecord> snapshotRecordIterator;
    @Nullable private SortMergeReader sortMergeReader;
    @Nullable private CloseableIterator<InternalRow> sortMergeIterator;

    SafeKvSnapshotAndLogBatchScanner(
            Table table,
            TableBucket tableBucket,
            long snapshotId,
            long logStartingOffset,
            long logStoppingOffset,
            @Nullable int[] projectedFields) {
        Preconditions.checkArgument(
                table.getTableInfo().hasPrimaryKey(),
                "SafeKvSnapshotAndLogBatchScanner only supports primary-key tables.");
        this.tableBucket = tableBucket;
        this.logStoppingOffset = logStoppingOffset;

        ProjectionPlan projectionPlan = createProjectionPlan(table.getTableInfo(), projectedFields);
        this.keyIndexesInScanRow = projectionPlan.keyIndexesInScanRow;
        this.adjustProjectedFields = projectionPlan.adjustProjectedFields;
        this.primaryKeyComparator = createPrimaryKeyComparator(table.getTableInfo());
        this.logRows = new TreeMap<>(primaryKeyComparator);

        ScannerResources resources = acquireScanners(
                new TableScannerFactory(table), table, tableBucket, snapshotId, logStartingOffset,
                logStoppingOffset, projectionPlan.scanProjectedFields);
        this.snapshotScanner = resources.snapshotScanner;
        this.logScanner = resources.logScanner;
        this.nextLogOffset = logStartingOffset;
        this.logScanFinished = resources.logScanner == null;
    }

    @Nullable
    @Override
    public CloseableIterator<InternalRow> pollBatch(Duration timeout) throws IOException {
        if (closed || finished) {
            return null;
        }

        if (!logScanFinished) {
            pollLogRecords(timeout);
            return CloseableIterator.emptyIterator();
        }

        if (sortMergeReader == null) {
            CloseableIterator<LogRecord> snapshotRecords = createSnapshotRecordIterator(timeout);
            sortMergeReader = new SortMergeReader(
                    adjustProjectedFields,
                    keyIndexesInScanRow,
                    snapshotRecords,
                    primaryKeyComparator,
                    CloseableIterator.wrap(logRows.values().iterator()));
        }

        try {
            sortMergeIterator = sortMergeReader.readBatch();
        } catch (UncheckedIOException e) {
            throw e.getCause();
        }
        if (sortMergeIterator == null) {
            finished = true;
        }
        return sortMergeIterator;
    }

    private void pollLogRecords(Duration timeout) throws IOException {
        ScanRecords scanRecords = logScanner.poll(timeout, tableBucket, nextLogOffset);
        for (ScanRecord scanRecord : scanRecords.records(tableBucket)) {
            long logOffset = scanRecord.logOffset();
            if (logOffset >= logStoppingOffset) {
                logScanFinished = true;
                break;
            }

            reduceLogRecord(scanRecord);
            nextLogOffset = logOffset + 1;
            if (logOffset >= logStoppingOffset - 1) {
                logScanFinished = true;
                break;
            }
        }

        Long consumedUpToOffset = scanRecords.consumedUpToOffset(tableBucket);
        if (consumedUpToOffset != null) {
            nextLogOffset = Math.max(nextLogOffset, consumedUpToOffset);
            logScanFinished |= consumedUpToOffset >= logStoppingOffset;
        }
    }

    private void reduceLogRecord(ScanRecord scanRecord) {
        ChangeType changeType = scanRecord.getChangeType();
        boolean isDelete = changeType == ChangeType.DELETE || changeType == ChangeType.UPDATE_BEFORE;
        KeyValueRow keyValueRow = new KeyValueRow(keyIndexesInScanRow, logScanner.row(scanRecord), isDelete);
        logRows.put(keyValueRow.keyRow(), keyValueRow);
    }

    private CloseableIterator<LogRecord> createSnapshotRecordIterator(Duration timeout) {
        if (snapshotScanner == null) {
            snapshotRecordIterator = CloseableIterator.emptyIterator();
        } else {
            snapshotRecordIterator = new SnapshotRecordIterator(snapshotScanner, timeout);
        }
        return snapshotRecordIterator;
    }

    @Override
    public void close() throws IOException {
        if (closed) {
            return;
        }
        closed = true;
        IOUtils.closeQuietly(sortMergeIterator);
        IOUtils.closeQuietly(snapshotRecordIterator);
        IOUtils.closeQuietly(snapshotScanner);
        IOUtils.closeQuietly(logScanner);
    }

    /**
     * Completes once this reader has stopped using the connection it was created on. For the log reader
     * that is {@link #close()}; the snapshot reader, closed before its snapshot arrived, goes on copying
     * the snapshot on the connection's download threads until {@link PublicationGuardedBatchScanner} can
     * close it. The connection must stay open until then: shut down, fluss's download pool drops the
     * files still queued, and the snapshot reader waits for them forever.
     */
    CompletableFuture<Void> released() {
        return snapshotScanner == null ? CompletableFuture.completedFuture(null) : snapshotScanner.released();
    }

    private static ProjectionPlan createProjectionPlan(
            TableInfo tableInfo, @Nullable int[] projectedFields) {
        return ProjectionPlan.create(
                tableInfo.getRowType().getFieldCount(),
                getPhysicalPrimaryKeyIndexes(tableInfo),
                projectedFields);
    }

    private static Comparator<InternalRow> createPrimaryKeyComparator(TableInfo tableInfo) {
        int[] physicalPrimaryKeyIndexes = getPhysicalPrimaryKeyIndexes(tableInfo);
        RowType primaryKeyRowType =
                Schema.getKeyRowType(tableInfo.getSchema(), physicalPrimaryKeyIndexes);
        KeyEncoder primaryKeyEncoder = KeyEncoder.ofPrimaryKeyEncoder(
                primaryKeyRowType,
                tableInfo.getPhysicalPrimaryKeys(),
                tableInfo.getTableConfig(),
                tableInfo.isDefaultBucketKey());
        return (row1, row2) -> {
            byte[] key1 = primaryKeyEncoder.encodeKey(row1);
            byte[] key2 = primaryKeyEncoder.encodeKey(row2);
            return MemorySegment.wrap(key1)
                    .compare(MemorySegment.wrap(key2), 0, 0, key1.length, key2.length);
        };
    }

    private static int[] getPhysicalPrimaryKeyIndexes(TableInfo tableInfo) {
        return tableInfo.getPhysicalPrimaryKeys().stream()
                .mapToInt(primaryKey -> tableInfo.getRowType().getFieldIndex(primaryKey))
                .toArray();
    }

    /** Acquires both readers as one transaction so a failure cannot strand the first one. */
    static ScannerResources acquireScanners(
            ScannerFactory factory,
            @Nullable Table table,
            TableBucket tableBucket,
            long snapshotId,
            long logStartingOffset,
            long logStoppingOffset,
            int[] projectedFields) {
        // Allocate the holder first, then finish every fallible log operation before starting the
        // asynchronous snapshot reader. Fluss 1.0's KvSnapshotBatchScanner.close() neither joins its
        // initializer nor prevents that initializer from publishing a SnapshotFilesReader afterwards;
        // consequently it cannot safely be rolled back when a later log subscription fails. Making the
        // snapshot acquisition the final operation removes that rollback state entirely.
        ScannerResources resources = new ScannerResources();
        LogScanner scanner = null;
        try {
            boolean emptyLogRange = logStartingOffset >= logStoppingOffset || logStoppingOffset <= 0;
            if (!emptyLogRange) {
                scanner = factory.createLogScanner(projectedFields);
                // Allocate the wrapper before starting the snapshot so only the raw log needs rollback.
                resources.logScanner = new FlussLogScanner(scanner, table, projectedFields);
                Long partitionId = tableBucket.getPartitionId();
                if (partitionId == null) {
                    scanner.subscribe(tableBucket.getBucket(), logStartingOffset);
                } else {
                    scanner.subscribe(
                            partitionId, tableBucket.getBucket(), logStartingOffset);
                }
            }

            if (snapshotId >= 0) {
                // Keep this last. Once createSnapshotScanner returns, only a field assignment and return
                // remain, neither of which can strand the asynchronously initializing reader.
                resources.snapshotScanner = new PublicationGuardedBatchScanner(
                        factory.createSnapshotScanner(tableBucket, snapshotId, projectedFields));
            }
            return resources;
        } catch (RuntimeException | Error failure) {
            // The snapshot call is last and assigns only after it returns, so a failure reaching here can
            // own at most the synchronous log scanner. Do not pretend the SDK's snapshot close is a safe
            // cancellation primitive; it is not in Fluss 1.0.
            closeAfterFailure(scanner, failure);
            throw failure;
        }
    }

    private static void closeAfterFailure(AutoCloseable closeable, Throwable failure) {
        if (closeable == null) {
            return;
        }
        try {
            closeable.close();
        } catch (Exception closeFailure) {
            failure.addSuppressed(closeFailure);
        }
    }

    /**
     * Defers the one delegate close until Fluss 1.0 has either published its native snapshot reader
     * or reported initialization failure.
     *
     * <p>{@code KvSnapshotBatchScanner.close()} sets its own closed bit even when the asynchronous
     * initializer has not published {@code SnapshotFilesReader} yet. Calling it in that state loses
     * the only future close: the initializer can publish RocksDB resources afterwards, and the SDK's
     * second close becomes a no-op. Normal reads establish publication from the SDK contract ({@code
     * null} means ready-but-empty; a non-empty iterator means ready-with-data). An early close starts
     * one daemon waiter only for that cancelled scanner, observes the same publication boundary, and
     * then performs the delegate's first and only close.</p>
     *
     * <p>Until then the initializer is still copying the snapshot on the download threads of the
     * connection the delegate was created on, so that connection has to stay open; {@link #released()}
     * says when it may close.</p>
     */
    static final class PublicationGuardedBatchScanner implements BatchScanner {
        private static final Duration PUBLICATION_POLL = Duration.ofMillis(100);

        private final BatchScanner delegate;
        private final AtomicBoolean closed = new AtomicBoolean();
        private final AtomicBoolean publicationObserved = new AtomicBoolean();
        private final AtomicBoolean delegateClosed = new AtomicBoolean();
        /** Completed once the delegate has been closed, by whichever path closed it. */
        private final CompletableFuture<Void> released = new CompletableFuture<>();

        PublicationGuardedBatchScanner(BatchScanner delegate) {
            this.delegate = delegate;
        }

        @Nullable
        @Override
        public CloseableIterator<InternalRow> pollBatch(Duration timeout) throws IOException {
            if (closed.get()) {
                return null;
            }
            CloseableIterator<InternalRow> batch = delegate.pollBatch(timeout);
            observePublication(batch);
            return batch;
        }

        @Override
        public void close() throws IOException {
            if (!closed.compareAndSet(false, true)) {
                return;
            }
            if (publicationObserved.get()) {
                closeDelegate();
                return;
            }

            // Only early cancellation needs a waiter. A dedicated daemon avoids deadlocking the
            // ForkJoin common pool that Fluss 1.0 also uses for its initializer, while normal scans
            // create no extra thread at all.
            try {
                Thread closeAfterPublication = new Thread(
                        this::awaitPublicationAndClose, "fluss-snapshot-publication-close");
                closeAfterPublication.setDaemon(true);
                closeAfterPublication.start();
            } catch (RuntimeException | Error startFailure) {
                // Losing the waiter would recreate the native leak, and keep the connection, which
                // FlussJniScanner hands back only once released() completes, open for good. A thread
                // that could not be built - an OutOfMemoryError while the heap is full - is as lost as
                // one that could not start. Fall back to waiting on this cancellation thread;
                // publication/failure is the only safe point for the SDK close.
                awaitPublicationAndClose();
                throw startFailure;
            }
        }

        private void awaitPublicationAndClose() {
            while (!delegateClosed.get()) {
                try {
                    CloseableIterator<InternalRow> batch = delegate.pollBatch(PUBLICATION_POLL);
                    if (observePublication(batch)) {
                        return;
                    }
                } catch (IOException | RuntimeException initializationFailure) {
                    // Fluss publishes its initialization exception only after its private resource
                    // registry has been closed, so the delegate is safe to close at this point too.
                    closeDelegateQuietly();
                    return;
                } catch (OutOfMemoryError pollFailure) {
                    // This thread allocated while BE's JVM heap was full, as it may well be: a range is
                    // often closed early because its query filled the heap. That is no initialization
                    // failure - those arrive above, as exceptions - so the delegate must not be closed
                    // yet, and nothing but this thread will close it, nor hand back the connection that
                    // waits for it. Keep waiting; the failed query's memory comes back as it closes.
                    LockSupport.parkNanos(PUBLICATION_POLL.toNanos());
                }
            }
        }

        private boolean observePublication(@Nullable CloseableIterator<InternalRow> batch) {
            // Fluss's only pre-publication value is its empty NO_DATA_AVAILABLE iterator. Once
            // ready, an empty snapshot returns null and a non-empty one returns the reader itself.
            boolean observed = batch == null || batch.hasNext();
            if (observed) {
                publicationObserved.set(true);
                if (closed.get()) {
                    closeDelegateQuietly();
                }
            }
            return observed;
        }

        /** Completes once the delegate has been closed: from then on it no longer uses its connection. */
        CompletableFuture<Void> released() {
            return released;
        }

        private void closeDelegate() throws IOException {
            if (delegateClosed.compareAndSet(false, true)) {
                try {
                    delegate.close();
                } finally {
                    released.complete(null);
                }
            }
        }

        private void closeDelegateQuietly() {
            if (delegateClosed.compareAndSet(false, true)) {
                IOUtils.closeQuietly(delegate);
                released.complete(null);
            }
        }
    }

    interface ScannerFactory {
        BatchScanner createSnapshotScanner(
                TableBucket tableBucket, long snapshotId, int[] projectedFields);

        LogScanner createLogScanner(int[] projectedFields);
    }

    static final class ScannerResources {
        @Nullable PublicationGuardedBatchScanner snapshotScanner;
        @Nullable FlussLogScanner logScanner;

        private ScannerResources() {
        }
    }

    private static final class TableScannerFactory implements ScannerFactory {
        private final Table table;

        private TableScannerFactory(Table table) {
            this.table = table;
        }

        @Override
        public BatchScanner createSnapshotScanner(
                TableBucket tableBucket, long snapshotId, int[] projectedFields) {
            return table.newScan()
                    .project(projectedFields)
                    .createBatchScanner(tableBucket, snapshotId);
        }

        @Override
        public LogScanner createLogScanner(int[] projectedFields) {
            return table.newScan().project(projectedFields).createLogScanner();
        }
    }

    private static final class ProjectionPlan {
        private final int[] scanProjectedFields;
        private final int[] keyIndexesInScanRow;
        @Nullable private final int[] adjustProjectedFields;

        private ProjectionPlan(
                int[] scanProjectedFields,
                int[] keyIndexesInScanRow,
                @Nullable int[] adjustProjectedFields) {
            this.scanProjectedFields = scanProjectedFields;
            this.keyIndexesInScanRow = keyIndexesInScanRow;
            this.adjustProjectedFields = adjustProjectedFields;
        }

        private static ProjectionPlan create(
                int fieldCount, int[] primaryKeyIndexes, @Nullable int[] projectedFields) {
            if (projectedFields == null) {
                return new ProjectionPlan(
                        IntStream.range(0, fieldCount).toArray(), primaryKeyIndexes, null);
            }

            List<Integer> scanProjectedFields = Arrays.stream(projectedFields)
                    .boxed()
                    .collect(Collectors.toCollection(ArrayList::new));
            int[] keyIndexesInScanRow = new int[primaryKeyIndexes.length];
            for (int i = 0; i < primaryKeyIndexes.length; i++) {
                int primaryKeyIndex = primaryKeyIndexes[i];
                int indexInProjectedFields = findIndex(projectedFields, primaryKeyIndex);
                if (indexInProjectedFields >= 0) {
                    keyIndexesInScanRow[i] = indexInProjectedFields;
                } else {
                    scanProjectedFields.add(primaryKeyIndex);
                    keyIndexesInScanRow[i] = scanProjectedFields.size() - 1;
                }
            }

            int[] scanProjection = scanProjectedFields.stream()
                    .mapToInt(Integer::intValue)
                    .toArray();
            int[] adjustProjectedFields = new int[projectedFields.length];
            for (int i = 0; i < projectedFields.length; i++) {
                adjustProjectedFields[i] = findIndex(scanProjection, projectedFields[i]);
            }
            return new ProjectionPlan(scanProjection, keyIndexesInScanRow, adjustProjectedFields);
        }

        private static int findIndex(int[] array, int target) {
            for (int i = 0; i < array.length; i++) {
                if (array[i] == target) {
                    return i;
                }
            }
            return -1;
        }
    }

    private static final class SnapshotRecordIterator implements CloseableIterator<LogRecord> {
        private final BatchScanner scanner;
        private final Duration timeout;
        @Nullable private CloseableIterator<InternalRow> rows;
        private boolean snapshotFinished;

        private SnapshotRecordIterator(BatchScanner scanner, Duration timeout) {
            this.scanner = scanner;
            this.timeout = timeout;
        }

        @Override
        public void close() {
            IOUtils.closeQuietly(rows);
            rows = null;
        }

        @Override
        public boolean hasNext() {
            while (true) {
                if (rows != null) {
                    if (rows.hasNext()) {
                        return true;
                    }
                    rows.close();
                    rows = null;
                }

                if (snapshotFinished) {
                    return false;
                }

                try {
                    rows = scanner.pollBatch(timeout);
                } catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
                if (rows == null) {
                    snapshotFinished = true;
                    return false;
                }
            }
        }

        @Override
        public LogRecord next() {
            if (!hasNext()) {
                throw new NoSuchElementException();
            }
            return new ScanRecord(rows.next());
        }
    }
}
