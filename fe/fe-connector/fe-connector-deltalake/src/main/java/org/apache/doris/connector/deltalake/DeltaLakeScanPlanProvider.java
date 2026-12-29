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

package org.apache.doris.connector.deltalake;

import org.apache.doris.connector.spi.ConnectorSession;
import org.apache.doris.connector.spi.ConnectorStatementScopes;
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.handle.ConnectorColumnHandle;
import org.apache.doris.connector.spi.handle.ConnectorTableHandle;
import org.apache.doris.connector.spi.handle.NamedColumnHandle;
import org.apache.doris.connector.spi.pushdown.ConnectorExpression;
import org.apache.doris.connector.spi.scan.ConnectorColumnCategory;
import org.apache.doris.connector.spi.scan.ConnectorScanContext;
import org.apache.doris.connector.spi.scan.ConnectorScanPlanProvider;
import org.apache.doris.connector.spi.scan.ConnectorScanProfile;
import org.apache.doris.connector.spi.scan.ConnectorScanRange;
import org.apache.doris.connector.spi.scan.ConnectorScanRequest;
import org.apache.doris.connector.spi.scan.ConnectorSplitSource;
import org.apache.doris.connector.spi.scan.ScanNodePropertyKeys;
import org.apache.doris.thrift.TDeltaLakeColumnMappingMode;
import org.apache.doris.thrift.TDeltaLakeDeletionVectorDesc;
import org.apache.doris.thrift.TDeltaLakeFileDesc;
import org.apache.doris.thrift.TFileScanRangeParams;
import org.apache.doris.thrift.TTableFormatFileDesc;

import io.delta.kernel.Snapshot;
import io.delta.kernel.data.Row;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.expressions.Predicate;
import io.delta.kernel.types.BinaryType;
import io.delta.kernel.types.StructType;
import io.delta.kernel.utils.CloseableIterator;
import io.delta.kernel.utils.FileStatus;

import java.io.IOException;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.function.LongConsumer;
import java.util.stream.Collectors;

final class DeltaLakeScanPlanProvider implements ConnectorScanPlanProvider {
    private static final String SCHEMA_MAPPING = "deltalake.schema_mapping";
    private static final String DELETE_READ = "deltalake.delete_read";
    private static final String REWRITE_READ = "deltalake.rewrite_read";
    private static final String REWRITE_VERSION_COL_KEY = "deltalake.rewrite.row_commit_version_column_name";
    private static final String REWRITE_DEFAULT_VERSION_PREFIX = "deltalake.rewrite.default_version.";
    static final String OPTIMIZE_ROW_ID_COL = "__DORIS_DELTA_ROW_ID__";
    static final String OPTIMIZE_ROW_VERSION_COL = "__DORIS_DELTA_ROW_COMMIT_VERSION__";
    private static final long DEFAULT_SPLIT_SIZE = 128L << 20;
    private final DeltaLakeRuntime runtime;
    private final DeltaLakeStatisticsCache statistics;
    private final boolean mapVarbinary;
    private final DeltaLakeTableHandle table;
    private final DeltaLakeTableKind kind;
    // The connector creates a provider per scan node. The gate runs before that node opens its source.
    private boolean streamingCount;
    private volatile DeltaLakeScanMetrics.Result scanMetrics;
    private boolean planningReuseHit;

    DeltaLakeScanPlanProvider(DeltaLakeRuntime runtime, DeltaLakeStatisticsCache statistics, boolean mapVarbinary,
            DeltaLakeTableHandle table) {
        this.runtime = runtime;
        this.statistics = statistics;
        this.mapVarbinary = mapVarbinary;
        this.table = table;
        this.kind = table == null ? DeltaLakeTableKind.DATA : table.kind();
    }

    @Override
    public ConnectorColumnCategory classifyColumn(String name) {
        if (table != null && kind == DeltaLakeTableKind.DATA
                && (OPTIMIZE_ROW_ID_COL.equals(name) || OPTIMIZE_ROW_VERSION_COL.equals(name))) {
            return runtime.execute(() -> table.snapshot(runtime).getSchema().fieldNames().contains(name))
                    ? ConnectorColumnCategory.DEFAULT : ConnectorColumnCategory.SYNTHESIZED;
        }
        if (!DeltaLakeDeleteScan.ROW_ID.equals(name) || table == null || kind != DeltaLakeTableKind.DATA) {
            return ConnectorColumnCategory.DEFAULT;
        }
        // A user column with this name can be absent from files written before it was added.
        return runtime.execute(() -> table.snapshot(runtime).getSchema().fieldNames().contains(name))
                ? ConnectorColumnCategory.DEFAULT : ConnectorColumnCategory.SYNTHESIZED;
    }

    @Override
    public boolean supportsSystemTableTimeTravel() {
        return kind.systemTable != null && kind.systemTable.supportsTimeTravel();
    }

    @Override
    public boolean ignorePartitionPruneShortCircuit() {
        // Even a pruned DELETE must complete its target scan with an empty candidate set.
        // Both data scan paths honor isPartitionsPrunedToEmpty before enumerating files.
        return kind == DeltaLakeTableKind.DATA || kind == DeltaLakeTableKind.CHANGES;
    }

    @Override
    public boolean supportsSystemTableIncrementalRead(String name) {
        return kind == DeltaLakeTableKind.CHANGES && kind.systemTable.name().equalsIgnoreCase(name);
    }

    private record ScanFilter(Optional<Predicate> kernelPredicate,
            java.util.function.Predicate<Map<String, String>> partitionPredicate) {
    }

    private record FileSchema(boolean mapped, Set<String> varbinaryPartitions) {
    }

    private FileSchema fileSchema(Snapshot snapshot) {
        var fields = DeltaLakePartitionValues.fields(snapshot);
        Set<String> varbinaryPartitions = mapVarbinary ? fields.stream()
                .filter(field -> field.getDataType() instanceof BinaryType).map(field -> field.getName())
                .collect(Collectors.toUnmodifiableSet()) : Set.of();
        return new FileSchema(DeltaLakeSchemaBuilder.hasColumnMapping(snapshot), varbinaryPartitions);
    }

    private DeltaLakeStatementScope.FileCount knownFileCount(ConnectorSession session, DeltaLakeTableHandle handle,
            Snapshot snapshot) {
        DeltaLakeStatementScope.FileCount count = DeltaLakeStatementScope.fileCount(session, handle);
        OptionalLong checksum = DeltaKernelCompat.fileCount(snapshot);
        if (checksum.isPresent()) {
            count.value = checksum.getAsLong();
        } else if (count.value < 0) {
            statistics.cachedFileCount(session, handle).ifPresent(files -> count.value = files);
        }
        return count;
    }

    private DeltaLakeScanMetrics newScanMetrics(ConnectorSession session, DeltaLakeTableHandle handle,
            Snapshot snapshot) {
        return new DeltaLakeScanMetrics(handle, knownFileCount(session, handle, snapshot),
                statistics.fileCountObserver(session, handle, runtime));
    }

    @Override
    public long streamingSplitEstimate(ConnectorSession session, ConnectorTableHandle handle,
            Optional<ConnectorExpression> filter, boolean countPushdown) {
        streamingCount = false;
        // A target needs the complete candidate map. For sources, asynchronous split producers
        // updating contains_native_parquet can clobber the shared Thrift isset bit for strict_mode.
        if (DeltaLakeStatementScope.isDeleteStatement(session)
                || ((DeltaLakeTableHandle) handle).hasRewriteScope()) {
            return -1;
        }
        DeltaLakeSystemTable systemTable = ((DeltaLakeTableHandle) handle).kind().systemTable;
        if (systemTable != null) {
            streamingCount = countPushdown && filter.isEmpty();
            return systemTable.streamingSplitEstimate(session);
        }
        String enabled = session.getProperty("enable_external_table_batch_mode", String.class);
        if (enabled != null && !Boolean.parseBoolean(enabled)) {
            return -1;
        }
        String configured = session.getProperty("num_files_in_batch_mode", String.class);
        long threshold = configured == null ? 10000 : Long.parseLong(configured);
        return runtime.execute(() -> {
            DeltaLakeTableHandle delta = (DeltaLakeTableHandle) handle;
            Snapshot snapshot = delta.snapshot(runtime);
            long files = knownFileCount(session, delta, snapshot).value;
            // Old writers may not produce a checksum. Unknown size streams conservatively instead
            // of enumerating AddFiles or waiting for statistics merely to choose a scheduling mode.
            if (files >= 0 && files < threshold) {
                return -1L;
            }
            streamingCount = countPushdown && filter.isEmpty();
            return files >= 0 ? files : threshold;
        });
    }

    @Override
    public ConnectorSplitSource streamSplits(ConnectorSession session, ConnectorScanRequest request) {
        planningReuseHit = false;
        request.getScanContext().checkCancelled();
        DeltaLakeTableHandle handle = (DeltaLakeTableHandle) request.getTableHandle();
        DeltaLakeStatementScope.recordRead(session, handle, runtime);
        if (classifyDeleteScan(session, handle, request) != null) {
            throw new DorisConnectorException("Delta row change requires a complete target scan before planning "
                    + "the sink");
        }
        if (handle.kind().systemTable != null) {
            return runtime.execute(() -> handle.kind().systemTable.streamSplits(
                    session, runtime, handle, request, streamingCount || request.isCountPushdown()));
        }
        return runtime.execute(() -> new StreamingSource(session, request));
    }

    private final class StreamingSource implements ConnectorSplitSource {
        private final ConnectorSession session;
        private final DeltaLakeTableHandle handle;
        private final Snapshot snapshot;
        private final ZoneId zone;
        private final ScanFilter filter;
        private final long targetSize;
        private final FileSchema fileSchema;
        private final boolean countPushdown;
        private final ConnectorScanContext scanContext;
        private final boolean partitionsPrunedToEmpty;
        private final DeltaLakeScanMetrics metrics;
        private CloseableIterator<Row> files;
        private DeltaLakeScanRange file;
        private DeltaLakeScanRange buffered;
        private long offset;
        private boolean countChecked;
        private boolean countOnly;
        private boolean closed;

        private StreamingSource(ConnectorSession session, ConnectorScanRequest request) {
            this.session = session;
            handle = (DeltaLakeTableHandle) request.getTableHandle();
            snapshot = handle.snapshot(runtime);
            zone = DeltaLakePartitionValues.sessionZone(session);
            filter = scanFilter(zone, snapshot, request);
            targetSize = targetSplitSize(session);
            fileSchema = fileSchema(snapshot);
            scanContext = request.getScanContext();
            partitionsPrunedToEmpty = request.isPartitionsPrunedToEmpty();
            countPushdown = streamingCount && request.getFilter().isEmpty()
                    && request.getRequiredPartitions().isEmpty();
            metrics = newScanMetrics(session, handle, snapshot);
            scanMetrics = null;
        }

        @Override
        public boolean hasNext() {
            if (closed) {
                return false;
            }
            try {
                scanContext.checkCancelled();
                if (Thread.currentThread().isInterrupted()) {
                    throw new DorisConnectorException("Delta split planning interrupted for " + handle.getPath());
                }
                if (buffered != null) {
                    return true;
                }
                return runtime.execute(() -> {
                    if (partitionsPrunedToEmpty) {
                        metrics.complete();
                        close();
                        return false;
                    }
                    if (countPushdown && !countChecked) {
                        countChecked = true;
                        CountSummary summary = countSummary(session, handle);
                        countOnly = summary.count.isPresent();
                        if (countOnly) {
                            metrics.count(summary.files, summary.partitions);
                        }
                        if (countOnly && summary.first != null) {
                            buffered = summary.first.withRowCount(summary.count.getAsLong());
                            return true;
                        }
                    }
                    if (countOnly) {
                        metrics.complete();
                        close();
                        return false;
                    }
                    if (files == null) {
                        files = DeltaLakeScanFiles.open(snapshot, metrics.engine(runtime.engine(handle.reference())),
                                false, filter.kernelPredicate());
                    }
                    while (file == null || offset == file.getFileSize()) {
                        scanContext.checkCancelled();
                        if (!files.hasNext()) {
                            metrics.complete();
                            close();
                            return false;
                        }
                        Row row = files.next();
                        Map<String, String> partitions = DeltaLakePartitionValues.normalize(
                                snapshot, DeltaKernelCompat.partitionValues(row), zone);
                        if (!filter.partitionPredicate().test(partitions)) {
                            continue;
                        }
                        file = fileRange(row, handle, partitions, targetSize, fileSchema);
                        metrics.file(file.getPartitionValues());
                        offset = 0;
                    }
                    long length = Math.min(targetSize, file.getFileSize() - offset);
                    buffered = file.withByteRange(offset, length);
                    offset += length;
                    return true;
                });
            } catch (RuntimeException | Error e) {
                try {
                    close();
                } catch (RuntimeException closeFailure) {
                    e.addSuppressed(closeFailure);
                }
                throw e;
            }
        }

        @Override
        public ConnectorScanRange next() {
            if (!hasNext()) {
                throw new NoSuchElementException();
            }
            ConnectorScanRange result = buffered;
            buffered = null;
            metrics.split();
            return result;
        }

        @Override
        public void close() {
            if (closed) {
                return;
            }
            closed = true;
            buffered = null;
            file = null;
            try {
                if (files != null) {
                    runtime.execute(() -> {
                        files.close();
                        return null;
                    });
                }
            } finally {
                scanMetrics = metrics.result();
            }
        }
    }

    private DeltaLakeDeleteScan classifyDeleteScan(ConnectorSession session, DeltaLakeTableHandle handle,
            ConnectorScanRequest request) {
        DeltaLakeDeleteScan scan = DeltaLakeStatementScope.deleteScan(session, handle, runtime);
        if (!request.getColumns().contains(DeltaLakeDeleteScan.Locator.INSTANCE)) {
            if (scan != null) {
                scan.recordAdditionalRead();
            }
            return null;
        }
        if (scan == null || request.isCountPushdown() || request.isAggregatePushdown()) {
            throw new DorisConnectorException("Delta row change requires a pinned, non-aggregate target scan");
        }
        scan.verify(session, handle, handle.getVersion());
        return scan;
    }

    @Override
    public List<ConnectorScanRange> planScan(ConnectorSession session, ConnectorScanRequest request) {
        scanMetrics = null;
        planningReuseHit = false;
        return runtime.execute(() -> {
            DeltaLakeScanPlanMemo.checkCancelled(request.getScanContext());
            DeltaLakeTableHandle handle = (DeltaLakeTableHandle) request.getTableHandle();
            DeltaLakeStatementScope.recordRead(session, handle, runtime);
            DeltaLakeDeleteScan target = classifyDeleteScan(session, handle, request);
            if (handle.kind().systemTable != null) {
                return handle.kind().systemTable.planScan(session, runtime, handle, request);
            }
            Snapshot snapshot = handle.snapshot(runtime);
            // The planning memo deliberately ignores projection and rewrite file scopes.
            if (target != null || handle.hasRewriteScope()
                    || session == null || !session.isExternalScanTaskReuseEnabled()) {
                return planScanInternal(session, request, handle, snapshot, target).ranges();
            }
            String namespace = DeltaLakeScanPlanMemo.NAMESPACE + ":" + session.getCatalogId()
                    + ":" + session.getQueryId();
            DeltaLakeScanPlanMemo memo = session.getStatementScope().computeIfAbsentForPlanning(
                    namespace, DeltaLakeScanPlanMemo::new);
            DeltaLakeScanPlanMemo.Outcome outcome = memo.get(
                    DeltaLakeScanPlanMemo.Key.of(session, request, targetSplitSize(session)), request.getScanContext(),
                    () -> planScanInternal(session, request, handle, snapshot, null));
            planningReuseHit = outcome.reused();
            scanMetrics = outcome.plan().metrics();
            return outcome.plan().ranges();
        });
    }

    private DeltaLakeScanPlanMemo.Plan planScanInternal(ConnectorSession session, ConnectorScanRequest request,
            DeltaLakeTableHandle handle, Snapshot snapshot, DeltaLakeDeleteScan target) {
        DeltaLakeScanMetrics metrics = newScanMetrics(session, handle, snapshot);
        try {
            DeltaLakeDeleteScan.Files files = target == null ? null : target.beginFiles();
            List<ConnectorScanRange> ranges = planRanges(session, request, handle, snapshot, metrics, files);
            DeltaLakeScanPlanMemo.checkCancelled(request.getScanContext());
            if (files != null) {
                files.finish(request.getFilter().map(expression -> new DeltaLakeMetadataDelete(
                        snapshot, DeltaLakePartitionValues.sessionZone(session), expression)).orElse(null));
            }
            metrics.complete();
            return new DeltaLakeScanPlanMemo.Plan(ranges, metrics.result());
        } catch (IOException e) {
            throw new DorisConnectorException("Failed to plan Delta scan files for " + handle.getPath(), e);
        } finally {
            scanMetrics = metrics.result();
        }
    }

    private List<ConnectorScanRange> planRanges(ConnectorSession session, ConnectorScanRequest request,
            DeltaLakeTableHandle handle, Snapshot snapshot, DeltaLakeScanMetrics metrics,
            DeltaLakeDeleteScan.Files targets) throws IOException {
        if (request.isPartitionsPrunedToEmpty()) {
            return Collections.emptyList();
        }
        long targetSize = targetSplitSize(session);
        if (!handle.hasRewriteScope() && request.isCountPushdown() && request.getFilter().isEmpty()
                && request.getRequiredPartitions().isEmpty()) {
            CountSummary summary = countSummary(session, handle);
            if (summary.count.isPresent()) {
                metrics.count(summary.files, summary.partitions);
                if (summary.first == null) {
                    return Collections.emptyList();
                }
                metrics.split();
                return Collections.singletonList(summary.first.withRowCount(summary.count.getAsLong()));
            }
        }
        List<ConnectorScanRange> ranges = new ArrayList<>();
        FileSchema fileSchema = fileSchema(snapshot);
        ZoneId zone = DeltaLakePartitionValues.sessionZone(session);
        ScanFilter filter = scanFilter(zone, snapshot, request);
        Set<String> rewriteScope = handle.hasRewriteScope() ? handle.rewriteFileScope() : null;
        DeltaKernelCompat.RowTrackingColumns rewriteTracking = handle.rewriteRowTracking()
                ? DeltaKernelCompat.rowTrackingColumns(snapshot) : null;
        // The rewrite driver has already selected the files for each group. Avoid a full
        // snapshot replay per INSERT. Keep Kernel filtering on scans with additional predicates.
        if (rewriteScope != null && targets == null && filter.kernelPredicate().isEmpty()) {
            var sources = optimizeSources(session, snapshot);
            if (!sources.isEmpty()) {
                for (String rawPath : rewriteScope) {
                    DeltaLakeScanPlanMemo.checkCancelled(request.getScanContext());
                    var source = plannedSource(sources, rawPath);
                    var partitions = DeltaLakePartitionValues.normalize(
                            snapshot, source.physicalPartitionValues(), zone);
                    if (!filter.partitionPredicate().test(partitions)) {
                        continue;
                    }
                    String path = DeltaKernelCompat.dataPath(handle.getPath(), rawPath);
                    var file = FileStatus.of(path, source.sizeBytes(), source.modificationTime());
                    var descriptor = fileDescriptor(fileSchema, source.scanVector(handle.getPath()));
                    if (rewriteTracking != null) {
                        setTracking(descriptor, rawPath, source.baseRowId().orElseThrow(), rewriteTracking);
                    }
                    var range = new DeltaLakeScanRange(normalizedPath(file), 0, file.getSize(), file.getSize(),
                            file.getModificationTime(), targetSize, partitions, descriptor,
                            fileSchema.varbinaryPartitions());
                    addSplits(request, metrics, ranges, partitions, range, targetSize);
                }
                return ranges;
            }
        }
        Engine engine = metrics.engine(runtime.engine(handle.reference()));
        DeltaLakeScanFiles.forEach(snapshot, engine, targets != null || rewriteTracking != null,
                filter.kernelPredicate(), row -> {
                    DeltaLakeScanPlanMemo.checkCancelled(request.getScanContext());
                    if (rewriteScope != null && !rewriteScope.contains(DeltaKernelCompat.originalFilePath(row))) {
                        return;
                    }
                    Map<String, String> partitions = DeltaLakePartitionValues.normalize(
                            snapshot, DeltaKernelCompat.partitionValues(row), zone);
                    if (!filter.partitionPredicate().test(partitions)) {
                        return;
                    }
                    DeltaLakeScanRange file = fileRange(row, handle, partitions, targetSize, fileSchema,
                            targets, rewriteTracking);
                    addSplits(request, metrics, ranges, partitions, file, targetSize);
                });
        return ranges;
    }

    private static Map<String, DeltaKernelCompat.OptimizeSourceFile> optimizeSources(
            ConnectorSession session, Snapshot snapshot) {
        if (session != null
                && session.getCurrentTransaction().orElse(null) instanceof DeltaLakeConnectorTransaction tx) {
            return tx.optimizeSources(snapshot);
        }
        return Map.of();
    }

    private static DeltaKernelCompat.OptimizeSourceFile plannedSource(
            Map<String, DeltaKernelCompat.OptimizeSourceFile> sources, String rawPath) {
        var file = sources.get(rawPath);
        if (file == null) {
            throw new DorisConnectorException("File is outside the pinned Delta OPTIMIZE plan: " + rawPath);
        }
        return file;
    }

    private static void addSplits(ConnectorScanRequest request, DeltaLakeScanMetrics metrics,
            List<ConnectorScanRange> ranges, Map<String, String> partitions, DeltaLakeScanRange file, long targetSize) {
        metrics.file(partitions);
        for (long offset = 0; offset < file.getFileSize();) {
            DeltaLakeScanPlanMemo.checkCancelled(request.getScanContext());
            long length = Math.min(targetSize, file.getFileSize() - offset);
            ranges.add(file.withByteRange(offset, length));
            metrics.split();
            offset += length;
        }
    }

    private DeltaLakeScanRange fileRange(Row row, DeltaLakeTableHandle handle,
            Map<String, String> partitions, long targetSize, FileSchema fileSchema) {
        return fileRange(row, handle, partitions, targetSize, fileSchema, null, null);
    }

    private DeltaLakeScanRange fileRange(Row row, DeltaLakeTableHandle handle,
            Map<String, String> partitions, long targetSize, FileSchema fileSchema,
            DeltaLakeDeleteScan.Files targets, DeltaKernelCompat.RowTrackingColumns rewriteTracking) {
        FileStatus file = DeltaKernelCompat.fileStatus(row);
        String path = normalizedPath(file);
        var descriptor = fileDescriptor(fileSchema, DeltaKernelCompat.deletionVector(row, handle.getPath()));
        if (targets != null) {
            targets.add(row, descriptor, path, file.getSize(), partitions);
        } else if (rewriteTracking != null) {
            String rawPath = DeltaKernelCompat.originalFilePath(row);
            var tracking = DeltaKernelCompat.optimizeFileTracking(row)
                    .orElseThrow(() -> new DorisConnectorException(
                            "Missing Delta row tracking metadata for OPTIMIZE source file: " + rawPath));
            setTracking(descriptor, rawPath, tracking.baseRowId(), rewriteTracking);
        }
        return new DeltaLakeScanRange(path, 0, file.getSize(), file.getSize(), file.getModificationTime(),
                targetSize, partitions, descriptor, fileSchema.varbinaryPartitions());
    }

    private String normalizedPath(FileStatus file) {
        if (file.getSize() <= 0) {
            throw new DorisConnectorException("Invalid Delta Parquet file size for " + file.getPath());
        }
        return runtime.storageContext.getStorageContext().normalizeStorageUri(file.getPath());
    }

    private TDeltaLakeFileDesc fileDescriptor(FileSchema fileSchema, Optional<TDeltaLakeDeletionVectorDesc> vector) {
        TDeltaLakeFileDesc descriptor = new TDeltaLakeFileDesc();
        if (fileSchema.mapped()) {
            descriptor.setSchemaId(DeltaLakeSchemaBuilder.FILE_SCHEMA_ID);
        }
        vector.ifPresent(dv -> {
            if (dv.isSetPath()) {
                dv.setPath(runtime.storageContext.getStorageContext().normalizeStorageUri(dv.getPath()));
            }
            descriptor.setDeletionVector(dv);
        });
        return descriptor;
    }

    private static void setTracking(TDeltaLakeFileDesc descriptor, String rawPath, long baseRowId,
            DeltaKernelCompat.RowTrackingColumns tracking) {
        descriptor.setOriginalFilePath(rawPath);
        descriptor.setBaseRowId(baseRowId);
        descriptor.setMaterializedRowIdColumnName(tracking.id());
    }

    private ScanFilter scanFilter(ZoneId zone, Snapshot snapshot, ConnectorScanRequest request) {
        Set<String> required = new HashSet<>(request.getRequiredPartitions());
        java.util.function.Predicate<Map<String, String>> selected = values -> required.isEmpty()
                || required.contains(DeltaLakePartitionValues.partitionName(values));
        if (request.getFilter().isEmpty()) {
            return new ScanFilter(Optional.empty(), selected);
        }
        ConnectorExpression expression = request.getFilter().get();
        DeltaLakePredicateConverter converter = new DeltaLakePredicateConverter(snapshot.getSchema(), zone,
                snapshot.getPartitionColumnNames(), runtime.partitionColumnsToNormalize(snapshot));
        return new ScanFilter(converter.convert(expression),
                converter.normalizedPartitionFilter(expression, runtime.engine).map(selected::and).orElse(selected));
    }

    @Override
    public boolean canServeMetadataOnlyCount(ConnectorSession session, ConnectorTableHandle handle,
            Optional<ConnectorExpression> filter) {
        DeltaLakeTableHandle delta = (DeltaLakeTableHandle) handle;
        DeltaLakeStatementScope.recordRead(session, delta, runtime);
        DeltaLakeDeleteScan scan = DeltaLakeStatementScope.deleteScan(session, delta, runtime);
        if (scan != null) {
            scan.recordAdditionalRead();
        }
        return delta.kind() == DeltaLakeTableKind.DATA && !delta.hasRewriteScope() && filter.isEmpty()
                && runtime.execute(() -> countSummary(session, delta).count.isPresent());
    }

    private CountSummary countSummary(ConnectorSession session, DeltaLakeTableHandle handle) {
        DeltaLakeStatementScope.FileCount observedCount = DeltaLakeStatementScope.fileCount(session, handle);
        ZoneId zone = DeltaLakePartitionValues.sessionZone(session);
        return ConnectorStatementScopes.resolveInStatement(session, "deltalake.count", handle.getDatabase(),
                handle.getTable() + ":" + handle.getSnapshotTableId() + ":" + handle.getVersion() + ":" + zone.getId(),
                () -> runtime.execute(() -> {
                    Snapshot snapshot = handle.snapshot(runtime);
                    boolean partitioned = !snapshot.getPartitionColumnNames().isEmpty();
                    DeltaLakeRowCount count = new DeltaLakeRowCount();
                    long[] fileCount = {0};
                    Set<Map<String, String>> partitions = new HashSet<>();
                    DeltaLakeScanRange[] first = {null};
                    LongConsumer fileCountObserver = statistics.fileCountObserver(session, handle, runtime);
                    DeltaLakeScanFiles.forEach(snapshot, runtime.engine(handle.reference()), true, row -> {
                        fileCount[0]++;
                        Map<String, String> values = partitioned ? DeltaLakePartitionValues.normalize(
                                snapshot, DeltaKernelCompat.partitionValues(row), zone) : Collections.emptyMap();
                        if (!values.isEmpty()) {
                            partitions.add(values);
                        }
                        if (first[0] == null) {
                            first[0] = fileRange(row, handle, values, targetSplitSize(session), fileSchema(snapshot));
                        }
                        count.add(row);
                    });
                    observedCount.value = fileCount[0];
                    fileCountObserver.accept(fileCount[0]);
                    return new CountSummary(count.value(), first[0],
                            fileCount[0], partitions.size());
                }));
    }

    private static final class CountSummary {
        private final OptionalLong count;
        private final DeltaLakeScanRange first;
        private final long files;
        private final long partitions;

        private CountSummary(OptionalLong count, DeltaLakeScanRange first, long files, long partitions) {
            this.count = count;
            this.first = first;
            this.files = files;
            this.partitions = partitions;
        }
    }

    @Override
    public Optional<List<String>> getPathPartitionKeys(ConnectorSession session, ConnectorTableHandle handle) {
        var delta = (DeltaLakeTableHandle) handle;
        // The initial lookup precedes MVCC pinning. Let the property path bind @incr first.
        // Final slot classification uses the pinned window, which can span partition layouts.
        if (delta.kind() == DeltaLakeTableKind.CHANGES && !delta.hasCdfRange()) {
            return Optional.empty();
        }
        if (delta.kind().systemTable != null && delta.kind() != DeltaLakeTableKind.CHANGES) {
            return Optional.of(List.of());
        }
        return Optional.of(runtime.execute(() -> pathPartitionKeys(session, delta, delta.snapshot(runtime))));
    }

    private List<String> pathPartitionKeys(ConnectorSession session, DeltaLakeTableHandle delta, Snapshot snapshot) {
        // Column mapping allows a comma in a single logical name. Preserve it for both data and CDF.
        return delta.kind() == DeltaLakeTableKind.CHANGES
                ? delta.cdf().scanWindow(session, runtime, delta, snapshot).partitionColumns()
                : DeltaLakePartitionValues.fields(snapshot).stream().map(field -> field.getName()).toList();
    }

    @Override
    public Map<String, String> getScanNodeProperties(ConnectorSession session, ConnectorTableHandle handle,
            List<ConnectorColumnHandle> columns, Optional<ConnectorExpression> filter) {
        return runtime.execute(() -> {
            DeltaLakeTableHandle delta = (DeltaLakeTableHandle) handle;
            if (delta.kind().systemTable != null && delta.kind() != DeltaLakeTableKind.CHANGES) {
                String name = delta.kind().systemTable.name();
                return Map.of(ScanNodePropertyKeys.FILE_FORMAT_TYPE, "parquet",
                        ScanNodePropertyKeys.REQUIRED_CURRENT_BACKEND_SEMANTICS, "Native Delta Lake " + name + " reads",
                        "deltalake.system_table", name,
                        "deltalake.snapshot_version", String.valueOf(delta.getVersion()));
            }
            Snapshot snapshot = delta.snapshot(runtime);
            Map<String, String> properties = new HashMap<>();
            if (DeltaLakeStatementScope.isDeleteStatement(session)) {
                if (!columns.contains(DeltaLakeDeleteScan.Locator.INSTANCE)) {
                    // Sources only read projected fields. Keep their full nested schemas and physical names.
                    // The target is checked in full by validateDelete because CoW can rewrite every column.
                    var projected = new HashSet<>(columns);
                    DeltaKernelCompat.validateGlobalRowIdNames(new StructType(snapshot.getSchema().fields().stream()
                            .filter(field -> projected.contains(new NamedColumnHandle(field.getName())))
                            .toList()));
                }
                properties.put(DELETE_READ, "true");
            }
            if (delta.hasRewriteScope()) {
                properties.put(REWRITE_READ, "true");
                if (delta.rewriteRowTracking()) {
                    var trackingCols = DeltaKernelCompat.rowTrackingColumns(snapshot);
                    properties.put(REWRITE_VERSION_COL_KEY, trackingCols.version());
                    Set<String> scope = delta.rewriteFileScope();
                    var sources = optimizeSources(session, snapshot);
                    if (!sources.isEmpty()) {
                        for (String rawPath : scope) {
                            var file = plannedSource(sources, rawPath);
                            properties.put(REWRITE_DEFAULT_VERSION_PREFIX + rawPath,
                                    Long.toString(file.defaultRowCommitVersion().orElseThrow()));
                        }
                    } else {
                        readTrackingVersions(delta, snapshot, scope, properties);
                    }
                }
            }
            properties.put(ScanNodePropertyKeys.FILE_FORMAT_TYPE, "parquet");
            properties.put("deltalake.snapshot_version", String.valueOf(snapshot.getVersion()));
            if (delta.kind() == DeltaLakeTableKind.CHANGES) {
                properties.put("deltalake.cdf.start_version", Long.toString(delta.cdf().start()));
                properties.put("deltalake.system_table", "changes");
            } else {
                long files = knownFileCount(session, delta, snapshot).value;
                properties.put("deltalake.total_files", files < 0 ? "unknown" : Long.toString(files));
            }
            TDeltaLakeColumnMappingMode mode = DeltaLakeSchemaBuilder.columnMappingMode(snapshot);
            if (mode != TDeltaLakeColumnMappingMode.NONE) {
                properties.put(SCHEMA_MAPPING, DeltaLakeSchemaBuilder.encodeMapping(snapshot.getSchema(), mode));
            }
            properties.put(ScanNodePropertyKeys.REQUIRED_CURRENT_BACKEND_SEMANTICS, "Native Delta Lake reads");
            DeltaLakePartitionValues.partitionKeysCsv(pathPartitionKeys(session, delta, snapshot))
                    .ifPresent(keys -> properties.put(ScanNodePropertyKeys.PATH_PARTITION_KEYS, keys));
            runtime.backendProperties(delta.reference())
                    .forEach((key, value) -> properties.put(ScanNodePropertyKeys.LOCATION_PREFIX + key, value));
            return properties;
        });
    }

    private void readTrackingVersions(DeltaLakeTableHandle delta, Snapshot snapshot, Set<String> scope,
            Map<String, String> properties) {
        try {
            DeltaLakeScanFiles.forEach(snapshot, runtime.engine(delta.reference()), true,
                    Optional.empty(), row -> {
                        String rawPath = DeltaKernelCompat.originalFilePath(row);
                        if (!scope.contains(rawPath)) {
                            return;
                        }
                        var tracking = DeltaKernelCompat.optimizeFileTracking(row)
                                .orElseThrow(() -> new DorisConnectorException(
                                        "Missing Delta row tracking metadata for OPTIMIZE source file: "
                                                + rawPath));
                        properties.put(REWRITE_DEFAULT_VERSION_PREFIX + rawPath,
                                Long.toString(tracking.defaultRowCommitVersion()));
                    });
        } catch (IOException e) {
            throw new DorisConnectorException(
                    "Failed to inspect Delta OPTIMIZE row tracking files for " + delta.getPath(), e);
        }
    }

    @Override
    public void populateScanLevelParams(TFileScanRangeParams params, Map<String, String> properties) {
        DeltaLakeSchemaBuilder.applyMapping(params, properties.get(SCHEMA_MAPPING));
        if (properties.containsKey(DELETE_READ) || properties.containsKey(REWRITE_READ)) {
            params.setStrictMode(true);
        }
        if (properties.containsKey(REWRITE_VERSION_COL_KEY)) {
            params.putToProperties(REWRITE_VERSION_COL_KEY, properties.get(REWRITE_VERSION_COL_KEY));
            for (var entry : properties.entrySet()) {
                if (entry.getKey().startsWith(REWRITE_DEFAULT_VERSION_PREFIX)) {
                    params.putToProperties(entry.getKey(), entry.getValue());
                }
            }
        }
    }

    @Override
    public boolean supportsFileCache() {
        return true;
    }

    @Override
    public List<String> getDeleteFiles(TTableFormatFileDesc tableFormatParams) {
        if (tableFormatParams == null || !tableFormatParams.isSetDeltalakeParams()) {
            return List.of();
        }
        TDeltaLakeFileDesc delta = tableFormatParams.getDeltalakeParams();
        List<String> paths = new ArrayList<>(2);
        TDeltaLakeDeletionVectorDesc primary = delta.getDeletionVector();
        if (primary != null && primary.isSetPath()) {
            paths.add(primary.getPath());
        }
        if (delta.isSetCdf() && delta.getCdf().isSetBaseDeletionVector()) {
            String base = delta.getCdf().getBaseDeletionVector().getPath();
            if (base != null && !paths.contains(base)) {
                paths.add(base);
            }
        }
        return paths;
    }

    @Override
    public void appendExplainInfo(StringBuilder output, String prefix, Map<String, String> properties) {
        String systemTable = properties.get("deltalake.system_table");
        if (properties.containsKey("deltalake.cdf.start_version")) {
            output.append(prefix).append("Delta changes from version ")
                    .append(properties.get("deltalake.cdf.start_version")).append(" through version ")
                    .append(properties.get("deltalake.snapshot_version")).append('\n');
            return;
        }
        if (systemTable != null) {
            DeltaLakeSystemTable view = DeltaLakeTableKind.systemTableNamed(systemTable).orElseThrow().systemTable;
            output.append(prefix).append("Delta ").append(systemTable)
                    .append(view.supportsTimeTravel() ? " at version: " : " through version: ")
                    .append(properties.get("deltalake.snapshot_version")).append('\n');
            return;
        }
        output.append(prefix).append("Delta snapshot: ").append(properties.get("deltalake.snapshot_version"))
                .append('\n');
        DeltaLakeScanMetrics.Result result = scanMetrics;
        if (result == null) {
            // Streaming EXPLAIN must not eagerly enumerate the lazy source merely for diagnostics.
            output.append(prefix).append("Delta files: pending/")
                    .append(properties.get("deltalake.total_files"))
                    .append(", selected partitions: pending (streaming)\n");
        } else {
            result.explain(output, prefix);
        }
    }

    @Override
    public List<ConnectorScanProfile> collectScanProfiles(ConnectorSession session) {
        DeltaLakeScanMetrics.Result result = scanMetrics;
        return result == null ? Collections.emptyList() : Collections.singletonList(result.profile(planningReuseHit));
    }

    @Override
    public OptionalLong scannedPartitionCount(List<ConnectorScanRange> ranges) {
        return OptionalLong.of(ranges.stream().map(ConnectorScanRange::getPartitionValues)
                .filter(values -> !values.isEmpty()).distinct().count());
    }

    static long targetSplitSize(ConnectorSession session) {
        String value = session == null ? null : session.getProperty("file_split_size", String.class);
        long configured = value == null || value.isEmpty() ? 0 : Long.parseLong(value);
        return configured > 0 ? configured : DEFAULT_SPLIT_SIZE;
    }
}
