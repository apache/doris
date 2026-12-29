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

import org.apache.doris.connector.spi.ConnectorContext;
import org.apache.doris.connector.spi.ConnectorSession;
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.pushdown.ConnectorExpression;
import org.apache.doris.connector.spi.scan.ConnectorScanRange;
import org.apache.doris.connector.spi.scan.ConnectorScanRequest;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.globalindex.IndexedSplit;
import org.apache.paimon.index.pk.PrimaryKeyIndexDefinitions;
import org.apache.paimon.io.DataOutputViewStreamWrapper;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.table.BucketMode;
import org.apache.paimon.table.FallbackReadFileStoreTable;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.InnerTableScan;
import org.apache.paimon.table.source.RawFile;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.table.source.ScanMode;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.table.source.TableScan;
import org.apache.paimon.table.source.snapshot.SnapshotReader;
import org.apache.paimon.types.RowType;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Consumer;
import java.util.function.Supplier;
import java.util.stream.Collectors;

/** Plans one ordinary scan, from SDK split enumeration through per-split reader selection and range creation. */
final class PaimonNormalScanPlanner {
    // Diagnostic filters. IGNORE_JNI skips both SDK readers because they share the same transport.
    private static final String IGNORE_SPLIT_TYPE = "ignore_split_type";
    private static final String IGNORE_SPLIT_TYPE_JNI = "IGNORE_JNI";
    private static final String IGNORE_SPLIT_TYPE_NATIVE = "IGNORE_NATIVE";

    private final PaimonScanTableResolver tables;
    private final ConnectorContext context;
    private final PaimonRowScan rowScan;
    private final ConnectorSession session;
    private final ConnectorScanRequest request;
    private final Table table;
    private final PaimonTableHandle paimonHandle;
    private final PaimonScanProjection projection;
    private final PaimonNativeReadChecks nativeChecks;
    private final boolean audit;
    private final boolean forceJniScanner;
    private final boolean metadata;
    private final boolean countPushdown;
    private final boolean ignoreNative;
    private final boolean ignoreJni;
    private final String defaultFileFormat;
    private final long weightDenominator;

    PaimonNormalScanPlanner(PaimonScanTableResolver tables, ConnectorContext context,
            ConnectorSession session, ConnectorScanRequest request, Table table, boolean metadata) {
        this.tables = tables;
        this.context = context;
        this.session = session;
        this.request = request;
        this.table = table;
        this.paimonHandle = (PaimonTableHandle) request.getTableHandle();
        this.metadata = metadata;
        rowScan = new PaimonRowScan(tables, table, paimonHandle);
        Map<String, String> options = paimonHandle.getScanOptions();
        projection = new PaimonScanProjection(table.rowType(),
                PaimonScanProjection.planningColumns(table.rowType(), request.getColumns(), paimonHandle),
                request.getFilter(),
                PaimonScanParams.isOptionsPin(options));
        audit = "audit_log".equals(paimonHandle.getSysTableName());
        forceJniScanner = PaimonScanUtils.isForceJniScannerEnabled(session);
        nativeChecks = new PaimonNativeReadChecks(tables, table, paimonHandle, projection, forceJniScanner);
        // Metadata needs physical positions. Binlog can combine two physical rows into one update.
        countPushdown = request.isCountPushdown() && !metadata
                && request.getFilter().isEmpty() && !isIncrementalBinlogScan(paimonHandle, options);
        String ignore = resolveIgnoreSplitType(session);
        ignoreJni = IGNORE_SPLIT_TYPE_JNI.equals(ignore);
        ignoreNative = IGNORE_SPLIT_TYPE_NATIVE.equals(ignore);
        defaultFileFormat = table.options().getOrDefault(CoreOptions.FILE_FORMAT.key(), "parquet");
        weightDenominator = PaimonScanUtils.resolveSplitWeightDenominator(session);
    }

    List<ConnectorScanRange> buildRanges(List<Split> splits) {
        List<DataSplit> dataSplits = new ArrayList<>();
        List<Split> logicalSplits = new ArrayList<>();
        for (Split split : splits) {
            if (split instanceof DataSplit) {
                dataSplits.add((DataSplit) split);
            } else {
                logicalSplits.add(split);
            }
        }
        PaimonReaderSelector readers = readerSelector();
        List<ConnectorScanRange> ranges = new ArrayList<>();
        for (Split split : logicalSplits) {
            addLogicalRange(split, readers, ranges);
        }
        // Native split sizing needs the total size across all raw files in this scan.
        addDataRanges(dataSplits, readers, ranges);
        return ranges;
    }

    private final Supplier<PaimonReaderSelector> selector = com.google.common.base.Suppliers.memoize(
            this::createReaderSelector);

    /** Every possible split must support lookup before the optimizer removes columns. */
    boolean canFetchTopNColumnsByRowId() {
        if (ignoreNative || ignoreJni || projection.needsNanosecondReader
                || (context != null && context.isDebugPointEnabled("PaimonScan.testRustReader."
                        + context.getCatalogName()))) {
            return false;
        }
        FileStoreTable source = (FileStoreTable) table;
        // A position in one file cannot locate arbitrary data-evolution columns. The native BLOB
        // planner proves that a single Parquet anchor and its companion packs cover the same rows.
        boolean evolution = source.coreOptions().dataEvolutionEnabled();
        if (evolution && !nativeChecks.nativeBlob) {
            return false;
        }
        // A pushed predicate can introduce IndexedSplits even if an unfiltered PK scan is entirely raw.
        if (source.coreOptions().globalIndexEnabled() && !source.primaryKeys().isEmpty()
                && PrimaryKeyIndexDefinitions.create(source.schema()).definitions().stream()
                        .anyMatch(definition -> definition.family().isScalar())) {
            return false;
        }
        PaimonReaderSelector readers = readerSelector();
        List<Predicate> predicates = tables.predicates(session, table, paimonHandle, request.getFilter());
        boolean reuse = PaimonScanTableResolver.canReuseScan(session, paimonHandle);
        TopNKey key = reuse ? topNKey(predicates) : null;
        PlannedSplits previous = reuse ? topNSplits().get(key) : null;
        // TODO: Reuse the enumeration after a rejected probe when the ordinary scan has the same
        // projection, predicates and limit/aggregate semantics. A rejected scan keeps all its columns.
        List<PaimonMetricRegistry> metrics = new ArrayList<>();
        List<Split> splits = previous == null ? planTableSplits(predicates, metrics::add) : previous.splits();
        PaimonBlobScanPlanner blobPlanner = evolution ? createBlobPlanner(source, storageToken()) : null;
        for (Split split : splits) {
            if (!(split instanceof DataSplit planned)) {
                return false;
            }
            DataSplit data = normalizeDataSplit(planned);
            if (blobPlanner != null) {
                // Probe one range per anchor. Final scan sizing can subdivide the same anchor.
                if (planBlobRanges(blobPlanner, data, Collections.emptyMap(), -1)
                        .filter(ranges -> !ranges.isEmpty()).isEmpty()) {
                    return false;
                }
                continue;
            }
            Optional<List<RawFile>> files = data.convertToRawFiles();
            if (PaimonRowLookup.forSplit(readers.select(planned, data, files), files) == PaimonRowLookup.NONE) {
                return false;
            }
        }
        if (splits.isEmpty()) {
            return false;
        }
        if (reuse && previous == null) {
            topNSplits().putIfAbsent(key, new PlannedSplits(List.copyOf(splits), List.copyOf(metrics)));
        }
        return true;
    }

    PaimonReaderSelector readerSelector() {
        return selector.get();
    }

    private PaimonReaderSelector createReaderSelector() {
        PaimonRustReadChecks rust = rustChecks();
        // Keep Rust regression coverage scoped to the fixture catalog. Footer aggregates stay native.
        boolean testRustReader = rust != null && !request.isAggregatePushdown() && context != null
                && context.isDebugPointEnabled("PaimonScan.testRustReader." + context.getCatalogName());
        return new PaimonReaderSelector(projection, nativeChecks, rust, forceJniScanner,
                audit, testRustReader, metadata && !ignoreJni);
    }

    private PaimonRustReadChecks rustChecks() {
        boolean rustEnabled = PaimonRustReadChecks.isEnabled(session,
                request.allBackendsSupport(PaimonRustReadChecks.BACKEND_CAPABILITY));
        // Rust cannot return BLOB or physical metadata columns.
        if (!rustEnabled || nativeChecks.tolerateFileErrors || projection.hasBlob || metadata) {
            return null;
        }
        FileStoreTable source = tables.rustSource(table, paimonHandle);
        if (source == null) {
            return null;
        }
        Map<String, String> options = paimonHandle.getScanOptions();
        boolean incremental = options.containsKey("incremental-between")
                || options.containsKey("incremental-between-timestamp");
        return new PaimonRustReadChecks(source,
                PaimonScanUtils.rustStorageProperties(context),
                PaimonScanUtils.usesFallbackRead(table, paimonHandle), incremental,
                !projection.variantFieldIds.isEmpty(),
                projection.projected.length > 0 ? projection.readFieldIds : Collections.emptySet());
    }

    // A positive probe can share its raw file enumeration with the narrower first phase.
    // Keep it only during planning. Reader selection and range construction still run on the final request.
    private record TopNKey(PaimonScanTableResolver.PaimonTableResolutionKey table,
            List<Predicate> predicates, Set<String> columns) {
    }

    private record PlannedSplits(List<Split> splits, List<PaimonMetricRegistry> metrics) {
    }

    private Map<TopNKey, PlannedSplits> topNSplits() {
        String key = PaimonScanUtils.SCAN_REUSE_NAMESPACE + ":topn:"
                + session.getCatalogId() + ":" + session.getQueryId();
        return session.getStatementScope().computeIfAbsentForPlanning(key, ConcurrentHashMap::new);
    }

    private TopNKey topNKey(List<Predicate> predicates) {
        return new TopNKey(new PaimonScanTableResolver.PaimonTableResolutionKey(
                paimonHandle, tables.effectiveScanOptions(paimonHandle)), List.copyOf(predicates),
                Set.copyOf(projection.projectedNames));
    }

    List<Split> planTableSplits(Consumer<PaimonMetricRegistry> collectMetrics) {
        List<Predicate> predicates = tables.predicates(session, table, paimonHandle, request.getFilter());
        if (!paimonHandle.getTopnLazyColumns().isEmpty() && !request.isAggregatePushdown()
                && request.getLimit() <= 0 && PaimonScanTableResolver.canReuseScan(session, paimonHandle)) {
            PlannedSplits planned = topNSplits().get(topNKey(predicates));
            if (planned != null) {
                planned.metrics().forEach(collectMetrics);
                return planned.splits();
            }
        }
        return planTableSplits(predicates, collectMetrics);
    }

    private List<Split> planTableSplits(List<Predicate> predicates,
            Consumer<PaimonMetricRegistry> collectMetrics) {
        Map<String, String> options = paimonHandle.getScanOptions();
        Optional<ConnectorExpression> filter = request.getFilter();
        // Do not prune by row count when a later filter or reader selection can discard those rows.
        long limit = request.getLimit();
        Optional<Long> fileCreationTime = PaimonScanParams.isOptionsPin(options)
                ? PaimonScanParams.getPinnedFileCreationTime(options) : Optional.empty();
        ReadBuilder readBuilder = readBuilder(table, predicates);
        if (limit > 0 && limit <= Integer.MAX_VALUE
                && filter.isEmpty() && fileCreationTime.isEmpty() && !nativeChecks.tolerateFileErrors
                && !ignoreJni && !ignoreNative && !PaimonScanUtils.usesFallbackRead(table, paimonHandle)
                && table instanceof FileStoreTable && table.primaryKeys().isEmpty()) {
            // Only append-only FileStore manifests count final output rows: format tables count
            // files, while primary-key metadata may count deletes that its reader later removes.
            readBuilder.withLimit((int) limit);
        }
        List<Split> splits = fileCreationTime.isPresent()
                ? planFileCreationTimeSplits(predicates, fileCreationTime.get())
                : planSplits(readBuilder, collectMetrics);
        if (splits.stream().anyMatch(split -> PaimonRowScan.indexedRowSplit(split)
                && !rowScan.splitSource(split).primaryKeys().isEmpty()
                && (!(split instanceof IndexedSplit indexed)
                        || readerSelector().select(indexed, PaimonRowScan.normalizePrimaryKeySplit(indexed.dataSplit()))
                                != PaimonReaderSelector.Reader.RUST))) {
            // Only Rust can consume the indexed Row positions. Replan a pinned KV read for Java.
            Table unindexed = tables.withSchemaHistoryAuthentication(rowScan::withoutRowIndex);
            splits = planSplits(readBuilder(unindexed, predicates), collectMetrics);
        }
        rowScan.validateRowLayouts(splits);
        return splits;
    }

    private ReadBuilder readBuilder(Table source, List<Predicate> predicates) {
        ReadBuilder readBuilder = source.newReadBuilder();
        if (!predicates.isEmpty()) {
            readBuilder.withFilter(predicates);
        }
        if (projection.projected.length > 0) {
            readBuilder.withProjection(projection.projected);
        }
        return readBuilder;
    }

    private List<Split> planSplits(ReadBuilder readBuilder, Consumer<PaimonMetricRegistry> collectMetrics) {
        PaimonMetricRegistry metricRegistry = new PaimonMetricRegistry();
        TableScan scan = readBuilder.newScan();
        if (scan instanceof InnerTableScan) {
            scan = ((InnerTableScan) scan).withMetricRegistry(metricRegistry);
        }
        List<Split> splits = planSplits(scan);
        collectMetrics.accept(metricRegistry);
        return splits;
    }

    // Manifest reads must run under the connector's authenticated identity on secured filesystems.
    private List<Split> planSplits(TableScan scan) {
        if (context == null) {
            return scan.plan().splits();
        }
        try {
            return context.executeAuthenticated(() -> scan.plan().splits());
        } catch (RuntimeException e) {
            throw e;
        } catch (Exception e) {
            throw new RuntimeException("Failed to plan paimon splits, error message is:" + e.getMessage(), e);
        }
    }

    /**
     * Plans the splits of a {@code scan.file-creation-time-millis} / fallback
     * {@code scan.creation-time-millis} read. Paimon's own file-creation scanner consults LATEST lazily,
     * which would re-race the snapshot the relation was bound at; so the resolution replaced the live
     * lookup with a fixed {@code scan.snapshot-id} and carried the creation-time threshold as an internal
     * marker, and this method reads that pinned snapshot directly with the threshold as a manifest-entry
     * filter.
     *
     * <p>Reading through {@code SnapshotReader} bypasses {@code DataTableBatchScan}, so
     * {@link #preserveBatchScanFilters} re-applies the correctness filters that scan would have added.
     */
    private List<Split> planFileCreationTimeSplits(
            List<Predicate> predicates,
            long fileCreationTime) {
        if (!(table instanceof FileStoreTable)) {
            throw new DorisConnectorException("Paimon file-creation OPTIONS require a data table.");
        }
        FileStoreTable fileStoreTable = (FileStoreTable) table;
        String pinnedSnapshotId = table.options().get(CoreOptions.SCAN_SNAPSHOT_ID.key());
        if (pinnedSnapshotId == null) {
            throw new DorisConnectorException(
                    "Paimon file-creation OPTIONS resolved without a pinned snapshot.");
        }
        SnapshotReader snapshotReader = fileStoreTable.newSnapshotReader()
                .withMode(ScanMode.ALL)
                .withSnapshot(Long.parseLong(pinnedSnapshotId))
                .withManifestEntryFilter(entry -> entry.file().creationTimeEpochMillis() >= fileCreationTime);
        preserveBatchScanFilters(fileStoreTable, snapshotReader);
        predicates.forEach(snapshotReader::withFilter);
        List<Split> splits = tables.withSchemaHistoryAuthentication(() -> snapshotReader.read().splits());
        // SnapshotReader always reads the wrapped table. An unmarked split would instead go to
        // the priority branch in FallbackReadFileStoreTable.newRead().
        if (PaimonTableDecorators.unwrapToFallbackOrBase(fileStoreTable) instanceof FallbackReadFileStoreTable pair
                && !PaimonReaderOptions.isWrappedFirst(pair)) {
            return splits.stream().map(split -> FallbackReadFileStoreTable.toFallbackSplit(split, true))
                    .collect(Collectors.toList());
        }
        return splits;
    }

    /**
     * Re-applies the correctness filters {@code DataTableBatchScan} would have added, for the direct
     * {@link SnapshotReader} path above: level-0 skipping plus value filtering on deletion-vector /
     * first-row tables, and real-bucket-only reads on a postponed-bucket table. Without them the direct
     * read returns rows the ordinary batch scan would have merged away.
     */
    private void preserveBatchScanFilters(FileStoreTable table, SnapshotReader snapshotReader) {
        CoreOptions options = table.coreOptions();
        if (!table.primaryKeys().isEmpty()
                && options.batchScanSkipLevel0()
                && options.toConfiguration().get(CoreOptions.BATCH_SCAN_MODE) == CoreOptions.BatchScanMode.NONE) {
            snapshotReader.withLevelFilter(level -> level > 0).enableValueFilter();
        }
        if (options.bucket() == BucketMode.POSTPONE_BUCKET) {
            snapshotReader.onlyReadRealBuckets();
        }
    }

    private void addLogicalRange(Split planned, PaimonReaderSelector readers, List<ConnectorScanRange> ranges) {
        if (ignoreJni) {
            return;
        }
        PaimonReaderSelector.validateMetadataColumnReader(metadata, false);
        // Resolved index ranges must survive serialization. Deferred queries need Java evaluation.
        Table source = rowScan.splitSource(planned);
        Split split = !audit && !source.primaryKeys().isEmpty()
                ? PaimonRowScan.normalizePrimaryKeySplit(planned) : planned;
        if (split instanceof IndexedSplit indexed
                && readers.select((IndexedSplit) planned, indexed.dataSplit()) == PaimonReaderSelector.Reader.RUST) {
            DataSplit data = indexed.dataSplit();
            ranges.add(buildRustScanRange(data, partitionValues(data), indexed::serialize));
            return;
        }
        ranges.add(buildJniScanRange(PaimonRowScan.jniWrappedSplit(source, split), Collections.emptyMap()));
    }

    private Map<String, String> partitionValues(DataSplit split) {
        return PaimonScanUtils.getPartitionInfoMap(table, split.partition(), session.getTimeZone());
    }

    private DataSplit normalizeDataSplit(DataSplit planned) {
        return !audit && !rowScan.splitSource(planned).primaryKeys().isEmpty()
                ? PaimonRowScan.normalizePrimaryKeySplit(planned) : planned;
    }

    private void addDataRanges(List<DataSplit> splits, PaimonReaderSelector readers,
            List<ConnectorScanRange> ranges) {
        DataRangePlanner planner = new DataRangePlanner(splits, readers);
        DataSplit representative = null;
        long count = 0;
        for (DataSplit planned : splits) {
            // Rust admission needs the original raw flag. Count and dispatch need corrected delete statistics.
            DataSplit split = normalizeDataSplit(planned);
            if (isCountPushdownSplit(countPushdown, split) && !nativeChecks.toleratesFileErrors(split)) {
                count += split.mergedRowCount().getAsLong();
                if (representative == null) {
                    representative = split;
                }
            } else {
                planner.addRanges(planned, split, ranges);
            }
        }
        if (representative != null) {
            ranges.add(buildCountRange(representative, count));
        }
    }

    private Map<String, String> storageToken() {
        return context == null ? Collections.emptyMap() : PaimonScanUtils.extractVendedToken(table);
    }

    private PaimonBlobScanPlanner createBlobPlanner(FileStoreTable source, Map<String, String> token) {
        RowType readType = new RowType(table.rowType().getFields().stream()
                .filter(field -> projection.readFieldIds.contains(field.id())).collect(Collectors.toList()));
        return new PaimonBlobScanPlanner(source, path -> PaimonScanUtils.normalizeUri(context, path, token),
                anchor -> nativeChecks.supportsBlobAnchor(source, readType, anchor));
    }

    private Optional<List<PaimonScanRange>> planBlobRanges(PaimonBlobScanPlanner planner, DataSplit split,
            Map<String, String> partition, long targetSize) {
        return tables.withSchemaHistoryAuthentication(() ->
                planner.planAppend(split, projection.projectedNames, partition, targetSize, weightDenominator));
    }

    /** Cache schema checks by branch and file lookups across the data splits of this scan. */
    private final class DataRangePlanner {
        private final PaimonReaderSelector readers;
        private final int[] binaryFields = PaimonNativeReadChecks.binaryPartitionFields(table);
        private final Map<String, Boolean> fileExistence = new HashMap<>();
        private final Map<FileStoreTable, Map<Long, Boolean>> partitionSchemas = new java.util.IdentityHashMap<>();
        private final PaimonNativeRangePlanner nativePlanner;
        private final PaimonBlobScanPlanner blobPlanner;
        private final long blobTargetSize;

        DataRangePlanner(List<DataSplit> splits, PaimonReaderSelector readers) {
            this.readers = readers;
            long coarse = request.getCoarseSplitSize();
            Map<String, String> token = storageToken();
            blobPlanner = nativeChecks.nativeBlob && !projection.needsNanosecondReader
                    && table instanceof FileStoreTable
                    ? createBlobPlanner((FileStoreTable) table, token) : null;
            blobTargetSize = blobPlanner == null ? -1
                    : PaimonNativeRangePlanner.resolveTargetSplitSize(session, splits, coarse);
            // A COUNT(*) split without a reliable merged row count must keep the entire file.
            nativePlanner = new PaimonNativeRangePlanner(defaultFileFormat,
                    path -> PaimonScanUtils.normalizeUri(context, path, token),
                    nativeChecks.blobDescriptorIds, weightDenominator, countPushdown ? -1 : coarse,
                    size -> countPushdown ? 0 : PaimonNativeRangePlanner.resolveTargetSplitSize(session, splits, size));
        }

        void addRanges(DataSplit planned, DataSplit split, List<ConnectorScanRange> ranges) {
            if (binaryFields.length > 0) {
                nativeChecks.checkBinaryPartitionFiles(paimonHandle, table, split, binaryFields,
                        partitionSchemas, fileExistence);
            }
            Map<String, String> partition = partitionValues(split);
            if (blobPlanner != null) {
                Optional<List<PaimonScanRange>> blob = planBlobRanges(
                        blobPlanner, split, partition, blobTargetSize);
                if (blob.isPresent()) {
                    if (!ignoreNative) {
                        ranges.addAll(blob.get());
                    }
                    return;
                }
            }

            Optional<List<RawFile>> files = forceJniScanner ? Optional.empty() : split.convertToRawFiles();
            PaimonReaderSelector.Reader reader = readers.select(planned, split, files);
            if (reader == PaimonReaderSelector.Reader.NATIVE) {
                if (!ignoreNative) {
                    nativePlanner.addRanges(ranges, split, files.get(), partition);
                } else if (metadata) {
                    throw new DorisConnectorException(
                            "Paimon metadata columns require FileScannerV2 native Parquet/ORC/Avro reader");
                }
                return;
            }
            // IGNORE_JNI excludes both kinds of logical split.
            if (ignoreJni) {
                return;
            }
            if (reader == PaimonReaderSelector.Reader.RUST) {
                ranges.add(buildRustScanRange(split, partition, split::serialize));
                return;
            }
            DataSplit jniSplit = rowScan.jniSplit(split, metadata, projection);
            // The KV reader cannot report physical positions.
            PaimonReaderSelector.validateMetadataColumnReader(metadata, jniSplit == split);
            ranges.add(buildJniScanRange(jniSplit, partition));
        }
    }

    static String resolveIgnoreSplitType(ConnectorSession session) {
        if (session == null) {
            return "NONE";
        }
        return session.getSessionProperties().getOrDefault(IGNORE_SPLIT_TYPE, "NONE");
    }

    /**
     * Whether this scan is an {@code @incr} read of the {@code $binlog} system table. Detected from the
     * handle (the system-table name) plus the resolved pin (the {@code incremental-between*} keys the
     * {@code @incr} resolution produced), because the connector never sees the raw scan-param clause.
     */
    private boolean isIncrementalBinlogScan(PaimonTableHandle handle, Map<String, String> scanOptions) {
        if (!handle.isSystemTable()
                || !PaimonScanUtils.PAIMON_BINLOG_SYSTEM_TABLE.equalsIgnoreCase(handle.getSysTableName())) {
            return false;
        }
        return scanOptions != null
                && (scanOptions.containsKey("incremental-between")
                        || scanOptions.containsKey("incremental-between-timestamp"));
    }

    private PaimonScanRange.Builder dataRange(DataSplit split, Map<String, String> partition) {
        return new PaimonScanRange.Builder()
                .fileFormat(PaimonScanUtils.dataSplitFileFormat(split, defaultFileFormat))
                .partitionValues(partition)
                .selfSplitWeight(PaimonScanUtils.computeSplitWeight(split))
                .targetSplitSize(weightDenominator);
    }

    private PaimonScanRange buildJniScanRange(Split split, Map<String, String> partition) {
        PaimonScanRange.Builder builder = split instanceof DataSplit data
                ? dataRange(data, partition).bucket(data.bucket())
                : new PaimonScanRange.Builder()
                        .fileFormat(defaultFileFormat)
                        .partitionValues(partition)
                        .selfSplitWeight(split.rowCount())
                        .targetSplitSize(weightDenominator);
        return builder.paimonSplit(PaimonScanUtils.encodeSplit(split)).build();
    }

    private PaimonScanRange buildRustScanRange(DataSplit split, Map<String, String> partition, SplitEncoder encoder) {
        String payload = encodeRustSplit(encoder);
        PaimonScanRange.Builder builder = dataRange(split, partition).bucket(split.bucket());
        return (audit ? builder.rustAuditSplit(payload) : builder.rustSplit(payload)).build();
    }

    // The SDK's merged count accounts for row merging and deletion vectors.
    static boolean isCountPushdownSplit(boolean countPushdown, DataSplit dataSplit) {
        return countPushdown && dataSplit.mergedRowCount().isPresent();
    }

    // CountReader consumes the sum across splits. The representative split supplies the range metadata only.
    private PaimonScanRange buildCountRange(DataSplit split, long rowCount) {
        return dataRange(split, partitionValues(split))
                .paimonSplit(PaimonScanUtils.encodeSplit(split))
                .rowCount(rowCount)
                .build();
    }

    @FunctionalInterface
    private interface SplitEncoder {
        void serialize(DataOutputViewStreamWrapper output) throws IOException;
    }

    static String encodeDataSplit(DataSplit split) {
        return encodeRustSplit(split::serialize);
    }

    private static String encodeRustSplit(SplitEncoder split) {
        try {
            ByteArrayOutputStream output = new ByteArrayOutputStream();
            split.serialize(new DataOutputViewStreamWrapper(output));
            return Base64.getEncoder().encodeToString(output.toByteArray());
        } catch (IOException e) {
            throw new DorisConnectorException("Failed to serialize Paimon DataSplit", e);
        }
    }
}
