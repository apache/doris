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
import org.apache.paimon.io.DataOutputViewStreamWrapper;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.table.BucketMode;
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
import java.util.function.Supplier;
import java.util.stream.Collectors;

/** Plans one ordinary scan, from SDK split enumeration through per-split reader selection and range creation. */
final class PaimonNormalScanPlanner {
    // Session variable name (byte-identical to SessionVariable.IGNORE_SPLIT_TYPE) surfaced through the same
    // VariableMgr.toMap channel. A debugging escape hatch to isolate reader bugs: IGNORE_JNI drops every JNI
    // split, IGNORE_NATIVE drops every native split (legacy PaimonScanNode.getSplits). IGNORE_PAIMON_CPP is a
    // documented option but was NEVER consulted by legacy getSplits, so it stays a no-op here (legacy parity).
    // Default NONE, so normal reads are unaffected.
    private static final String IGNORE_SPLIT_TYPE = "ignore_split_type";
    private static final String IGNORE_SPLIT_TYPE_JNI = "IGNORE_JNI";
    private static final String IGNORE_SPLIT_TYPE_NATIVE = "IGNORE_NATIVE";

    private final PaimonScanTableResolver tables;
    private final PaimonNativeReadChecks checks;
    private final ConnectorContext context;
    private final PaimonRowScan rowScan;
    PaimonMetricRegistry indexMetrics;
    PaimonMetricRegistry metricRegistry = new PaimonMetricRegistry();
    private final ConnectorSession session;
    private final ConnectorScanRequest request;
    private final Table table;
    private final PaimonTableHandle paimonHandle;
    private final PaimonScanProjection projection;
    private final boolean metadata;
    private final boolean countPushdown;
    private final boolean ignoreNative;
    private final boolean ignoreJni;
    private final boolean audit;
    private final boolean forceJniScanner;
    private final String defaultFileFormat;
    private final long weightDenominator;
    private final PaimonRustReaderSelector rust;
    private final PaimonReaderSelector readers;

    PaimonNormalScanPlanner(PaimonScanTableResolver tables, ConnectorContext context,
            ConnectorSession session, ConnectorScanRequest request, Table table, boolean metadata) {
        this.tables = tables;
        this.checks = new PaimonNativeReadChecks(tables);
        this.context = context;
        this.session = session;
        this.request = request;
        this.table = table;
        this.paimonHandle = (PaimonTableHandle) request.getTableHandle();
        this.metadata = metadata;
        rowScan = new PaimonRowScan(tables, table, paimonHandle);
        Map<String, String> options = paimonHandle.getScanOptions();
        projection = new PaimonScanProjection(table.rowType(), request.getColumns(), request.getFilter(),
                PaimonScanParams.isOptionsPin(options));
        // Metadata needs physical positions. Binlog can combine two physical rows into one update.
        countPushdown = request.isCountPushdown() && !metadata && request.getFilter().isEmpty()
                && !isIncrementalBinlogScan(paimonHandle, options);
        String ignore = resolveIgnoreSplitType(session);
        ignoreJni = IGNORE_SPLIT_TYPE_JNI.equals(ignore);
        ignoreNative = IGNORE_SPLIT_TYPE_NATIVE.equals(ignore);
        forceJniScanner = PaimonScanUtils.isForceJniScannerEnabled(session);
        audit = "audit_log".equals(paimonHandle.getSysTableName());
        defaultFileFormat = table.options().getOrDefault(CoreOptions.FILE_FORMAT.key(), "parquet");
        weightDenominator = PaimonScanUtils.resolveSplitWeightDenominator(session);
        rust = rustSelector(options);
        readers = new PaimonReaderSelector(context, rust, audit, request.isAggregatePushdown());
    }

    List<ConnectorScanRange> plan() {
        List<DataSplit> dataSplits = new ArrayList<>();
        List<ConnectorScanRange> ranges = new ArrayList<>();
        for (Split split : planTableSplits()) {
            if (split instanceof DataSplit) {
                dataSplits.add((DataSplit) split);
            } else {
                addLogicalRange(split, ranges);
            }
        }
        // Native split sizing needs the total size across all raw files in this scan.
        addDataRanges(dataSplits, ranges);
        return ranges;
    }

    private PaimonRustReaderSelector rustSelector(Map<String, String> options) {
        if (metadata || projection.hasBlob
                || !request.allBackendsSupport(PaimonRustReaderSelector.BACKEND_CAPABILITY)) {
            return null;
        }
        FileStoreTable source = tables.rustSource(session, table, paimonHandle);
        if (source == null) {
            return null;
        }
        boolean incremental = options.containsKey("incremental-between")
                || options.containsKey("incremental-between-timestamp");
        return new PaimonRustReaderSelector(session, true, source, PaimonScanUtils.rustStorageProperties(context),
                PaimonScanUtils.usesFallbackRead(table, paimonHandle), incremental, projection.hasVariant,
                projection.projected.length > 0 ? projection.readFieldIds : Set.of());
    }

    private List<Split> planTableSplits() {
        Map<String, String> options = paimonHandle.getScanOptions();
        Optional<ConnectorExpression> filter = request.getFilter();
        List<Predicate> predicates = tables.predicates(session, table, paimonHandle, filter);
        // Do not prune by row count when a later filter or reader selection can discard those rows.
        long limit = request.getLimit();
        Optional<Long> fileCreationTime = PaimonScanParams.isOptionsPin(options)
                ? PaimonScanParams.getPinnedFileCreationTime(options) : Optional.empty();
        ReadBuilder readBuilder = table.newReadBuilder();
        if (!predicates.isEmpty()) {
            readBuilder.withFilter(predicates);
        }
        if (projection.projected.length > 0) {
            readBuilder.withProjection(projection.projected);
        }
        if (limit > 0 && limit <= Integer.MAX_VALUE
                && filter.isEmpty() && fileCreationTime.isEmpty() && !ignoreJni && !ignoreNative
                && !PaimonScanUtils.usesFallbackRead(table, paimonHandle)
                && table instanceof FileStoreTable && table.primaryKeys().isEmpty()) {
            // Only append-only FileStore manifests count final output rows: format tables count
            // files, while primary-key metadata may count deletes that its reader later removes.
            readBuilder.withLimit((int) limit);
        }
        TableScan scan = readBuilder.newScan();
        if (scan instanceof InnerTableScan) {
            scan = ((InnerTableScan) scan).withMetricRegistry(metricRegistry);
        }
        List<Split> splits = fileCreationTime.isPresent()
                ? planFileCreationTimeSplits(predicates, fileCreationTime.get())
                : planSplits(scan);
        if (splits.stream().anyMatch(split -> PaimonRowScan.indexedRowSplit(split)
                && !rowScan.splitSource(split).primaryKeys().isEmpty()
                && (audit || !(split instanceof IndexedSplit indexed) || rust == null
                        || !rust.canRead(indexed.dataSplit(),
                                PaimonRowScan.normalizePrimaryKeySplit(indexed.dataSplit()))))) {
            // Only Rust can consume the indexed Row positions. Replan a pinned KV read for Java.
            indexMetrics = metricRegistry;
            metricRegistry = new PaimonMetricRegistry();
            Table unindexed = tables.withSchemaHistoryAuthentication(rowScan::withoutRowIndex);
            ReadBuilder plain = unindexed.newReadBuilder();
            if (!predicates.isEmpty()) {
                plain.withFilter(predicates);
            }
            if (projection.projected.length > 0) {
                plain.withProjection(projection.projected);
            }
            TableScan plainScan = plain.newScan();
            if (plainScan instanceof InnerTableScan inner) {
                plainScan = inner.withMetricRegistry(metricRegistry);
            }
            splits = planSplits(plainScan);
        }
        rowScan.validateRowLayouts(splits);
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
        if (context == null) {
            return snapshotReader.read().splits();
        }
        try {
            return context.executeAuthenticated(() -> snapshotReader.read().splits());
        } catch (RuntimeException e) {
            throw e;
        } catch (Exception e) {
            throw new RuntimeException(
                    "Failed to plan paimon file-creation splits, error message is:" + e.getMessage(), e);
        }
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

    private void addLogicalRange(Split planned, List<ConnectorScanRange> ranges) {
        if (ignoreJni) {
            return;
        }
        validateMetadataColumnReader(metadata, false);
        // Resolved index ranges must survive serialization. Deferred queries need Java evaluation.
        Table source = rowScan.splitSource(planned);
        Split split = !audit && !source.primaryKeys().isEmpty() ? PaimonRowScan.normalizePrimaryKeySplit(planned)
                : planned;
        if (!audit && planned instanceof IndexedSplit original && rust != null) {
            IndexedSplit indexed = (IndexedSplit) split;
            DataSplit data = indexed.dataSplit();
            if (rust.canRead(original.dataSplit(), data)) {
                ranges.add(buildRustScanRange(data, defaultFileFormat, partitionValues(data),
                        weightDenominator, indexed::serialize, false));
                return;
            }
        }
        ranges.add(buildJniScanRange(PaimonRowScan.jniWrappedSplit(source, split), defaultFileFormat,
                Collections.emptyMap(), false, weightDenominator));
    }

    private Map<String, String> partitionValues(DataSplit split) {
        return PaimonScanUtils.getPartitionInfoMap(table, split.partition(), session.getTimeZone());
    }

    private void addDataRanges(List<DataSplit> splits, List<ConnectorScanRange> ranges) {
        DataRangePlanner planner = new DataRangePlanner(splits);
        DataSplit representative = null;
        long count = 0;
        for (DataSplit planned : splits) {
            // Rust eligibility needs the original raw flag. Count and dispatch need corrected delete statistics.
            DataSplit split = !audit && !rowScan.splitSource(planned).primaryKeys().isEmpty()
                    ? PaimonRowScan.normalizePrimaryKeySplit(planned) : planned;
            if (isCountPushdownSplit(countPushdown, split)) {
                count += split.mergedRowCount().getAsLong();
                if (representative == null) {
                    representative = split;
                }
            } else {
                planner.addRanges(planned, split, ranges);
            }
        }
        if (representative != null) {
            ranges.add(buildCountRange(representative, defaultFileFormat,
                    partitionValues(representative), count, weightDenominator));
        }
    }

    /** Cache schema checks by branch and file lookups across the data splits of this scan. */
    private final class DataRangePlanner {
        private final Supplier<Table> schemaTable = com.google.common.base.Suppliers.memoize(
                () -> tables.resolveSchemaDictTable(table, paimonHandle));
        private final Supplier<Table> partitionTable = paimonHandle.isForceJni()
                ? com.google.common.base.Suppliers.memoize(() -> tables.withSchemaHistoryAuthentication(
                        () -> tables.resolveTimestampHistoryTable(table, paimonHandle)))
                : schemaTable;
        private final int[] binaryFields = PaimonNativeReadChecks.binaryPartitionFields(table);
        private final Map<String, Boolean> fileExistence = new HashMap<>();
        private final Map<FileStoreTable, Map<Long, Boolean>> partitionSchemas = new java.util.IdentityHashMap<>();
        private final PaimonTableHandle historyHandle = paimonHandle.isSystemTable()
                || PaimonScanUtils.usesFallbackRead(table, paimonHandle) ? null : paimonHandle;
        private final Map<FileStoreTable, PaimonScanTableResolver.NativeCastChecks> branchChecks =
                new java.util.IdentityHashMap<>();
        private final Map<FileStoreTable, Map<Long, Boolean>> nativeCastSchemas = new java.util.IdentityHashMap<>();
        private final RowType readType = new RowType(table.rowType().getFields().stream()
                .filter(field -> projection.readFieldIds.contains(field.id())).collect(Collectors.toList()));
        private final boolean hasTimestamp = PaimonScanTableResolver.containsTimestampType(readType);
        private final Set<Long> variantSchemas;
        private final PaimonNativeRangePlanner nativePlanner;
        private final PaimonBlobScanPlanner blobPlanner;
        private final long blobTargetSize;
        private final boolean allowRawBlob;

        DataRangePlanner(List<DataSplit> splits) {
            long coarse = request.getCoarseSplitSize();
            Map<String, String> token = context == null
                    ? Collections.emptyMap() : PaimonScanUtils.extractVendedToken(table);
            variantSchemas = projection.hasVariant
                    ? checks.physicalVariantSchemaIds(table, paimonHandle, table.rowType(),
                            request.getColumns(), splits)
                    : Collections.emptySet();
            boolean nativeBlob = projection.hasBlob && !paimonHandle.isForceJni() && !forceJniScanner
                    && !PaimonScanUtils.usesFallbackRead(table, paimonHandle);
            List<Integer> descriptors = nativeBlob
                    ? PaimonBlobScanPlanner.descriptorFieldIds(table, projection.projectedNames)
                    : Collections.emptyList();
            allowRawBlob = !projection.hasBlob || !descriptors.isEmpty();
            blobPlanner = nativeBlob && !projection.needsNanosecondReader && table instanceof FileStoreTable
                    ? createBlobPlanner((FileStoreTable) table, token) : null;
            blobTargetSize = blobPlanner == null ? -1 : PaimonScanUtils.resolveTargetSplitSize(session, splits, coarse);
            // A COUNT(*) split without a reliable merged row count must keep the entire file.
            nativePlanner = new PaimonNativeRangePlanner(defaultFileFormat,
                    path -> PaimonScanUtils.normalizeUri(context, path, token),
                    descriptors, weightDenominator, countPushdown ? -1 : coarse,
                    size -> countPushdown ? 0 : PaimonScanUtils.resolveTargetSplitSize(session, splits, size));
        }

        private PaimonBlobScanPlanner createBlobPlanner(FileStoreTable source, Map<String, String> token) {
            return new PaimonBlobScanPlanner(source, path -> PaimonScanUtils.normalizeUri(context, path, token),
                    anchor -> projection.readFieldIds.isEmpty() || tables.supportsBlobAnchor(
                            historyHandle, source, readType, anchor,
                            nativeCastSchemas.computeIfAbsent(source, ignored -> new HashMap<>())));
        }

        void addRanges(DataSplit planned, DataSplit split, List<ConnectorScanRange> ranges) {
            if (binaryFields.length > 0) {
                checks.checkBinaryPartitionFiles(paimonHandle, table, split, binaryFields, partitionTable,
                        partitionSchemas, fileExistence);
            }
            Map<String, String> partition = partitionValues(split);
            if (blobPlanner != null) {
                Optional<List<PaimonScanRange>> blob = tables.withSchemaHistoryAuthentication(() ->
                        blobPlanner.planAppend(split, projection.projectedNames, partition,
                                blobTargetSize, weightDenominator));
                if (blob.isPresent()) {
                    if (!ignoreNative) {
                        ranges.addAll(blob.get());
                    }
                    return;
                }
            }

            Optional<List<RawFile>> files = split.convertToRawFiles();
            boolean raw = canReadRawFiles(files);
            if (raw && files.get().stream().anyMatch(PaimonNativeReadChecks::isAvro)) {
                raw = !PaimonScanUtils.usesFallbackRead(table, paimonHandle)
                        && supportsJniPhysicalMetadata(table, split);
            }
            boolean needsSdkCast = raw && requiresSdkCast(split, files.get());
            PaimonReaderSelector.Reader reader = readers.select(planned, split, raw && !needsSdkCast);
            if (reader == PaimonReaderSelector.Reader.NATIVE) {
                if (!ignoreNative) {
                    nativePlanner.addRanges(ranges, split, files.get(), partition);
                } else if (metadata) {
                    throw new DorisConnectorException(
                            "Paimon metadata columns require FileScannerV2 native Parquet/ORC/Avro reader");
                }
            } else if (!ignoreJni) {
                // IGNORE_JNI excludes both kinds of logical split.
                if (reader == PaimonReaderSelector.Reader.RUST) {
                    ranges.add(buildRustScanRange(split, defaultFileFormat, partition,
                            weightDenominator, split::serialize, audit));
                } else {
                    DataSplit jniSplit = rowScan.jniSplit(split, metadata, projection);
                    if (metadata) {
                        validateMetadataColumnReader(true, (needsSdkCast || projection.needsNanosecondReader)
                                && supportsJniPhysicalMetadata(schemaTable.get(), jniSplit));
                    }
                    ranges.add(buildJniScanRange(jniSplit, defaultFileFormat, partition, true, weightDenominator));
                }
            }
        }

        private boolean canReadRawFiles(Optional<List<RawFile>> files) {
            return allowRawBlob && PaimonNativeReadChecks.shouldUseNativeReader(
                    paimonHandle.isForceJni() || projection.needsNanosecondReader, forceJniScanner,
                    projection.hasVariant, variantSchemas, files)
                    && (!projection.hasBlob || files.get().stream()
                            .allMatch(file -> file.path().endsWith(".parquet")));
        }

        private boolean requiresSdkCast(DataSplit split, List<RawFile> files) {
            if (projection.readFieldIds.isEmpty() || !(schemaTable.get() instanceof FileStoreTable source)) {
                return false;
            }
            FileStoreTable splitTable = PaimonNativeReadChecks.legacyOrcSplitTable(source, split);
            PaimonScanTableResolver.NativeCastChecks casts = branchChecks.computeIfAbsent(splitTable, branch ->
                    tables.new NativeCastChecks(historyHandle, branch,
                            nativeCastSchemas.computeIfAbsent(branch, ignored -> new HashMap<>()),
                            () -> branch == table ? readType : PaimonNativeReadChecks.branchReadType(
                                    table.rowType(), branch, projection.readFieldIds)));
            return casts.requiresSdkCast(files, hasTimestamp);
        }
    }

    private static boolean supportsJniPhysicalMetadata(Table table, DataSplit split) {
        if (!split.rawConvertible() || split.isStreaming()) {
            return false;
        }
        // Match Paimon's PrimaryKeyTableRawFileSplitReadProvider eligibility, not convertToRawFiles().
        return table.primaryKeys().isEmpty()
                || split.dataFiles().stream().allMatch(file -> file.deleteRowCount().isPresent());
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

    static void validateMetadataColumnReader(boolean requiresMetadataColumns,
            boolean nativeReader) {
        if (requiresMetadataColumns && !nativeReader) {
            throw new DorisConnectorException(
                    "Paimon metadata columns are only supported by FileScannerV2 native Parquet/ORC/Avro "
                            + "reader; actual reader is JNI");
        }
    }

    private PaimonScanRange buildJniScanRange(Split split, String defaultFileFormat,
            Map<String, String> partitionValues, boolean isDataSplit, long weightDenominator) {
        long splitWeight = 0;
        if (isDataSplit) {
            splitWeight = PaimonScanUtils.computeSplitWeight((DataSplit) split);
        } else {
            splitWeight = split.rowCount();
        }

        String serializedSplit = PaimonScanUtils.encodeSplit(split);

        // Emit the real data-file format (orc/parquet/avro), not the reader transport name "jni".
        // JNI routing is gated by the paimon.split property. For a
        // DataSplit the format is the FIRST data-file suffix (falling back to the table default); a
        // non-DataSplit has no data file and falls back to the table default (legacy DUMMY_PATH -> orElse).
        String fileFormat = isDataSplit
                ? PaimonScanUtils.dataSplitFileFormat((DataSplit) split, defaultFileFormat)
                : defaultFileFormat;
        PaimonScanRange.Builder builder = new PaimonScanRange.Builder()
                .fileFormat(fileFormat)
                .paimonSplit(serializedSplit)
                .partitionValues(partitionValues)
                .selfSplitWeight(splitWeight)
                .targetSplitSize(weightDenominator);
        if (isDataSplit) {
            // Same bucket property as the native arm: which reader BE ends up using must not change
            // what a sibling connector can learn about the split (see PaimonScanRange's props).
            builder.bucket(((DataSplit) split).bucket());
        }
        return builder.build();
    }

    private PaimonScanRange buildRustScanRange(DataSplit split, String defaultFileFormat,
            Map<String, String> partitionValues, long weightDenominator, SplitEncoder encoder, boolean audit) {
        String payload = encodeRustSplit(encoder);
        PaimonScanRange.Builder builder = new PaimonScanRange.Builder();
        return (audit ? builder.rustAuditSplit(payload) : builder.rustSplit(payload))
                .fileFormat(PaimonScanUtils.dataSplitFileFormat(split, defaultFileFormat))
                .partitionValues(partitionValues)
                .selfSplitWeight(PaimonScanUtils.computeSplitWeight(split))
                .targetSplitSize(weightDenominator)
                .bucket(split.bucket())
                .build();
    }

    /**
     * Whether a {@link DataSplit} contributes a precomputed COUNT(*)-pushdown row count: true iff count
     * pushdown is active for this scan AND the split's merged (post-merge / post-deletion-vector) row
     * count is precomputed by the paimon SDK. Mirrors legacy {@code PaimonScanNode}'s count gate
     * ({@code applyCountPushdown && dataSplit.mergedRowCount().isPresent()}, the FIRST routing arm).
     * Extracted as a pure static so the correctness-critical count routing decision is unit-testable
     * with a real {@link DataSplit}, like {@link PaimonNativeReadChecks#shouldUseNativeReader}.
     */
    static boolean isCountPushdownSplit(boolean countPushdown, DataSplit dataSplit) {
        return countPushdown && dataSplit.mergedRowCount().isPresent();
    }

    /**
     * Builds the single collapsed COUNT(*)-pushdown range: a JNI-serialized {@link DataSplit} (legacy
     * {@code new PaimonSplit(dataSplit)}) carrying the summed merged row count via {@code paimon.row_count}
     * &rarr; BE's {@code table_level_row_count} &rarr; {@code CountReader}, so BE emits the count without
     * reading data. Uses the same Java-object split serialization as {@link #buildJniScanRange}.
     */
    private PaimonScanRange buildCountRange(DataSplit dataSplit, String defaultFileFormat,
            Map<String, String> partitionValues, long rowCount, long weightDenominator) {
        String serializedSplit = PaimonScanUtils.encodeSplit(dataSplit);
        // FIX-JNI-FILE-FORMAT (P7-1) + FIX-L11: real data-file format from the first data-file suffix, not
        // "jni" and not the bare table default (see buildJniScanRange / PaimonScanUtils.dataSplitFileFormat).
        return new PaimonScanRange.Builder()
                .fileFormat(PaimonScanUtils.dataSplitFileFormat(dataSplit, defaultFileFormat))
                .paimonSplit(serializedSplit)
                .partitionValues(partitionValues)
                .selfSplitWeight(PaimonScanUtils.computeSplitWeight(dataSplit))
                .targetSplitSize(weightDenominator)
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
