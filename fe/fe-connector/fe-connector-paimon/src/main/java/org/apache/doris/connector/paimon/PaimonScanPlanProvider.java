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
import org.apache.doris.connector.spi.handle.ConnectorColumnHandle;
import org.apache.doris.connector.spi.handle.ConnectorTableHandle;
import org.apache.doris.connector.spi.pushdown.ConnectorExpression;
import org.apache.doris.connector.spi.scan.ConnectorColumnCategory;
import org.apache.doris.connector.spi.scan.ConnectorScanPlanProvider;
import org.apache.doris.connector.spi.scan.ConnectorScanProfile;
import org.apache.doris.connector.spi.scan.ConnectorScanRange;
import org.apache.doris.connector.spi.scan.ConnectorScanRequest;
import org.apache.doris.connector.spi.scan.ConnectorVectorSearch;
import org.apache.doris.connector.spi.scan.ScanNodePropertyKeys;
import org.apache.doris.thrift.TBlobReadResource;
import org.apache.doris.thrift.TExpr;
import org.apache.doris.thrift.TFileRangeDesc;
import org.apache.doris.thrift.TFileScanRangeParams;
import org.apache.doris.thrift.TPaimonDeletionFileDesc;
import org.apache.doris.thrift.TPaimonFileDesc;
import org.apache.doris.thrift.TTableFormatFileDesc;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.utils.InstantiationUtil;

import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.Collectors;

/** Paimon SPI entry points. Scan ranges and scan properties independently resolve the same pinned table. */
public class PaimonScanPlanProvider implements ConnectorScanPlanProvider {
    private static final Logger LOG = LogManager.getLogger(PaimonScanPlanProvider.class);

    private final PaimonCatalogProperties catalogProps;
    private final ConnectorContext context;
    final PaimonScanTableResolver tables;
    final PaimonScanProperties properties;

    // FIX-SCAN-METRICS: per-query stash of the paimon SDK scan diagnostics harvested during planScan, keyed
    // by session queryId. fe-core drains it (collectScanProfiles) right after planScan on the same thread;
    // releaseReadTransaction reclaims any entry a thrown planScan left behind. Bounded to the sync planScan
    // path (paimon never streams), so the CopyOnWriteArrayList value is only ever appended single-threaded.
    private final ConcurrentHashMap<String, List<ConnectorScanProfile>> scanProfileStash = new ConcurrentHashMap<>();

    public PaimonScanPlanProvider(PaimonCatalogProperties catalogProps, PaimonCatalogOps catalogOps) {
        this(catalogProps, catalogOps, null);
    }

    public PaimonScanPlanProvider(PaimonCatalogProperties catalogProps, PaimonCatalogOps catalogOps,
            ConnectorContext context) {
        this(catalogProps, catalogOps, context, new PaimonSchemaAtMemo(PaimonSchemaAtMemo.DEFAULT_MAX_SIZE));
    }

    PaimonScanPlanProvider(PaimonCatalogProperties catalogProps, PaimonCatalogOps catalogOps,
            ConnectorContext context, PaimonSchemaAtMemo schemaAtMemo) {
        this.catalogProps = catalogProps;
        this.context = context;
        this.tables = new PaimonScanTableResolver(catalogProps, catalogOps, context, schemaAtMemo);
        this.properties = new PaimonScanProperties(tables, catalogProps, context, schemaAtMemo);
    }

    /** Test-only: the schema memo this provider was wired with (to pin the connector injection). */
    PaimonSchemaAtMemo schemaAtMemoForTest() {
        return properties.schemaAtMemo;
    }

    @Override
    public List<ConnectorScanRange> planScan(ConnectorSession session, ConnectorScanRequest request) {
        if (request.getVectorSearch().isPresent()) {
            return planVectorScan(session, request);
        }
        List<ConnectorScanRange> ranges = planNormalScan(session, request);
        PaimonTableHandle handle = (PaimonTableHandle) request.getTableHandle();
        // A reader change after column pruning cannot fall back to a full-projection SDK read.
        if (!handle.getTopnLazyColumns().isEmpty()) {
            for (ConnectorScanRange range : ranges) {
                if (PaimonRowLookup.forRange(range) == PaimonRowLookup.NONE) {
                    throw new DorisConnectorException("Paimon TopN requires row lookup for every scan range");
                }
            }
        }
        return ranges;
    }

    private List<ConnectorScanRange> planNormalScan(ConnectorSession session, ConnectorScanRequest request) {
        PaimonTableHandle paimonHandle = (PaimonTableHandle) request.getTableHandle();
        Table table = tables.resolveScanTableConsistent(session, paimonHandle);
        if (!PaimonScanTableResolver.canReuseScan(session, paimonHandle)) {
            return planScanInternal(session, request, table);
        }
        long generation = tables.resolvePaimonGeneration(paimonHandle, table);
        String memoKey = PaimonScanUtils.SCAN_REUSE_NAMESPACE + ":"
                + session.getCatalogId() + ":" + session.getQueryId();
        Map<PaimonScanReuseKey, List<ConnectorScanRange>> scanReuse =
                session.getStatementScope().computeIfAbsentForPlanning(memoKey, () -> new ConcurrentHashMap<>());
        PaimonScanReuseKey reuseKey = new PaimonScanReuseKey(paimonHandle, request, generation);
        return scanReuse.computeIfAbsent(reuseKey,
                key -> Collections.unmodifiableList(planScanInternal(session, request, table)));
    }

    private List<ConnectorScanRange> planScanInternal(ConnectorSession session, ConnectorScanRequest request,
            Table table) {
        PaimonTableHandle handle = (PaimonTableHandle) request.getTableHandle();
        boolean metadata = PaimonScanUtils.requiresMetadataColumns(request.getColumns());
        PaimonReaderSelector.validateMetadataColumnReader(metadata,
                !handle.requiresPaimonSdkReader() && !PaimonScanUtils.isForceJniScannerEnabled(session));
        if (PaimonScanParams.isPinnedEmptyScan(handle.getScanOptions())) {
            return Collections.emptyList();
        }

        PaimonNormalScanPlanner planner = new PaimonNormalScanPlanner(
                tables, context, session, request, table, metadata);
        List<Split> splits = planner.planTableSplits(registry -> stashScanProfile(session, table, handle, registry));
        return planner.buildRanges(splits);
    }

    @Override
    public Optional<ConnectorVectorSearch> prepareVectorSearch(ConnectorSession session,
            ConnectorTableHandle handle, ConnectorVectorSearch search, Set<String> backendCapabilities) {
        return vectorPlanner(session, (PaimonTableHandle) handle, backendCapabilities)
                .flatMap(planner -> tables.withSchemaHistoryAuthentication(() -> planner.prepare(search)));
    }

    private List<ConnectorScanRange> planVectorScan(ConnectorSession session, ConnectorScanRequest request) {
        PaimonVectorScanPlanner planner = vectorPlanner(session, (PaimonTableHandle) request.getTableHandle(),
                request.getBackendCapabilities()).orElseThrow(PaimonVectorScanPlanner::unsupported);
        return tables.withSchemaHistoryAuthentication(() -> planner.plan(request.getVectorSearch().get(), tables));
    }

    @Override
    public void populateVectorSearchParams(TFileScanRangeParams params, ConnectorVectorSearch search,
            List<TExpr> prefilter) {
        PaimonVectorScanPlanner.populateVectorSearchParams(params, search, prefilter);
    }

    private Optional<PaimonVectorScanPlanner> vectorPlanner(ConnectorSession session,
            PaimonTableHandle paimonHandle, Set<String> backendCapabilities) {
        return PaimonVectorScanPlanner.create(tables, context, catalogProps, session, paimonHandle,
                backendCapabilities);
    }

    @Override
    public Map<String, String> getScanNodeProperties(
            ConnectorSession session,
            ConnectorTableHandle handle,
            List<ConnectorColumnHandle> columns,
            Optional<ConnectorExpression> filter) {

        return properties.getScanNodeProperties(session, handle, columns, filter);
    }

    @Override
    public void populateScanLevelParams(TFileScanRangeParams params,
            Map<String, String> properties) {
        this.properties.populateScanLevelParams(params, properties);
    }

    @Override
    public void bindBlobReadResources(TFileRangeDesc range, Map<String, TBlobReadResource> resources) {
        properties.bindBlobReadResources(range, resources);
    }

    @Override
    public ConnectorColumnCategory classifyColumn(String columnName) {
        if (PaimonScanUtils.PAIMON_FILE_PATH_COL.equalsIgnoreCase(columnName)
                || PaimonScanUtils.PAIMON_ROW_POSITION_COL.equalsIgnoreCase(columnName)) {
            return ConnectorColumnCategory.SYNTHESIZED;
        }
        return ConnectorColumnCategory.DEFAULT;
    }

    @Override
    public boolean supportsFileCache() {
        // paimon reads native parquet/orc sub-splits where it can (see isNativeReadRange), so the BE file cache
        // applies; this preserves the governance paimon catalogs already had.
        return true;
    }

    @Override
    public boolean applyColumnDefaultsOnRead() {
        // Paimon applies a field default when a later write omits that field. It does not reinterpret
        // rows in files written before the field existed; Spark/Paimon returns NULL for those rows.
        return false;
    }

    /**
     * Paimon is predicate-driven: {@code planScan} ignores {@code requiredPartitions} and re-plans through
     * the SDK with the pushed predicate, so a FE prune-to-zero must scan-all rather than short-circuit to
     * zero rows (required for {@code col IS NULL} parity once a genuine-null partition renders as a NON-null
     * sentinel). See the class-level partition-pruning note.
     */
    @Override
    public boolean ignorePartitionPruneShortCircuit() {
        return true;
    }

    /**
     * Which paimon SYSTEM tables honor {@code @incr}. Only views whose reader can serve a commit range
     * qualify: {@code FilesScan} enumerates the LATEST partitions before its range-aware per-partition
     * scan, so it cannot read a range whose partition has since been dropped.
     */
    @Override
    public boolean supportsSystemTableIncrementalRead(String sysTableName) {
        return PaimonScanParams.supportsIncrementalRead(sysTableName);
    }

    /**
     * Which paimon SYSTEM tables honor {@code @options}. A view qualifies only when EVERY row-producing
     * stage observes the selected snapshot; {@code $files} / {@code $buckets} still consult latest
     * metadata internally, so they decline rather than answer a historical question with current data.
     */
    @Override
    public boolean supportsSystemTableOptions(String sysTableName) {
        return PaimonScanParams.supportsOptions(sysTableName);
    }

    /**
     * The distinct scanned partitions among the just-planned ranges (FIX-L12) — restores legacy
     * {@code PaimonScanNode}'s {@code selectedPartitionNum = partitionInfoMaps.size()} (keyed by
     * {@code dataSplit.partition()}) so EXPLAIN {@code partition=N/M} and {@code sql_block_rule} reflect
     * the partitions the paimon SDK actually resolved after manifest/file-stat pruning, not the engine's
     * declared-column Nereids count. The identity is the rendered {@link PaimonScanRange#getPartitionValues()}
     * map — {@code getPartitionInfoMap(table, dataSplit.partition(), tz)}, deterministic and injective per
     * partition within a scan, so distinct maps == distinct native partitions (multiple ranges of one
     * partition de-dup). Returns empty for an unpartitioned table (every range's partition map is empty),
     * so the engine keeps its own count. A partition column whose type is unserializable makes
     * {@code getPartitionInfoMap} drop the whole map to empty too → empty here → engine keeps the (safe,
     * &ge; real) Nereids count. Only counts this provider's own {@link PaimonScanRange} instances.
     */
    @Override
    public OptionalLong scannedPartitionCount(List<ConnectorScanRange> scanRanges) {
        Set<Map<String, String>> distinctPartitions = new HashSet<>();
        for (ConnectorScanRange range : scanRanges) {
            if (range instanceof PaimonScanRange) {
                Map<String, String> partitionValues = range.getPartitionValues();
                if (partitionValues != null && !partitionValues.isEmpty()) {
                    distinctPartitions.add(partitionValues);
                }
            }
        }
        return distinctPartitions.isEmpty()
                ? OptionalLong.empty() : OptionalLong.of(distinctPartitions.size());
    }

    /**
     * Harvest the paimon SDK scan metrics recorded into {@code registry} by {@code scan.plan()} and stash
     * them keyed by the session queryId for fe-core to drain (FIX-SCAN-METRICS). No-op for a blank queryId
     * (offline/no-session) or a scan the SDK recorded no metrics for.
     */
    private void stashScanProfile(ConnectorSession session, Table table, PaimonTableHandle handle,
            PaimonMetricRegistry registry) {
        // Guard a null session (offline unit tests) — production planScan always carries one.
        if (session == null) {
            return;
        }
        String queryId = session.getQueryId();
        if (queryId == null || queryId.isEmpty()) {
            return;
        }
        String scanLabel = "Table Scan (" + handle.getDatabaseName() + "." + handle.getTableName() + ")";
        PaimonScanMetrics.harvest(registry, table.name(), scanLabel).ifPresent(profile ->
                scanProfileStash.computeIfAbsent(queryId, k -> new CopyOnWriteArrayList<>()).add(profile));
    }

    @Override
    public List<ConnectorScanProfile> collectScanProfiles(ConnectorSession session) {
        String queryId = session.getQueryId();
        if (queryId == null || queryId.isEmpty()) {
            return Collections.emptyList();
        }
        List<ConnectorScanProfile> profiles = scanProfileStash.remove(queryId);
        return profiles == null ? Collections.emptyList() : profiles;
    }

    @Override
    public void releaseReadTransaction(String queryId) {
        // Paimon opens no metastore read transaction (it inherits the SPI no-op); this override only reclaims
        // the scan-metrics stash for a query whose planScan threw AFTER harvesting (the normal path drains it
        // via collectScanProfiles). Same queryId fe-core registered the query-finish callback with.
        if (queryId != null && !queryId.isEmpty()) {
            scanProfileStash.remove(queryId);
        }
    }

    /**
     * FIX-E (explain gap): re-emits the legacy {@code PaimonScanNode} EXPLAIN line
     * {@code paimonNativeReadSplits=<raw>/<total>} (native ORC/Parquet sub-splits over all splits).
     * The generic {@code PluginDrivenScanNode} accumulates the counts from
     * {@link ConnectorScanRange#isNativeReadRange()} in {@code getSplits} and injects them into the
     * props map via the {@link ScanNodePropertyKeys#SYNTHETIC_NATIVE_READ_SPLITS} /
     * {@link ScanNodePropertyKeys#SYNTHETIC_TOTAL_READ_SPLITS} synthetic keys,
     * so this connector owns the paimon-specific string without an SPI signature change. Skipped when
     * the keys are absent (e.g. EXPLAIN rendered before any split accounting, or another connector's
     * props map) so the line never prints {@code 0/0} spuriously.
     */
    @Override
    public void appendExplainInfo(StringBuilder output, String prefix,
            Map<String, String> nodeProperties) {
        String nativeSplits = nodeProperties.get(ScanNodePropertyKeys.SYNTHETIC_NATIVE_READ_SPLITS);
        String totalSplits = nodeProperties.get(ScanNodePropertyKeys.SYNTHETIC_TOTAL_READ_SPLITS);
        if (nativeSplits != null && totalSplits != null) {
            output.append(prefix).append("paimonNativeReadSplits=")
                    .append(nativeSplits).append("/").append(totalSplits).append("\n");
            // FIX-A2 (explain gap): re-emit the legacy predicatesFromPaimon: block (the Paimon Predicate
            // objects actually pushed to the SDK, or NONE) BETWEEN paimonNativeReadSplits= and the VERBOSE
            // PaimonSplitStats block -- legacy order PaimonScanNode:657-671. It logically depends only on
            // paimon.predicate and is nested in this native-splits block SOLELY so the legacy ordering
            // holds (in a real EXPLAIN the synthetic split keys are always injected, so the gate always
            // passes). The pushed list is already serialized into paimon.predicate (getScanNodeProperties:
            // 579, always emitted), so deserialize+render it rather than re-converting (the filter is not
            // in the seam).
            String encodedPredicates = nodeProperties.get("paimon.predicate");
            if (encodedPredicates != null) {
                appendPredicatesFromPaimon(output, prefix, encodedPredicates);
            }
            if (nodeProperties.containsKey(ScanNodePropertyKeys.SYNTHETIC_EXPLAIN_VERBOSE)) {
                appendSplitStats(output, prefix,
                        Integer.parseInt(nativeSplits), Integer.parseInt(totalSplits));
            }
        }
    }

    /**
     * FIX-A2 (explain gap): renders the legacy {@code predicatesFromPaimon:} EXPLAIN block from the
     * {@code paimon.predicate} prop (the base64 {@link InstantiationUtil}-serialized
     * {@code List<Predicate>} pushed to the SDK by {@link #getScanNodeProperties}). Lists each pushed
     * predicate (double-prefix indented) or {@code  NONE} when the list is empty, byte-faithful to
     * {@code PaimonScanNode.java:660-668}. Diagnostic-only: surfaces a conjunct that
     * {@link PaimonPredicateConverter} silently dropped (LTZ / FLOAT / unsupported CAST), so this can list
     * fewer entries than the generic {@code PREDICATES:} line. A decode failure is logged and the line
     * skipped -- it must never break EXPLAIN.
     */
    @SuppressWarnings("unchecked")
    private static void appendPredicatesFromPaimon(StringBuilder output, String prefix, String encoded) {
        List<org.apache.paimon.predicate.Predicate> predicates;
        try {
            // paimon.predicate is standard-Base64 by construction (encodeObjectToString -> BASE64_ENCODER
            // = Base64.getEncoder()), so a standard decoder is the exact inverse. Decode with the paimon
            // SDK's own classloader (the plugin CL that loaded Predicate), independent of the TCCL.
            byte[] bytes = Base64.getDecoder().decode(encoded);
            predicates = InstantiationUtil.deserializeObject(
                    bytes, org.apache.paimon.predicate.Predicate.class.getClassLoader());
        } catch (Exception e) {
            // Diagnostic line only -- never break EXPLAIN. The prop is produced by us, so a decode failure
            // is a real bug; log + skip rather than render a misleading NONE.
            LOG.warn("Failed to decode paimon.predicate for EXPLAIN predicatesFromPaimon", e);
            return;
        }
        if (predicates == null) {
            // unexpected payload -- skip (do not render a misleading NONE), consistent with the catch path.
            return;
        }
        output.append(prefix).append("predicatesFromPaimon:");
        if (predicates.isEmpty()) {
            output.append(" NONE\n");
        } else {
            output.append("\n");
            for (org.apache.paimon.predicate.Predicate predicate : predicates) {
                output.append(prefix).append(prefix).append(predicate).append("\n");
            }
        }
    }

    /**
     * FIX-E (explain gap): re-emits the legacy {@code PaimonScanNode} VERBOSE {@code PaimonSplitStats:}
     * block — one {@code SplitStat [type=NATIVE|JNI]} line per split. The generic
     * {@code PluginDrivenScanNode} retains only the native/total counts (not the per-split objects), and
     * native files are re-split into multiple ranges on the SPI path, so exact per-{@code DataSplit}
     * parity (rowCount/mergedRowCount/hasDeletionVector) is not reconstructible; the split TYPE is, which
     * is what {@code paimon_data_system_table}'s assertNativePath/assertJniPath check. Lines are grouped
     * NATIVE-first ({@code [0, native)} NATIVE, {@code [native, total)} JNI). Truncates beyond 4 splits
     * exactly like legacy (first 3 + "... other N ..." + last) so VERBOSE output stays bounded.
     */
    private void appendSplitStats(StringBuilder output, String prefix, int nativeCount, int total) {
        output.append(prefix).append("PaimonSplitStats: \n");
        if (total <= 4) {
            for (int i = 0; i < total; i++) {
                output.append(prefix).append("  ").append(splitStatLine(i, nativeCount)).append("\n");
            }
        } else {
            for (int i = 0; i < 3; i++) {
                output.append(prefix).append("  ").append(splitStatLine(i, nativeCount)).append("\n");
            }
            output.append(prefix).append("  ... other ").append(total - 4)
                    .append(" paimon split stats ...\n");
            output.append(prefix).append("  ").append(splitStatLine(total - 1, nativeCount)).append("\n");
        }
    }

    private static String splitStatLine(int index, int nativeCount) {
        return "SplitStat [type=" + (index < nativeCount ? "NATIVE" : "JNI") + "]";
    }

    /**
     * FIX-E (explain gap): reads the deletion-vector file path carried by one scan range's
     * {@link TPaimonFileDesc}, for the VERBOSE per-backend EXPLAIN block
     * ({@code deleteFileNum}/{@code deleteSplitNum}). Verbatim port of legacy
     * {@code PaimonScanNode.getDeleteFiles} (reading {@code getPaimonParams().getDeletionFile()
     * .getPath()}); the generic {@code PluginDrivenScanNode.getDeleteFiles(TFileRangeDesc)} delegates
     * here. Returns empty when the range carries no paimon params or no deletion file.
     */
    @Override
    public List<String> getDeleteFiles(TTableFormatFileDesc tableFormatParams) {
        List<String> deleteFiles = new ArrayList<>();
        if (tableFormatParams == null || !tableFormatParams.isSetPaimonParams()) {
            return deleteFiles;
        }
        TPaimonFileDesc paimonParams = tableFormatParams.getPaimonParams();
        if (paimonParams == null || !paimonParams.isSetDeletionFile()) {
            return deleteFiles;
        }
        TPaimonDeletionFileDesc deletionFile = paimonParams.getDeletionFile();
        if (deletionFile != null && deletionFile.isSetPath()) {
            deleteFiles.add(deletionFile.getPath());
        }
        return deleteFiles;
    }

    /**
     * Statement-scoped cache key for one Paimon scan.
     *
     * <p>Includes every input that changes the planned split list: table identity, the branch pin,
     * the whole scan-options map (snapshot / tag / incremental / options pins), the resolved scan
     * generation (the pinned snapshot for fixed identities, or live latest for latest-dependent
     * selectors), the projected columns in order, the pushed filter, the limit and the COUNT
     * pushdown flag. The generation fences latest-dependent scans against same-path table
     * recreation or schema change between two aliases: without it, alias A's ranges (from
     * generation A) could be paired with alias B's serialized table (from generation B). Nested
     * projection shape and the common BE Rust capability are included because both change JNI/Rust
     * routing even when the projected root-column names are identical. System tables are excluded
     * upstream, and session variables are statement-constant, so both stay out of the key.
     */
    private static final class PaimonScanReuseKey {
        private final String databaseName;
        private final String tableName;
        private final String branchName;
        private final Map<String, String> scanOptions;
        private final long generation;
        private final List<String> columnNames;
        private final List<String> deferredColumns;
        private final List<Boolean> nestedProjections;
        private final boolean rustBackendCapable;
        private final Optional<ConnectorExpression> filter;
        private final long limit;
        private final boolean countPushdown;
        private final boolean aggregatePushdown;
        private final long coarseSplitSize;

        private PaimonScanReuseKey(PaimonTableHandle handle, ConnectorScanRequest request,
                long generation) {
            // Catalog and query isolation are provided by the statement-scope memo key. System
            // tables are bypassed in planScan before this key is built, so sysTableName is always
            // null here; if the system-table bypass is ever relaxed, add it back.
            this.databaseName = handle.getDatabaseName();
            this.tableName = handle.getTableName();
            this.branchName = handle.getBranchName();
            this.scanOptions = handle.getScanOptions() == null
                    ? Collections.emptyMap()
                    : Collections.unmodifiableMap(new HashMap<>(handle.getScanOptions()));
            this.generation = generation;
            // Identical first-phase slots can require different BLOB packs or descriptor field IDs.
            this.deferredColumns = handle.getTopnLazyColumns();
            this.columnNames = request.getColumns().stream()
                    .map(PaimonScanReuseKey::toPaimonColumnName)
                    .collect(Collectors.toList());
            this.nestedProjections = request.getColumns().stream()
                    .map(PaimonScanReuseKey::hasNestedProjection)
                    .collect(Collectors.toList());
            this.rustBackendCapable = request.allBackendsSupport(
                    PaimonRustReadChecks.BACKEND_CAPABILITY);
            this.filter = request.getFilter();
            this.limit = request.getLimit();
            this.countPushdown = request.isCountPushdown();
            this.aggregatePushdown = request.isAggregatePushdown();
            this.coarseSplitSize = request.getCoarseSplitSize();
        }

        private static String toPaimonColumnName(ConnectorColumnHandle column) {
            return asPaimonColumn(column).getName().toLowerCase(Locale.ROOT);
        }

        private static boolean hasNestedProjection(ConnectorColumnHandle column) {
            return asPaimonColumn(column).hasNestedProjection();
        }

        private static PaimonColumnHandle asPaimonColumn(ConnectorColumnHandle column) {
            if (column instanceof PaimonColumnHandle) {
                return (PaimonColumnHandle) column;
            }
            throw new IllegalArgumentException(
                    "Paimon scan reuse key requires PaimonColumnHandle, got: " + column.getClass().getName());
        }

        @Override
        public boolean equals(Object object) {
            if (this == object) {
                return true;
            }
            if (!(object instanceof PaimonScanReuseKey)) {
                return false;
            }
            PaimonScanReuseKey that = (PaimonScanReuseKey) object;
            return generation == that.generation
                    && limit == that.limit
                    && countPushdown == that.countPushdown
                    && aggregatePushdown == that.aggregatePushdown
                    && coarseSplitSize == that.coarseSplitSize
                    && rustBackendCapable == that.rustBackendCapable
                    && Objects.equals(databaseName, that.databaseName)
                    && Objects.equals(tableName, that.tableName)
                    && Objects.equals(branchName, that.branchName)
                    && Objects.equals(scanOptions, that.scanOptions)
                    && Objects.equals(columnNames, that.columnNames)
                    && Objects.equals(deferredColumns, that.deferredColumns)
                    && Objects.equals(nestedProjections, that.nestedProjections)
                    && Objects.equals(filter, that.filter);
        }

        @Override
        public int hashCode() {
            return Objects.hash(databaseName, tableName, branchName,
                    scanOptions, generation, columnNames, deferredColumns, nestedProjections,
                    rustBackendCapable, filter, limit, countPushdown, aggregatePushdown, coarseSplitSize);
        }

        @Override
        public String toString() {
            return "PaimonScanReuseKey{table=" + databaseName + "." + tableName
                    + ", generation=" + generation + "}";
        }
    }
}
