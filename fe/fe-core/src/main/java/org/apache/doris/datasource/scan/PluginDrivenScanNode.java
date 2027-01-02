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

package org.apache.doris.datasource.scan;

import org.apache.doris.analysis.CaseExpr;
import org.apache.doris.analysis.CastExpr;
import org.apache.doris.analysis.ColumnAccessPath;
import org.apache.doris.analysis.Expr;
import org.apache.doris.analysis.ExprToSqlVisitor;
import org.apache.doris.analysis.ExprToThriftVisitor;
import org.apache.doris.analysis.SlotDescriptor;
import org.apache.doris.analysis.SlotId;
import org.apache.doris.analysis.SlotRef;
import org.apache.doris.analysis.TableSample;
import org.apache.doris.analysis.TableScanParams;
import org.apache.doris.analysis.TableSnapshot;
import org.apache.doris.analysis.ToSqlParams;
import org.apache.doris.analysis.TupleDescriptor;
import org.apache.doris.catalog.ArrayType;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.DatabaseIf;
import org.apache.doris.catalog.MapType;
import org.apache.doris.catalog.PartitionItem;
import org.apache.doris.catalog.StructType;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.catalog.Type;
import org.apache.doris.common.Config;
import org.apache.doris.common.UserException;
import org.apache.doris.common.profile.Counter;
import org.apache.doris.common.profile.RuntimeProfile;
import org.apache.doris.common.profile.SummaryProfile;
import org.apache.doris.common.util.Util;
import org.apache.doris.connector.ConnectorBackendCapabilities;
import org.apache.doris.connector.ConnectorStatementScopeImpl;
import org.apache.doris.connector.spi.Connector;
import org.apache.doris.connector.spi.ConnectorMetadata;
import org.apache.doris.connector.spi.ConnectorSession;
import org.apache.doris.connector.spi.ConnectorStatementScope;
import org.apache.doris.connector.spi.ConnectorTaskScheduler;
import org.apache.doris.connector.spi.handle.ConnectorColumnHandle;
import org.apache.doris.connector.spi.handle.ConnectorTableHandle;
import org.apache.doris.connector.spi.handle.PassthroughQueryTableHandle;
import org.apache.doris.connector.spi.mvcc.ConnectorMvccSnapshot;
import org.apache.doris.connector.spi.pushdown.ConnectorAnd;
import org.apache.doris.connector.spi.pushdown.ConnectorExpression;
import org.apache.doris.connector.spi.pushdown.ConnectorFilterConstraint;
import org.apache.doris.connector.spi.pushdown.FilterApplicationResult;
import org.apache.doris.connector.spi.pushdown.ProjectionApplicationResult;
import org.apache.doris.connector.spi.scan.ConnectorColumnCategory;
import org.apache.doris.connector.spi.scan.ConnectorScanPlanProvider;
import org.apache.doris.connector.spi.scan.ConnectorScanProfile;
import org.apache.doris.connector.spi.scan.ConnectorScanRange;
import org.apache.doris.connector.spi.scan.ConnectorScanRequest;
import org.apache.doris.connector.spi.scan.ConnectorSplitSource;
import org.apache.doris.connector.spi.scan.ConnectorVectorSearch;
import org.apache.doris.connector.spi.scan.ScanNodePropertiesResult;
import org.apache.doris.connector.spi.scan.ScanNodePropertyKeys;
import org.apache.doris.datasource.ExternalTable;
import org.apache.doris.datasource.SchemaCacheValue;
import org.apache.doris.datasource.connector.converter.ConnectorComputeVariantType;
import org.apache.doris.datasource.connector.converter.ExprToConnectorExpressionConverter;
import org.apache.doris.datasource.mvcc.MvccSnapshot;
import org.apache.doris.datasource.mvcc.MvccTable;
import org.apache.doris.datasource.mvcc.MvccUtil;
import org.apache.doris.datasource.mvcc.PluginDrivenMvccSnapshot;
import org.apache.doris.datasource.plugin.PluginDrivenExternalCatalog;
import org.apache.doris.datasource.plugin.PluginDrivenExternalTable;
import org.apache.doris.datasource.plugin.PluginDrivenMetadata;
import org.apache.doris.datasource.plugin.PluginDrivenSysExternalTable;
import org.apache.doris.datasource.split.FileSplit;
import org.apache.doris.datasource.split.PluginDrivenSplit;
import org.apache.doris.datasource.split.SplitAssignment;
import org.apache.doris.datasource.split.SplitProducer;
import org.apache.doris.datasource.split.SplitTaskCleanup;
import org.apache.doris.filesystem.properties.FsCacheKeys;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.glue.translator.PhysicalPlanTranslator;
import org.apache.doris.nereids.trees.plans.logical.LogicalFileScan.SelectedPartitions;
import org.apache.doris.persist.gson.GsonUtils;
import org.apache.doris.planner.PlanNodeId;
import org.apache.doris.planner.ScanContext;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.QeProcessorImpl;
import org.apache.doris.qe.SessionVariable;
import org.apache.doris.rpc.FileScanEncryption;
import org.apache.doris.spi.Split;
import org.apache.doris.system.Backend;
import org.apache.doris.thrift.TBlobReadResource;
import org.apache.doris.thrift.TColumnCategory;
import org.apache.doris.thrift.TExplainLevel;
import org.apache.doris.thrift.TFileAttributes;
import org.apache.doris.thrift.TFileCompressType;
import org.apache.doris.thrift.TFileFormatType;
import org.apache.doris.thrift.TFileRangeDesc;
import org.apache.doris.thrift.TFileTextScanRangeParams;
import org.apache.doris.thrift.TPushAggOp;
import org.apache.doris.thrift.TScanRangeLocations;
import org.apache.doris.thrift.TTableFormatFileDesc;
import org.apache.doris.thrift.TUnit;
import org.apache.doris.thrift.TVectorSearchParams;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.stream.Collectors;

/**
 * Generic scan node that delegates scan planning to the connector SPI.
 *
 * <p>Replaces connector-specific ScanNode subclasses for plugin-driven catalogs.
 * Extends {@link FileQueryScanNode} to reuse the existing split-to-Thrift
 * conversion pipeline. Uses {@code FORMAT_JNI} by default, which routes
 * to BE's JNI scanner framework.</p>
 *
 * <p>Scan flow:</p>
 * <ol>
 *   <li>{@link #getSplits} calls {@link ConnectorScanPlanProvider#planScan}
 *       to obtain {@link ConnectorScanRange}s from the connector plugin</li>
 *   <li>Each range is wrapped in a {@link PluginDrivenSplit}</li>
 *   <li>{@link FileQueryScanNode#createScanRangeLocations} distributes splits
 *       to backends</li>
 *   <li>{@link #setScanParams} populates {@link TTableFormatFileDesc} with
 *       connector-specific properties for each split</li>
 * </ol>
 */
public class PluginDrivenScanNode extends FileQueryScanNode {
    private static final int SUPPORT_ICEBERG_VARIANT_EXEC_VERSION = 12;
    private static final long MAX_STAGED_SPLIT_BYTES = 8L << 20;

    private static final Logger LOG = LogManager.getLogger(PluginDrivenScanNode.class);

    private static final String TABLE_FORMAT_TYPE = "plugin_driven";

    // Scan node property keys are declared in the public module, in ScanNodePropertyKeys: both the keys
    // this node READS from the connector's property map (file format, path partition keys, location.* and
    // the text-family attributes) and the SYNTHETIC_* keys this node INJECTS into the copies of that map it
    // passes to appendExplainInfo and populateScanLevelParams. The synthetic ones carry facts only the engine
    // knows — the native/total split counts accumulated from ConnectorScanRange.isNativeReadRange(), a VERBOSE
    // marker, the pushed-down limit, and whether the connector took ALL the filtering — and are consumed only
    // by connectors that opt in (paimon prints split stats; es decides whether to ask its source to stop
    // early). They are not real connector properties and are never forwarded to BE. Sharing the constants is
    // what keeps the inject/consume sides in lockstep — it used to be a comment.

    private final Connector connector;
    private final ConnectorSession connectorSession;

    // Set during filter pushdown; may be updated from the original table handle.
    private ConnectorTableHandle currentHandle;
    // A query TVF has no shared table identity; persisted base/sys scans retain their pre-handle observation.
    private final Optional<PluginDrivenExternalTable.MetadataRead> metadataRead;

    // Nereids partition-pruning result, injected by the translator. Defaults to NOT_PRUNED
    // so that connectors / non-partitioned tables read all partitions unless pruning applies.
    private SelectedPartitions selectedPartitions = SelectedPartitions.NOT_PRUNED;

    // Cached isBatchMode() result. isBatchMode is read on both the dispatch (FileQueryScanNode)
    // and explain (FileScanNode) paths and num_partitions_in_batch_mode is fuzzy, so cache it to
    // keep the decision stable across reads (mirrors IcebergScanNode).
    private Boolean isBatchModeCache;

    // FIX-M3 (streaming splits): when a connector opts into file-count streaming split generation
    // (ConnectorScanPlanProvider.streamingSplitEstimate >= 0), this caches that estimate and flags the
    // streaming flavor of batch mode — distinct from the partition-count flavor in shouldUseBatchMode.
    // -1 / false until computeBatchMode runs.
    private long streamingSplitEstimate = -1;
    private boolean streamingBatch;

    // FIX-E (explain gap): native (ORC/Parquet) vs total scan-range counts accumulated in getSplits()
    // from ConnectorScanRange.isNativeReadRange(), surfaced to the connector's appendExplainInfo for the
    // "paimonNativeReadSplits=<raw>/<total>" line. Default 0/0 (no native splits) before getSplits runs.
    private int nativeReadSplitNum;
    private int totalReadSplitNum;

    // Whether the connector planned a range that can be read only once (ConnectorScanRange.isSingleUse),
    // which keeps the plan from being dispatched again (cannotBeRedispatched). Set by toSplit, which the
    // asynchronous batch-mode split generation runs on other threads as well.
    private volatile boolean plannedSingleUseRange;

    // Populated from ConnectorScanPlanProvider.getScanNodePropertiesResult()
    private ScanNodePropertiesResult cachedPropertiesResult;
    private List<ConnectorColumnHandle> propertyColumns;
    private Map<String, String> scanNodeProperties;
    // Maps filtered conjunct indices (after CAST removal) back to original conjunct indices
    private List<Integer> filteredToOriginalIndex;
    private Set<SlotId> filterOnlySlots = Collections.emptySet();
    private Set<SlotId> partitionFilterInputs;

    // Memoized resolveScanProvider() result, keyed on currentHandle identity. See resolveScanProvider().
    // Volatile so the concurrent partition-batch appendBatch threads read a self-consistent (handle, provider).
    private volatile ResolvedScanProvider resolvedScanProvider;

    // Publish frozen IDs to lazy split-dispatch threads, including ranges queued before planning.
    private volatile Map<String, TBlobReadResource> blobReadResources = Collections.emptyMap();

    // This node's per-statement ConnectorMetadata. The funnel already memoizes it in the statement scope
    // (keyed by catalogId); cached here as well so the per-method resolvers don't re-hit the scope map.
    // Volatile mirrors resolvedScanProvider — keeps an off-path metadata() read race-free.
    private volatile ConnectorMetadata cachedMetadata;

    // The columns Top-N lazy materialization fetches after this scan; see setTopnLazyMaterializedColumns.
    private List<String> topnLazyMaterializedColumns = Collections.emptyList();

    // COUNT(*) providers can promise metadata-only execution before planning, but TABLESAMPLE and
    // routing decisions may invalidate that promise. Keep these plans synchronous and fence their
    // actual ranges before any old backend can receive a Variant payload.
    private boolean variantCompatibilityDeferred;

    public PluginDrivenScanNode(PlanNodeId id, TupleDescriptor desc,
            boolean needCheckColumnPriv, SessionVariable sv,
            ScanContext scanContext, Connector connector,
            ConnectorSession connectorSession, ConnectorTableHandle tableHandle) {
        this(id, desc, needCheckColumnPriv, sv, scanContext, connector, connectorSession, tableHandle,
                Optional.empty());
    }

    private PluginDrivenScanNode(PlanNodeId id, TupleDescriptor desc,
            boolean needCheckColumnPriv, SessionVariable sv, ScanContext scanContext, Connector connector,
            ConnectorSession connectorSession, ConnectorTableHandle tableHandle,
            Optional<PluginDrivenExternalTable.MetadataRead> metadataRead) {
        super(id, desc, "PluginDrivenScanNode", scanContext, needCheckColumnPriv, sv);
        this.connector = connector;
        this.connectorSession = connectorSession;
        this.currentHandle = tableHandle;
        this.metadataRead = metadataRead;
    }

    @Override
    protected void doInitialize() throws UserException {
        super.doInitialize();
        // Pin before projection pruning so every later connector decision uses this scan's snapshot.
        // The Variant compatibility fence itself runs in finalize, after Nereids prunes scan slots.
        pinMvccSnapshot();
    }

    void checkVariantBackendCompatibilityForCurrentScan(Iterable<Backend> backends)
            throws UserException {
        boolean projectsVariant = projectsComputeVariant(desc);
        if (projectsVariant && isTableLevelCountStarPushdown()
                && conjuncts.isEmpty()) {
            // Only the finalized ranges prove that sampling and batch routing did not turn a
            // metadata-count promise into a scan that decodes the projected Variant slot.
            variantCompatibilityDeferred = true;
            return;
        }
        checkVariantBackendCompatibility(projectsVariant, backends, scanContext.getBeExecVersion());
    }

    static boolean projectsComputeVariant(TupleDescriptor tuple) {
        // Nested-column pruning updates the effective slot type but deliberately keeps the original
        // Column metadata; compatibility must follow the payload this scan actually projects.
        return tuple.getSlots().stream().anyMatch(slot -> containsComputeVariant(slot.getType()));
    }

    private static boolean containsComputeVariant(Type type) {
        if (type instanceof ConnectorComputeVariantType) {
            // Only the connector-specific subtype guarantees a V2 execution carrier when the
            // global storage-format switch is disabled.
            return true;
        }
        if (type instanceof ArrayType) {
            return containsComputeVariant(((ArrayType) type).getItemType());
        }
        if (type instanceof MapType) {
            MapType map = (MapType) type;
            return containsComputeVariant(map.getKeyType()) || containsComputeVariant(map.getValueType());
        }
        if (type instanceof StructType) {
            return ((StructType) type).getFields().stream()
                    .anyMatch(field -> containsComputeVariant(field.getType()));
        }
        return false;
    }

    static void checkVariantBackendCompatibility(boolean projectsVariant, Iterable<Backend> backends,
            int beExecVersion)
            throws UserException {
        if (!projectsVariant) {
            return;
        }
        if (beExecVersion < SUPPORT_ICEBERG_VARIANT_EXEC_VERSION) {
            // The query-wide execution version covers every eligible backend, including ordinary
            // rolling-upgrade nodes that are not marked as cloud smooth-upgrade sources.
            throw new UserException("Iceberg Variant requires backend execution version "
                    + SUPPORT_ICEBERG_VARIANT_EXEC_VERSION + " or newer during rolling upgrade");
        }
        for (Backend backend : backends) {
            if (backend.isSmoothUpgradeSrc()) {
                // Old backends cannot distinguish the logical Variant from its physical carrier,
                // so scheduling this projection there could corrupt the result shape.
                throw new UserException("Iceberg Variant is unavailable while backend "
                        + backend.getId() + " is a smooth upgrade source");
            }
        }
    }

    // Lazily resolves this node's ConnectorMetadata through the per-statement funnel and caches it, so the
    // per-method resolvers below share one instance for the statement instead of rebuilding it each time.
    private ConnectorMetadata metadata() {
        ConnectorMetadata m = cachedMetadata;
        if (m == null) {
            m = PluginDrivenMetadata.get(connectorSession, connector);
            cachedMetadata = m;
        }
        return m;
    }

    private <T> T readMetadata(Supplier<T> operation) {
        return metadataRead.isPresent() ? metadataRead.get().execute(operation) : operation.get();
    }

    /**
     * Creates a PluginDrivenScanNode by resolving the connector, session, and table handle
     * from the plugin-driven catalog and table.
     */
    public static PluginDrivenScanNode create(PlanNodeId id, TupleDescriptor desc,
            boolean needCheckColumnPriv, SessionVariable sv,
            ScanContext scanContext, PluginDrivenExternalCatalog catalog,
            PluginDrivenExternalTable table) {
        Connector connector = catalog.getConnector();
        ConnectorSession session = catalog.buildConnectorSession();
        ConnectorMetadata metadata = PluginDrivenMetadata.get(session, connector);
        PluginDrivenExternalTable.MetadataRead read = table.observeConnectorMetadata(session, metadata);
        // Resolve through the table's sys-aware seam (NOT raw metadata.getTableHandle): for a normal
        // table this is identical to getTableHandle(session, dbName, remoteName), but for a
        // PluginDrivenSysExternalTable the override returns the connector's SYSTEM handle (carrying
        // sysTableName + forceJni), so the scan path threads force-JNI correctly for binlog/audit_log.
        ConnectorTableHandle handle = table.resolveConnectorTableHandle(session, metadata)
                // Use analysis semantics and local names: mapped remote identifiers are connector internals and
                // a generic RuntimeException would be reported as ERR_UNKNOWN_ERROR by EXPLAIN.
                .orElseThrow(() -> new AnalysisException(
                        "Table '" + catalog.getName() + "."
                                + (table.getDb() == null ? "" : table.getDb().getFullName()) + "." + table.getName()
                                + "' does not exist"));
        return new PluginDrivenScanNode(id, desc, needCheckColumnPriv, sv,
                scanContext, connector, session, handle, Optional.of(read));
    }

    /**
     * Resolves the scan plan provider for the table being scanned, allowing a heterogeneous gateway
     * connector to select a per-table (per-format) provider. Keyed on {@link #currentHandle} — the
     * same handle the rest of the scan uses (pushdown may refine it, but a table's format, and thus
     * the selected provider, does not change across a scan). For every single-format connector the
     * SPI default ignores the handle and returns the connector-level provider, so this stays
     * byte-identical to the former {@code connector.getScanPlanProvider()} and may still be
     * {@code null} for connectors without scan capability.
     */
    private ConnectorScanPlanProvider resolveScanProvider() {
        // Memoized per currentHandle IDENTITY. The provider is a pure function of currentHandle (SPI contract:
        // providers are built fresh/stateless per call and the selected provider does not change across a scan),
        // so the per-split getFileCompressType / getDeleteFiles hot path reuses one instance instead of
        // re-allocating + TCCL-swapping a provider per split. currentHandle is only refined (a new object) during
        // early pushdown/pin, before split enumeration; an identity miss re-resolves — making this byte-identical
        // to calling connector.getScanPlanProvider(currentHandle) every time. The immutable holder is published via
        // one volatile write so the concurrent partition-batch appendBatch threads always read a self-consistent
        // (handle, provider) pair; a null provider (no scan capability) is cached and returned correctly.
        ResolvedScanProvider cached = resolvedScanProvider;
        if (cached == null || cached.handle != currentHandle) {
            cached = new ResolvedScanProvider(currentHandle, connector.getScanPlanProvider(currentHandle));
            resolvedScanProvider = cached;
        }
        return cached.provider;
    }

    @Override
    protected String getHiveParquetTimeZone() throws UserException {
        ConnectorScanPlanProvider scanProvider = resolveScanProvider();
        if (scanProvider == null || !onPluginClassLoader(
                scanProvider, scanProvider::usesHiveParquetInt96TimeZone)) {
            return "";
        }
        TableIf table = getTargetTable();
        if (!(table instanceof ExternalTable)) {
            return "";
        }
        // The provider capability owns the file semantics; a plugin catalog type is intentionally
        // not required to masquerade as a built-in HMS or Hudi catalog to consume this setting.
        return ((ExternalTable) table).getConfiguredHiveParquetTimeZone();
    }

    @Override
    protected boolean applyColumnDefaultsOnRead() {
        ConnectorScanPlanProvider scanProvider = resolveScanProvider();
        return scanProvider == null || onPluginClassLoader(
                scanProvider, scanProvider::applyColumnDefaultsOnRead);
    }

    private ConnectorVectorSearch vectorSearch;
    private List<Expr> vectorPrefilter = Collections.emptyList();

    public void setVectorSearch(ConnectorVectorSearch vectorSearch) {
        this.vectorSearch = vectorSearch;
    }

    public void setVectorPrefilter(List<Expr> prefilter) {
        this.vectorPrefilter = prefilter;
    }

    /**
     * Immutable (handle, provider) pair for {@link #resolveScanProvider()}'s memo. Both fields final so a single
     * volatile write of the holder safely publishes the pair to concurrent readers (no torn new-key/old-provider
     * view). {@code provider} may be {@code null} for a connector without scan capability.
     */
    private static final class ResolvedScanProvider {
        private final ConnectorTableHandle handle;
        private final ConnectorScanPlanProvider provider;

        ResolvedScanProvider(ConnectorTableHandle handle, ConnectorScanPlanProvider provider) {
            this.handle = handle;
            this.provider = provider;
        }
    }

    /**
     * Injects the Nereids partition-pruning result. Called by the translator so the pruned
     * partition set can be pushed down to the connector's scan plan (see {@link #getSplits}).
     */
    public void setSelectedPartitions(SelectedPartitions selectedPartitions) {
        this.selectedPartitions = selectedPartitions;
        // Streaming starts before getSplits(); publish both exact and unknown counts at this common
        // injection boundary, including the eager fallback used by partition-aware SQL block rules.
        long[] partitionCounts = displayPartitionCounts(selectedPartitions);
        if (partitionCounts != null) {
            this.selectedPartitionNum = partitionCounts[0];
            this.totalPartitionNum = partitionCounts[1];
        }
    }

    /**
     * Resolves the pruned partition spec strings to push to the connector SPI.
     *
     * <p>Mirrors legacy {@code MaxComputeScanNode.getSplits()} three-state handling:</p>
     * <ul>
     *   <li>not pruned (NOT_PRUNED / non-partitioned) &rarr; {@code null}: scan all partitions;</li>
     *   <li>pruned to a non-empty set &rarr; that set's partition names;</li>
     *   <li>pruned to zero partitions &rarr; empty list: caller short-circuits with no splits.</li>
     * </ul>
     */
    static List<String> resolveRequiredPartitions(SelectedPartitions selectedPartitions) {
        return resolveRequiredPartitions(selectedPartitions, false);
    }

    /**
     * Overload that lets a PREDICATE-DRIVEN connector opt out of the genuine prune-to-zero short-circuit.
     *
     * <p>A connector whose {@link ConnectorScanPlanProvider#ignorePartitionPruneShortCircuit()} is {@code
     * true} (e.g. paimon, whose {@code planScan} ignores {@code requiredPartitions} and re-plans through the
     * SDK with the pushed predicate) must NOT be short-circuited to zero rows when FE pruning genuinely empties
     * the partition set — e.g. {@code col = <value absent from every partition>} prunes every partition away,
     * yet planScan must still run and answer from the pushed predicate. For such a connector a prune-to-zero
     * maps to {@code null} (scan-all) instead of the empty list, exactly as the legacy {@code PaimonScanNode}
     * (which never consults {@code selectedPartitions}). A non-empty pruned set is still forwarded unchanged.
     * (Note: {@code col IS NULL} over a connector-supplied genuine-NULL partition now prunes ACCURATELY to that
     * {@code NullLiteral} partition — a non-empty set — so it no longer relies on this opt-out; see
     * {@code PluginDrivenExternalTable.toListPartitionItem}.) For every other connector
     * ({@code ignorePartitionPruneShortCircuit=false}) the behavior is identical to
     * {@link #resolveRequiredPartitions(SelectedPartitions)}.</p>
     */
    static List<String> resolveRequiredPartitions(SelectedPartitions selectedPartitions,
            boolean ignorePartitionPruneShortCircuit) {
        if (selectedPartitions == null || !selectedPartitions.isPruned) {
            return null;
        }
        // A predicate-driven connector re-plans through its SDK with the pushed predicate (its planScan
        // ignores requiredPartitions), so a GENUINE prune-to-zero must NOT short-circuit the scan — return
        // scan-all (null) and let planScan answer from the predicate (e.g. paimon `col = <value absent from
        // every partition>`). Master PaimonScanNode parity.
        if (ignorePartitionPruneShortCircuit && selectedPartitions.selectedPartitions.isEmpty()) {
            return null;
        }
        return new ArrayList<>(selectedPartitions.selectedPartitions.keySet());
    }

    /** Whether an opt-out connector must distinguish this scan-all encoding from an unpruned scan. */
    static boolean partitionsPrunedToEmpty(SelectedPartitions selectedPartitions,
            boolean ignorePartitionPruneShortCircuit) {
        return ignorePartitionPruneShortCircuit
                && selectedPartitions != null
                && selectedPartitions.isPruned
                && selectedPartitions.totalPartitionNum > 0
                && selectedPartitions.selectedPartitions.isEmpty();
    }

    /**
     * Partition counts to surface on this scan node — {@code {selectedPartitionNum, totalPartitionNum}}
     * — or {@code null} to leave the fields at their default (nothing to show). Drives the EXPLAIN
     * {@code partition=N/M} line and SQL-block-rule enforcement (via {@code getSelectedPartitionNum()}).
     *
     * <p>Mirrors legacy {@code MaxComputeScanNode}'s display gate: any <em>real</em> partition selection
     * reports {@code size/total}, whereas the {@link SelectedPartitions#NOT_PRUNED} sentinel
     * (non-partitioned table, or one not supporting internal pruning) reports nothing.</p>
     *
     * <p>The gate is {@code != NOT_PRUNED}, deliberately <b>not</b> {@code isPruned}: a partitioned table
     * queried without a partition predicate keeps the initial all-partitions selection from
     * {@link ExternalTable#initSelectedPartitions} ({@code isPruned=false} but a full, non-{@code
     * NOT_PRUNED} map; {@code PruneFileScanPartition} only runs under a {@code LogicalFilter}), and must
     * still report {@code partition=total/total} (e.g. {@code SELECT *} over a 2-partition table &rarr;
     * {@code 2/2}). An {@code isPruned} gate wrongly shows {@code 0/0}. This differs from the connector
     * pushdown gate ({@link #resolveRequiredPartitions}, which stays {@code isPruned}): an unpruned scan
     * must read ALL partitions, so it pushes no partition restriction.</p>
     */
    static long[] displayPartitionCounts(SelectedPartitions selectedPartitions) {
        if (selectedPartitions == null || selectedPartitions.isNotPruned()) {
            return null;
        }
        if (selectedPartitions.isNativePlanning()) {
            return new long[] {-1, -1};
        }
        return new long[] {
                selectedPartitions.selectedPartitions.size(), selectedPartitions.totalPartitionNum};
    }

    /**
     * The {@code selectedPartitionNum} to surface (EXPLAIN {@code partition=N/M} + {@code sql_block_rule}
     * {@code partition_num}): the connector's real scanned-partition count when it reports one
     * ({@link ConnectorScanPlanProvider#scannedPartitionCount}), else the engine's Nereids-pruned count
     * (the {@code displayPartitionCounts} value already set on the node).
     *
     * <p>A predicate-driven connector (paimon manifest pruning, iceberg hidden/transform partitioning)
     * scans fewer distinct partitions than Nereids' declared-partition-column pruning can see, so its
     * reported count is the faithful one. Directory-partitioned / requiredPartition-driven connectors
     * (hive, MaxCompute) report {@code empty} and keep the Nereids count (the two coincide).</p>
     *
     * <p>Suppressed under {@code COUNT(*)} pushdown: the connector collapses its splits into one count
     * range (paimon {@code countRepresentative}, iceberg's single count range), so per-partition info is
     * lost from the returned ranges — the engine keeps its conservative Nereids count there (Nereids
     * &ge; real, so the {@code partition_num} guard only tightens, never under-blocks). Pure so the gate
     * is unit-testable.</p>
     */
    static long resolveSelectedPartitionNum(long nereidsSelectedPartitionNum, boolean countPushdown,
            OptionalLong connectorScannedPartitionCount) {
        if (!countPushdown && connectorScannedPartitionCount.isPresent()) {
            return connectorScannedPartitionCount.getAsLong();
        }
        return nereidsSelectedPartitionNum;
    }

    /**
     * Write the connector's SDK scan diagnostics ({@link ConnectorScanProfile}s harvested during planScan)
     * into this query's profile execution summary. Looks up the query's {@link SummaryProfile} and delegates
     * the tree-building to the pure {@link #writeScanProfilesInto}. No-op when there is no profile (e.g. a
     * statement not collecting one) or nothing to write.
     */
    private void appendConnectorScanProfiles(List<ConnectorScanProfile> profiles) {
        if (profiles == null || profiles.isEmpty()) {
            return;
        }
        SummaryProfile summaryProfile = SummaryProfile.getSummaryProfile(ConnectContext.get());
        if (summaryProfile == null) {
            return;
        }
        writeScanProfilesInto(summaryProfile.getExecutionSummary(), profiles);
    }

    private void collectAndAppendConnectorScanProfiles(ConnectorScanPlanProvider scanProvider) {
        List<ConnectorScanProfile> profiles = onPluginClassLoader(scanProvider,
                () -> scanProvider.collectScanProfiles(connectorSession));
        appendConnectorScanProfiles(profiles);
    }

    static <T> T executeWithProfileFinalization(Supplier<T> operation, Runnable profileFinalizer) {
        boolean operationCompleted = false;
        try {
            T result = operation.get();
            operationCompleted = true;
            profileFinalizer.run();
            return result;
        } catch (RuntimeException failure) {
            if (!operationCompleted) {
                try {
                    profileFinalizer.run();
                } catch (RuntimeException profileFailure) {
                    failure.addSuppressed(profileFailure);
                }
            }
            throw failure;
        }
    }

    static final class SubmittedTaskFinalizer {
        private final Runnable finalizer;
        private final AtomicInteger outstandingTasks = new AtomicInteger();
        private final AtomicBoolean dispatchClosed = new AtomicBoolean();
        private final AtomicBoolean finalized = new AtomicBoolean();

        SubmittedTaskFinalizer(Runnable finalizer) {
            this.finalizer = finalizer;
        }

        void taskSubmitted() {
            outstandingTasks.incrementAndGet();
        }

        void taskFinished() {
            outstandingTasks.decrementAndGet();
            finalizeIfReady();
        }

        void closeDispatch() {
            dispatchClosed.set(true);
            finalizeIfReady();
        }

        private void finalizeIfReady() {
            if (dispatchClosed.get() && outstandingTasks.get() == 0
                    && finalized.compareAndSet(false, true)) {
                finalizer.run();
            }
        }
    }

    private List<Split> finishPrunedToZeroScan(ConnectorScanPlanProvider scanProvider) {
        collectAndAppendConnectorScanProfiles(scanProvider);
        return Collections.emptyList();
    }

    /**
     * Transcribe connector-supplied scan profiles into {@code executionSummary}: get-or-create a group named
     * {@link ConnectorScanProfile#getGroupName()}, add a child named {@link ConnectorScanProfile#getScanLabel()},
     * and write each metric as an info string. Purely connector-agnostic (no source-type branch) — the engine
     * only transcribes what the connector produced. Pure and takes a bare {@link RuntimeProfile} so the
     * tree-building is unit-testable without a {@code ConnectContext}.
     */
    static void writeScanProfilesInto(RuntimeProfile executionSummary, List<ConnectorScanProfile> profiles) {
        if (executionSummary == null || profiles == null || profiles.isEmpty()) {
            return;
        }
        // Batch-mode scan nodes can publish from different metadata workers at the same time. Serialize the
        // complete get-or-create/add sequence on the shared execution summary so two workers cannot replace one
        // another's group. Duplicate labels are retained with a suffix (self-join / repeated scan), rather than
        // relying on RuntimeProfile.addChild's replace-by-name behavior.
        synchronized (executionSummary) {
            for (ConnectorScanProfile profile : profiles) {
                RuntimeProfile group = executionSummary.getChildMap().get(profile.getGroupName());
                if (group == null) {
                    group = new RuntimeProfile(profile.getGroupName());
                    executionSummary.addChild(group, true);
                }
                String scanLabel = uniqueScanLabel(group, profile.getScanLabel());
                RuntimeProfile scan = new RuntimeProfile(scanLabel);
                for (Map.Entry<String, String> entry : profile.getMetrics().entrySet()) {
                    scan.addInfoString(entry.getKey(), entry.getValue());
                }
                group.addChild(scan, true);
            }
        }
    }

    private static String uniqueScanLabel(RuntimeProfile group, String requestedLabel) {
        if (!group.getChildMap().containsKey(requestedLabel)) {
            return requestedLabel;
        }
        int suffix = 2;
        while (group.getChildMap().containsKey(requestedLabel + " #" + suffix)) {
            suffix++;
        }
        return requestedLabel + " #" + suffix;
    }

    @Override
    public String getNodeExplainString(String prefix, TExplainLevel detailLevel) {
        StringBuilder output = new StringBuilder();
        if (vectorSearch != null) {
            TVectorSearchParams vector =
                    vectorSearch.getRequest().getSearchQuery().getVectorSearch();
            output.append(prefix).append("annSortColumnName=").append(vector.getColumn())
                    .append(", annSortLimit=").append(vector.getTopK())
                    .append(", annMetric=").append(vector.getMetric()).append("\n");
        }
        if (currentHandle instanceof PassthroughQueryTableHandle) {
            output.append(prefix).append("TABLE VALUE FUNCTION\n");
            String query = ((PassthroughQueryTableHandle) currentHandle).getQuery();
            output.append(prefix).append("QUERY: ").append(query).append("\n");
        } else {
            Map<String, String> props = getOrLoadScanNodeProperties();
            String query = props.get(ScanNodePropertyKeys.REMOTE_QUERY);
            output.append(prefix).append("TABLE: ")
                    .append(desc.getTable().getNameWithFullQualifiers()).append("\n");
            // Surface the backing connector/catalog type (e.g. es, jdbc, max_compute) so the
            // generic node name does not hide which connector this scan delegates to. Reuses the
            // same getDatabase().getCatalog() chain getNameWithFullQualifiers() already walks here.
            // A file table function whose format a plugin reads (s3(... "format" = <name>)) has no
            // database: its connector belongs to no catalog, and its session is named after the format.
            DatabaseIf<?> database = desc.getTable().getDatabase();
            output.append(prefix).append("CONNECTOR: ")
                    .append(database != null ? database.getCatalog().getType() : connectorSession.getCatalogName())
                    .append("\n");
            if (query != null) {
                output.append(prefix).append("QUERY: ").append(query).append("\n");
            }
            if (!conjuncts.isEmpty()) {
                Expr expr = convertConjunctsToAndCompoundPredicate(conjuncts);
                output.append(prefix).append("PREDICATES: ")
                        .append(expr.accept(ExprToSqlVisitor.INSTANCE, ToSqlParams.WITH_TABLE))
                        .append("\n");
            }
            // FIX-E (explain gap): the parent FileScanNode emits an
            // "inputSplitNum=N, totalFileSize=X, scanRanges=Y" line that this override drops by not
            // calling super (legacy PaimonScanNode inherited it via super.getNodeExplainString;
            // test_paimon_predict asserts inputSplitNum=N). Re-emit it byte-for-byte (incl. the
            // (approximate) batch prefix) from the same selectedSplitNum/totalFileSize/scanRangeLocations
            // the parent populates in createScanRangeLocations, immediately before partition=N/M to match
            // FileScanNode ordering. Emitted UNCONDITIONALLY for every plugin connector — like the sibling
            // partition=N/M (below) and pushdown agg= lines — since it is universal FileScanNode info, not
            // connector-specific (no source-type branch in this generic node).
            output.append(prefix);
            if (isBatchMode()) {
                output.append("(approximate)");
            }
            output.append("inputSplitNum=").append(selectedSplitNum).append(", totalFileSize=")
                    .append(totalFileSize).append(", scanRanges=").append(scanRangeLocations.size())
                    .append("\n");
            // Partition-pruning summary (selected/total), mirroring the parent
            // FileScanNode.getNodeExplainString()'s `partition=N/M` line. This override replaces the
            // parent's body wholesale (custom TABLE/QUERY/PREDICATES format), so it must re-emit the
            // line itself; the counts are populated from the Nereids pruning result in
            // getSplits()/startSplit() (see setSelectedPartitions). A connector-filtered selection does not
            // know the table's total without enumerating every partition, so an unknown total stays `?`;
            // rendering must not trigger the unfiltered metadata lookup this PR exists to avoid.
            if (selectedPartitions != null && selectedPartitions.isNativePlanning()) {
                output.append(prefix).append("partition=unknown (native planning)\n");
            } else {
                output.append(prefix).append("partition=").append(selectedPartitionNum)
                        .append("/").append(totalPartitionNum < 0 ? "?" : totalPartitionNum).append("\n");
            }
            // FIX-E / FIX-R3-RESIDUAL (explain gap): the VERBOSE per-backend block (the backends: list,
            // per-file "path start/length" lines, and dataFileNum/deleteFileNum/deleteSplitNum) lives in
            // the parent FileScanNode but this override does not call super, so re-emit it under the SAME
            // gate the parent uses: VERBOSE && !isBatchMode() (FileScanNode#getNodeExplainString). Emitted
            // UNCONDITIONALLY for every plugin connector -- like the sibling inputSplitNum / partition=N/M
            // (above) and pushdown agg= (below) lines -- because it is universal FileScanNode info, not
            // connector-specific: NO source-name branch belongs in this generic node (a "paimon".equals(
            // getType()) gate here previously dropped it for non-paimon connectors). This RESTORES the
            // block that legacy MaxComputeScanNode / TrinoConnectorScanNode inherited from FileScanNode
            // pre-cutover, and is consistent for every FILE_SCAN plugin connector (es/jdbc render their
            // synthetic per-split path; connectors with no delete files render deleteFileNum=0 via
            // getDeleteFiles -> empty). Connector-SPECIFIC EXPLAIN stays delegated to
            // ConnectorScanPlanProvider.appendExplainInfo below; this block is emitted before that
            // delegation so the ordering matches the legacy PaimonScanNode (FileScanNode body, then the
            // connector's lines).
            if (detailLevel == TExplainLevel.VERBOSE && !isBatchMode()) {
                appendBackendScanRangeDetail(output, prefix);
            }
            // R5 (explain gap): FileScanNode#getNodeExplainString emits the cardinality/avgRowSize/numNodes
            // line right after the VERBOSE block; this override drops it by not calling super, so
            // test_hive_statistics_p0's `cardinality=66` assertion failed. Re-emit it verbatim -- like the
            // sibling inputSplitNum / partition / backend-detail / nested-columns lines -- because row-count
            // stats visibility is universal FileScanNode info, not connector-specific (the cardinality field
            // is populated for every plugin FileScan via PhysicalPlanTranslator#setCardinality).
            output.append(prefix);
            if (cardinality > 0) {
                output.append(String.format("cardinality=%s, ", cardinality));
            }
            if (avgRowSize > 0) {
                output.append(String.format("avgRowSize=%s, ", avgRowSize));
            }
            output.append(String.format("numNodes=%s", numNodes)).append("\n");
            // F6/F7 (explain gap): the parent FileScanNode emits the "nested columns:" block (pruned type /
            // sub path / all + predicate access paths) via printNestedColumns, which this override drops by
            // not calling super, so the ENTIRE block vanished for every plugin FileScan connector (broader
            // than iceberg). Re-emit it -- like the sibling inputSplitNum / partition / backend-detail lines --
            // because nested-column-pruning visibility is universal FileScanNode info, not connector-specific.
            // printNestedColumns is connector-agnostic here: this node is a PluginDrivenScanNode (never an
            // IcebergScanNode), so it takes the generic name-join path (PlanNode:954/970) and the legacy
            // iceberg field-id merge arms (PlanNode:949/965) stay dead -- the field-id-annotated access-path
            // form (col(3).sub(5)) is deliberately NOT reproduced (cosmetic, tracked as FU-h10-deadcode; the
            // BE still receives the id-form path). Emitted before the connector delegation so the FileScanNode
            // body parts precede the connector's lines (matches legacy: base, then icebergPredicatePushdown).
            printNestedColumns(output, prefix, getTupleDesc());
            // Delegate connector-specific EXPLAIN info to the SPI. Thread the native/total split counts
            // (FIX-E) the node accumulated in getSplits() into a copy of the props map via the synthetic
            // keys, so a connector that distinguishes native/JNI reads (paimon) can emit its
            // "paimonNativeReadSplits=<raw>/<total>" line without an SPI signature change. The copy keeps
            // the cached scanNodeProperties unpolluted; non-paimon providers ignore the extra keys.
            ConnectorScanPlanProvider scanProvider = resolveScanProvider();
            if (scanProvider != null) {
                Map<String, String> explainProps = new HashMap<>(props);
                explainProps.put(ScanNodePropertyKeys.SYNTHETIC_NATIVE_READ_SPLITS, String.valueOf(nativeReadSplitNum));
                explainProps.put(ScanNodePropertyKeys.SYNTHETIC_TOTAL_READ_SPLITS, String.valueOf(totalReadSplitNum));
                // Tracking indices belong to the original predicates; EXPLAIN sees the final residual list.
                injectPushdownFacts(explainProps, limit, conjuncts.isEmpty(),
                        isTableLevelCountStarPushdown() && conjuncts.isEmpty());
                if (detailLevel == TExplainLevel.VERBOSE) {
                    explainProps.put(ScanNodePropertyKeys.SYNTHETIC_EXPLAIN_VERBOSE, "true");
                }
                onPluginClassLoader(scanProvider, () -> {
                    scanProvider.appendExplainInfo(output, prefix, explainProps);
                    return null;
                });
            }
            // FIX-E (explain gap): the "pushdown agg=<op> (n)" line lives in the parent FileScanNode
            // but this override does not call super. Re-emit it for ALL plugin connectors (universally
            // correct — its absence on plugin nodes is itself an inconsistency vs every other
            // FileScanNode). When a no-grouping COUNT(*) is pushed down, tableLevelRowCount is set in
            // getSplits() from the connector's precomputed count (or stays -1 -> the (-1) sentinel).
            output.append(prefix).append(String.format("pushdown agg=%s", getPushDownAggNoGroupingOp()));
            if (isTableLevelCountStarPushdown()) {
                output.append(" (").append(tableLevelRowCount).append(")");
            }
            output.append("\n");
        }
        if (useTopnFilter()) {
            String topnFilterSources = String.join(",",
                    topnFilterSortNodes.stream()
                            .map(node -> node.getId().asInt() + "").collect(Collectors.toList()));
            output.append(prefix).append("TOPN OPT:").append(topnFilterSources).append("\n");
        }
        return output.toString();
    }

    @Override
    protected TFileFormatType getFileFormatType() throws UserException {
        Map<String, String> props = getOrLoadScanNodeProperties();
        String format = props.get(ScanNodePropertyKeys.FILE_FORMAT_TYPE);
        if (format != null) {
            return mapFileFormatType(format);
        }
        return TFileFormatType.FORMAT_JNI;
    }

    @Override
    protected List<String> getPathPartitionKeys() throws UserException {
        // Asked first while the node initializes, before the filter is attached: a provider that can name
        // the columns directly spares building its whole property map, which is rebuilt once the filter is in.
        ConnectorScanPlanProvider scanProvider = resolveScanProvider();
        if (scanProvider != null) {
            Optional<List<String>> named = onPluginClassLoader(scanProvider,
                    () -> scanProvider.getPathPartitionKeys(connectorSession, currentHandle));
            if (named.isPresent()) {
                return named.get();
            }
        }
        Map<String, String> props = getOrLoadScanNodeProperties();
        // Only the array preserves column boundaries when a source name contains a comma.
        String keyArray = props.get(ScanNodePropertyKeys.PATH_PARTITION_KEYS + ".json");
        if (keyArray != null) {
            return Arrays.asList(GsonUtils.GSON.fromJson(keyArray, String[].class));
        }
        String keys = props.get(ScanNodePropertyKeys.PATH_PARTITION_KEYS);
        if (keys != null && !keys.isEmpty()) {
            return Arrays.asList(keys.split(","));
        }
        return Collections.emptyList();
    }

    /**
     * Classifies a query slot's column for the BE reader (C2 WS-SYNTH-READ). This is the generic,
     * connector-agnostic port of the per-connector overrides (legacy {@code IcebergScanNode.classifyColumn},
     * {@code HiveScanNode}, {@code TVFScanNode}): it must keep the synthesized / generated special columns
     * out of the file-read set so they are materialized by the connector reader rather than read from a data
     * file where they do not exist.
     *
     * <p>Two sources, no connector-type branching:</p>
     * <ul>
     *   <li>{@code __DORIS_GLOBAL_ROWID_COL__*} — the engine-wide lazy-materialization row-id (injected by
     *       {@code LazyMaterializeTopN}, also classified by {@code HiveScanNode}/{@code TVFScanNode}) is a
     *       generic Doris mechanism, so it is classified here as {@code SYNTHESIZED} directly.</li>
     *   <li>connector special columns (e.g. iceberg's hidden row-id / v3 row-lineage) are classified by the
     *       connector through {@link ConnectorScanPlanProvider#classifyColumn(String)}, so no iceberg (or any
     *       connector) knowledge leaks into the generic node.</li>
     * </ul>
     * Everything else falls through to {@code super} (partition key / regular).
     */
    @Override
    protected TColumnCategory classifyColumn(String name, List<String> partitionKeys) {
        if (name.startsWith(Column.GLOBAL_ROWID_COL)) {
            return TColumnCategory.SYNTHESIZED;
        }
        ConnectorColumnCategory category = classifyColumnByConnector(name);
        if (category == ConnectorColumnCategory.SYNTHESIZED) {
            return TColumnCategory.SYNTHESIZED;
        }
        if (category == ConnectorColumnCategory.GENERATED) {
            return TColumnCategory.GENERATED;
        }
        return super.classifyColumn(name, partitionKeys);
    }

    /**
     * Asks the connector how to classify a special column (iceberg's hidden row-id / v3 row-lineage), so no
     * connector knowledge leaks into {@link #classifyColumn}. Package-private + overridable so the mapping is
     * unit-testable on a Mockito mock without a live connector (mirrors {@link #sysTableSupportsTimeTravel}).
     * A connector with no scan provider (no scan capability) contributes no special columns ({@code DEFAULT}).
     */
    ConnectorColumnCategory classifyColumnByConnector(String columnName) {
        if (vectorSearch != null && vectorSearch.getDistanceColumn().equalsIgnoreCase(columnName)) {
            return ConnectorColumnCategory.SYNTHESIZED;
        }
        ConnectorScanPlanProvider scanProvider = resolveScanProvider();
        if (scanProvider == null) {
            return ConnectorColumnCategory.DEFAULT;
        }
        return onPluginClassLoader(scanProvider, () -> scanProvider.classifyColumn(columnName));
    }

    /**
     * Asks the connector which columns BE must read for this scan even when the query references none of them
     * ({@link ConnectorScanPlanProvider#getMustReadColumns}), so the translator can keep their slots instead of
     * pruning them ({@code PhysicalPlanTranslator.preserveConnectorMustReadSlots}, the plugin-table counterpart
     * of {@code preserveExtraStorageKeySlots} for aggregate / merge-on-read unique-key OLAP tables).
     *
     * <p>Asked through the SAME memoized provider the rest of the scan uses, so a connector that memoizes the
     * decision on its provider instance answers this question and plans its splits from one decision — the
     * whole point, since a column preserved here and a split plan that assumes otherwise disagree silently.
     * A connector with no scan provider (no scan capability) needs nothing. Public + overridable because the
     * caller is the translator, in another package, and so the preservation is unit-testable without a live
     * connector (mirrors {@link #classifyColumnByConnector}, whose caller is this class).</p>
     */
    public Set<String> mustReadColumnsFromConnector() {
        ConnectorScanPlanProvider scanProvider = resolveScanProvider();
        if (scanProvider == null) {
            return Collections.emptySet();
        }
        Set<String> columns = onPluginClassLoader(scanProvider,
                () -> scanProvider.getMustReadColumns(connectorSession, currentHandle));
        Set<String> required = columns == null ? new HashSet<>() : new HashSet<>(columns);
        if (vectorSearch != null) {
            for (Expr predicate : vectorPrefilter) {
                List<SlotRef> slots = new ArrayList<>();
                predicate.collect(SlotRef.class, slots);
                slots.forEach(slot -> required.add(slot.getColumnName()));
            }
        }
        return required;
    }

    /**
     * Lets the owning connector adjust the compression type this node inferred from the split's file path
     * before it is shipped to BE, WITHOUT any source-specific code here: the base inference runs first, then
     * the connector's {@link ConnectorScanPlanProvider#adjustFileCompressType} (identity by default) gets the
     * final say. Hive uses it to remap {@code LZ4FRAME -> LZ4BLOCK} (hadoop writes {@code .lz4} as block codec);
     * every other connector inherits the identity default and is byte-unchanged. A connector with no scan
     * provider keeps the inferred type. Mirrors {@link #classifyColumnByConnector} (same resolve + TCCL pin).
     */
    @Override
    protected TFileCompressType getFileCompressType(FileSplit fileSplit) throws UserException {
        TFileCompressType inferred = super.getFileCompressType(fileSplit);
        ConnectorScanPlanProvider scanProvider = resolveScanProvider();
        if (scanProvider == null) {
            return inferred;
        }
        return onPluginClassLoader(scanProvider, () -> scanProvider.adjustFileCompressType(inferred));
    }

    @Override
    protected TableIf getTargetTable() throws UserException {
        return desc.getTable();
    }

    @Override
    protected List<Column> getPinnedBaseSchema() throws UserException {
        List<Column> full = resolvePinnedFullSchema();
        // Mirror ExternalTable.getBaseSchema(false): the visible columns of the pinned full schema.
        return full != null ? visibleColumns(full) : super.getPinnedBaseSchema();
    }

    @Override
    protected List<Column> getPinnedFullSchema() throws UserException {
        List<Column> full = resolvePinnedFullSchema();
        return full != null ? full : super.getPinnedFullSchema();
    }

    /**
     * This scan reference's table schema AS OF its own pinned snapshot, or {@code null} when there is no
     * explicit pin for THIS reference (latest / sys table / non-plugin table) so the caller keeps the
     * version-blind ambient default. Resolves the pin exactly like {@link #pinMvccSnapshot()} — by this
     * reference's own selectors — so a statement pinning the same table at several versions keeps each
     * scan's schema independent instead of collapsing to the table's latest schema.
     *
     * <p>Only an explicit pin (snapshot present) diverges from the default. A latest reference resolves
     * empty here and falls back to the no-arg ambient {@code getFullSchema()} (NOT
     * {@code getFullSchema(Optional.empty())}, which would strip ambient resolution — see
     * {@link org.apache.doris.datasource.ExternalTable#getFullSchema()}).</p>
     */
    private List<Column> resolvePinnedFullSchema() throws UserException {
        TableIf table = getTargetTable();
        if (table instanceof PluginDrivenSysExternalTable) {
            // The same empty-context hole pinMvccSnapshot and buildColumnHandles close, reached through the
            // POSITION-MAPPING half. A sys table is not an MvccTable and BindRelation returns from
            // handleMetaTable BEFORE loadSnapshots, so the context lookup below is empty by construction and
            // this would fall back to the LATEST schema -- while the slots were bound
            // (LogicalFileScan.computePluginDrivenOutput) and the column handles built (buildColumnHandles)
            // at the PINNED one. FileQueryScanNode.setColumnPositionMapping then position-maps the pinned
            // slots against the latest column list: a column renamed after the pin fails outright ("Column
            // <old> not found in table t$audit_log"), and -- silently, which is worse -- a column merely
            // REORDERED or retyped maps to the wrong file column. Delegating to the sys table's own
            // getFullSchemaAt shares its memoized pin, so all three consumers see one schema.
            return ((PluginDrivenSysExternalTable) table).getFullSchemaAt(
                    Optional.ofNullable(getQueryTableSnapshot()), Optional.ofNullable(getScanParams()));
        }
        Optional<MvccSnapshot> snapshot = table instanceof PluginDrivenExternalTable
                ? MvccUtil.getSnapshotFromContext(table,
                        Optional.ofNullable(getQueryTableSnapshot()), Optional.ofNullable(getScanParams()))
                : Optional.empty();
        return pinnedSchemaOrNull(table, snapshot);
    }

    /**
     * The plugin table's schema AS OF {@code snapshot}, or {@code null} when the pin does not apply — a
     * non-plugin table, or a reference with no explicit pin (empty snapshot). Pure seam for unit testing.
     */
    static List<Column> pinnedSchemaOrNull(TableIf table, Optional<MvccSnapshot> snapshot) {
        if (!(table instanceof PluginDrivenExternalTable) || !snapshot.isPresent()) {
            return null;
        }
        return ((PluginDrivenExternalTable) table).getFullSchema(snapshot);
    }

    /**
     * The visible columns of {@code schema}, mirroring
     * {@link org.apache.doris.datasource.ExternalTable#getBaseSchema(boolean)} with {@code full=false}.
     */
    static List<Column> visibleColumns(List<Column> schema) {
        return schema.stream().filter(Column::isVisible).collect(Collectors.toList());
    }

    /**
     * Runs a connector scan-plan call with the thread-context classloader pinned to the connector
     * plugin's own loader, restoring it afterward.
     *
     * <p>Plugin connectors run isolated under a child-first classloader, while fe-core ships some of
     * the same third-party libraries (e.g. iceberg) on the parent 'app' loader. Such libraries resolve
     * helper classes by name through the TCCL — iceberg-aws's {@code HttpClientProperties} loads
     * {@code ApacheHttpClientConfigurations} via {@code DynMethods}, whose default loader IS the TCCL.
     * Under the query thread's default ('app') TCCL that reflective load returns the parent copy and
     * {@link ClassCastException}s against the child-loaded plugin copy. Pinning the TCCL to the
     * provider's loader keeps every reflective load on the plugin side — the same split-brain guard
     * {@code IcebergConnector.buildCatalogAuthenticated} applies on the catalog path. Keyed off the
     * provider's own classloader, so it is connector-agnostic and a no-op for connectors that are not
     * classloader-isolated. Must wrap the call on the thread that runs it: the streaming split paths
     * execute on a pool thread that does not inherit the caller's TCCL.
     */
    private static <T> T onPluginClassLoader(ConnectorScanPlanProvider provider, Supplier<T> body) {
        ClassLoader previous = Thread.currentThread().getContextClassLoader();
        try {
            Thread.currentThread().setContextClassLoader(provider.getClass().getClassLoader());
            return body.get();
        } finally {
            Thread.currentThread().setContextClassLoader(previous);
        }
    }

    /**
     * Builds the query-finish callback that releases a connector's per-query read transaction. Hive full-ACID /
     * insert-only reads open a metastore read transaction + shared read lock during {@code planScan}; this
     * callback commits it (releasing the lock) when the query finishes. Registered UNCONDITIONALLY for every
     * plugin scan before synchronous or asynchronous split planning — connector-agnostic, since a connector that
     * opens no read transaction inherits the no-op {@link ConnectorScanPlanProvider#releaseReadTransaction}
     * default and the callback is inert for it. Query-finish cleanup schedules the release on the cleanup
     * executor after the statement's split producers terminate. Its TCCL must be pinned to the provider's
     * plugin classloader ({@link #onPluginClassLoader}) regardless of the calling thread, or the
     * commit's by-name class resolution (metastore/thrift) would split-brain against the app loader's copies.
     * Extracted as a pure function of {@code (scanProvider, queryId)} so the release + TCCL-pin behavior is
     * unit-testable without driving a full {@code getSplits}.
     */
    public static Runnable buildReadTransactionReleaseCallback(
            ConnectorScanPlanProvider scanProvider, String queryId) {
        return () -> onPluginClassLoader(scanProvider, () -> {
            scanProvider.releaseReadTransaction(queryId);
            return null;
        });
    }

    static Runnable buildSplitSourceDemandCallback(ConnectorScanPlanProvider provider, ConnectorSplitSource source) {
        return () -> onPluginClassLoader(provider, () -> {
            source.onMoreSplitsRequested();
            return null;
        });
    }

    static final class QueryFinishCleanup implements Runnable {
        private final String queryId;
        private final ConnectorStatementScope statementScope;
        private volatile ConnectorScanPlanProvider scanProvider;
        private CompletableFuture<Void> termination;
        private Runnable releaseScope = () -> { };
        private final AtomicBoolean finished = new AtomicBoolean();

        private QueryFinishCleanup(ConnectorSession connectorSession) {
            this.queryId = connectorSession.getQueryId();
            this.statementScope = connectorSession.getStatementScope();
            if (statementScope instanceof ConnectorStatementScopeImpl) {
                releaseScope = ((ConnectorStatementScopeImpl) statementScope).retain();
            }
        }

        void bind(ConnectorScanPlanProvider scanProvider) {
            this.scanProvider = scanProvider;
        }

        void waitFor(SplitAssignment assignment) {
            termination = assignment.getTerminationFuture();
            if (statementScope instanceof ConnectorStatementScopeImpl) {
                ((ConnectorStatementScopeImpl) statementScope).registerSplitTask(termination);
            }
        }

        @Override
        public void run() {
            if (!finished.compareAndSet(false, true)) {
                return;
            }
            CompletableFuture<Void> allSplits = statementScope instanceof ConnectorStatementScopeImpl
                    ? ((ConnectorStatementScopeImpl) statementScope).getSplitTerminationFuture() : termination;
            if (allSplits == null) {
                release();
            } else {
                allSplits.thenRunAsync(this::release, SplitTaskCleanup.executor()).whenComplete((ignored, failure) -> {
                    if (failure != null) {
                        LOG.warn("Failed to release split resources for query {}", queryId, failure);
                    }
                });
            }
        }

        private void release() {
            try {
                ConnectorScanPlanProvider provider = scanProvider;
                if (provider != null) {
                    buildReadTransactionReleaseCallback(provider, queryId).run();
                }
            } finally {
                releaseScope.run();
                if (statementScope != ConnectorStatementScope.NONE) {
                    statementScope.closeAll();
                }
                scanProvider = null;
            }
        }
    }

    static QueryFinishCleanup registerQueryFinishCleanup(ConnectorSession connectorSession) {
        QueryFinishCleanup cleanup = new QueryFinishCleanup(connectorSession);
        QeProcessorImpl.INSTANCE.registerQueryFinishCallback(connectorSession.getQueryId(), cleanup);
        return cleanup;
    }

    static void publishBatchFailure(AtomicReference<UserException> batchException,
            SplitAssignment splitAssignment, UserException failure) {
        if (batchException.compareAndSet(null, failure)) {
            splitAssignment.setException(failure);
            return;
        }
        UserException primaryFailure = batchException.get();
        if (primaryFailure != failure) {
            primaryFailure.addSuppressed(failure);
        }
    }

    /**
     * FIX-E (explain gap): delegates the VERBOSE per-backend block's delete-file lookup to the
     * connector SPI. The parent {@link FileScanNode#getDeleteFiles} returns empty; a connector that
     * threads delete files onto its per-range thrift (paimon's deletion vectors) overrides
     * {@link ConnectorScanPlanProvider#getDeleteFiles(TTableFormatFileDesc)} to read them back. Reads
     * the table-format params off the range (null-guarded, mirroring legacy
     * {@code PaimonScanNode.getDeleteFiles}); connectors without delete files return empty, so the
     * {@code deleteFileNum} count stays 0.
     */
    @Override
    protected List<String> getDeleteFiles(TFileRangeDesc rangeDesc) {
        ConnectorScanPlanProvider scanProvider = resolveScanProvider();
        if (scanProvider == null || rangeDesc == null || !rangeDesc.isSetTableFormatParams()) {
            return Collections.emptyList();
        }
        return onPluginClassLoader(scanProvider, () -> scanProvider.getDeleteFiles(rangeDesc.getTableFormatParams()));
    }

    @Override
    protected Map<String, String> getLocationProperties() throws UserException {
        Map<String, String> props = getOrLoadScanNodeProperties();
        Map<String, String> locationProps = new HashMap<>();
        for (Map.Entry<String, String> entry : props.entrySet()) {
            if (entry.getKey().startsWith(ScanNodePropertyKeys.LOCATION_PREFIX)) {
                String realKey = entry.getKey().substring(ScanNodePropertyKeys.LOCATION_PREFIX.length());
                locationProps.put(realKey, entry.getValue());
            }
        }
        return locationProps;
    }

    @Override
    protected TFileAttributes getFileAttributes() throws UserException {
        Map<String, String> props = getOrLoadScanNodeProperties();
        String serDeLib = props.get(ScanNodePropertyKeys.TEXT_SERDE_LIB);
        if (serDeLib == null || serDeLib.isEmpty()) {
            return new TFileAttributes();
        }

        TFileAttributes attrs = new TFileAttributes();
        String skipLinesStr = props.get(ScanNodePropertyKeys.TEXT_SKIP_LINES);
        if (skipLinesStr != null) {
            try {
                attrs.setSkipLines(Integer.parseInt(skipLinesStr));
            } catch (NumberFormatException e) {
                // ignore
            }
        }

        TFileTextScanRangeParams textParams = new TFileTextScanRangeParams();
        String colSep = props.get(ScanNodePropertyKeys.TEXT_COLUMN_SEPARATOR);
        if (colSep != null) {
            textParams.setColumnSeparator(colSep);
        }
        String lineSep = props.get(ScanNodePropertyKeys.TEXT_LINE_DELIMITER);
        if (lineSep != null) {
            textParams.setLineDelimiter(lineSep);
        }
        String mapkvDelim = props.get(ScanNodePropertyKeys.TEXT_MAPKV_DELIMITER);
        if (mapkvDelim != null) {
            textParams.setMapkvDelimiter(mapkvDelim);
        }
        String collDelim = props.get(ScanNodePropertyKeys.TEXT_COLLECTION_DELIMITER);
        if (collDelim != null) {
            textParams.setCollectionDelimiter(collDelim);
        }
        String escape = props.get(ScanNodePropertyKeys.TEXT_ESCAPE);
        if (escape != null && !escape.isEmpty()) {
            textParams.setEscape(escape.getBytes()[0]);
        }
        String nullFmt = props.get(ScanNodePropertyKeys.TEXT_NULL_FORMAT);
        if (nullFmt != null) {
            textParams.setNullFormat(nullFmt);
        }
        String enclose = props.get(ScanNodePropertyKeys.TEXT_ENCLOSE);
        if (enclose != null && !enclose.isEmpty()) {
            textParams.setEnclose(enclose.getBytes()[0]);
        }
        // #65501: trimming wrapping double quotes is valid only when the enclose char is '"'. The connector
        // owns that CSV-serde decision (HiveTextProperties.extractCsvSerDeProps) and passes it as an explicit
        // flag; the generic node just applies it (rather than trimming for any enclose char).
        if ("true".equals(props.get(ScanNodePropertyKeys.TEXT_TRIM_DOUBLE_QUOTES))) {
            attrs.setTrimDoubleQuotes(true);
        }

        if ("true".equals(props.get(ScanNodePropertyKeys.TEXT_HIVE_OPEN_CSV))) {
            // The optional wire field alone cannot fence old readers during a rolling upgrade.
            if (scanContext.getBeExecVersion() < Config.HIVE_OPEN_CSV_MIN_BE_EXEC_VERSION) {
                throw new UserException("Hive OpenCSVSerde requires backend execution version "
                        + Config.HIVE_OPEN_CSV_MIN_BE_EXEC_VERSION + " or newer during rolling upgrade");
            }
            attrs.setHiveOpenCsv(true);
        }
        attrs.setTextParams(textParams);
        attrs.setHeaderType("");
        attrs.setEnableTextValidateUtf8(sessionVariable.enableTextValidateUtf8);

        String isJson = props.get(ScanNodePropertyKeys.TEXT_IS_JSON);
        if ("true".equals(isJson)) {
            attrs.setReadJsonByLine(true);
            attrs.setReadByColumnDef(true);
            // OpenX JSON "ignore.malformed.json": skip malformed rows instead of erroring. The connector emits
            // this only for the OpenX serde (absent otherwise); mirrors legacy HiveScanNode's openx branch.
            String ignoreMalformed = props.get(ScanNodePropertyKeys.TEXT_OPENX_IGNORE_MALFORMED);
            if (ignoreMalformed != null) {
                attrs.setOpenxJsonIgnoreMalformed(Boolean.parseBoolean(ignoreMalformed));
            }
        }

        return attrs;
    }

    /**
     * Drops the connector's cached scan-node properties before finalizing, because they were computed
     * against a tuple that no longer describes this scan.
     *
     * <p>The cache is first filled during {@code init()} — {@code FileQueryScanNode.initSchemaParams()}
     * asks for {@link #getPathPartitionKeys()}, which loads the whole property bundle. That happens while
     * {@code PhysicalPlanTranslator} is still translating THIS scan, i.e. strictly BEFORE the project
     * above it prunes the tuple down to the columns the query actually reads
     * ({@code updateScanSlotsMaterialization}). So everything the connector derived from the projection at
     * that point — the jdbc remote {@code SELECT} list, per-column dictionaries — describes the FULL
     * schema. Finalize is the first moment the tuple is final, so the bundle is rebuilt from here.</p>
     *
     * <p>Queries with a filter were getting this by accident: {@link #convertPredicate()} invalidates the
     * same cache for its own reason, and it runs first. Filter-less queries hit its empty-conjuncts early
     * return and kept the pre-pruning bundle, which is why {@code EXPLAIN} reported a full-width remote
     * query for e.g. {@code select count(*) from tbl} while the scan itself read one column.</p>
     */
    @Override
    protected void beginFinalize(boolean grouped) throws UserException {
        scanNodeProperties = null;
        cachedPropertiesResult = null;
        propertyColumns = null;
        materializeDeferredSelectedPartitions();
        // Nereids prunes scan slots between init and finalize; fencing the init-time table-wide
        // tuple would reject old backends even when the executable scan no longer carries Variant.
        checkVariantBackendCompatibilityForCurrentScan(backendPolicy.getBackends());
        super.beginFinalize(grouped);
    }

    private void materializeDeferredSelectedPartitions() throws UserException {
        // A null selection is the "nothing selected" state this node handles everywhere else (see
        // resolveRequiredPartitions, displayPartitionCounts, shouldUseBatchMode and numApproximateSplits);
        // there is no deferred view to materialize for it.
        if (selectedPartitions == null || !selectedPartitions.isDeferredPartitionPruning()) {
            return;
        }
        // A logical filter materializes this state earlier in PruneFileScanPartition. Reaching finalize still
        // deferred therefore means a no-filter full scan, which must recover the complete map before the
        // batch-mode gate so it keeps the legacy asynchronous split-generation path.
        PluginDrivenExternalTable table = (PluginDrivenExternalTable) getTargetTable();
        // The map is resolved per statement and table reference rather than enumerated here: the MV partition
        // compensator recorded the view it reasoned about, and its union branch is restricted to exactly those
        // partition names, so reading a later generation here would read partitions that neither the MV branch
        // nor the compensation union covers - rows silently missing from a rewritten query.
        Optional<TableSnapshot> tableSnapshot = Optional.ofNullable(getQueryTableSnapshot());
        Optional<TableScanParams> scanParams = Optional.ofNullable(getScanParams());
        Optional<MvccSnapshot> snapshot = MvccUtil.getSnapshotFromContext(table, tableSnapshot, scanParams);
        if (!table.supportInternalPartitionPruned(snapshot) || table.getPartitionColumns(snapshot).isEmpty()) {
            selectedPartitions = SelectedPartitions.NOT_PRUNED;
            return;
        }
        ConnectContext connectContext = ConnectContext.get();
        StatementContext statementContext = connectContext == null ? null : connectContext.getStatementContext();
        Optional<Map<String, PartitionItem>> partitions = statementContext == null
                ? table.getNameToPartitionItemsForScan(snapshot)
                : statementContext.resolveScanPartitionView(table, tableSnapshot, scanParams,
                        () -> table.getNameToPartitionItemsForScan(snapshot));
        selectedPartitions = materializeDeferredSelectedPartitions(selectedPartitions, partitions);
    }

    static SelectedPartitions materializeDeferredSelectedPartitions(SelectedPartitions selectedPartitions,
            Optional<Map<String, PartitionItem>> partitions) {
        if (!selectedPartitions.isDeferredPartitionPruning()) {
            return selectedPartitions;
        }
        // An UNAVAILABLE view (a connector entry that cannot be represented as a Doris partition item) must not
        // become an empty selection: keep NOT_PRUNED so the scan reads every partition instead of none.
        return partitions.map(items -> new SelectedPartitions(items.size(), items, true))
                .orElse(SelectedPartitions.NOT_PRUNED);
    }

    @Override
    protected void convertPredicate() {
        // Attempt filter pushdown via the connector SPI
        if (conjuncts == null || conjuncts.isEmpty()) {
            return;
        }
        // The SPI converter strips casts. Comparing the resulting strings could prune a compact
        // UUID partition that matches the canonical UUID after casting.
        List<Expr> metadataConjuncts = conjuncts.stream()
                .filter(conjunct -> !containsUuidValueCast(conjunct))
                .collect(Collectors.toList());
        boolean allConjunctsPushable = metadataConjuncts.size() == conjuncts.size();
        // Reuse the connector filter result logical pruning already obtained for THIS scan: the partition
        // selection was materialized from that exact handle, so applying the predicate again could observe a
        // different remote generation and leave the batched split path resolving this selection's names
        // through another handle's pruned-partition metadata.
        Optional<FilterApplicationResult<ConnectorTableHandle>> reused =
                reusedConnectorFilterResult(selectedPartitions);
        if (reused.isPresent()) {
            boolean samePredicate = allConjunctsPushable && connectorFilterCoversCurrentPredicate(
                    selectedPartitions, buildFilterConstraint(metadataConjuncts).getExpression());
            applyConnectorFilterResult(reused.get(), samePredicate);
            invalidatePredicateCaches();
            return;
        }
        if (metadataConjuncts.isEmpty()) {
            return;
        }
        ConnectContext context = ConnectContext.get();
        StatementContext statement = context == null ? null : context.getStatementContext();
        // The table of a file table function whose format a plugin reads is no catalog table, and no partition
        // view of it was warmed before the locks.
        if (statement != null && statement.hasAnyPlanReadLockTable()
                && desc.getTable() instanceof PluginDrivenExternalTable
                && ((PluginDrivenExternalTable) desc.getTable()).supportsConnectorPartitionPruning()
                && getQueryTableSnapshot() == null && getScanParams() == null
                && statement.getExternalTablePreloadInfo(desc.getTable().getId())
                        .map(info -> info.hasScanPartitionView()).orElse(false)) {
            // The pre-lock filter declined, or this predicate appeared only during rewrite. The typed
            // selection already uses the warmed full generation. Leave residuals for BE instead of doing
            // another connector/HMS request under the planner's internal metadata locks.
            return;
        }
        ConnectorMetadata metadata = metadata();
        ConnectorScanPlanProvider scanProvider = resolveScanProvider();
        ConnectorFilterConstraint constraint = buildFilterConstraint(metadataConjuncts);
        Optional<FilterApplicationResult<ConnectorTableHandle>> result;
        try {
            result = readMetadata(() -> metadata.applyFilter(connectorSession, currentHandle, constraint));
        } catch (RuntimeException failure) {
            if (scanProvider != null) {
                try {
                    collectAndAppendConnectorScanProfiles(scanProvider);
                } catch (RuntimeException profileFailure) {
                    failure.addSuppressed(profileFailure);
                }
            }
            throw failure;
        }
        if (result.isPresent()) {
            // Full consumption of the submitted subset does not consume the UUID cast residuals.
            applyConnectorFilterResult(result.get(), allConjunctsPushable);
        }
        invalidatePredicateCaches();
    }

    /**
     * The connector filter result this scan's partition selection was materialized from, when logical pruning
     * already applied the connector predicate. Empty for every other scan, which keeps the normal pushdown path.
     */
    static Optional<FilterApplicationResult<ConnectorTableHandle>> reusedConnectorFilterResult(
            SelectedPartitions selectedPartitions) {
        return selectedPartitions == null ? Optional.empty() : selectedPartitions.getConnectorFilterResult();
    }

    /** Whether a selection's stored connector predicate covers exactly {@code currentPredicate}. */
    static boolean connectorFilterCoversCurrentPredicate(SelectedPartitions selectedPartitions,
            ConnectorExpression currentPredicate) {
        return selectedPartitions.getCoveredConnectorFilter()
                .map(covered -> connectorPredicatesAreEquivalent(covered, currentPredicate))
                .orElse(false);
    }

    /**
     * Compares the predicate the connector already accepted with the predicate currently attached to this
     * physical scan. Nested AND trees are flattened and compared as an order-insensitive conjunct set because
     * either converter may represent one predicate directly or wrap it in a singleton AND.
     */
    private static boolean connectorPredicatesAreEquivalent(ConnectorExpression covered,
            ConnectorExpression current) {
        List<ConnectorExpression> coveredChildren = flattenConnectorConjuncts(covered);
        List<ConnectorExpression> currentChildren = flattenConnectorConjuncts(current);
        return coveredChildren.size() == currentChildren.size()
                && connectorConjunctSetsAreEqual(coveredChildren, currentChildren);
    }

    private static List<ConnectorExpression> flattenConnectorConjuncts(ConnectorExpression predicate) {
        if (!(predicate instanceof ConnectorAnd)) {
            return List.of(predicate);
        }
        List<ConnectorExpression> children = new ArrayList<>();
        for (ConnectorExpression child : ((ConnectorAnd) predicate).getConjuncts()) {
            children.addAll(flattenConnectorConjuncts(child));
        }
        return children;
    }

    private static boolean connectorConjunctSetsAreEqual(List<ConnectorExpression> coveredChildren,
            List<ConnectorExpression> currentChildren) {
        List<ConnectorExpression> remaining = new ArrayList<>(currentChildren);
        for (ConnectorExpression coveredChild : coveredChildren) {
            if (!remaining.remove(coveredChild)) {
                return false;
            }
        }
        return true;
    }

    /** Drops caches derived from the pre-filter handle and predicate. */
    private void invalidatePredicateCaches() {
        scanNodeProperties = null;
        cachedPropertiesResult = null;
        propertyColumns = null;
        filteredToOriginalIndex = null;
    }

    /**
     * Consumes one connector filter result onto {@link #currentHandle}.
     *
     * <p>{@code clearConjuncts} is false when the logical result covered an earlier, smaller predicate set (for
     * example, an async-MV union compensation added another predicate after logical pruning). The connector handle
     * still carries the earlier accepted filter, but all current conjuncts must remain for backend evaluation;
     * clearing them would evaluate only the old predicate and duplicate rows in the compensation union.</p>
     */
    static ConnectorTableHandle applyConnectorFilterResult(
            FilterApplicationResult<ConnectorTableHandle> filterResult, boolean clearConjuncts,
            List<Expr> conjuncts) {
        // Consume remainingFilter to avoid duplicate predicate evaluation on BE:
        // - null means all predicates were fully pushed down → clear conjuncts
        // - non-null means some/all predicates remain → keep conjuncts (conservative)
        ConnectorExpression remaining = filterResult.getRemainingFilter();
        if (remaining == null && clearConjuncts) {
            conjuncts.clear();
            LOG.debug("Filter fully pushed down for plugin-driven scan, cleared conjuncts");
        } else {
            // Partial or full remaining, or a predicate added after logical filtering: keep all conjuncts
            // for BE-side evaluation. Fine-grained conjunct removal (matching individual remaining
            // sub-expressions back to original Expr conjuncts) is deferred to a future enhancement.
            LOG.debug("Filter pushdown accepted with remaining filter, keeping conjuncts");
        }
        return filterResult.getHandle();
    }

    private void applyConnectorFilterResult(FilterApplicationResult<ConnectorTableHandle> filterResult,
            boolean clearConjuncts) {
        currentHandle = applyConnectorFilterResult(filterResult, clearConjuncts, conjuncts);
    }

    /**
     * Attempts to push the projection down via the SPI applyProjection() protocol.
     * Called before getSplits(), after filter and limit pushdown.
     *
     * <p>If the connector accepts the projection, the handle is updated.</p>
     */
    private void tryPushDownProjection(List<ConnectorColumnHandle> columns) {
        if (columns.isEmpty()) {
            return;
        }
        ConnectorMetadata metadata = metadata();
        Optional<ProjectionApplicationResult<ConnectorTableHandle>> result =
                metadata.applyProjection(connectorSession, currentHandle, columns);
        if (result.isPresent()) {
            currentHandle = result.get().getHandle();
            LOG.debug("Projection pushed down via applyProjection for plugin-driven scan");
        }
    }

    /**
     * Threads the pinned MVCC snapshot (if any) onto the table handle via the SPI
     * {@link ConnectorMetadata#applySnapshot} protocol. WHY: an MVCC-capable connector (e.g. a
     * time-travel / MTMV-consistent read) must consume the SAME pinned point-in-time snapshot at
     * every scan-side consumption of the handle ({@code planScan} and the serialized-table /
     * {@code getScanNodeProperties} path); the pin therefore has to be threaded onto the handle
     * BEFORE each of those points or one path silently reads LATEST. {@code applySnapshot} is
     * idempotent (it re-derives the scan options from the snapshot each call), so calling this at
     * every consumption site is safe. A missing pin — before the connector is MVCC-cutover, or a
     * non-MVCC table, or a foreign (non-plugin) snapshot — leaves the handle unchanged (reads latest).
     *
     * <p>Public static so the correctness-critical pin-vs-skip decision is unit-testable directly on
     * Mockito mocks, without constructing a {@link FileQueryScanNode} (the call-site wiring is covered by
     * live e2e — see DV-019), and so the WRITE path can reuse the IDENTICAL pin logic: the connector sink
     * translator ({@code PhysicalPlanTranslator.visitPhysicalConnectorTableSink}) threads the same
     * statement pin onto the write handle so a DML's write anchors at the snapshot its scan read
     * ([SHOULD-2] / Fix B). Scan and write MUST pin identically — sharing this method guarantees that.
     */
    public static ConnectorTableHandle applyMvccSnapshotPin(ConnectorMetadata metadata, ConnectorSession session,
            ConnectorTableHandle handle, Optional<MvccSnapshot> snapshot) {
        if (snapshot.isPresent() && snapshot.get() instanceof PluginDrivenMvccSnapshot) {
            ConnectorMvccSnapshot connectorSnapshot =
                    ((PluginDrivenMvccSnapshot) snapshot.get()).getConnectorSnapshot();
            return metadata.applySnapshot(session, handle, connectorSnapshot);
        }
        // No pin in context, or a non-plugin snapshot -> read latest (unchanged handle).
        return handle;
    }

    /**
     * Resolves the pinned MVCC snapshot from the statement context and threads it onto
     * {@link #currentHandle} (mutates the handle exactly like {@link #tryPushDownProjection}).
     * Called at every scan-side handle-consumption point so both the split path and the
     * serialized-table path read at the pinned snapshot.
     */
    private void pinMvccSnapshot() throws UserException {
        ConnectorMetadata metadata = metadata();
        // Version-aware lookup: a statement mixing main and @branch/@tag (or FOR-TIME) of the SAME table
        // pins one snapshot per reference; resolve THIS scan's reference by its own selector so it reads
        // its own snapshot (not whichever reference loaded first). getQueryTableSnapshot()/getScanParams()
        // are this scan's selectors, threaded from the relation by the translator.
        Optional<MvccSnapshot> snapshot = MvccUtil.getSnapshotFromContext(getTargetTable(),
                Optional.ofNullable(getQueryTableSnapshot()), Optional.ofNullable(getScanParams()));
        if (!snapshot.isPresent()) {
            // A normal MVCC table's snapshot is materialized into the StatementContext during analysis
            // (StatementContext.loadSnapshots, keyed by the table and the reference's version selector);
            // a plugin SYSTEM table's is NOT —
            // the sys table is not an MvccTable and BindRelation short-circuits loadSnapshots for the
            // $-suffixed relation, so getSnapshotFromContext returns empty above. Resolve the sys-table
            // FOR TIME AS OF / @branch / @tag pin directly off the source table here so the sys handle
            // reads at the pin (legacy IcebergScanNode.createTableScan parity) instead of silently
            // reading latest. Returns empty for every other case, so the normal-table path is unchanged.
            snapshot = resolveSysTableSnapshotPin();
        }
        // L17 fail-loud guard: this scan reads at its version-aware snapshot (resolved above), but the
        // table's schema binding (PluginDrivenMvccExternalTable.getSchemaCacheValue) is version-BLIND, so a
        // same-table multi-version reference (e.g. self-join FOR VERSION AS OF v1 vs v2 across a schema
        // change, or v1 joined with a latest reference) can carry an FE tuple bound at a DIFFERENT schema
        // than the version this reference scans -> BE field-id/name-mismatches file columns to tuple slots
        // (crash / wrong NULLs). Verify every bound tuple column resolves in THIS reference's pinned schema;
        // throw a clear error instead of silently skewing. Deterministic + per-reference (runs with all pins
        // loaded, checks this reference's own pin), so it catches the latest-masked / @incr / MTMV-refresh
        // cases the version-blind analysis-time binding cannot. Per user decision 2026-07-13: throw for now;
        // the per-reference version-aware schema-binding refactor is tracked as D-MVCC-VERSION-SCHEMA. A
        // reference without a pinned schema is a no-op; so is a sys-table scan on a
        // connector that rejects sys-table time travel (resolveSysTableSnapshotPin returns empty). A sys-table
        // scan on a connector that DOES honor it (iceberg) is excluded inside the guard — see there.
        if (snapshot.isPresent() && snapshot.get() instanceof PluginDrivenMvccSnapshot) {
            List<Column> boundColumns = new ArrayList<>();
            for (SlotDescriptor slot : desc.getSlots()) {
                if (slot.getColumn() != null && (vectorSearch == null
                        || !vectorSearch.getDistanceColumn().equalsIgnoreCase(slot.getColumn().getName()))) {
                    boundColumns.add(slot.getColumn());
                }
            }
            assertBoundColumnsResolveInPinnedSchema(boundColumns,
                    ((PluginDrivenMvccSnapshot) snapshot.get()).getPinnedSchema(),
                    getTargetTable());
        }
        currentHandle = applyMvccSnapshotPin(metadata, connectorSession, currentHandle, snapshot);
    }

    /**
     * Fail-loud guard for the version-blind schema-binding gap (reverify #65185 L17). {@code boundColumns}
     * are the projected tuple-slot columns (what the FE tuple / BE scan slots expect); {@code pinnedSchema}
     * is the schema AS OF the version THIS reference actually scans. If any bound column cannot be resolved in
     * the pinned schema, the tuple was bound at a different version than the scan reads and BE would
     * mismatch — throw instead of silently returning wrong rows.
     *
     * <p>Matching keys on whether the column carries a field id (a generic {@link Column} property, NOT a
     * source-name branch): {@code uniqueId >= 0} (iceberg carries the iceberg field-id) matches by field-id
     * (BE matches iceberg columns by id, so a rename that keeps the id is fine, a renumber / added column is
     * caught); {@code uniqueId < 0} (paimon has no top-level field-id) matches by name. Reader-synthesized
     * row-id columns ({@link Column#GLOBAL_ROWID_COL}) are skipped — they are not table columns and are
     * absent from every pinned schema by construction. Connector-synthesized columns are likewise exempt
     * on a schema miss; their classification comes from the scan provider, not connector-specific names.</p>
     *
     * <p>Two no-ops, both because the guard's precondition — {@code boundColumns} and {@code pinnedSchema}
     * describe the SAME table — does not hold:
     * <ul>
     *   <li>A {@code null} pinnedSchema (e.g. {@code @incr} or an unversioned schema): nothing to compare.</li>
     *   <li>A {@code table} that is a {@link PluginDrivenSysExternalTable}: a sys-table scan's pin is BY
     *       CONSTRUCTION resolved off the SOURCE table ({@code resolveSysTableSnapshotPin}), so pinnedSchema
     *       carries the source's columns while boundColumns carries the sys table's synthetic ones
     *       (file_path / pos / row / spec_id / ...). Comparing them is a category error that can never
     *       resolve — it threw a bogus "multiple versions" error on every iceberg sys-table time travel
     *       (CI 997422). Same class of exclusion as {@code GLOBAL_ROWID_COL} above. Connectors that reject
     *       sys-table time travel never get here (their pin resolves empty), so this changes nothing for
     *       them.</li>
     * </ul>
     * The guard keeps full strength for real MVCC tables: {@link PluginDrivenSysExternalTable} and
     * {@link PluginDrivenMvccExternalTable} are sibling subclasses, so no normal table matches.</p>
     */
    void assertBoundColumnsResolveInPinnedSchema(List<Column> boundColumns,
            SchemaCacheValue pinnedSchema, TableIf table) throws UserException {
        if (pinnedSchema == null || table instanceof PluginDrivenSysExternalTable) {
            return;
        }
        String tableName = table.getName();
        Set<Integer> pinnedFieldIds = new HashSet<>();
        Set<String> pinnedNames = new HashSet<>();
        for (Column c : pinnedSchema.getSchema()) {
            pinnedFieldIds.add(c.getUniqueId());
            pinnedNames.add(c.getName().toLowerCase());
        }
        for (Column bound : boundColumns) {
            if (bound.getName().startsWith(Column.GLOBAL_ROWID_COL)) {
                // Reader-synthesized row-id injected by topn lazy materialization (LazyMaterializeTopN),
                // not a table column: it carries uniqueId = Integer.MAX_VALUE, so it is BY CONSTRUCTION
                // absent from every pinned schema and would make this guard fire on every
                // "pinned version + order by/limit" query. Excluded exactly like classifyColumn() and
                // hasTopnLazyMaterializeSlot() already do.
                continue;
            }
            boolean resolved = bound.getUniqueId() >= 0
                    ? pinnedFieldIds.contains(bound.getUniqueId())
                    : pinnedNames.contains(bound.getName().toLowerCase());
            // Request-scoped synthesized columns do not belong to a physical schema generation.
            // GENERATED columns still read file data and must pass the schema check.
            if (!resolved && classifyColumnByConnector(bound.getName()) != ConnectorColumnCategory.SYNTHESIZED) {
                throw new UserException("Reading the same table at multiple versions with different schemas "
                        + "in one statement is not supported yet: column '" + bound.getName() + "' of table '"
                        + tableName + "' is bound at a different version than the one this reference scans. "
                        + "Rewrite as separate statements.");
            }
        }
    }

    /**
     * Threads a distributed {@code rewrite_data_files} group's per-group file scope onto {@code handle}
     * BEFORE {@code planScan}, so the group's INSERT-SELECT scans ONLY the data files that group bin-packed
     * (mirrors {@link #applyMvccSnapshotPin}). {@code rawDataFilePaths} are the RAW paths the connector's
     * {@code planRewrite} emitted; the connector's {@link ConnectorMetadata#applyRewriteFileScope} matches its
     * re-enumerated tasks against the SAME raw strings.
     *
     * <p>A {@code null}/empty path list is a no-op (returns {@code handle} unchanged — full-table scan): an
     * absent scope must read everything, and an EMPTY scope must NOT be threaded down (it would scope to
     * "match nothing"). Public static so the pin-vs-skip decision is unit-testable directly on a Mockito mock,
     * exactly like {@link #applyMvccSnapshotPin}.</p>
     */
    public static ConnectorTableHandle applyRewriteFileScopePin(ConnectorMetadata metadata,
            ConnectorSession session, ConnectorTableHandle handle, List<String> rawDataFilePaths) {
        if (rawDataFilePaths == null || rawDataFilePaths.isEmpty()) {
            return handle;
        }
        return metadata.applyRewriteFileScope(session, handle, new HashSet<>(rawDataFilePaths));
    }

    /**
     * Resolves the per-group rewrite file scope from the statement context and threads it onto
     * {@link #currentHandle} (mutates exactly like {@link #pinMvccSnapshot}). Called at every scan-side
     * handle-consumption point so the split path, the async batch path and the serialized-table path all scan
     * the scoped file set. NON-consuming read (the per-group {@code StatementContext} is single-use, so the
     * scope is the same at every site within the statement); a no-op for every non-rewrite scan, so it is
     * byte-identical for normal reads.
     */
    private void pinRewriteFileScope() {
        ConnectContext ctx = ConnectContext.get();
        if (ctx == null || ctx.getStatementContext() == null) {
            return;
        }
        List<String> scope = ctx.getStatementContext().getRewriteSourceFilePaths();
        if (scope == null || scope.isEmpty()) {
            return;
        }
        ConnectorMetadata metadata = metadata();
        currentHandle = applyRewriteFileScopePin(metadata, connectorSession, currentHandle, scope);
    }

    /**
     * Threads a Top-N lazy-materialization signal onto {@link #currentHandle} (mutates exactly like
     * {@link #pinRewriteFileScope}) when this scan carries the engine-wide synthesized row-id column
     * ({@code __DORIS_GLOBAL_ROWID_COL__}, injected by {@code LazyMaterializeTopN} for {@code ORDER BY
     * ... LIMIT}). Under lazy materialization BE reads the sort key first, then re-fetches the OTHER
     * (non-projected) columns of the surviving rows by row-id, so a connector whose scan metadata is
     * pruned to the requested columns must rebuild it over the full schema (legacy
     * {@code IcebergScanNode.createScanRangeLocations} {@code haveTopnLazyMatCol} parity). A no-op for
     * every non-lazy-mat scan and for every connector whose {@link ConnectorMetadata#applyTopnLazyMaterialization}
     * is the default (handle unchanged), so it is byte-identical for normal reads. The connector is also told
     * which columns the second phase fetches ({@link #setTopnLazyMaterializedColumns}).
     */
    private void pinTopnLazyMaterialize() {
        if (!hasTopnLazyMaterializeSlot(desc.getSlots())) {
            return;
        }
        ConnectorMetadata metadata = metadata();
        currentHandle = metadata.applyTopnLazyMaterialization(connectorSession, currentHandle,
                topnLazyMaterializedColumns);
    }

    /**
     * The columns, by name, that Top-N lazy materialization fetches by row id after this scan instead of reading
     * them here; set by the translator for a lazily materialized scan before the scan node initializes.
     */
    public void setTopnLazyMaterializedColumns(List<String> columns) {
        this.topnLazyMaterializedColumns = Collections.unmodifiableList(new ArrayList<>(columns));
    }

    /**
     * Whether any scan slot is the engine-wide synthesized lazy-materialization row-id column
     * ({@code Column.GLOBAL_ROWID_COL} prefix). Mirrors legacy {@code IcebergScanNode.createScanRangeLocations}'
     * {@code haveTopnLazyMatCol} detection and the same prefix test already used by {@link #classifyColumn}.
     * Static + package-private so the pure detection is unit-testable directly (mirrors
     * {@link #applyMvccSnapshotPin} / {@link #applyRewriteFileScopePin}).
     */
    static boolean hasTopnLazyMaterializeSlot(List<SlotDescriptor> slots) {
        for (SlotDescriptor slot : slots) {
            Column col = slot.getColumn();
            if (col != null && col.getName().startsWith(Column.GLOBAL_ROWID_COL)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Resolves the time-travel pin for a {@link PluginDrivenSysExternalTable} query whose pin never
     * enters the {@link org.apache.doris.nereids.StatementContext} MVCC map (the sys table is not an
     * {@link MvccTable}; see {@link #pinMvccSnapshot}). Delegates to the SOURCE table's
     * {@link MvccTable#loadSnapshot} — the same resolution a normal-table read uses — so the connector's
     * point-in-time conversion ({@code FOR VERSION/TIME AS OF} {@link org.apache.doris.analysis.TableSnapshot},
     * {@code @branch}/{@code @tag} {@link org.apache.doris.analysis.TableScanParams}), not-found messages and
     * mutual-exclusion check are reused verbatim. The resolved snapshot is then threaded onto the sys handle
     * by {@link #applyMvccSnapshotPin}, which {@code IcebergConnectorMetadata.applySnapshot} preserves as a
     * pinned SYSTEM handle (the connector's {@code planSystemTableScan} applies it).
     *
     * <p>Returns empty (no pin) when the target is not a sys table, when there is no time-travel selector,
     * when the connector does not honor sys-table time travel ({@link #sysTableSupportsTimeTravel()} —
     * paimon, the default), or — defensively — when the source is not MVCC-capable.
     *
     * <p><b>The capability check must stay here, not be left to {@link #checkSysTableScanConstraints}.</b>
     * That guard is the one that produces the intended user-facing message, but it only runs at split
     * generation ({@link #getSplits} / {@code startSplit}) — long AFTER this method runs at init. Resolving
     * a pin for a connector that rejects sys-table time travel therefore hands the SOURCE table's snapshot
     * (and its non-null pinned schema) to a scan whose tuple carries the SYS table's columns, and the
     * failure surfaces first — as a bogus L17 "multiple versions" error, or as {@code loadSnapshot}'s own
     * not-found {@link RuntimeException} (which is not a {@link UserException} and so escapes uncaught) —
     * masking the intended message. Returning empty here lets the query reach the real guard.
     *
     * <p>Package-private + overridable so the resolution is unit-testable on a Mockito mock without a live
     * connector (mirrors {@link #applyMvccSnapshotPin} / {@link #checkSysTableScanConstraints}).
     */
    Optional<MvccSnapshot> resolveSysTableSnapshotPin() throws UserException {
        if (!(getTargetTable() instanceof PluginDrivenSysExternalTable)) {
            return Optional.empty();
        }
        if (getQueryTableSnapshot() == null && getScanParams() == null) {
            return Optional.empty();
        }
        if (!sysTableSelectorSupported()) {
            // Connector rejects this selector on this sys table. Do NOT resolve a pin: leave the rejection
            // to checkSysTableScanConstraints, which owns the user-facing message. See the class note above
            // on why deferring the capability check to that guard does not work.
            return Optional.empty();
        }
        PluginDrivenExternalTable source = ((PluginDrivenSysExternalTable) getTargetTable()).getSourceTable();
        if (!(source instanceof MvccTable)) {
            return Optional.empty();
        }
        // Delegate to the sys table's own memo rather than calling loadSnapshot again: analysis already
        // resolved this exact selector there to bind the output schema
        // (LogicalFileScan.computePluginDrivenOutput). Re-resolving would re-open the bind-vs-scan skew for a
        // MUTABLE selector -- scan.mode=latest, a wall-clock scan.timestamp-millis -- which the connector
        // evaluates against the LIVE table on every call, so a commit landing between the two would scan a
        // different version than the one whose schema is bound.
        return ((PluginDrivenSysExternalTable) getTargetTable()).resolveScanPin(
                Optional.ofNullable(getQueryTableSnapshot()),
                Optional.ofNullable(getScanParams()));
    }

    /**
     * Fail-loud guard for plugin system-table scans: a {@link PluginDrivenSysExternalTable} must
     * reject {@code FOR TIME AS OF} (snapshot) and {@code @incr}/scan-params queries rather than
     * silently ignore them. Mirrors legacy {@code PaimonScanNode.getProcessedTable}, which throws the
     * same two messages when the target is a {@code PaimonSysExternalTable}. Runs before split
     * generation on BOTH planning entry points ({@link #getSplits}, {@link #startSplit}).
     *
     * <p>Scope: SYS-table only. Normal-plugin-table time-travel handling is B5/MVCC and is out of
     * scope here.
     *
     * <p>Package-private (not private) so the guard can be unit-tested directly on a Mockito mock
     * with the three accessors stubbed, without constructing a full {@link FileQueryScanNode}.
     */
    void checkSysTableScanConstraints() throws UserException {
        if (!(getTargetTable() instanceof PluginDrivenSysExternalTable)) {
            return;
        }
        String connectorName = connectorDisplayName();
        boolean timeTravelSupported = sysTableSupportsTimeTravel();
        TableScanParams scanParams = getScanParams();
        if (scanParams != null) {
            // @incr and @options are answered PER system table (a metadata view's reader decides whether it
            // can observe a range / a selected snapshot); @branch/@tag ride the connector-wide time-travel
            // flag. Each arm names the rejected clause so the user learns WHICH capability is missing,
            // rather than a blanket "no scan params".
            String sysTableName = sysTableName();
            if (scanParams.incrementalRead()) {
                if (!sysTableSupportsScanParam(p -> p.supportsSystemTableIncrementalRead(sysTableName))) {
                    throw new UserException(connectorName + " system table '" + sysTableName
                            + "' does not support INCR scan params.");
                }
            } else if (scanParams.isOptions()) {
                if (!sysTableSupportsScanParam(p -> p.supportsSystemTableOptions(sysTableName))) {
                    throw new UserException(connectorName + " system table '" + sysTableName
                            + "' does not support OPTIONS scan params.");
                }
            } else if (!timeTravelSupported) {
                throw new UserException(connectorName + " system tables do not support scan params.");
            }
        }
        if (getQueryTableSnapshot() != null && !timeTravelSupported) {
            throw new UserException(connectorName + " system tables do not support time travel.");
        }
    }

    private String connectorDisplayName() throws UserException {
        String engine = getTargetTable().getEngine();
        // The engine is already the connector-owned display name; changing its case corrupts identities such
        // as iRODS and makes equivalent connector errors differ by execution path.
        return engine == null || engine.isEmpty()
                ? "Plugin"
                : engine;
    }

    /**
     * Whether the connector honors THIS scan's selector on THIS system table — the exact mirror of
     * {@link #checkSysTableScanConstraints}' accept set, so a pin is resolved for precisely the queries
     * that guard lets through. Keeping the two in one shape is what prevents the failure mode documented
     * on {@link #resolveSysTableSnapshotPin}: resolving a pin the guard would reject surfaces a bogus
     * error before the intended message.
     */
    private boolean sysTableSelectorSupported() throws UserException {
        TableScanParams scanParams = getScanParams();
        if (scanParams == null) {
            return sysTableSupportsTimeTravel();
        }
        String sysTableName = sysTableName();
        if (scanParams.incrementalRead()) {
            return sysTableSupportsScanParam(p -> p.supportsSystemTableIncrementalRead(sysTableName));
        }
        if (scanParams.isOptions()) {
            return sysTableSupportsScanParam(p -> p.supportsSystemTableOptions(sysTableName));
        }
        return sysTableSupportsTimeTravel();
    }

    /**
     * The bare (no {@code "$"}), lower-cased system-table name of the scan target. Tolerates a null name
     * (impossible in production -- a sys handle always carries one) so the guard stays drivable on a bare
     * mock, the same reason the surrounding methods are package-private.
     */
    private String sysTableName() throws UserException {
        String name = ((PluginDrivenSysExternalTable) getTargetTable()).getSysTableName();
        return name == null ? "" : name.toLowerCase(Locale.ROOT);
    }

    /**
     * Asks the connector a per-system-table scan-param capability question. Package-private + overridable
     * for the same reason as {@link #sysTableSupportsTimeTravel}: the guard stays unit-testable on a mock.
     */
    boolean sysTableSupportsScanParam(Predicate<ConnectorScanPlanProvider> question) {
        ConnectorScanPlanProvider scanProvider = resolveScanProvider();
        if (scanProvider == null) {
            return false;
        }
        return onPluginClassLoader(scanProvider, () -> question.test(scanProvider));
    }

    /**
     * Whether the connector's system tables honor a time-travel / branch-tag pin (iceberg) versus reject
     * it (paimon, the default). Package-private + overridable so {@link #checkSysTableScanConstraints}
     * stays unit-testable on a Mockito mock without a live connector (mirrors the guard's own visibility).
     */
    boolean sysTableSupportsTimeTravel() {
        ConnectorScanPlanProvider scanProvider = resolveScanProvider();
        if (scanProvider == null) {
            return false;
        }
        return onPluginClassLoader(scanProvider, scanProvider::supportsSystemTableTimeTravel);
    }

    @Override
    public List<Split> getSplits(int numBackends) throws UserException {
        QueryFinishCleanup queryFinishCleanup = registerQueryFinishCleanup(connectorSession);
        checkSysTableScanConstraints();

        ConnectorScanPlanProvider scanProvider = resolveScanProvider();
        if (scanProvider == null) {
            LOG.warn("Connector does not provide a scan plan provider, returning empty splits");
            return Collections.emptyList();
        }

        // Register the per-query read-transaction release BEFORE planScan (and before the pruned-to-zero
        // short-circuit below), so a planScan that opens a metastore read transaction and then throws still has
        // its release callback in place. Unconditional and connector-agnostic: a connector that opens no read
        // transaction (every connector except transactional/ACID hive) inherits the no-op
        // releaseReadTransaction default, so this is inert for it (the callback only pins TCCL and calls the
        // no-op). Cleanup runs the callback after all statement split producers terminate, with the TCCL
        // pinned to the provider's plugin classloader (see the helper). One string:
        // connectorSession.getQueryId() == the query-finish registry key == the connector's txnMap key.
        queryFinishCleanup.bind(scanProvider);

        // Push the Nereids partition-pruning result down to the connector so the read session
        // covers only the surviving partitions. A pruned-to-zero set means no data to read,
        // mirroring legacy MaxComputeScanNode.getSplits()'s empty-selection short-circuit — UNLESS the
        // connector is predicate-driven (ignorePartitionPruneShortCircuit), in which case a prune-to-zero
        // maps to scan-all and planScan re-plans from the pushed predicate (paimon `col IS NULL` parity).
        boolean ignorePartitionPruneShortCircuit = onPluginClassLoader(
                scanProvider, scanProvider::ignorePartitionPruneShortCircuit);
        List<String> requiredPartitions = resolveRequiredPartitions(
                selectedPartitions, ignorePartitionPruneShortCircuit);
        // Preserve why an opt-out request has an empty/scan-all partition list. A connector whose
        // snapshot retains history outside the live FE universe must still plan that history, but it
        // must not reinterpret "no live partition matched" as "validate every live partition".
        boolean partitionsPrunedToEmpty = partitionsPrunedToEmpty(
                selectedPartitions, ignorePartitionPruneShortCircuit);
        // Surface the partition counts for EXPLAIN (partition=N/M) and SQL-block-rule enforcement,
        // mirroring legacy MaxComputeScanNode.getSplits():720-722. Set BEFORE the pruned-to-zero
        // short-circuit below so a 0-partition selection still reports partition=0/total (e.g. WHERE
        // part=<absent value>). Batch mode populates these in startSplit() instead. See
        // displayPartitionCounts for why the gate covers the no-predicate all-partitions case.
        long[] partitionCounts = displayPartitionCounts(selectedPartitions);
        if (partitionCounts != null) {
            this.selectedPartitionNum = partitionCounts[0];
            this.totalPartitionNum = partitionCounts[1];
        }
        if (requiredPartitions != null && requiredPartitions.isEmpty()) {
            return finishPrunedToZeroScan(scanProvider);
        }

        List<ConnectorColumnHandle> columns = buildColumnHandles();
        tryPushDownProjection(columns);
        Optional<ConnectorExpression> remainingFilter = buildRemainingFilter();
        // Pin the MVCC snapshot onto currentHandle AFTER projection/filter pushdown rebuilt it and
        // immediately before planScan consumes it, so the native split path reads at the pinned
        // snapshot. getSplits already declares UserException, so a getTargetTable() failure propagates.
        pinMvccSnapshot();
        // Scope the scan to a distributed rewrite group's files (no-op for every non-rewrite read).
        pinRewriteFileScope();

        // If buildRemainingFilter stripped non-pushable (CAST) conjuncts (filteredToOriginalIndex
        // != null), suppress source-side LIMIT pushdown: the connector now sees a filter that no
        // longer reflects those predicates and could apply a LIMIT (e.g. MaxCompute's row-offset
        // limit-split optimization, which fires on an empty/partition-only filter) over rows the
        // stripped predicate has NOT filtered. Since BE re-evaluates the stripped predicate only on
        // the rows the source returns, that would under-return. Legacy disabled limit-split whenever
        // a non-partition-equality (incl. CAST) predicate was present; this mirrors it.
        long sourceLimit = effectiveSourceLimit(limit, filteredToOriginalIndex != null);
        // TABLESAMPLE (FIX-M1): applied (sampleSplits below) only when the connector declares its scan
        // ranges carry byte lengths (supportsTableSample), so the size-weighted selection is valid. Only
        // Hive sampled pre-SPI; connectors whose ranges lack byte-proportional lengths keep the default
        // false and no-op the sample (full-table scan, as before) — surfaced with a warning rather than
        // silently dropped. connector-agnostic: a generic capability, not a source-type branch.
        boolean applySample = tableSample != null
                && onPluginClassLoader(scanProvider, scanProvider::supportsTableSample);
        if (tableSample != null && !applySample) {
            LOG.warn("TABLESAMPLE is not supported by connector [{}]; scanning the full table",
                    desc.getTable().getDatabase().getCatalog().getType());
        }
        // Forward the no-grouping COUNT(*) signal to the connector (FIX-COUNT-PUSHDOWN). The op is set
        // on this node by the Nereids translator (PhysicalPlanTranslator) and shipped to BE via
        // FileScanNode.toThrift, but a connector that can serve a precomputed row count
        // (paimon DataSplit.mergedRowCount()) needs the signal here to emit it; otherwise BE
        // materializes the full post-merge row set just to count. Connectors that do not override the
        // count-pushdown signal simply ignore this field of the request.
        // Suppressed under TABLESAMPLE (applySample): a connector that collapses count-eligible splits
        // into ONE range carrying the precomputed FULL-table count (paimon/iceberg) would ignore the
        // sample and return full cardinality; with sampling active BE counts rows over the sampled splits
        // instead (mirrors legacy HiveScanNode, whose tableSample branch precedes the count-only opt).
        boolean countPushdown = isTableLevelCountStarPushdown() && !applySample;
        ConnectorScanRequest request = ConnectorScanRequest.builder(currentHandle, columns)
                .filter(remainingFilter)
                .vectorSearch(Optional.ofNullable(vectorSearch))
                .limit(sourceLimit)
                .requiredPartitions(requiredPartitions)
                .partitionsPrunedToEmpty(partitionsPrunedToEmpty)
                .countPushdown(countPushdown)
                .countStarOnly(isTableLevelCountStarPushdown() && conjuncts.isEmpty())
                // Sampling selects FE ranges, so coarsening here would enlarge the sample itself.
                .coarseSplitSize(applySample ? -1 : coarseSplitSizeForBeRefinement())
                .aggregatePushdown(getPushDownAggNoGroupingOp() != TPushAggOp.NONE)
                .backendCapabilities(commonBackendCapabilities(backendPolicy.getBackends()))
                // EXPLAIN plans the scan for real -- that is where its inputSplitNum comes from -- so a
                // connector whose planning has a side effect on the source (ADBC: asking the driver to
                // partition a query EXECUTES it) needs to know the plan is only going to be shown.
                // Connectors that just list files are unaffected: they never read this.
                .explainOnly(isExplainOnly())
                .build();
        List<ConnectorScanRange> ranges = executeWithProfileFinalization(
                () -> readMetadata(() -> onPluginClassLoader(scanProvider,
                        () -> scanProvider.planScan(connectorSession, request))),
                () -> collectAndAppendConnectorScanProfiles(scanProvider));

        // Only eager planning has the complete range list. A streaming prefix cannot prove a scan-wide filter.
        if (remainingFilter.isPresent() && !ranges.isEmpty()) {
            onPluginClassLoader(scanProvider, () -> {
                if (scanProvider.supportsPartitionEnforcedFilters()) {
                    trackPartitionFilters(ranges, remainingFilter.get());
                }
                return null;
            });
        }

        if (variantCompatibilityDeferred) {
            checkVariantBackendCompatibility(
                    plannedScanDecodesVariant(projectsComputeVariant(desc), countPushdown, ranges),
                    backendPolicy.getBackends(), scanContext.getBeExecVersion());
        }

        List<Split> splits = new ArrayList<>(ranges.size());
        PluginDrivenSplit.Factory splitFactory = new PluginDrivenSplit.Factory();
        for (ConnectorScanRange range : ranges) {
            splits.add(toSplit(range, splitFactory));
        }
        // FIX-E (explain gap): accumulate the native/total scan-range counts (for the connector
        // EXPLAIN line paimonNativeReadSplits) and, under COUNT(*) pushdown, the precomputed merged row
        // count (for FileScanNode's "pushdown agg=COUNT (n)" line). Both come from generic
        // ConnectorScanRange getters (default false / -1), so non-paimon connectors are unaffected.
        this.nativeReadSplitNum = countNativeReadRanges(ranges);
        this.totalReadSplitNum = ranges.size();
        // FIX-L12: prefer the connector's real scanned-partition count (distinct native partitions after
        // its SDK's manifest/residual/transform pruning) over the Nereids declared-column prune count set
        // at displayPartitionCounts above, so partition=N/M and sql_block_rule reflect what is actually
        // scanned. Opt-in: the default returns empty and the Nereids count stands (correct for
        // hive/MaxCompute, where the two coincide). Suppressed under COUNT(*) pushdown (collapsed ranges
        // lost per-partition info). connector-agnostic: one uniform SPI call + a pure helper, no source
        // branch — the connector downcasts its own range type to read partition identity.
        OptionalLong connectorScannedPartitions = onPluginClassLoader(scanProvider,
                () -> scanProvider.scannedPartitionCount(ranges));
        this.selectedPartitionNum = resolveSelectedPartitionNum(
                this.selectedPartitionNum, countPushdown, connectorScannedPartitions);
        long pushDownRowCount = resolvePushDownRowCount(countPushdown, ranges);
        if (pushDownRowCount >= 0) {
            // Only set when a range actually carries a precomputed count (e.g. paimon's collapsed count
            // range). Deletion-vector tables emit no count range, so tableLevelRowCount stays -1 and the
            // line renders the (-1) sentinel — the correctness-critical no-precomputed-count case.
            setPushDownCount(pushDownRowCount);
        }
        // TABLESAMPLE (FIX-M1): keep a size-weighted random subset of the planned splits. Only reached
        // when the connector opted in (applySample), i.e. its ranges carry byte lengths — so operating on
        // the generic Split.getLength() is valid. estimatedRowSize (ROWS mode) = sum of column slot sizes,
        // mirroring legacy HiveScanNode.selectFiles.
        if (applySample) {
            long estimatedRowSize = 0;
            for (Column column : desc.getTable().getFullSchema()) {
                estimatedRowSize += column.getDataType().getSlotSize();
            }
            splits = sampleSplits(splits, tableSample, estimatedRowSize);
        }
        return splits;
    }

    /**
     * Connector-agnostic TABLESAMPLE: keeps a size-weighted random subset of splits, mirroring legacy
     * {@code HiveScanNode.selectFiles} but operating on the generic {@link Split#getLength()}. Only called
     * when the connector declares {@code supportsTableSample()} (its ranges carry positive byte lengths),
     * so a negative/row-count length can never corrupt the accumulation. PERCENT targets
     * {@code totalSize * value / 100}; ROWS targets {@code estimatedRowSize * value} (estimatedRowSize = sum
     * of column slot sizes). The shuffle is seeded by the sample's REPEATABLE seek so a repeated query
     * returns the same subset. Pure static so the size-accumulation + seed determinism is unit-testable
     * without driving a full {@code planScan}.
     */
    static List<Split> sampleSplits(List<Split> splits, TableSample tableSample, long estimatedRowSize) {
        long totalSize = 0;
        for (Split split : splits) {
            totalSize += split.getLength();
        }
        long sampleSize;
        if (tableSample.isPercent()) {
            sampleSize = totalSize * tableSample.getSampleValue() / 100;
        } else {
            sampleSize = estimatedRowSize * tableSample.getSampleValue();
        }
        Collections.shuffle(splits, new Random(tableSample.getSeek()));
        long selectedSize = 0;
        int index = 0;
        for (Split split : splits) {
            selectedSize += split.getLength();
            index += 1;
            if (selectedSize >= sampleSize) {
                break;
            }
        }
        return splits.subList(0, index);
    }

    /**
     * Whether the statement being planned is an {@code EXPLAIN}, so this plan will be shown and never run.
     *
     * <p>Read from the executor's parsed statement, which {@code ExplainCommand} marks before it plans. Any
     * path without a live executor answers false, which is the safe way round: a connector then plans what
     * it would have planned anyway.</p>
     */
    private static boolean isExplainOnly() {
        ConnectContext ctx = ConnectContext.get();
        if (ctx == null || ctx.getExecutor() == null || ctx.getExecutor().getParsedStmt() == null) {
            return false;
        }
        return ctx.getExecutor().getParsedStmt().isExplain();
    }

    // Every range the connector plans becomes a split here, on the planning thread or on the batch-mode
    // split generation threads, so that the plan's single-use ranges are known (cannotBeRedispatched).
    private Split toSplit(ConnectorScanRange range, PluginDrivenSplit.Factory splitFactory) {
        if (range.isSingleUse()) {
            plannedSingleUseRange = true;
        }
        return splitFactory.create(range);
    }

    /**
     * True once the connector planned a range that can be read only once (ConnectorScanRange#isSingleUse):
     * a partition of a remote query that already ran, which the failed attempt may have drained. The same
     * plan dispatched again would read only what that attempt left of it.
     */
    @Override
    public boolean cannotBeRedispatched() {
        return plannedSingleUseRange || splitAssignment != null;
    }

    /** Capabilities supported by every backend eligible for this scan. */
    public static Set<String> commonBackendCapabilities(Iterable<Backend> backends) {
        return ConnectorBackendCapabilities.intersect(backends);
    }

    /**
     * Counts the scan ranges read by BE's native (ORC/Parquet) reader (vs JNI), via the generic
     * {@link ConnectorScanRange#isNativeReadRange()} (default false). Drives the EXPLAIN
     * {@code paimonNativeReadSplits=<native>/<total>} numerator. Pure static so the accounting is
     * unit-testable without driving a full {@code planScan}.
     */
    static int countNativeReadRanges(List<ConnectorScanRange> ranges) {
        int nativeCount = 0;
        for (ConnectorScanRange range : ranges) {
            if (range.isNativeReadRange()) {
                nativeCount++;
            }
        }
        return nativeCount;
    }

    /**
     * Resolves the pushed-down COUNT(*) row count to surface on the EXPLAIN
     * {@code pushdown agg=COUNT (n)} line: the first range carrying a precomputed count
     * ({@link ConnectorScanRange#getPushDownRowCount()} {@code >= 0}) when count pushdown is active,
     * else {@code -1}. The {@code -1} return is load-bearing (Rule 9): a deletion-vector table emits
     * NO count range, so the sentinel must survive and render as {@code (-1)} — BE then counts by
     * reading. Returns {@code -1} immediately when count pushdown is not active (a non-COUNT scan must
     * never pick up a stray precomputed count). Pure static so the sentinel survival is unit-testable.
     */
    static long resolvePushDownRowCount(boolean countPushdown, List<ConnectorScanRange> ranges) {
        if (!countPushdown) {
            return -1;
        }
        for (ConnectorScanRange range : ranges) {
            if (range.getPushDownRowCount() >= 0) {
                return range.getPushDownRowCount();
            }
        }
        return -1;
    }

    /** Whether the finalized scan ranges still require BE to decode a projected Variant value. */
    static boolean plannedScanDecodesVariant(boolean projectsVariant, boolean countPushdown,
            List<ConnectorScanRange> ranges) {
        if (!projectsVariant) {
            return false;
        }
        if (!countPushdown) {
            return true;
        }
        // Every range must carry a precomputed count. One fallback range means BE reads data and
        // therefore still needs the mixed-version Variant execution fence.
        return ranges.stream().anyMatch(range -> range.getPushDownRowCount() < 0);
    }

    /**
     * Source-side LIMIT to pass to {@code planScan}: the real limit normally, but {@code -1}
     * (no source limit) when non-pushable conjuncts were stripped from the filter. A source LIMIT
     * applied before a stripped (BE-only) predicate would return too few rows (BE can only filter
     * the returned rows down, not recover rows the source never returned). Extracted as a pure
     * static so the correctness-critical decision is unit-testable without a {@link FileQueryScanNode}.
     */
    static long effectiveSourceLimit(long limit, boolean nonPushableConjunctsStripped) {
        return nonPushableConjunctsStripped ? -1L : limit;
    }

    /**
     * Enables batched / streaming split generation for large partitioned scans, mirroring legacy
     * {@code MaxComputeScanNode.isBatchMode()}. Three gates are evaluated generically from state the
     * node already holds (partition pruning + slots + the {@code num_partitions_in_batch_mode}
     * threshold); the connector-specific gate (legacy {@code odpsTable.getFileNum() > 0}) is
     * delegated to {@link ConnectorScanPlanProvider#supportsBatchScan}.
     */
    @Override
    public boolean isBatchMode() {
        if (isBatchModeCache == null) {
            isBatchModeCache = computeBatchMode();
        }
        return isBatchModeCache;
    }

    private boolean computeBatchMode() {
        if (vectorSearch != null) {
            return false;
        }
        // The query-level switch governs both partition batching and connector streaming. Check it
        // before probing the provider, which may access remote metadata to estimate file counts.
        if (!sessionVariable.getEnableExternalTableBatchMode()) {
            return false;
        }
        // getScanPlanProvider() may be null for connectors without scan capability; mirror the
        // null-guard in getSplits() so isBatchMode (run on the dispatch + explain paths) never NPEs.
        ConnectorScanPlanProvider scanProvider = resolveScanProvider();
        if (scanProvider == null) {
            return false;
        }
        // TABLESAMPLE (FIX-M1) is applied in the synchronous getSplits() path (sampleSplits); the batch
        // path (startSplit) never samples. Force sync when the sample WILL be applied (connector opted in),
        // so a sampled scan never silently skips sampling on the batch/streaming path. Sampling shuffles the
        // whole split set anyway, so batch generation offers no benefit here. Gated on supportsTableSample
        // so a non-sampling connector's TABLESAMPLE no-op does not lose its batch path.
        if (tableSample != null && onPluginClassLoader(scanProvider, scanProvider::supportsTableSample)) {
            return false;
        }
        if (variantCompatibilityDeferred) {
            // The deferred fence needs the complete range set to prove every split is CountReader-only.
            return false;
        }
        boolean hasSlots = !desc.getSlots().isEmpty();
        // Keep partition-listing concurrency for large partitioned scans. Each bounded producer
        // streams within its claimed partition batch through the scoped request.
        boolean supportsBatchScan = onPluginClassLoader(scanProvider,
                () -> scanProvider.supportsBatchScan(connectorSession, currentHandle));
        if (shouldUseBatchMode(selectedPartitions, hasSlots,
                supportsBatchScan, sessionVariable.getNumPartitionsInBatchMode())) {
            return true;
        }
        // Streaming (file-count) batch flavor (FIX-M3): the connector owns the whole decision (e.g.
        // Iceberg's matched-file count vs num_files_in_batch_mode); the engine only requires output slots
        // (a scan with no slots needs no file ranges). Covers non-partitioned scans and partitioned
        // scans below the partition-batch threshold.
        if (hasSlots) {
            boolean countPushdown = isTableLevelCountStarPushdown();
            long estimate = readMetadata(() -> onPluginClassLoader(scanProvider,
                    () -> scanProvider.streamingSplitEstimate(
                            connectorSession, currentHandle, buildRemainingFilter(), countPushdown)));
            if (estimate >= 0) {
                // Streaming does not know the final scanned-partition count before dispatch. Partition
                // rules need that count now; use synchronous planning, which publishes the connector count.
                if (org.apache.doris.catalog.Env.getCurrentEnv().getSqlBlockRuleMgr().hasPartitionMetadataRules()) {
                    return false;
                }
                streamingSplitEstimate = estimate;
                streamingBatch = true;
                return true;
            }
        }
        return false;
    }

    /**
     * Pure batch-mode gate, mirroring legacy {@code MaxComputeScanNode.isBatchMode()} (its connector
     * {@code odpsTable.getFileNum() > 0} check is folded into {@code supportsBatchScan}). Extracted
     * as a static helper so the four-input decision is unit-testable without constructing a
     * {@link FileQueryScanNode} (the async/wiring half is covered by live e2e — see DV-019).
     *
     * <ul>
     *   <li>null or the {@link SelectedPartitions#NOT_PRUNED} sentinel (non-partitioned, or Nereids
     *       pruning not applicable) &rarr; false;</li>
     *   <li>no required slots &rarr; false;</li>
     *   <li>connector does not support batch scan (incl. no scan provider) &rarr; false;</li>
     *   <li>otherwise batch iff {@code numPartitionsInBatchMode > 0} and the selected partition count
     *       reaches that threshold.</li>
     * </ul>
     *
     * <p>The gate is {@code == NOT_PRUNED}, deliberately <b>not</b> {@code !isPruned} — mirroring legacy
     * {@code MaxComputeScanNode.isBatchMode}'s {@code != NOT_PRUNED} and the sibling
     * {@link #displayPartitionCounts}. The two are <b>not</b> equivalent: a partitioned table with no
     * partition predicate is initialized by {@link ExternalTable#initSelectedPartitions} to a full,
     * non-{@code NOT_PRUNED} map with {@code isPruned=false} ({@code PruneFileScanPartition} only runs
     * under a {@code LogicalFilter}). Legacy batches that case — a large full scan is exactly what most
     * needs async/streaming split generation — whereas an {@code !isPruned} gate wrongly forces it
     * synchronous (the split-materialization regression this restores). The {@code == NOT_PRUNED} sentinel
     * check still folds in the non-partitioned gate ({@code getPartitionColumns().isEmpty()}), which
     * always carries the {@code NOT_PRUNED} singleton, so no gate is dropped.</p>
     */
    static boolean shouldUseBatchMode(SelectedPartitions selectedPartitions, boolean hasSlots,
            boolean supportsBatchScan, int numPartitionsInBatchMode) {
        if (selectedPartitions == null || selectedPartitions.isNotPruned()) {
            return false;
        }
        if (!hasSlots) {
            return false;
        }
        if (!supportsBatchScan) {
            return false;
        }
        return numPartitionsInBatchMode > 0
                && selectedPartitions.selectedPartitions.size() >= numPartitionsInBatchMode;
    }

    @Override
    public int numApproximateSplits() {
        if (streamingBatch) {
            // Streaming batch (FIX-M3): the connector's matched-file estimate. Legacy IcebergScanNode batch
            // returned ~partition count; the file estimate is a strictly better, always-non-negative BE
            // concurrency hint. Cap at Integer.MAX_VALUE for pathologically large tables.
            return streamingSplitEstimate > Integer.MAX_VALUE
                    ? Integer.MAX_VALUE : (int) streamingSplitEstimate;
        }
        // Number of pruned partitions; must be non-negative in batch mode (FileQueryScanNode rejects
        // negative). Under the isBatchMode gate this is >= num_partitions_in_batch_mode >= 1.
        return selectedPartitions == null ? -1 : selectedPartitions.selectedPartitions.size();
    }

    /**
     * Asynchronously generates splits in connector-sized partition batches,
     * streaming each batch into {@link #splitAssignment}. Mirrors legacy
     * {@code MaxComputeScanNode.startSplit}: one read session per partition batch (built by the
     * connector via {@link ConnectorScanPlanProvider#planScanForPartitionBatch}) on the shared
     * schedule executor, with the same completion/error protocol against {@code SplitAssignment}.
     *
     * <p>Batch mode deliberately does NOT push the limit (passes {@code -1}): legacy's batch path
     * ignores limit, and the LIMIT-split optimization stays on the non-batch {@link #getSplits}
     * path only (the two are mutually exclusive).</p>
     */
    @Override
    public void startSplit(int numBackends) {
        startSplit(numBackends, Runnable::run);
    }

    @Override
    public void startSplit(int numBackends, Executor submit) {
        // EXPLAIN also initializes batch scans, but has no BE to drain their bounded queues.
        QeProcessorImpl.INSTANCE.registerQueryFinishCallback(connectorSession.getQueryId(), this::stop);
        QueryFinishCleanup queryFinishCleanup = registerQueryFinishCleanup(connectorSession);
        queryFinishCleanup.waitFor(splitAssignment);
        try {
            checkSysTableScanConstraints();
        } catch (UserException e) {
            // startSplit cannot throw checked exceptions; surface the fail-loud guard through the
            // SplitAssignment error channel (same protocol the async batch path below uses) so the
            // query fails rather than silently ignoring scan-params/time-travel on a sys table.
            splitAssignment.setException(e);
            return;
        }
        long[] partitionCounts = displayPartitionCounts(selectedPartitions);
        if (partitionCounts != null) {
            this.selectedPartitionNum = partitionCounts[0];
            this.totalPartitionNum = partitionCounts[1];
        }
        if (!streamingBatch && selectedPartitions.selectedPartitions.isEmpty()) {
            // Unreachable under the isBatchMode gate (size >= num_partitions_in_batch_mode >= 1);
            // kept for fidelity with legacy MaxComputeScanNode.startSplit's empty short-circuit.
            return;
        }

        final ConnectorScanRequest request;
        try {
            request = prepareBatchScan(queryFinishCleanup);
        } catch (UserException e) {
            // startSplit cannot throw checked exceptions; use the same error channel for both flavors.
            splitAssignment.setException(e);
            return;
        }
        ConnectorScanPlanProvider scanProvider = resolveScanProvider();
        SummaryProfile summaryProfile = SummaryProfile.getSummaryProfile(ConnectContext.get());
        List<SplitProducer.BatchSource> sources;
        if (streamingBatch) {
            List<String> requiredPartitions = resolveRequiredPartitions(selectedPartitions,
                    onPluginClassLoader(scanProvider, scanProvider::ignorePartitionPruneShortCircuit));
            if (requiredPartitions != null && requiredPartitions.isEmpty()) {
                splitAssignment.finishSchedule();
                return;
            }
            sources = Collections.singletonList(createStreamingBatchSource(scanProvider,
                    request.withRequiredPartitions(requiredPartitions), summaryProfile));
        } else {
            int partitionCount = selectedPartitions.selectedPartitions.size();
            int batchSize = onPluginClassLoader(scanProvider, () -> scanProvider.partitionBatchSize(
                    connectorSession, partitionCount, Config.external_scan_split_threads));
            sources = createPartitionBatchSources(scanProvider, request,
                    new ArrayList<>(selectedPartitions.selectedPartitions.keySet()),
                    batchSize, Config.external_scan_split_threads);
        }
        RuntimeProfile summary = summaryProfile == null ? null : summaryProfile.getExecutionSummary();
        submit.execute(() -> startSplitProducers(scanProvider, sources, summary));
    }

    private ConnectorScanRequest prepareBatchScan(QueryFinishCleanup queryFinishCleanup) throws UserException {
        // Projection mutates currentHandle. Pin snapshot and rewrite scope before capturing it in the
        // request, just as getSplits does. Batch scans deliberately omit LIMIT and COUNT(*) pushdown.
        List<ConnectorColumnHandle> columns = buildColumnHandles();
        tryPushDownProjection(columns);
        Optional<ConnectorExpression> remainingFilter = buildRemainingFilter();
        // The pre-pin streaming estimate is only a scheduling hint; the source reads the pinned handle.
        pinMvccSnapshot();
        pinRewriteFileScope();
        queryFinishCleanup.bind(resolveScanProvider());
        // Streaming sources enforce the same file-format admission as eager planning.
        return ConnectorScanRequest.builder(currentHandle, columns).filter(remainingFilter)
                .backendCapabilities(commonBackendCapabilities(backendPolicy.getBackends()))
                .countStarOnly(isTableLevelCountStarPushdown() && conjuncts.isEmpty())
                .coarseSplitSize(isTableLevelCountStarPushdown() ? -1 : coarseSplitSizeForBeRefinement())
                .scanContext(splitAssignment.getScanContext()).build();
    }

    private void startSplitProducers(ConnectorScanPlanProvider scanProvider, List<SplitProducer.BatchSource> sources,
            RuntimeProfile executionSummary) {
        AtomicReference<UserException> batchException = new AtomicReference<>(null);
        SubmittedTaskFinalizer profileFinalizer = new SubmittedTaskFinalizer(() -> {
            try {
                // Do not start additional connector work once the query has stopped.
                if (!splitAssignment.isStop()) {
                    List<ConnectorScanProfile> profiles = onPluginClassLoader(scanProvider,
                            () -> scanProvider.collectScanProfiles(connectorSession));
                    writeScanProfilesInto(executionSummary, profiles);
                }
            } catch (Exception e) {
                UserException profileFailure = new UserException(e.getMessage(), e);
                UserException primaryFailure = batchException.get();
                if (primaryFailure == null) {
                    publishBatchFailure(batchException, splitAssignment, profileFailure);
                } else {
                    primaryFailure.addSuppressed(profileFailure);
                }
            } finally {
                splitAssignment.finishSchedule();
            }
        });

        // Admission does no connector I/O and remains owned by the planning thread.
        int startedSources = 0;
        try {
            // Even a cancelled scan must close prepared partition sources in finally.
            if (splitAssignment.isStop()) {
                return;
            }
            splitAssignment.startEnumeration();
            Executor scheduleExecutor = connectorSession.getTaskScheduler(ConnectorTaskScheduler.Stage.SPLIT);
            for (SplitProducer.BatchSource source : sources) {
                if (batchException.get() != null || splitAssignment.isStop()) {
                    break;
                }
                startedSources++;
                profileFinalizer.taskSubmitted();
                new SplitProducer(splitAssignment, scheduleExecutor, source, failure -> {
                    try {
                        if (failure != null) {
                            publishBatchFailure(batchException, splitAssignment, failure instanceof UserException
                                    ? (UserException) failure : new UserException(failure.getMessage(), failure));
                        }
                    } finally {
                        profileFinalizer.taskFinished();
                    }
                }).start();
            }
        } catch (Exception e) {
            publishBatchFailure(batchException, splitAssignment, new UserException(e.getMessage(), e));
        } finally {
            for (int i = startedSources; i < sources.size(); i++) {
                try {
                    sources.get(i).close();
                } catch (Exception e) {
                    publishBatchFailure(batchException, splitAssignment, new UserException(e.getMessage(), e));
                }
            }
            profileFinalizer.closeDispatch();
        }
    }

    List<SplitProducer.BatchSource> createPartitionBatchSources(ConnectorScanPlanProvider scanProvider,
            ConnectorScanRequest request, List<String> partitions, int partitionsPerBatch, int parallelism) {
        request.getScanContext().setTotalPartitions(partitions.size());
        AtomicInteger nextPartition = new AtomicInteger();
        int sourceCount = Math.min(parallelism, (partitions.size() - 1) / partitionsPerBatch + 1);
        int producerLimit = sessionVariable.getSplitProducerParallelism();
        if (producerLimit > 0) {
            sourceCount = Math.min(sourceCount, producerLimit);
        }
        int maxSources = sourceCount;
        Optional<List<ConnectorSplitSource>> cooperating = onPluginClassLoader(scanProvider,
                () -> scanProvider.streamPartitionSources(connectorSession,
                        request.withRequiredPartitions(partitions), partitionsPerBatch, maxSources));
        if (cooperating.isPresent()) {
            return cooperating.get().stream().map(source -> cooperatingBatchSource(scanProvider, source))
                    .collect(Collectors.toList());
        }
        List<SplitProducer.BatchSource> sources = new ArrayList<>(sourceCount);
        // Bound active partition batches even when full queues make producers yield their workers.
        // Hive streams within each batch; the SPI adapter retains one list for older implementations.
        for (int sourceIndex = 0; sourceIndex < sourceCount; sourceIndex++) {
            sources.add(new SplitProducer.BatchSource() {
                private ConnectorSplitSource source;
                private final PluginDrivenSplit.Factory splitFactory = new PluginDrivenSplit.Factory();

                @Override
                public List<Split> getNextBatch() {
                    return readMetadata(() -> onPluginClassLoader(scanProvider, () -> {
                        List<Split> splits = new ArrayList<>(splitAssignment.getSplitBatchSize());
                        long retainedBytes = 0;
                        while (splits.size() < splitAssignment.getSplitBatchSize()
                                && retainedBytes < MAX_STAGED_SPLIT_BYTES
                                && splitAssignment.needMoreSplit()) {
                            if (source != null && source.hasNext()) {
                                ConnectorScanRange range = source.next();
                                splits.add(toSplit(range, splitFactory));
                                // Including the crossing split lets even oversized metadata make progress.
                                retainedBytes = Math.min(MAX_STAGED_SPLIT_BYTES, retainedBytes
                                        + Math.min(MAX_STAGED_SPLIT_BYTES, range.estimatedRetainedSizeInBytes()));
                                continue;
                            }
                            closeSource();
                            int begin = nextPartition.getAndAdd(partitionsPerBatch);
                            if (begin >= partitions.size()) {
                                break;
                            }
                            int end = Math.min(begin + partitionsPerBatch, partitions.size());
                            request.getScanContext().checkCancelled();
                            source = scanProvider.streamSplits(connectorSession,
                                    request.withRequiredPartitions(partitions.subList(begin, end)));
                        }
                        return splits;
                    }));
                }

                private void closeSource() {
                    if (source != null) {
                        try {
                            source.close();
                        } catch (IOException e) {
                            throw new UncheckedIOException(e);
                        } finally {
                            source = null;
                        }
                    }
                }

                @Override
                public void close() {
                    onPluginClassLoader(scanProvider, () -> {
                        closeSource();
                        return null;
                    });
                }
            });
        }
        return sources;
    }

    private SplitProducer.BatchSource cooperatingBatchSource(ConnectorScanPlanProvider scanProvider,
            ConnectorSplitSource source) {
        return new SplitProducer.BatchSource() {
            private final PluginDrivenSplit.Factory splitFactory = new PluginDrivenSplit.Factory();
            private CompletableFuture<Void> blocked;

            @Override
            public CompletableFuture<Void> isBlocked() {
                return blocked;
            }

            @Override
            public List<Split> getNextBatch() {
                return readMetadata(() -> onPluginClassLoader(scanProvider, () -> {
                    blocked = null;
                    List<Split> splits = new ArrayList<>(splitAssignment.getSplitBatchSize());
                    long retainedBytes = 0;
                    while (splits.size() < splitAssignment.getSplitBatchSize()
                            && retainedBytes < MAX_STAGED_SPLIT_BYTES
                            && splitAssignment.needMoreSplit()) {
                        CompletableFuture<Void> dependency = source.isBlocked();
                        if (dependency != null) {
                            if (!dependency.isDone()) {
                                blocked = dependency;
                                break;
                            }
                            dependency.join();
                        }
                        if (source.hasNext()) {
                            ConnectorScanRange range = source.next();
                            splits.add(toSplit(range, splitFactory));
                            // Including the crossing split lets even oversized metadata make progress.
                            retainedBytes = Math.min(MAX_STAGED_SPLIT_BYTES, retainedBytes
                                    + Math.min(MAX_STAGED_SPLIT_BYTES, range.estimatedRetainedSizeInBytes()));
                            continue;
                        }
                        blocked = source.isBlocked();
                        if (blocked == null || !blocked.isDone()) {
                            break;
                        }
                        blocked.join();
                    }
                    return splits;
                }));
            }

            @Override
            public void close() {
                onPluginClassLoader(scanProvider, () -> {
                    try {
                        source.close();
                    } catch (IOException e) {
                        throw new UncheckedIOException(e);
                    }
                    return null;
                });
            }
        };
    }

    private SplitProducer.BatchSource createStreamingBatchSource(ConnectorScanPlanProvider scanProvider,
            ConnectorScanRequest request, SummaryProfile summaryProfile) {
        RuntimeProfile generationProfile = new RuntimeProfile("Split Generation " + getId());
        generationProfile.addInfoString("BatchSize", String.valueOf(splitAssignment.getSplitBatchSize()));
        generationProfile.addInfoString("QueueCapacity", String.valueOf(sessionVariable.getSplitQueueCapacity()));
        Counter generatedSplits = generationProfile.addCounter("GeneratedSplits", TUnit.UNIT,
                RuntimeProfile.ROOT_COUNTER);
        generatedSplits.setLevel(1);
        if (summaryProfile != null) {
            summaryProfile.getExecutionSummary().addChild(generationProfile, true);
        }
        return new SplitProducer.BatchSource() {
            private ConnectorSplitSource source;
            private final PluginDrivenSplit.Factory splitFactory = new PluginDrivenSplit.Factory();

            @Override
            public List<Split> getNextBatch() {
                return readMetadata(() -> onPluginClassLoader(scanProvider, () -> {
                    request.getScanContext().checkCancelled();
                    if (source == null) {
                        source = scanProvider.streamSplits(connectorSession, request);
                        splitAssignment.setMoreSplitsRequestedCallback(
                                buildSplitSourceDemandCallback(scanProvider, source));
                    }
                    List<Split> splits = new ArrayList<>(splitAssignment.getSplitBatchSize());
                    long retainedBytes = 0;
                    while (splits.size() < splitAssignment.getSplitBatchSize()
                            && retainedBytes < MAX_STAGED_SPLIT_BYTES
                            && splitAssignment.needMoreSplit() && source.hasNext()) {
                        ConnectorScanRange range = source.next();
                        splits.add(toSplit(range, splitFactory));
                        // Including the crossing split lets even oversized metadata make progress.
                        retainedBytes = Math.min(MAX_STAGED_SPLIT_BYTES, retainedBytes
                                + Math.min(MAX_STAGED_SPLIT_BYTES, range.estimatedRetainedSizeInBytes()));
                    }
                    generatedSplits.setValue(generatedSplits.getValue() + splits.size());
                    return splits;
                }));
            }

            @Override
            public void close() {
                if (source != null) {
                    onPluginClassLoader(scanProvider, () -> {
                        try {
                            source.close();
                        } catch (IOException e) {
                            throw new UncheckedIOException(e);
                        } finally {
                            source = null;
                        }
                        return null;
                    });
                }
            }
        };
    }

    @Override
    protected boolean supportsBeSplitRefinement(FileSplit split) {
        return ((PluginDrivenSplit) split).getConnectorScanRange().supportsBeSplitRefinement();
    }

    @Override
    protected boolean supportsFeSplitRefinement(FileSplit split) {
        ConnectorScanRange range = ((PluginDrivenSplit) split).getConnectorScanRange();
        return range.supportsBeSplitRefinement() && range.getPushDownRowCount() < 0
                && ("parquet".equals(range.getFileFormat()) || "orc".equals(range.getFileFormat()));
    }

    @Override
    public void prepareBlobReadResources() {
        if (!params.isSetBlobReadResources() || params.getBlobReadResources().isEmpty()) {
            return;
        }
        blobReadResources = Collections.unmodifiableMap(new HashMap<>(params.getBlobReadResources()));
        bindBlobReadResources(scanRangeLocations);
    }

    @Override
    public void bindBlobReadResources(List<TScanRangeLocations> ranges) {
        Map<String, TBlobReadResource> resources = blobReadResources;
        if (resources.isEmpty() || ranges.isEmpty()) {
            return;
        }
        ConnectorScanPlanProvider scanProvider = resolveScanProvider();
        onPluginClassLoader(scanProvider, () -> {
            for (TScanRangeLocations locations : ranges) {
                // Batch-mode initial dispatch carries a split-source ID, not physical file ranges.
                if (locations.getScanRange().getExtScanRange().getFileScanRange().isSetRanges()) {
                    for (TFileRangeDesc range : locations.getScanRange().getExtScanRange()
                            .getFileScanRange().getRanges()) {
                        scanProvider.bindBlobReadResources(range, resources);
                    }
                }
            }
            return null;
        });
    }

    @Override
    protected void setScanParams(TFileRangeDesc rangeDesc, Split split) {
        if (!(split instanceof PluginDrivenSplit)) {
            return;
        }
        PluginDrivenSplit pluginSplit = (PluginDrivenSplit) split;
        ConnectorScanRange scanRange = pluginSplit.getConnectorScanRange();

        TTableFormatFileDesc tableFormatFileDesc = new TTableFormatFileDesc();
        tableFormatFileDesc.setTableFormatType(scanRange.getTableFormatType());

        // Delegate format-specific Thrift construction to the connector SPI
        scanRange.populateRangeParams(tableFormatFileDesc, rangeDesc);
        if (FileScanEncryption.isProtectedFormat(rangeDesc.getFormatType())
                && !FileScanEncryption.isProtectedFormat(params.getFormatType())) {
            // Lazy producers may encounter multiple protected formats after initial publication. Keep the
            // shared marker stable once protected; each range still chooses its own physical reader.
            params.setFormatType(rangeDesc.getFormatType());
        }
        if (rangeDesc.getFormatType() == TFileFormatType.FORMAT_PARQUET
                || rangeDesc.getFormatType() == TFileFormatType.FORMAT_PARQUET_PME) {
            // Mixed JNI/native scans must retain the Parquet contract after subsequent non-Parquet ranges.
            params.setContainsNativeParquet(true);
        }

        rangeDesc.setTableFormatParams(tableFormatFileDesc);
    }


    @Override
    protected boolean isFileCacheAdmissionApplicable() {
        // Answered by the connector that will actually serve this scan — for a heterogeneous catalog that is
        // the sibling picked from the table handle, not the catalog's own type. A connector that has not
        // resolved (system tables, an unavailable plugin) stays out of the governance, as before.
        ConnectorScanPlanProvider scanProvider = resolveScanProvider();
        return scanProvider != null && onPluginClassLoader(scanProvider, scanProvider::supportsFileCache);
    }

    @Override
    public void createScanRangeLocations() throws UserException {
        checkRequiredBackendSemantics();
        super.createScanRangeLocations();
        pruneConjunctsFromNodeProperties();
    }

    private void checkRequiredBackendSemantics() throws UserException {
        String requiredSemantics =
                getOrLoadScanNodeProperties().get(ScanNodePropertyKeys.REQUIRED_CURRENT_BACKEND_SEMANTICS);
        if (requiredSemantics != null) {
            for (Backend backend : backendPolicy.getBackends()) {
                if (backend.isSmoothUpgradeSrc()) {
                    throw new UserException(requiredSemantics + " are unavailable while backend "
                            + backend.getId() + " is a smooth upgrade source");
                }
            }
        }
    }

    // Only the existing producers run off-thread. Drain earlier scans before starting
    // synchronous planning or publishing ranges to the coordinator.
    public ScanFinalizer prepareFinalizeForNereids(List<Runnable> starts, ScanFinalizer drain)
            throws UserException {
        beginFinalize(true);
        checkRequiredBackendSemantics();
        if (!canOverlapSplitPlanning()) {
            drain.finish();
            checkVariantBackendCompatibilityForCurrentScan(backendPolicy.getBackends());
            // The group timer already includes the streaming estimate, even on fallback.
            checkRequiredBackendSemantics();
            startScanRangeLocations(null).finish();
            pruneConjunctsFromNodeProperties();
            finishFinalize();
            return null;
        }
        ScanFinalizer ranges = startScanRangeLocations(starts);
        return () -> {
            checkVariantBackendCompatibilityForCurrentScan(backendPolicy.getBackends());
            checkRequiredBackendSemantics();
            ranges.finish();
            pruneConjunctsFromNodeProperties();
            finishFinalize();
        };
    }

    private boolean canOverlapSplitPlanning() throws UserException {
        if (!isBatchMode() || !streamingBatch || isTableLevelCountStarPushdown()
                || hasTopnLazyMaterializeSlot(desc.getSlots())
                || backendPolicy.getBackends().stream().anyMatch(Backend::isSmoothUpgradeSrc)) {
            return false;
        }
        ConnectorScanPlanProvider provider = resolveScanProvider();
        // Backend compatibility already loaded these handles for this scan's pinned properties.
        return readMetadata(() -> onPluginClassLoader(provider,
                () -> provider.supportsConcurrentSplitPlanning(connectorSession, currentHandle, propertyColumns)));
    }

    @Override
    protected void prepareScanRangeParams(Map<String, String> locationProperties) throws UserException {
        TFileFormatType format = getFileFormatType();
        // A protected scan can read an HDFS delete file for an S3 data range. Publish both
        // transports before any range is emitted, even if no data range uses HDFS.
        if (format == TFileFormatType.FORMAT_PARQUET || format == TFileFormatType.FORMAT_ORC
                || format == TFileFormatType.FORMAT_AVRO || format == TFileFormatType.FORMAT_TEXT
                || format == TFileFormatType.FORMAT_JSON || Util.isCsvFormat(format)
                || FileScanEncryption.isProtectedFormat(format)) {
            prepareNativeFileSystemParams(locationProperties);
        }
        ConnectorScanPlanProvider scanProvider = resolveScanProvider();
        // Keep planning predicates intact: connectors such as Lance use them to select index
        // ranges. Publish the eventual residual-filter fact without pruning the node yet.
        if (scanProvider != null) {
            // A copy, like the EXPLAIN path: the synthetic facts must not pollute the cached property map.
            Map<String, String> scanProps = new HashMap<>(getOrLoadScanNodeProperties());
            injectPushdownFacts(scanProps, limit, remainingConjunctsFromNodeProperties().isEmpty(),
                    isTableLevelCountStarPushdown() && conjuncts.isEmpty());
            onPluginClassLoader(scanProvider, () -> {
                scanProvider.populateScanLevelParams(params, scanProps);
                if (vectorSearch != null) {
                    scanProvider.populateVectorSearchParams(params, vectorSearch,
                            (vectorSearch.isTableFunction() ? vectorPrefilter : conjuncts).stream()
                                    .map(ExprToThriftVisitor::treeToThrift)
                                    .collect(Collectors.toList()));
                }
                return null;
            });
        }
        if (format == TFileFormatType.FORMAT_PARQUET && params.isSetProperties()) {
            setNativeS3CacheKey(params.getProperties());
        }
    }

    private static void setNativeS3CacheKey(Map<String, String> properties) {
        if (properties.getOrDefault("AWS_ENDPOINT", "").isEmpty()) {
            return;
        }
        // Native readers get a flat map, separate from Hadoop's per-scheme configuration.
        // Fingerprint the final S3 settings after credential overrides, excluding scan metadata.
        Map<String, String> storage = new HashMap<>();
        properties.forEach((key, value) -> {
            if (key.startsWith("AWS_") || key.equals("provider") || key.equals("use_path_style")) {
                storage.put(key, value);
            }
        });
        properties.put(FsCacheKeys.FS_CACHE_KEY_PROPERTY, FsCacheKeys.fingerprintOf("s3", storage));
    }

    /**
     * Publishes limit, residual-filter and count-only semantics without changing planning inputs.
     * Both paths (EXPLAIN and thrift) inject them, so a connector reports the same thing it does.
     *
     * <p>Package-visible and static so the mapping is unit-testable without a planner.</p>
     */
    static void injectPushdownFacts(Map<String, String> props, long pushdownLimit, boolean allConjunctsPushed,
            boolean countStarOnly) {
        props.put(ScanNodePropertyKeys.SYNTHETIC_PUSHDOWN_LIMIT, String.valueOf(pushdownLimit));
        props.put(ScanNodePropertyKeys.SYNTHETIC_ALL_CONJUNCTS_PUSHED, String.valueOf(allConjunctsPushed));
        props.put(ScanNodePropertyKeys.SYNTHETIC_COUNT_STAR_ONLY, String.valueOf(countStarOnly));
    }

    public void setFilterOnlySlots(Set<SlotId> slots) {
        filterOnlySlots = slots;
    }

    void trackPartitionFilters(List<ConnectorScanRange> ranges, ConnectorExpression filter) {
        Set<Integer> first = ranges.get(0).getPartitionEnforcedConjuncts();
        if (first.isEmpty()) {
            return;
        }
        int count = filteredToOriginalIndex == null ? conjuncts.size() : filteredToOriginalIndex.size();
        // A single compound root can also convert to AND. Its children have no independent scan IDs.
        if (count == 1 && filter instanceof ConnectorAnd) {
            return;
        }
        Set<Integer> common = new HashSet<>(first);
        for (int i = 1; i < ranges.size() && !common.isEmpty(); i++) {
            common.retainAll(ranges.get(i).getPartitionEnforcedConjuncts());
        }
        if (common.isEmpty()) {
            return;
        }
        ScanNodePropertiesResult properties = getOrLoadPropertiesResult();
        Set<Integer> residuals = new HashSet<>();
        Set<SlotId> inputs = new HashSet<>();
        for (int i = 0; i < count; i++) {
            if (common.contains(i)) {
                int original = filteredToOriginalIndex == null ? i : filteredToOriginalIndex.get(i);
                Expr.extractSlots(conjuncts.get(original), inputs);
            } else if (!properties.hasConjunctTracking() || properties.getNotPushedConjunctIndices().contains(i)) {
                residuals.add(i);
            }
        }
        // FE sized the splits with filters present. Removing the last filter now would force
        // BE to use one scanner for a small LIMIT, even when every file is needed.
        if (residuals.isEmpty() && filteredToOriginalIndex == null && hasSmallLimitForSerialRead()) {
            return;
        }
        partitionFilterInputs = inputs;
        cachedPropertiesResult = ScanNodePropertiesResult.withPushdownTracking(properties.getProperties(), residuals);
    }

    /**
     * Prunes pushed-down conjuncts using the structured result from
     * {@link ConnectorScanPlanProvider#getScanNodePropertiesResult()}.
     *
     * <p>Only conjuncts whose indices are in the not-pushed set are retained. A connector that supplies NO
     * tracking at all (the single-argument {@code ScanNodePropertiesResult} constructor, which is also the
     * SPI default) prunes NOTHING — every conjunct stays and BE re-evaluates it. That is not the same thing
     * as reporting an empty not-pushed set, which is the claim "all of them were pushed, prune them all".
     * Keep the two apart: conflating them would silently drop predicates for the seven connectors that do not
     * implement tracking.</p>
     */
    private void pruneConjunctsFromNodeProperties() {
        List<Expr> remaining = remainingConjunctsFromNodeProperties();
        if (partitionFilterInputs != null && !filterOnlySlots.isEmpty()
                && runtimeFilters.isEmpty() && !useTopnFilter()
                && pushDownAggNoGroupingOp == TPushAggOp.NONE && !hasTopnLazyMaterializeSlot(desc.getSlots())) {
            Set<SlotId> unused = partitionFilterInputs;
            unused.retainAll(filterOnlySlots);
            Set<SlotId> referenced = new HashSet<>();
            remaining.forEach(expr -> Expr.extractSlots(expr, referenced));
            unused.removeAll(referenced);
            // Constant projections still need one input to drive the scan.
            if (desc.getSlots().stream().allMatch(slot -> unused.contains(slot.getId()))) {
                SlotDescriptor driver = PhysicalPlanTranslator.getSmallestSlot(desc.getSlots());
                if (driver == null) {
                    unused.clear();
                } else {
                    unused.remove(driver.getId());
                }
            }
            desc.getSlots().removeIf(slot -> unused.contains(slot.getId()));
        }
        conjuncts.clear();
        conjuncts.addAll(remaining);
    }

    private List<Expr> remainingConjunctsFromNodeProperties() {
        if (conjuncts == null || conjuncts.isEmpty()) {
            return Collections.emptyList();
        }
        ScanNodePropertiesResult result = getOrLoadPropertiesResult();

        if (!result.hasConjunctTracking()) {
            // Do not interpret missing tracking as a claim that every predicate was pushed.
            return new ArrayList<>(conjuncts);
        }

        // notPushedSet indices are relative to the filtered conjunct list
        // (after CAST expr removal). Map them back to original conjunct indices.
        Set<Integer> notPushedSet = result.getNotPushedConjunctIndices();
        Set<Integer> originalNotPushed = new HashSet<>();
        if (filteredToOriginalIndex != null) {
            for (int filteredIdx : notPushedSet) {
                if (filteredIdx < filteredToOriginalIndex.size()) {
                    originalNotPushed.add(filteredToOriginalIndex.get(filteredIdx));
                }
            }
        } else {
            // No CAST filtering was applied — indices map 1:1
            originalNotPushed.addAll(notPushedSet);
        }

        // Also keep any conjuncts that were filtered out (CAST expressions)
        // since those were never sent to the connector for pushdown
        if (filteredToOriginalIndex != null) {
            Set<Integer> sentToConnector = new HashSet<>(filteredToOriginalIndex);
            for (int i = 0; i < conjuncts.size(); i++) {
                if (!sentToConnector.contains(i)) {
                    originalNotPushed.add(i);
                }
            }
        }

        List<Expr> remaining = new ArrayList<>();
        for (int i = 0; i < conjuncts.size(); i++) {
            if (originalNotPushed.contains(i)) {
                remaining.add(conjuncts.get(i));
            }
        }
        return remaining;
    }

    /**
     * Lazily loads and caches the ScanNodePropertiesResult from the connector.
     * Both getOrLoadScanNodeProperties() and pruneConjunctsFromNodeProperties()
     * use this to avoid redundant computation.
     */
    private ScanNodePropertiesResult getOrLoadPropertiesResult() {
        if (cachedPropertiesResult == null) {
            ConnectorScanPlanProvider scanProvider = resolveScanProvider();
            if (scanProvider != null) {
                List<ConnectorColumnHandle> columns;
                Optional<ConnectorExpression> filter;
                // Pin the MVCC snapshot onto currentHandle before getScanNodePropertiesResult
                // consumes it: this single cached result feeds the serialized-table (JNI) path,
                // scan-level params, explain, and file attributes, so the pin must land here or the
                // serialized-table path silently reads LATEST while the split path reads the pin.
                // This method is private and called from contexts that do not declare UserException
                // (e.g. getNodeExplainString), so a buildColumnHandles (time-travel schema/handle
                // mismatch) or pinMvccSnapshot failure is surfaced by wrapping it in a RuntimeException
                // (same unchecked error channel as create() above) rather than dropped.
                try {
                    columns = buildColumnHandles();
                    filter = buildRemainingFilter();
                    pinMvccSnapshot();
                } catch (UserException e) {
                    throw new RuntimeException("Failed to build column handles / pin MVCC snapshot"
                            + " for plugin-driven scan", e);
                }
                // Scope the scan to a distributed rewrite group's files (no-op for every non-rewrite read).
                pinRewriteFileScope();
                // Signal Top-N lazy materialization so a connector with a column-pruned scan dictionary
                // rebuilds it over the full schema (no-op for every non-lazy-mat read / every connector
                // without a pruned dictionary).
                pinTopnLazyMaterialize();
                propertyColumns = columns;
                cachedPropertiesResult = readMetadata(() -> onPluginClassLoader(scanProvider,
                        () -> scanProvider.getScanNodePropertiesResult(
                                connectorSession, currentHandle, columns, filter)));
            }
            if (cachedPropertiesResult == null) {
                cachedPropertiesResult = ScanNodePropertiesResult.of(Collections.emptyMap());
            }
        }
        return cachedPropertiesResult;
    }

    /**
     * Lazily loads scan node properties from the connector's scan plan provider.
     */
    private Map<String, String> getOrLoadScanNodeProperties() {
        if (scanNodeProperties == null) {
            scanNodeProperties = getOrLoadPropertiesResult().getProperties();
            if (scanNodeProperties == null) {
                scanNodeProperties = Collections.emptyMap();
            }
        }
        return scanNodeProperties;
    }

    /**
     * Maps a file format name string to the corresponding TFileFormatType.
     */
    /** Package-visible and static so the mapping is unit-testable without a planner. */
    static TFileFormatType mapFileFormatType(String format) {
        switch (format.toLowerCase()) {
            case "parquet":
                return TFileFormatType.FORMAT_PARQUET;
            case "parquet_pme":
                // Scan-level protection must reach BE before a lazy scan discovers its first keyed range.
                return TFileFormatType.FORMAT_PARQUET_PME;
            case "orc":
                return TFileFormatType.FORMAT_ORC;
            case "text":
                // Hive text serde family (LazySimpleSerDe / MultiDelimitSerDe): the BE text reader honors hive
                // collection/map delimiters, \N nulls and hive escaping — distinct from the flat CSV reader.
                return TFileFormatType.FORMAT_TEXT;
            case "csv":
                return TFileFormatType.FORMAT_CSV_PLAIN;
            case "json":
                return TFileFormatType.FORMAT_JSON;
            case "avro":
                return TFileFormatType.FORMAT_AVRO;
            case "es_http":
                return TFileFormatType.FORMAT_ES_HTTP;
            case "mongodb":
                return TFileFormatType.FORMAT_MONGODB;
            case "arrow":
                // A connector whose reader hands BE Arrow record batches rather than a file (adbc, and the
                // remote_doris scan node already outside this switch). Without this the format falls to
                // FORMAT_JNI below and BE never enters the Arrow reader path.
                return TFileFormatType.FORMAT_ARROW;
            case "lance":
                // BE reads a Lance dataset through lance-c rather than a file reader or JNI.
                return TFileFormatType.FORMAT_LANCE;
            default:
                return TFileFormatType.FORMAT_JNI;
        }
    }

    /**
     * Builds column handles from the tuple descriptor's slot descriptors.
     * These tell the connector which columns are needed for the query,
     * enabling optimized column selection (e.g., SELECT col1, col2 instead of SELECT *).
     */
    private List<ConnectorColumnHandle> buildColumnHandles() throws UserException {
        ConnectorMetadata metadata = metadata();
        // Resolve THIS scan's pinned snapshot with the SAME version-aware selector as pinMvccSnapshot.
        // When the reference pins a DISTINCT historical schema (getPinnedSchema() != null, i.e. a
        // time-travel read under schema evolution), the query slots were bound to that pinned (old-name)
        // schema, so the column handles MUST be built at the same pinned schema -- otherwise a column
        // renamed after the pinned snapshot has its old-name slot miss the latest-keyed handle map and
        // gets silently dropped, and the connector's field-id dictionary then omits that BE scan slot
        // -> BE StructNode std::out_of_range -> crash. For a normal / same-schema read
        // (getPinnedSchema() == null) this is byte-for-byte unchanged: the 3-arg overload is NOT taken
        // and the latest 2-arg map is used exactly as before.
        Optional<MvccSnapshot> snapshot = MvccUtil.getSnapshotFromContext(getTargetTable(),
                Optional.ofNullable(getQueryTableSnapshot()), Optional.ofNullable(getScanParams()));
        if (!snapshot.isPresent()) {
            // Same empty-context hole pinMvccSnapshot closes, for the PROJECTION half: a sys table is not an
            // MvccTable, so the lookup above is empty by construction and the handles would be built at the
            // LATEST schema while the slots were bound at the pinned one -- i.e. exactly the silent
            // column-drop this method exists to prevent, just reached through the sys path. Shares the sys
            // table's memoized pin, so no extra resolution.
            snapshot = resolveSysTableSnapshotPin();
        }
        SchemaCacheValue pinnedSchema = null;
        ConnectorMvccSnapshot connectorSnapshot = null;
        if (snapshot.isPresent() && snapshot.get() instanceof PluginDrivenMvccSnapshot) {
            PluginDrivenMvccSnapshot pluginSnapshot = (PluginDrivenMvccSnapshot) snapshot.get();
            pinnedSchema = pluginSnapshot.getPinnedSchema();
            connectorSnapshot = pluginSnapshot.getConnectorSnapshot();
        }
        Map<String, ConnectorColumnHandle> allHandles;
        if (pinnedSchema != null) {
            ConnectorMvccSnapshot pinnedSnapshot = connectorSnapshot;
            allHandles = readMetadata(() -> metadata.getColumnHandles(connectorSession, currentHandle, pinnedSnapshot));
        } else {
            allHandles = readMetadata(() -> metadata.getColumnHandles(connectorSession, currentHandle));
        }
        if (allHandles.isEmpty()) {
            return Collections.emptyList();
        }
        // Fail-loud (defense in depth): for a connector that resolves handles AT the pinned schema
        // (supportsColumnHandleSnapshotPin), every bound column that exists in the pinned schema MUST
        // have a handle. A miss would otherwise be silently dropped below and crash BE on a field-id
        // dict mismatch, so surface a clear error instead. Gated on the capability so a connector that
        // recovers from the drop by its own means (iceberg's pinned-schema dict rebuild) keeps the
        // unchanged silent-skip path; synthetic slots absent from the pinned schema are still skipped.
        Set<String> pinnedNames = Collections.emptySet();
        if (pinnedSchema != null && metadata.supportsColumnHandleSnapshotPin(connectorSession, currentHandle)) {
            pinnedNames = pinnedSchema.getSchema().stream()
                    .map(Column::getName).collect(Collectors.toSet());
        }
        List<ConnectorColumnHandle> selected = new ArrayList<>();
        for (org.apache.doris.analysis.SlotDescriptor slot : desc.getSlots()) {
            if (slot.getColumn() != null) {
                String name = slot.getColumn().getName();
                ConnectorColumnHandle ch = allHandles.get(name);
                if (ch != null) {
                    selected.add(withProjectedFieldIds(ch, slot));
                } else if (requiresPinnedColumnHandle(slot.getColumn(), pinnedNames)) {
                    throw new UserException("Column '" + name + "' of table "
                            + getTargetTable().getName() + " resolves in the pinned time-travel schema"
                            + " but has no connector column handle; refusing to silently drop it"
                            + " (would crash BE on a schema-evolution field-id mismatch).");
                }
            }
        }
        return selected;
    }

    static boolean requiresPinnedColumnHandle(Column column, Set<String> pinnedNames) {
        // A connector-reserved passthrough column is generated by the scan provider rather than resolved
        // from the physical table schema, so it may legitimately be absent from the column-handle map.
        return pinnedNames.contains(column.getName()) && !column.isReservedPassthrough();
    }

    static ConnectorColumnHandle withProjectedFieldIds(
            ConnectorColumnHandle handle, SlotDescriptor slot) {
        Set<Integer> projectedFieldIds = new HashSet<>();
        boolean hasNestedProjection = false;
        for (ColumnAccessPath accessPath : slot.getAllAccessPaths()) {
            hasNestedProjection |= accessPath.getPath().size() > 1;
            collectProjectedFieldIds(accessPath.getPath(), slot.getColumn(), projectedFieldIds);
        }
        return projectedFieldIds.isEmpty() && !hasNestedProjection
                ? handle : handle.withProjectedFieldIds(projectedFieldIds);
    }

    private static void collectProjectedFieldIds(
            List<String> path, Column root, Set<Integer> projectedFieldIds) {
        if (root == null) {
            path.stream().filter(component -> component.chars().allMatch(Character::isDigit))
                    .map(Integer::parseInt).forEach(projectedFieldIds::add);
            return;
        }
        Column current = root;
        for (String component : path) {
            if (current.getType().isVariantType()) {
                // Variant selectors are data tokens, so digit-only object keys and array indexes must
                // never escape as stable Iceberg schema field IDs.
                if (component.equals(String.valueOf(current.getUniqueId()))) {
                    projectedFieldIds.add(current.getUniqueId());
                }
                break;
            }
            if (component.chars().allMatch(Character::isDigit)) {
                int fieldId = Integer.parseInt(component);
                if (fieldId == current.getUniqueId()) {
                    projectedFieldIds.add(fieldId);
                    continue;
                }
                Column child = current.getChildren() == null ? null : current.getChildren().stream()
                        .filter(candidate -> candidate.getUniqueId() == fieldId)
                        .findFirst().orElse(null);
                if (child != null) {
                    projectedFieldIds.add(fieldId);
                    current = child;
                }
            } else if (current.getChildren() != null && !current.getChildren().isEmpty()) {
                if (current.getType().isArrayType()) {
                    current = current.getChildren().get(0);
                } else if (current.getType().isMapType() && current.getChildren().size() > 1) {
                    current = current.getChildren().get(1);
                }
            }
        }
    }

    /**
     * Builds a {@link ConnectorFilterConstraint} from the current conjuncts.
     */
    private ConnectorFilterConstraint buildFilterConstraint(List<Expr> exprs) {
        ConnectorExpression combined = ExprToConnectorExpressionConverter.convertConjuncts(exprs);
        return new ConnectorFilterConstraint(combined);
    }

    /**
     * Builds the remaining filter expression from unconsumed conjuncts.
     * If no conjuncts remain, returns {@link Optional#empty()}.
     * Filters out CAST-containing predicates when the connector does not support CAST pushdown, and
     * TIMESTAMPTZ, UUID value, complex-kind and column-to-string casts for every connector.
     */
    private Optional<ConnectorExpression> buildRemainingFilter() {
        if (conjuncts == null || conjuncts.isEmpty()) {
            filteredToOriginalIndex = null;
            return Optional.empty();
        }
        List<Expr> pushableConjuncts = new ArrayList<>();
        filteredToOriginalIndex = new ArrayList<>();
        boolean supportsCast = metadata().supportsCastPredicatePushdown(connectorSession, currentHandle);
        for (int i = 0; i < conjuncts.size(); i++) {
            Expr conjunct = conjuncts.get(i);
            // The neutral converter strips CASTs. Instant casts can depend on the Doris session
            // timezone, complex casts can change the value's shape, and a column cast to a string
            // can change its ordering. Keep the predicate and its LIMIT local in these cases.
            if ((!supportsCast && containsCastExpr(conjunct)) || containsTimestampTzCast(conjunct)
                    || containsComplexKindCast(conjunct) || containsUuidValueCast(conjunct)
                    || containsUuidCase(conjunct) || containsColumnCastToString(conjunct)) {
                continue;
            }
            pushableConjuncts.add(conjunct);
            filteredToOriginalIndex.add(i);
        }
        if (filteredToOriginalIndex.size() == conjuncts.size()) {
            filteredToOriginalIndex = null;
        }
        if (pushableConjuncts.isEmpty()) {
            return Optional.empty();
        }
        return Optional.of(ExprToConnectorExpressionConverter.convertConjuncts(pushableConjuncts));
    }

    private static boolean containsUuidCase(Expr expr) {
        // CASE becomes an opaque SQL fragment. Its result type alone cannot reveal a UUID
        // comparison with different remote ordering, so keep the whole conjunct and LIMIT local.
        return expr.contains((Expr node) -> node instanceof CaseExpr
                && node.contains((Expr child) -> containsUuidType(child.getType())));
    }

    static boolean containsUuidValueCast(Expr expr) {
        // Erasing UUID-to-text casts lets a remote UUID comparator coerce compact text, losing rows.
        // Keep nonidentity conversions and their LIMIT local before the neutral converter strips them.
        return expr.contains((Expr node) -> node instanceof CastExpr
                && (containsUuidType(node.getType()) || containsUuidType(node.getChild(0).getType()))
                && !node.getType().equals(node.getChild(0).getType()));
    }

    private static boolean containsUuidType(Type type) {
        // ARRAY<UUID> to ARRAY<STRING> changes element comparison just like a scalar UUID cast.
        // The outer kind stays ARRAY, so the complex-kind guard alone cannot protect this conversion.
        if (type.isUuid()) {
            return true;
        }
        if (type instanceof ArrayType) {
            return containsUuidType(((ArrayType) type).getItemType());
        }
        if (type instanceof MapType) {
            MapType map = (MapType) type;
            return containsUuidType(map.getKeyType()) || containsUuidType(map.getValueType());
        }
        if (type instanceof StructType) {
            return ((StructType) type).getFields().stream().anyMatch(field -> containsUuidType(field.getType()));
        }
        return false;
    }

    static boolean containsTimestampTzCast(Expr expr) {
        List<Expr> casts = new ArrayList<>();
        expr.collect(node -> node instanceof CastExpr
                && (node.getType().isTimeStampTz() || node.getChild(0).getType().isTimeStampTz()), casts);
        return !casts.isEmpty();
    }

    /**
     * Whether {@code expr} holds a CAST into or out of ARRAY, MAP or STRUCT, other than one between two types of
     * the same kind. Such a cast changes the shape of the value, so the operand the converter hands over in its
     * place is not what the cast yields: {@code CAST([true] AS STRING)} is the text {@code [1]} in Doris, but its
     * operand reaches the connector as the element list {@code [true]}, and {@code CAST(arr AS STRING) = '[1]'}
     * reaches it as {@code arr = '[1]'}.
     */
    static boolean containsComplexKindCast(Expr expr) {
        List<Expr> casts = new ArrayList<>();
        expr.collect(node -> node instanceof CastExpr
                && changesComplexKind(node.getChild(0).getType(), node.getType()), casts);
        return !casts.isEmpty();
    }

    private static boolean changesComplexKind(Type from, Type to) {
        return from.isArrayType() != to.isArrayType() || from.isMapType() != to.isMapType()
                || from.isStructType() != to.isStructType();
    }

    /**
     * Whether {@code expr} casts a column to a string type through a non-string value. The converter strips
     * every CAST in the chain, so a connector would bind the string literal to the column's own type and
     * prune on that order instead: {@code CAST(int_col AS VARCHAR) >= '100'}, or the nested
     * {@code CAST(CAST(int_col AS BIGINT) AS VARCHAR) >= '100'}, becomes {@code int_col >= 100}, which skips
     * a file holding only {@code 15} although {@code '15' >= '100'}. A cast of a constant, or a chain of
     * string casts over a string column, compares in string order on both sides and is not matched.
     */
    static boolean containsColumnCastToString(Expr expr) {
        List<Expr> casts = new ArrayList<>();
        expr.collect(node -> node instanceof CastExpr && node.getType().isStringType()
                && castsColumnThroughNonString(node.getChild(0)), casts);
        return !casts.isEmpty();
    }

    /** Whether {@code expr} is a column, under zero or more CASTs, with a non-string type on the way. */
    private static boolean castsColumnThroughNonString(Expr expr) {
        boolean nonString = !expr.getType().isStringType();
        while (expr instanceof CastExpr) {
            expr = expr.getChild(0);
            nonString |= !expr.getType().isStringType();
        }
        return expr instanceof SlotRef && nonString;
    }

    static boolean containsCastExpr(Expr expr) {
        List<Expr> castExprs = new ArrayList<>();
        expr.collect(node -> node instanceof CastExpr, castExprs);
        return !castExprs.isEmpty();
    }
}
