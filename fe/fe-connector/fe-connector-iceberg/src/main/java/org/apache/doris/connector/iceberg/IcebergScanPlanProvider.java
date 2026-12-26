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

import org.apache.doris.connector.cache.CacheSpec;
import org.apache.doris.connector.metastore.iceberg.rest.IcebergRestMetaStoreProperties;
import org.apache.doris.connector.spi.ConnectorContext;
import org.apache.doris.connector.spi.ConnectorSession;
import org.apache.doris.connector.spi.ConnectorStatementScope;
import org.apache.doris.connector.spi.ConnectorStorageContext;
import org.apache.doris.connector.spi.ConnectorTaskScheduler;
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.handle.ConnectorColumnHandle;
import org.apache.doris.connector.spi.handle.ConnectorTableHandle;
import org.apache.doris.connector.spi.pushdown.ConnectorExpression;
import org.apache.doris.connector.spi.scan.ConnectorColumnCategory;
import org.apache.doris.connector.spi.scan.ConnectorScanContext;
import org.apache.doris.connector.spi.scan.ConnectorScanPlanProvider;
import org.apache.doris.connector.spi.scan.ConnectorScanProfile;
import org.apache.doris.connector.spi.scan.ConnectorScanRange;
import org.apache.doris.connector.spi.scan.ConnectorScanRequest;
import org.apache.doris.connector.spi.scan.ConnectorSplitSource;
import org.apache.doris.connector.spi.scan.ScanNodePropertyKeys;
import org.apache.doris.filesystem.properties.StorageProperties;
import org.apache.doris.foundation.format.AvroFileSplitSize;
import org.apache.doris.kerberos.HadoopAuthenticator;
import org.apache.doris.thrift.TFileFormatType;
import org.apache.doris.thrift.TFileScanRangeParams;
import org.apache.doris.thrift.TIcebergDeleteFileDesc;
import org.apache.doris.thrift.TIcebergFileDesc;
import org.apache.doris.thrift.TIcebergResidualExpr;
import org.apache.doris.thrift.TTableFormatFileDesc;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.collect.FluentIterable;
import com.google.common.collect.Lists;
import org.apache.iceberg.BaseFileScanTask;
import org.apache.iceberg.BaseMetadataTable;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.BatchScan;
import org.apache.iceberg.ContentFile;
import org.apache.iceberg.ContentScanTask;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataTask;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.DeleteFileIndex;
import org.apache.iceberg.DorisPartitionsTable;
import org.apache.iceberg.FileContent;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.IcebergLabelsDataTask;
import org.apache.iceberg.ManifestContent;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.ManifestFiles;
import org.apache.iceberg.ManifestReader;
import org.apache.iceberg.MetadataColumns;
import org.apache.iceberg.MetadataTableType;
import org.apache.iceberg.MetadataTableUtils;
import org.apache.iceberg.PartitionData;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.PartitionSpecParser;
import org.apache.iceberg.PositionDeletesScanTask;
import org.apache.iceberg.ScanTask;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SchemaAwareDataTableScan;
import org.apache.iceberg.SchemaParser;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SplittableScanTask;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.TableScan;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.expressions.InclusiveMetricsEvaluator;
import org.apache.iceberg.expressions.Literal;
import org.apache.iceberg.expressions.ManifestEvaluator;
import org.apache.iceberg.expressions.Projections;
import org.apache.iceberg.expressions.ResidualEvaluator;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.CloseableIterator;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.StorageCredential;
import org.apache.iceberg.io.SupportsStorageCredentials;
import org.apache.iceberg.metrics.Counter;
import org.apache.iceberg.metrics.ScanMetrics;
import org.apache.iceberg.metrics.ScanMetricsUtil;
import org.apache.iceberg.types.Conversions;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.TypeUtil;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.types.Types.NestedField;
import org.apache.iceberg.util.DateTimeUtil;
import org.apache.iceberg.util.JsonUtil;
import org.apache.iceberg.util.ScanTaskUtil;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.Closeable;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * {@link ConnectorScanPlanProvider} for Iceberg tables, mirroring the paimon connector's
 * {@code PaimonScanPlanProvider}. The generic, engine-neutral {@code PluginDrivenScanNode} drives split
 * generation through this provider.
 *
 * <p>P6.2-T01 (this task) is the skeleton: it wires the collaborators ({@code properties} /
 * {@link IcebergCatalogOps} seam / {@link ConnectorContext}) and pins the predicate-driven semantics
 * ({@link #ignorePartitionPruneShortCircuit()} = {@code true}). The real split planning — self-contained
 * predicate pushdown, {@code FileScanTask} enumeration, native-vs-JNI classification, merge-on-read
 * delete files (T04), COUNT(*) pushdown (T05; batch mode deferred, mirrors paimon), the field-id
 * history-schema dictionary (T06), and vended credentials (T09) — lands across P6.2-T02..T09.</p>
 */
public class IcebergScanPlanProvider implements ConnectorScanPlanProvider {

    private static final Logger LOG = LogManager.getLogger(IcebergScanPlanProvider.class);

    // Split-size session variables, read via ConnectorSession.getSessionProperties() (the VariableMgr.toMap
    // channel) since the connector cannot import fe-core SessionVariable. Keys + defaults are byte-identical to
    // SessionVariable and to the paimon connector's constants.
    private static final String FILE_SPLIT_SIZE = "file_split_size";
    private static final String MAX_INITIAL_FILE_SPLIT_SIZE = "max_initial_file_split_size";
    private static final String MAX_FILE_SPLIT_SIZE = "max_file_split_size";
    private static final String MAX_INITIAL_FILE_SPLIT_NUM = "max_initial_file_split_num";
    private static final String MAX_FILE_SPLIT_NUM = "max_file_split_num";
    private static final long DEFAULT_MAX_INITIAL_FILE_SPLIT_SIZE = 32L * 1024 * 1024;
    private static final long DEFAULT_MAX_FILE_SPLIT_SIZE = 64L * 1024 * 1024;
    private static final long DEFAULT_MAX_INITIAL_FILE_SPLIT_NUM = 200L;
    private static final long DEFAULT_MAX_FILE_SPLIT_NUM = 100000L;
    private static final String FORCE_JNI_SCANNER = "force_jni_scanner";
    // FIX-M3 streaming (file-count) batch gate — keys byte-identical to fe-core SessionVariable.
    private static final String ENABLE_EXTERNAL_TABLE_BATCH_MODE = "enable_external_table_batch_mode";
    static final String SCAN_REUSE_NAMESPACE = "iceberg.scan-reuse";
    private static final String NUM_FILES_IN_BATCH_MODE = "num_files_in_batch_mode";
    private static final String IGNORE_ICEBERG_DANGLING_DELETE = "ignore_iceberg_dangling_delete";
    private static final long DEFAULT_NUM_FILES_IN_BATCH_MODE = 1024L;

    // Equality-delete schema discovery uses this stable Iceberg snapshot-summary key as a read-avoidance hint.
    private static final String TOTAL_EQUALITY_DELETES = "total-equality-deletes";

    // System-table (P6.5-T05) JNI split: a placeholder path matching legacy IcebergSplit.DUMMY_PATH. A sys split
    // carries no real file (BE reads the serialized FileScanTask), so the path is never opened — it only keeps
    // the generic split framework's non-null-path contract.
    private static final String SYS_TABLE_DUMMY_PATH = "/dummyPath";

    // Special-column names for classifyColumn (C2 WS-SYNTH-READ). The connector cannot import fe-core
    // (org.apache.doris.catalog.Column / IcebergUtils are forbidden), so these literals are duplicated here
    // and pinned to the fe-core constants by IcebergScanPlanProviderClassifyColumnTest (DORIS_ICEBERG_ROWID_COL
    // == Column.ICEBERG_ROWID_COL) and the row-lineage names == IcebergUtils.ICEBERG_ROW_ID_COL /
    // ICEBERG_LAST_UPDATED_SEQUENCE_NUMBER_COL. The hidden row-id, file path, and row position columns are
    // SYNTHESIZED (never in the data file, materialized by IcebergTableReader); the v3 row-lineage columns are
    // GENERATED (read from the file when present, otherwise backfilled). The engine-wide
    // __DORIS_GLOBAL_ROWID_COL__ is NOT handled here (a generic Doris lazy-materialization mechanism owned by
    // the generic node).
    private static final String DORIS_ICEBERG_ROWID_COL = "__DORIS_ICEBERG_ROWID_COL__";
    private static final String ICEBERG_ROW_ID_COL = "_row_id";
    private static final String ICEBERG_LAST_UPDATED_SEQUENCE_NUMBER_COL = "_last_updated_sequence_number";
    private static final String ICEBERG_FILE_PATH_COL = "_file";
    private static final String ICEBERG_ROW_POSITION_COL = "_pos";

    // #65784: version marker (TFileScanRangeParams.iceberg_scan_semantics_version) advertising that this plan
    // was produced by an FE honoring authoritative iceberg name mappings + logical initial-default
    // materialization. BE gates the complete result-changing semantics on version 2, while version 1 remains
    // compatible with the earlier flat-default behavior. Thus an old-FE plan (marker absent) keeps legacy
    // behavior on a new BE during a rolling upgrade. Mirrors legacy
    // IcebergScanNode.ICEBERG_SCAN_SEMANTICS_VERSION / enableCurrentIcebergScanSemantics().
    static final int ICEBERG_SCAN_SEMANTICS_VERSION = 2;

    // FIX-SCHEMA-EVOLUTION (T06): scan-level prop carrying the base64 TBinaryProtocol-serialized schema
    // dictionary (current_schema_id + the single history_schema_info entry). getScanNodeProperties builds it
    // from the live table + requested columns; populateScanLevelParams applies it to the real params.
    // Transport via the props map because getScanPlanProvider() returns a fresh provider per call (no shared
    // instance state between the two SPI methods). Mirrors paimon's paimon.schema_evolution.
    private static final String SCHEMA_EVOLUTION_PROP = "iceberg.schema_evolution";

    // FIX (explain gap): scan-level prop carrying the newline-joined iceberg Expression.toString() of each
    // pushed-down conjunct. getScanNodeProperties serializes it (same IcebergPredicateConverter buildScan uses);
    // appendExplainInfo renders it as the legacy IcebergScanNode `icebergPredicatePushdown=` EXPLAIN block.
    // Transport via the props map for the same reason as SCHEMA_EVOLUTION_PROP above (the two SPI methods share
    // no provider instance state). Mirrors paimon's paimon.predicate. Iceberg expression toStrings are
    // single-line, so the newline is an unambiguous record separator.
    private static final String PUSHDOWN_PREDICATES_PROP = "iceberg.pushdown_predicates";

    // FE-only EXPLAIN prop carrying the statement's queryId, emitted by getScanNodeProperties ONLY when the
    // manifest cache is enabled. appendExplainInfo uses it to drain THIS scan's manifest-cache
    // hits/misses/failures from the shared per-catalog IcebergManifestCache and render the legacy
    // IcebergScanNode `manifest cache:` VERBOSE line. Same transport rationale as PUSHDOWN_PREDICATES_PROP (the
    // planning + EXPLAIN SPI methods share no provider instance); like it, this key is never consumed by
    // populateScanLevelParams, so it never reaches BE. Its presence also gates the line (absent when the cache
    // is disabled -> no line, matching legacy notContains).
    private static final String MANIFEST_CACHE_QUERYID_PROP = "iceberg.manifest_cache_query_id";
    // Parsed manifest retention is optional; streaming load scheduling does not depend on this gate.
    private static final boolean DEFAULT_MANIFEST_CACHE_ENABLE = false;
    private static final long DEFAULT_MANIFEST_CACHE_TTL_SECOND = 48L * 60 * 60;
    private static final long DEFAULT_MANIFEST_CACHE_CAPACITY = 1024L;
    private static final int MAX_UNCACHED_MANIFEST_WINDOW_FILES = 30_000;

    private final IcebergCatalogProperties catalogProps;
    private final Map<String, String> properties;
    // Per-request catalog-ops resolver: applied with the current ConnectorSession to obtain the IcebergCatalogOps
    // for that request. For a iceberg.rest.session=user catalog the connector passes this::newCatalogBackedOps so
    // scan planning loads tables through the querying user's per-request delegated REST catalog (fail-closed — a
    // tokenless request is rejected, #63068 parity). Every other catalog (and the offline-test ctors) resolves the
    // single shared ops regardless of session (constant s -> catalogOps).
    private final Function<ConnectorSession, IcebergCatalogOps> catalogOpsResolver;
    // Engine seam: executeAuthenticated (Kerberos UGI), storage properties, vended credentials. Nullable —
    // null in offline unit tests via the 2-arg ctor, in which case resolveTable resolves directly.
    private final ConnectorContext context;
    // T08: per-catalog manifest cache, owned by the long-lived IcebergConnector and injected via getScanPlanProvider.
    // Its compact equality-delete field-id projection is used regardless of the full-cache feature gate. Nullable
    // via the 2-/3-arg ctors (offline tests); when null the projection is loaded directly, the full-cache gate is
    // forced off, and planScan uses the SDK splitFiles path.
    private final IcebergManifestCache manifestCache;
    // PERF-01: cross-query RAW-table cache shared with the metadata layer, owned by the long-lived
    // IcebergConnector and injected via getScanPlanProvider. Nullable — null via the offline-test ctors and
    // when the connector's credential gate disables the cross-query layer; when null resolveTable still uses the
    // per-statement scope and falls back to a direct remote load.
    private final IcebergTableCache tableCache;
    private final IcebergCatalogResourceTracker resourceTracker;

    // FE-only EXPLAIN prop recording REST server-side scan planning mode.
    static final String SERVER_PLANNING_MODE_PROP = "iceberg.scan_planning_mode";
    // BE heartbeat capability required before emitting per-file residual expressions (field 15).
    static final String BE_CAPABILITY_ICEBERG_SCAN_RESIDUAL = "iceberg-scan-residual";

    // FIX-SCAN-METRICS: per-query stash of the iceberg SDK scan diagnostics captured by the attached
    // IcebergScanProfileReporter during planScan, keyed by session queryId. fe-core drains it
    // (collectScanProfiles) right after planScan on the same thread; releaseReadTransaction reclaims any entry
    // a thrown planScan left behind. Attached only on the synchronous data/count path (never streaming or
    // system-table, which fe-core never drains), so the value list is appended single-threaded.
    private final ConcurrentHashMap<String, List<ConnectorScanProfile>> scanProfileStash = new ConcurrentHashMap<>();

    // Test-only gate for the PERF-11 per-file memo: how many times computePerFileInvariants actually ran across
    // this provider's scans. A file split into k byte-slices must increment it ONCE (not k times), proving the
    // per-slice recompute collapsed to per-file. Not reset per scan — a test uses a fresh provider.
    @VisibleForTesting
    int perFileInvariantComputeCount;

    public IcebergScanPlanProvider(IcebergCatalogProperties catalogProps, IcebergCatalogOps catalogOps) {
        this(catalogProps, catalogOps, null, null);
    }

    public IcebergScanPlanProvider(IcebergCatalogProperties catalogProps, IcebergCatalogOps catalogOps,
            ConnectorContext context) {
        this(catalogProps, catalogOps, context, null);
    }

    public IcebergScanPlanProvider(IcebergCatalogProperties catalogProps, IcebergCatalogOps catalogOps,
            ConnectorContext context, IcebergManifestCache manifestCache) {
        // Constant resolver: these ctors (offline tests + the pre-session connector paths) bind a single ops that
        // ignores the session, so existing behaviour/tests are byte-identical. No cross-query cache (tableCache
        // null) — the per-statement scope still dedups within a statement.
        this(catalogProps, session -> catalogOps, context, manifestCache, null);
    }

    /**
     * Session-aware convenience ctor without a cross-query table cache (tableCache null); used by the offline
     * session-routing tests. The per-statement scope still dedups within a statement.
     */
    public IcebergScanPlanProvider(IcebergCatalogProperties catalogProps,
            Function<ConnectorSession, IcebergCatalogOps> catalogOpsResolver,
            ConnectorContext context, IcebergManifestCache manifestCache) {
        this(catalogProps, catalogOpsResolver, context, manifestCache, null);
    }

    /**
     * Session-aware ctor used by {@link IcebergConnector#getScanPlanProvider()}: {@code catalogOpsResolver} is
     * applied per request with the current {@link ConnectorSession} so a {@code iceberg.rest.session=user} catalog
     * resolves the querying user's per-request delegated catalog (the connector passes
     * {@code this::newCatalogBackedOps}); every other catalog resolves the single shared ops.
     */
    public IcebergScanPlanProvider(IcebergCatalogProperties catalogProps,
            Function<ConnectorSession, IcebergCatalogOps> catalogOpsResolver,
            ConnectorContext context, IcebergManifestCache manifestCache, IcebergTableCache tableCache) {
        this(catalogProps, catalogOpsResolver, context, manifestCache, tableCache, null);
    }

    IcebergScanPlanProvider(IcebergCatalogProperties catalogProps,
            Function<ConnectorSession, IcebergCatalogOps> catalogOpsResolver,
            ConnectorContext context, IcebergManifestCache manifestCache, IcebergTableCache tableCache,
            IcebergCatalogResourceTracker resourceTracker) {
        this.catalogProps = catalogProps;
        this.properties = catalogProps.getRaw();
        this.catalogOpsResolver = catalogOpsResolver;
        this.context = context;
        this.manifestCache = manifestCache;
        this.tableCache = tableCache;
        this.resourceTracker = resourceTracker;
    }

    /**
     * Iceberg is predicate-driven: it re-plans through its own SDK from the pushed predicate and never
     * consults {@code requiredPartitions} (mirrors the legacy {@code IcebergScanNode} and paimon). The engine
     * must therefore map a genuine FE prune-to-zero to scan-all instead of short-circuiting to zero rows —
     * otherwise {@code WHERE col IS NULL} on a genuine-null partition rendered as a non-null sentinel would
     * drop rows once T02 wires the predicate path.
     */
    @Override
    public boolean ignorePartitionPruneShortCircuit() {
        return true;
    }

    /**
     * The distinct scanned partitions among the just-planned ranges (FIX-L12) — restores legacy
     * {@code IcebergScanNode}'s {@code selectedPartitionNum = partitionMapInfos.size()} (keyed by
     * {@code (PartitionData) file().partition()}) so EXPLAIN {@code partition=N/M} and
     * {@code sql_block_rule} reflect the partitions iceberg's manifest/residual evaluation actually
     * resolved — including hidden/transform partitioning ({@code days(ts)}, {@code bucket(n,id)}) that the
     * engine's declared-column Nereids pruning cannot see. The identity is
     * {@link IcebergScanRange#getScannedPartitionKey()} ({@code specId|partitionDataJson}), which is
     * distinct-faithful for a single spec's transform partitions. Returns empty when no range carries a
     * partition key (unpartitioned table), so the engine keeps its own count. Only counts this provider's
     * own {@link IcebergScanRange} instances.
     */
    @Override
    public OptionalLong scannedPartitionCount(List<ConnectorScanRange> scanRanges) {
        Set<String> distinctPartitions = new HashSet<>();
        for (ConnectorScanRange range : scanRanges) {
            if (range instanceof IcebergScanRange) {
                String key = ((IcebergScanRange) range).getScannedPartitionKey();
                if (key != null) {
                    distinctPartitions.add(key);
                }
            }
        }
        return distinctPartitions.isEmpty()
                ? OptionalLong.empty() : OptionalLong.of(distinctPartitions.size());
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
        // Iceberg opens no metastore read transaction (it inherits the SPI no-op); this override only reclaims
        // the scan-metrics stash for a query whose planScan threw AFTER the reporter fired (the normal path
        // drains it via collectScanProfiles). Same queryId fe-core registered the query-finish callback with.
        if (queryId != null && !queryId.isEmpty()) {
            scanProfileStash.remove(queryId);
        }
    }

    /**
     * Iceberg metadata tables legally time-travel ({@code t$snapshots FOR TIME/VERSION AS OF ...},
     * {@code t$files@branch('b')}): legacy {@code IcebergScanNode.createTableScan} honors the pin via
     * {@code useRef}/{@code useSnapshot} with no isSystemTable gate, and this provider retains
     * ({@code getSysTableHandle}) + applies ({@code planSystemTableScan} -> {@code buildScan}) it. So the
     * generic {@code PluginDrivenScanNode} sys-table guard must let pinned iceberg sys reads through
     * (unlike paimon, whose binlog/audit_log sys tables keep the default {@code false} rejection).
     */
    @Override
    public boolean supportsSystemTableTimeTravel() {
        return true;
    }

    /**
     * Classifies iceberg's special columns for the generic {@code PluginDrivenScanNode} (C2 WS-SYNTH-READ),
     * porting the legacy {@code IcebergScanNode.classifyColumn} mapping minus the engine-wide
     * {@code __DORIS_GLOBAL_ROWID_COL__} prefix (which the generic node handles itself): the hidden row-id
     * column is SYNTHESIZED (a debug/DML metadata column never present in the data file), as are the file path
     * and physical row position metadata columns. The v3 row-lineage columns are GENERATED (read from the file
     * when present, otherwise backfilled). Every other column returns {@code DEFAULT} so the generic node applies
     * its own partition-key / regular classification.
     */
    @Override
    public ConnectorColumnCategory classifyColumn(String columnName) {
        if (DORIS_ICEBERG_ROWID_COL.equalsIgnoreCase(columnName)
                || ICEBERG_FILE_PATH_COL.equalsIgnoreCase(columnName)
                || ICEBERG_ROW_POSITION_COL.equalsIgnoreCase(columnName)) {
            return ConnectorColumnCategory.SYNTHESIZED;
        }
        if (ICEBERG_ROW_ID_COL.equalsIgnoreCase(columnName)
                || ICEBERG_LAST_UPDATED_SEQUENCE_NUMBER_COL.equalsIgnoreCase(columnName)) {
            return ConnectorColumnCategory.GENERATED;
        }
        return ConnectorColumnCategory.DEFAULT;
    }

    @Override
    public boolean supportsFileCache() {
        // iceberg data files are read by BE's native parquet/orc/avro readers, so the BE file cache applies.
        return true;
    }

    /**
     * The scan entry. Of everything on the request, iceberg consumes the handle, the columns, the filter and
     * the no-grouping {@code COUNT(*)} signal (FIX-COUNT-PUSHDOWN); the row limit and the pruned partition set
     * are not consumed by the iceberg read path — it is predicate-driven (mirrors paimon).
     */
    @Override
    public List<ConnectorScanRange> planScan(ConnectorSession session, ConnectorScanRequest request) {
        IcebergTableHandle icebergHandle = (IcebergTableHandle) request.getTableHandle();
        try {
            // Validate reader compatibility even on a statement memo hit.
            validateMetadataColumnReader(session, request.getColumns());
            if (icebergHandle.isSystemTable()) {
                return validateReaders(request, planSystemTableScan(icebergHandle, request.getColumns(),
                        request.getFilter(), session, request.getScanContext()));
            }
            Table table = resolveTable(session, icebergHandle);
            if (request.getColumns().stream().anyMatch(column -> column instanceof IcebergColumnHandle
                    && ((IcebergColumnHandle) column).getFieldId()
                            == IcebergSchemaUtils.ICEBERG_LAST_UPDATED_SEQUENCE_NUMBER_FIELD_ID)) {
                IcebergConnectorMetadata.checkSequenceNumberRead(table);
            }
            // A REST plan can depend on the requested columns. The local manifest cache still
            // shares its enumeration across projections.
            Set<Integer> projection = IcebergScanPlanning.requiresServerSideScanPlanning(table)
                    ? projectedFieldIds(pinnedSchema(table, icebergHandle), request.getColumns())
                    : Collections.emptySet();
            if (session == null || !session.isExternalScanTaskReuseEnabled()) {
                return planScanInternal(session, icebergHandle, table, request, projection).publish(request);
            }
            // Statement-scoped reuse: within one statement the identical scan (same table, same
            // snapshot/ref/schema pin, same filter, same COUNT pushdown) plans once and every
            // duplicated relation shares the result. The scope is NONE for offline planning and tests,
            // in which case the loader runs on every call. Session variables are constant within a
            // statement and deliberately absent from the key.
            //
            // The ranges are memoized in a map HUNG INSIDE the statement scope rather than cached
            // directly: planScanInternal re-enters the scope itself (sharedTable and the v3
            // rewritableDeleteSupply are scope-backed), and a loader of the scope's
            // ConcurrentHashMap must not touch that map (same-bin re-entry throws
            // IllegalStateException("Recursive update"); a mid-computation resize silently drops the
            // outer entry). The scope loader only constructs the memo map; planning then runs on that
            // separate map, so every scope call from planScanInternal is top-level again. The memo
            // key is catalog-scoped, which also isolates same-named tables across a cross-catalog
            // statement. Every scan of a statement is planned within one plan, so the memo is dropped
            // when planning ends.
            String memoKey = SCAN_REUSE_NAMESPACE + ":" + session.getCatalogId() + ":" + session.getQueryId();
            Map<IcebergScanReuseKey, PlannedScanResult> scanReuse = session.getStatementScope()
                    .computeIfAbsentForPlanning(memoKey, () -> new ConcurrentHashMap<>());
            IcebergScanReuseKey reuseKey = new IcebergScanReuseKey(icebergHandle, request, projection);
            PlannedScanResult planned = scanReuse.computeIfAbsent(reuseKey, k -> {
                PlannedScanResult computed = planScanInternal(session, icebergHandle, table, request, projection);
                return new PlannedScanResult(Collections.unmodifiableList(computed.ranges), computed.overlay);
            });
            return planned.publish(request);
        } catch (RuntimeException e) {
            // Normal data scans and native position_deletes run on File Scanner V2. Keep the serialized JNI
            // system-table route untouched because its deferred reads belong to the V1 scanner contract.
            if (!icebergHandle.isSystemTable() || isPositionDeletesSysTable(icebergHandle)) {
                throw IcebergExceptionUtils.wrapMetadataReadFailure(icebergHandle, e);
            }
            throw e;
        }
    }

    private static List<ConnectorScanRange> validateReaders(ConnectorScanRequest request,
            List<ConnectorScanRange> ranges) {
        // Recheck cached plans as well: backend eligibility belongs to this request, not the memo key.
        boolean supported = request.allBackendsSupport("native-avro-reader");
        for (ConnectorScanRange range : ranges) {
            IcebergScanRange icebergRange = (IcebergScanRange) range;
            validateAvroReader(supported, icebergRange);
            if (icebergRange.getResidualExpr() != null && !request.isExplainOnly()
                    && !request.allBackendsSupport(BE_CAPABILITY_ICEBERG_SCAN_RESIDUAL)) {
                throw new DorisConnectorException("Iceberg per-file residual filter requires "
                        + BE_CAPABILITY_ICEBERG_SCAN_RESIDUAL + " support on every eligible backend");
            }
        }
        return ranges;
    }

    private static void validateAvroReader(boolean supported, IcebergScanRange range) {
        // FORMAT_AVRO alone is insufficient: older BEs reserve its ID but reject native reads.
        if (!supported && range.requiresAvroReader()) {
            throw new DorisConnectorException("Iceberg Avro reads require native-avro-reader support "
                    + "on every eligible backend; upgrade the selected backends before reading Avro data or deletes");
        }
    }

    /**
     * Streaming-split decision + estimate (FIX-M3), a faithful port of legacy {@code IcebergScanNode.isBatchMode}:
     * stream when the matched-manifest file count reaches {@code num_files_in_batch_mode} with
     * {@code enable_external_table_batch_mode} on. Returns that file count (the BE concurrency hint) or -1 to stay
     * on the synchronous {@link #planScan} path. Cheap: sums manifest metadata counts, never enumerates splits.
     *
     * <p>Excluded from streaming (return -1): system tables (JNI serialized-split path); batch mode disabled;
     * empty table (no snapshot); a servable {@code COUNT(*)} pushdown (collapsed to one range); and
     * plaintext format-version &ge; 3 — v3 carries the commit-bridge rewritable-delete stash that the write side
     * reads at write-plan time, which streaming would fill too late (at BE-pull time), resurrecting deleted rows.
     * Encrypted tables reject writes and can stream physical scans, including COUNT.</p>
     */
    @Override
    public long streamingSplitEstimate(ConnectorSession session, ConnectorTableHandle handle,
            Optional<ConnectorExpression> filter, boolean countPushdown) {
        IcebergTableHandle iceHandle = (IcebergTableHandle) handle;
        if (iceHandle.isResolvedEmptySnapshot() && !iceHandle.isSystemTable()) {
            resolveTable(session, iceHandle);
        }
        if (iceHandle.isResolvedEmptySnapshot()
                || !sessionBool(session, ENABLE_EXTERNAL_TABLE_BATCH_MODE, true)) {
            return -1;
        }
        if (iceHandle.isSystemTable()) {
            Table base = resolveSysBaseTable(session, iceHandle);
            return !isPositionDeletesSysTable(iceHandle) && !IcebergLabelsSysTable.isLabels(iceHandle)
                    && IcebergEncryptionRead.isEncrypted(base) ? 1 : -1;
        }
        Table table = resolveTable(session, iceHandle);
        if (IcebergScanPlanning.requiresServerSideScanPlanning(table)) {
            // Server-planned reads must stay synchronous so scan-scoped credentials can be finalized
            // before dispatch and no local manifest I/O occurs before /plan.
            return -1;
        }
        TableScan scan = buildScan(table, iceHandle, filter, session);
        Snapshot snapshot = scan.snapshot();
        if (snapshot == null) {
            return -1;
        }
        boolean encrypted = IcebergEncryptionRead.isEncrypted(table);
        // Plain V3/V4 DML consumes the delete-rewrite stash at plan time. Admitted encrypted tables
        // reject every native write, so their read-only scans can safely retain lazy backpressure.
        if (getFormatVersion(table) >= 3 && !encrypted) {
            return -1;
        }
        if (countPushdown && filter.isEmpty() && !encrypted) {
            boolean netPositionDeletes = sessionBool(session, IGNORE_ICEBERG_DANGLING_DELETE, false);
            ManifestDeleteState deleteState = manifestDeleteState(snapshot.deleteManifests(table.io()));
            // Keep synchronous planning only while COUNT(*) can still collapse to one range. Once live deletes
            // make that impossible, normal file enumeration needs the same streaming OOM protection as SELECT.
            if (deleteState == ManifestDeleteState.NONE) {
                return -1;
            }
            if (deleteState != ManifestDeleteState.PRESENT || netPositionDeletes) {
                OptionalLong positionDeleteRows = livePositionDeleteRowCount(table, snapshot);
                if (positionDeleteRows.isPresent()
                        && (netPositionDeletes || positionDeleteRows.getAsLong() == 0)) {
                    return -1;
                }
            }
        }
        long threshold = sessionLong(session, NUM_FILES_IN_BATCH_MODE, DEFAULT_NUM_FILES_IN_BATCH_MODE);
        long fileCount = 0;
        try (CloseableIterable<ManifestFile> matching = getMatchingManifest(
                snapshot.dataManifests(table.io()),
                SchemaAwareDataTableScan.specsFor(scan), scan.filter())) {
            for (ManifestFile manifest : matching) {
                // Manifest metadata counts (cheap — no per-file read). Null guard for ancient manifests that
                // omit the counts (legacy summed them unguarded; 0 is the safe under-count, never over-streams).
                Integer added = manifest.addedFilesCount();
                Integer existing = manifest.existingFilesCount();
                fileCount += (added == null ? 0 : added) + (existing == null ? 0 : existing);
            }
        } catch (IOException e) {
            throw IcebergExceptionUtils.wrapTableLoadFailure(iceHandle, e,
                    "Failed to count iceberg manifest files for batch decision, error message is:");
        } catch (RuntimeException e) {
            throw IcebergExceptionUtils.wrapMetadataReadFailure(iceHandle, e);
        }
        return fileCount >= threshold ? fileCount : -1;
    }

    @Override
    public boolean canServeMetadataOnlyCount(ConnectorSession session, ConnectorTableHandle handle,
            Optional<ConnectorExpression> filter) {
        IcebergTableHandle iceHandle = (IcebergTableHandle) handle;
        if (iceHandle.isSystemTable() || filter.isPresent()) {
            // A metadata count describes the whole table and cannot prove a filtered row count.
            return false;
        }
        Table table = resolveTable(session, iceHandle);
        if (IcebergEncryptionRead.isEncrypted(table) || IcebergScanPlanning.requiresServerSideScanPlanning(table)) {
            // Server plans may add row filters. A local metadata count would skip them.
            return false;
        }
        TableScan scan = buildScan(table, iceHandle, filter, session);
        return canProveCountFromManifests(table, scan, session);
    }

    /**
     * Lazy streaming split source (FIX-M3), mirroring legacy {@code IcebergScanNode.doStartSplit}: slice files at
     * a FIXED size ({@code file_split_size} if set, else {@code max_split_size} — NOT the per-table
     * {@link #determineTargetFileSplitSize} heuristic, which would force materializing every task), so
     * {@code planFiles()} streams without holding the full task list — the OOM protection. Bypasses the manifest
     * cache (its planning materializes; legacy's lazy batch path only ran with the manifest cache off). Usually
     * called after {@link #streamingSplitEstimate} returned &ge; 0; because MVCC pinning happens afterward, this
     * method must independently preserve an explicitly empty pinned snapshot.
     */
    @Override
    public ConnectorSplitSource streamSplits(ConnectorSession session, ConnectorScanRequest request) {
        request.getScanContext().checkCancelled();
        ConnectorTableHandle handle = request.getTableHandle();
        List<ConnectorColumnHandle> columns = request.getColumns();
        Optional<ConnectorExpression> filter = request.getFilter();
        IcebergTableHandle iceHandle = (IcebergTableHandle) handle;
        validateMetadataColumnReader(session, columns);
        if (iceHandle.isResolvedEmptySnapshot()) {
            resolveTable(session, iceHandle);
            // The batch decision is made before the engine pins MVCC; once pinned empty, streaming must
            // preserve that boundary instead of interpreting Iceberg's sentinel as the latest snapshot.
            return emptySplitSource();
        }
        if (iceHandle.isSystemTable()) {
            Table metadataTable = resolveSysTable(session, iceHandle, request.getScanContext());
            if (isPositionDeletesSysTable(iceHandle) || IcebergLabelsSysTable.isLabels(iceHandle)
                    || !IcebergEncryptionRead.isEncrypted(((BaseMetadataTable) metadataTable).table())) {
                throw new UnsupportedOperationException("This Iceberg metadata table requires synchronous planning");
            }
            TableScan metadataScan = projectedMetadataScan(metadataTable, iceHandle, columns, filter, session);
            return new IcebergMetadataSplitSource(metadataScan::planFiles, metadataScan.schema(),
                    metadataTable.schema(), request.getScanContext(), context);
        }
        Table table = resolveTable(session, iceHandle);
        IcebergScanPlanning.rejectServerSideScanPlanning(table, table.name());
        Schema scanSchema = pinnedSchema(table, iceHandle);
        TableScan scan = buildScan(table, iceHandle, filter, session);
        int formatVersion = getFormatVersion(table);
        List<String> orderedPartitionKeys =
                IcebergPartitionUtils.getIdentityPartitionColumns(table, scanSchema);
        ZoneId zone = resolveSessionZone(session);
        boolean partitioned = IcebergPartitionUtils.hasPartitionedSpec(table);
        Map<String, String> vendedToken = context != null
                ? extractVendedToken(table, restVendedCredentialsEnabled()) : Collections.emptyMap();
        UnaryOperator<String> uriNormalizer = newUriNormalizer(table, vendedToken);
        long fileSplitSize = sessionLong(session, FILE_SPLIT_SIZE, 0L);
        long sliceSize = fileSplitSize > 0 ? fileSplitSize
                : sessionLong(session, MAX_FILE_SPLIT_SIZE, DEFAULT_MAX_FILE_SPLIT_SIZE);
        try {
            ManifestReadControl readControl = new ManifestReadControl(false);
            CloseableIterable<FileScanTask> tasks = streamingFileScanTasks(
                    scan, session, table, filter, sliceSize, request.getCoarseSplitSize(),
                    readControl, iceHandle, request.getScanContext());
            return new IcebergStreamingSplitSource(tasks, table, scan.snapshot(), scanSchema, formatVersion,
                    partitioned, orderedPartitionKeys, zone, uriNormalizer, sliceSize, request.getCoarseSplitSize(),
                    iceHandle.getRewriteFileScope(), iceHandle, readControl, requiresRowId(columns),
                    request.getScanContext(), request.allBackendsSupport("native-avro-reader"));
        } catch (RuntimeException e) {
            throw IcebergExceptionUtils.wrapMetadataReadFailure(iceHandle, e);
        }
    }

    private static ConnectorSplitSource emptySplitSource() {
        return new ConnectorSplitSource() {
            @Override
            public boolean hasNext() {
                return false;
            }

            @Override
            public ConnectorScanRange next() {
                throw new NoSuchElementException();
            }

            @Override
            public void close() {
            }
        };
    }

    /**
     * Enumerates whole-file tasks using bounded, completion-ordered manifest loads independently of caching.
     * Native data scans with engine-owned scheduling use this path even when parsed manifests are not cached.
     * Custom SDK scans keep their own planning semantics. An eager cache failure retains the existing SDK
     * fallback; uncached read failures and failures after streaming starts propagate without re-planning.
     */
    private CloseableIterable<FileScanTask> streamingFileScanTasks(TableScan scan, ConnectorSession session,
            Table table, Optional<ConnectorExpression> filter, long sliceSize, long coarseSplitSize,
            ManifestReadControl readControl, IcebergTableHandle readHandle, ConnectorScanContext scanContext) {
        scanContext.checkCancelled();
        if (isManifestCacheEnabled()) {
            try {
                return splitFileTasks(
                        manifestFileScanTasks(scan, session, table, filter, null, readControl, readHandle,
                                scanContext),
                        sliceSize, coarseSplitSize);
            } catch (CancellationException e) {
                // A stopped query must not restart file planning through the SDK fallback.
                throw e;
            } catch (Exception e) {
                scanContext.checkCancelled();
                requireActiveManifestScheduler(session);
                LOG.warn("Iceberg streaming plan with manifest cache failed, falling back to SDK scan: {}",
                        e.getMessage(), e);
                manifestCache.recordFailure(session.getQueryId());
            }
        }
        scanContext.checkCancelled();
        if (!isManifestCacheEnabled() && canPlanManifestsWithoutCache(scan, session)) {
            return splitFileTasks(
                    SchemaAwareDataTableScan.planFilesWithLocalPlanner(scan, metrics ->
                            manifestFileScanTasks(scan, session, table, filter, null, readControl,
                                    readHandle, scanContext, metrics)),
                    sliceSize, coarseSplitSize);
        }
        return splitFileTasks(sdkStreamingFileScanTasks(scan, scanContext), sliceSize, coarseSplitSize);
    }

    private boolean canPlanManifestsWithoutCache(TableScan scan, ConnectorSession session) {
        if (!SchemaAwareDataTableScan.supportsLocalManifestPlanning(scan)) {
            return false;
        }
        ConnectorTaskScheduler scheduler = manifestReadScheduler(session);
        // Standalone callers have no engine-owned workers/lifetime. Keep the SDK's executor and scan
        // semantics rather than silently turning its parallel planning into inline serial reads.
        if (scheduler == null || scheduler == ConnectorTaskScheduler.DIRECT) {
            return false;
        }
        Snapshot snapshot = scan.snapshot();
        return snapshot != null && canBufferManifestFiles(snapshot.dataManifests(scan.table().io()),
                manifestReadConcurrency(session));
    }

    static boolean canBufferManifestFiles(List<ManifestFile> manifests, int window) {
        // A single manifest already streams without ParallelIterable in the SDK. Preserve early delivery
        // within large manifests too: our prefetcher drains each manifest, whereas SDK consumers can take
        // the first file before its manifest finishes. Include deleted entries in the read-work bound:
        // ManifestReader traverses them even though they are not retained in the live-file result.
        if (manifests.size() <= 1) {
            return false;
        }
        int filesPerManifest = MAX_UNCACHED_MANIFEST_WINDOW_FILES / window;
        for (ManifestFile manifest : manifests) {
            Integer added = manifest.addedFilesCount();
            Integer existing = manifest.existingFilesCount();
            Integer deleted = manifest.deletedFilesCount();
            if (added == null || existing == null || deleted == null
                    || (long) added + existing + deleted > filesPerManifest) {
                return false;
            }
        }
        return true;
    }

    private CloseableIterable<FileScanTask> sdkStreamingFileScanTasks(TableScan scan,
            ConnectorScanContext scanContext) {
        IcebergScanPlanningScope scope = new IcebergScanPlanningScope(scanContext);
        try {
            scope.checkCancelled();
            Optional<TableScan> scoped = SchemaAwareDataTableScan.withFileIO(scan,
                    io -> new IcebergScanFileIO(io, scope::checkCancelled), scope);
            if (!scoped.isPresent()) {
                // Custom Table/Scan implementations retain their SDK semantics. An opaque entered SDK call
                // remains cooperative only at our outer source boundary.
                scope.close();
                scanContext.checkCancelled();
                return scan.planFiles();
            }
            scope.checkCancelled();
            CloseableIterable<FileScanTask> tasks = scoped.get().planFiles();
            return new CloseableIterable<FileScanTask>() {
                @Override
                public CloseableIterator<FileScanTask> iterator() {
                    CloseableIterator<FileScanTask> iterator = tasks.iterator();
                    return new CloseableIterator<FileScanTask>() {
                        @Override
                        public boolean hasNext() {
                            return iterator.hasNext();
                        }

                        @Override
                        public FileScanTask next() {
                            return iterator.next();
                        }

                        @Override
                        public void close() throws IOException {
                            try {
                                scope.close();
                            } finally {
                                iterator.close();
                            }
                        }
                    };
                }

                @Override
                public void close() throws IOException {
                    try {
                        scope.close();
                    } finally {
                        tasks.close();
                    }
                }
            };
        } catch (RuntimeException | Error e) {
            // Delete-file planning is eager: a partial submission failure can precede the source's creation.
            // Its accepted SDK jobs still belong to this source and must actually exit before it unwinds.
            try {
                scope.close();
            } catch (RuntimeException | Error closeFailure) {
                e.addSuppressed(closeFailure);
            }
            if (e instanceof RuntimeException) {
                scanContext.checkCancelled();
            }
            throw e;
        }
    }

    private static final class ManifestReadControl {
        private volatile boolean producedSplit;
        private volatile boolean moreSplitsRequested;

        ManifestReadControl(boolean moreSplitsRequested) {
            this.moreSplitsRequested = moreSplitsRequested;
        }

        boolean allowPrefetch() {
            // With no output split yet, including rewrite-scope filtering, metadata enumeration
            // must make progress in parallel. After producing output, wait for further backend demand.
            return !producedSplit || moreSplitsRequested;
        }
    }

    /**
     * Lazy {@link ConnectorSplitSource} over an iceberg scan's byte-offset-split {@link FileScanTask}s: maps each
     * task to an {@link IcebergScanRange} on demand (via {@link #buildRangeForTask}) so the engine can pump them
     * into its split queue with backpressure, keeping FE heap bounded for million-file scans. v3 is gated off the
     * streaming path, so the stash side-effect is inert here ({@code stashRewritableDeletes=false}). Single-pass,
     * not thread-safe (the engine drives it from one background task).
     */
    private final class IcebergStreamingSplitSource implements ConnectorSplitSource {
        private final CloseableIterable<FileScanTask> tasks;
        private final Table table;
        private final Snapshot scanSnapshot;
        private final Schema scanSchema;
        private final int formatVersion;
        private final boolean partitioned;
        private final List<String> orderedPartitionKeys;
        private final ZoneId zone;
        private final UnaryOperator<String> uriNormalizer;
        private final long sliceSize;
        private final long coarseSplitSize;
        private final Set<String> rewriteScope;
        private final IcebergTableHandle handle;
        private final boolean requiresRowId;
        private final boolean supportsAvro;
        // Lazily opened on first hasNext() so the ctor never throws — iceberg's ParallelIterable submits
        // manifest readers in tasks.iterator(), which can fail; opening it eagerly here would throw out of
        // streamSplits() BEFORE the source is returned, leaking the planFiles() iterable (the engine pump's
        // close() never receives it). Lazy open instead routes any failure through hasNext()->the engine's
        // setException + finally-close, with tasks still closed. null until first use.
        private volatile CloseableIterator<FileScanTask> iterator;
        private final AtomicBoolean closed = new AtomicBoolean();
        private final ManifestReadControl readControl;
        private final ConnectorScanContext scanContext;
        // Look-ahead buffer so hasNext() can skip data files filtered out by the rewrite scope.
        private IcebergScanRange buffered;
        // The single-threaded pump caches file invariants and equality-key checks across this scan.
        private final PerFileScratch scratch = new PerFileScratch();

        IcebergStreamingSplitSource(CloseableIterable<FileScanTask> tasks, Table table, Snapshot scanSnapshot,
                Schema scanSchema, int formatVersion,
                boolean partitioned, List<String> orderedPartitionKeys, ZoneId zone,
                UnaryOperator<String> uriNormalizer, long sliceSize, long coarseSplitSize, Set<String> rewriteScope,
                IcebergTableHandle handle, ManifestReadControl readControl, boolean requiresRowId,
                ConnectorScanContext scanContext, boolean supportsAvro) {
            this.tasks = tasks;
            this.readControl = readControl;
            this.scanContext = scanContext;
            this.table = table;
            this.scanSnapshot = scanSnapshot;
            this.scanSchema = scanSchema;
            this.formatVersion = formatVersion;
            this.partitioned = partitioned;
            this.orderedPartitionKeys = orderedPartitionKeys;
            this.zone = zone;
            this.uriNormalizer = uriNormalizer;
            this.sliceSize = sliceSize;
            this.coarseSplitSize = coarseSplitSize;
            this.rewriteScope = rewriteScope;
            this.handle = handle;
            this.requiresRowId = requiresRowId;
            this.supportsAvro = supportsAvro;
        }

        @Override
        public void onMoreSplitsRequested() {
            readControl.moreSplitsRequested = true;
        }

        @Override
        public boolean hasNext() {
            try {
                scanContext.checkCancelled();
                if (closed.get()) {
                    return false;
                }
                if (buffered != null) {
                    return true;
                }
                if (iterator == null) {
                    iterator = tasks.iterator();
                }
                while (!closed.get()) {
                    scanContext.checkCancelled();
                    if (!iterator.hasNext()) {
                        return false;
                    }
                    scanContext.checkCancelled();
                    IcebergScanRange range = buildRangeForTask(
                            iterator.next(), table, scanSnapshot, scanSchema, formatVersion, partitioned,
                            orderedPartitionKeys, zone, uriNormalizer, sliceSize, coarseSplitSize,
                            rewriteScope, null, scratch, scanContext::checkCancelled, null);
                    if (range != null) {
                        validateAvroReader(supportsAvro, range);
                        if (requiresRowId) {
                            rejectRowIdRangeWithoutPartitionData(range);
                        }
                        readControl.producedSplit = true;
                        buffered = range;
                        return true;
                    }
                }
                return false;
            } catch (RuntimeException e) {
                scanContext.checkCancelled();
                // Lazy manifest opening happens on the split-pump thread, after streamSplits has returned.
                throw IcebergExceptionUtils.wrapMetadataReadFailure(handle, e);
            }
        }

        @Override
        public ConnectorScanRange next() {
            if (!hasNext()) {
                throw new NoSuchElementException();
            }
            IcebergScanRange range = buffered;
            buffered = null;
            return range;
        }

        @Override
        public void close() throws IOException {
            if (!closed.compareAndSet(false, true)) {
                return;
            }
            try {
                if (iterator != null) {
                    iterator.close();
                }
            } finally {
                tasks.close();
            }
        }
    }

    private PlannedScanResult planScanInternal(ConnectorSession session, IcebergTableHandle iceHandle,
            Table table, ConnectorScanRequest request, Set<Integer> projection) {
        Optional<ConnectorExpression> filter = request.getFilter();
        boolean countPushdown = request.isCountPushdown();
        long coarseSplitSize = request.getCoarseSplitSize();
        ConnectorScanContext scanContext = request.getScanContext();
        if (iceHandle.isResolvedEmptySnapshot()) {
            // Iceberg has no snapshot id that can represent "before the first commit". Returning no ranges is
            // the read-side MVCC fence; otherwise a refreshed Table would turn -1 into "latest" and expose a
            // concurrent first append to MERGE after its anti-join had already decided the row was absent. Static
            // metadata-history tables are exempt because their creation rows exist without a data snapshot.
            return new PlannedScanResult(Collections.emptyList(), null);
        }
        Schema scanSchema = pinnedSchema(table, iceHandle);
        TableScan scan = buildScan(table, iceHandle, filter, session);
        if (IcebergScanPlanning.requiresServerSideScanPlanning(table)) {
            // Keep the complete pinned schema for a residual on a non-projected column.
            if (!projection.isEmpty()) {
                scan = scan.project(TypeUtil.select(scanSchema, projection));
            }
            Expression fileFilter = combineFilter(filter, table, scanSchema, session);
            return planServerSideScan(session, table, scan, iceHandle, scanSchema, fileFilter,
                    coarseSplitSize, scanContext);
        }
        // FIX-SCAN-METRICS: attach a per-scan metrics reporter so the iceberg SDK's ScanReport (planning time,
        // data/delete files, scanned vs skipped manifests) is captured into the query profile — restores the
        // legacy IcebergScanNode scan-metrics profile the migration dropped. Attached HERE (the synchronous
        // data/count path), NOT in buildScan, which is also reached by streamSplits/planSystemTableScan whose
        // report would stash a queryId entry fe-core never drains (leak). The reporter fires on close of the
        // planFiles iterable, which the data (try-with-resources) and count paths close on this thread.
        // Guard a null session (offline unit tests) — production planScan always carries one.
        if (session != null) {
            scan = scan.metricsReporter(new IcebergScanProfileReporter(session.getQueryId(), scanProfileStash));
        }

        int formatVersion = getFormatVersion(table);
        List<String> orderedPartitionKeys =
                IcebergPartitionUtils.getIdentityPartitionColumns(table, scanSchema);
        ZoneId zone = resolveSessionZone(session);
        boolean partitioned = IcebergPartitionUtils.hasPartitionedSpec(table);

        // Vended credentials (T09): extract the per-table REST vended token ONCE per scan (gated on the catalog
        // flag iceberg.rest.vended-credentials-enabled, mirroring legacy IcebergVendedCredentialsProvider), then
        // thread it into the 2-arg URI normalization below so REST object-store data/delete paths normalize via
        // the vended map (a REST catalog's static storage map is empty by design). Empty for non-vended catalogs
        // / no context -> the 2-arg normalize folds to the static-map path (non-REST reads byte-unchanged). The
        // BE-credential overlay is emitted separately by getScanNodeProperties.
        Map<String, String> vendedToken = context != null
                ? extractVendedToken(table, restVendedCredentialsEnabled()) : Collections.emptyMap();
        // Derive the vended storage config ONCE per scan (the token is scan-invariant) and reuse it for every
        // per-file path normalization below, instead of rebuilding it per data/delete file (C3).
        UnaryOperator<String> uriNormalizer = newUriNormalizer(table, vendedToken);

        // COUNT(*) pushdown (T05): derive an exact count from the current manifest list and collapse the scan to
        // a single whole-file range. Snapshot summary fields are optional writer-provided metadata and must never
        // become a query result. If manifest aggregates are absent, fall back to bounded per-file enumeration; if
        // deletes or invalid record counts prevent an exact proof, use the normal scan so BE reads and counts.
        // A data-row predicate can leave partially matching files, whose file-level recordCount is only an
        // upper bound. Keep those scans on the normal path even if the engine supplies the count signal.
        if (countPushdown && filter.isEmpty() && !IcebergEncryptionRead.isEncrypted(table)) {
            Optional<List<ConnectorScanRange>> countRanges = planCountPushdown(
                    table, scan, scanSchema, formatVersion, partitioned, orderedPartitionKeys, zone,
                    uriNormalizer, session, filter, iceHandle);
            if (countRanges.isPresent()) {
                return new PlannedScanResult(countRanges.get(), null);
            }
        }

        // Enumerate FileScanTasks via the iceberg SDK (split byte-offsets come from TableScanUtil.splitFiles)
        // and emit one BE-ready IcebergScanRange per task, populating the typed iceberg carriers — incl. the
        // merge-on-read delete files (T04) — mirroring legacy IcebergScanNode.createIcebergSplit. The field-id
        // history dict (T06, scan-level), MVCC pin, and vended credentials (T09) land later.
        // commit-bridge supply (S4 part 2): for a format-version>=3 scan, accumulate each data file's non-equality
        // delete supply (old DVs + old position deletes) into the per-statement scope, so a DELETE/MERGE write on
        // the same statement can fill rewritable_delete_file_sets and the BE OR-merges those old deletes into the
        // new deletion vector — a missing supply silently resurrects previously-deleted rows. The scope is keyed by
        // catalog id + queryId (shared across this statement's scan and write, isolated per catalog for a
        // cross-catalog MERGE). Skipped pre-v3; a non-DML scan just leaves an entry GC'd with the statement, and an
        // absent scope (offline) yields a throwaway map that the write seam guards against (fail loud on v3 DML).
        Map<String, List<TIcebergDeleteFileDesc>> rewritableDeleteSupply = formatVersion >= 3
                ? IcebergStatementScope.rewritableDeleteSupply(session) : null;

        // WS-REWRITE R2 per-group scope: when the handle carries a rewrite file scope (the engine
        // rewrite_data_files driver sets it before each group's INSERT-SELECT), keep ONLY the data files in
        // that scope so the group rewrites exactly its bin-packed files. Match on the RAW iceberg path
        // (dataFile.path(), the SAME value the rewrite planner records into the scope), NOT the
        // scheme-normalized BE path (the range's .path()) — a normalization difference would silently scope to
        // the wrong files (over-read -> a RewriteFiles commit replacing more than the group -> duplicate rows).
        // null = no scope = full scan (every non-rewrite scan). Each kept task keeps its merge-on-read deletes
        // (buildRange re-attaches task.deletes()), so scoping never drops a delete binding.
        Set<String> rewriteScope = iceHandle.getRewriteFileScope();

        // Per-file invariant cache (PERF-11): ONE instance per scan, never shared across scans. Reused across
        // a data file's consecutive byte-slices so partition JSON / identity map / delete carriers are computed
        // once per file, not per slice. The streaming source below holds its own.
        PerFileScratch scratch = new PerFileScratch();
        List<ConnectorScanRange> ranges = new ArrayList<>();
        try (SplitPlan plan = planFileScanTask(scan, session, table, filter, iceHandle, coarseSplitSize)) {
            for (FileScanTask task : plan.tasks) {
                // Shared per-task mapping (rewrite-scope skip + M-2 weight denominator + v3 stash side-effect),
                // identical to the streaming path's IcebergStreamingSplitSource so both produce the same ranges.
                IcebergScanRange range = buildRangeForTask(
                        task, table, scan.snapshot(), scanSchema, formatVersion, partitioned,
                        orderedPartitionKeys, zone, uriNormalizer, plan.targetSplitSize, plan.coarseSplitSize,
                        rewriteScope, rewritableDeleteSupply, scratch, scanContext::checkCancelled, null);
                if (range != null) {
                    ranges.add(range);
                }
            }
        } catch (IOException e) {
            throw new RuntimeException("Failed to enumerate iceberg file scan tasks, error message is:"
                    + e.getMessage(), e);
        } catch (ValidationException e) {
            // Port of legacy IcebergScanNode.checkNotSupportedException: a table with a partition spec whose
            // SOURCE column was later DROPPED cannot be planned — iceberg resolves the orphaned partition field
            // while building the delete-file index / partition projection during planFiles() and fails. The
            // legacy stack was a raw NullPointerException on iceberg 1.4.x ("Type cannot be null"); the iceberg
            // version this connector links guards the null source explicitly and throws ValidationException
            // ("Cannot find source column for partition field: ..."). Surface the stable legacy user-facing
            // message (the partition-evolution regression asserts this substring) instead of a raw internal
            // failure. Only the dropped-source-column signature is reclassified; any UNRELATED ValidationException
            // (a genuine query-validation error) is rethrown untouched. NullPointerException is deliberately NOT
            // caught here — on this iceberg version the dropped-column case is a ValidationException, so catching
            // NPE would only mask unrelated bugs (fail loud instead).
            if (!IcebergPartitionUtils.isDroppedPartitionSourceColumn(e)) {
                throw e;
            }
            LOG.warn("Unable to plan for iceberg table {}", table.name(), e);
            throw new DorisConnectorException("Unable to plan for this table. "
                    + "Maybe read Iceberg table with dropped old partition column. Cause: " + rootCauseMessage(e));
        }
        LOG.debug("Iceberg planScan produced {} ranges for table {}", ranges.size(), table.name());
        return new PlannedScanResult(ranges, null);
    }

    /**
     * Executes REST server-side scan planning via {@code RESTTableScan.planFiles()}:
     * bypasses all local manifest reads, converts and enforces per-file residuals (gating on BE
     * capability), binds scan-scoped credentials after planning, closes both inner task iterator
     * (stopping worker threads) and outer iterable (cancelling server plan), and records scan metrics.
     */
    private PlannedScanResult planServerSideScan(
            ConnectorSession session,
            Table table,
            TableScan scan,
            IcebergTableHandle iceHandle,
            Schema scanSchema,
            Expression fileFilter,
            long coarseSplitSize,
            ConnectorScanContext scanContext) {
        String qualifiedTable = iceHandle.getDbName() + "." + iceHandle.getTableName();
        int formatVersion = getFormatVersion(table);
        List<String> orderedPartitionKeys =
                IcebergPartitionUtils.getIdentityPartitionColumns(table, scanSchema);
        ZoneId zone = resolveSessionZone(session);
        boolean partitioned = IcebergPartitionUtils.hasPartitionedSpec(table);
        Map<String, List<TIcebergDeleteFileDesc>> rewritableDeleteSupply = formatVersion >= 3
                ? IcebergStatementScope.rewritableDeleteSupply(session) : null;
        Set<String> rewriteScope = iceHandle.getRewriteFileScope();

        long startNanos = System.nanoTime();
        // Use the pinned schema and the returned tasks for conservative file pruning. No manifest
        // access is needed. Missing metrics keep a file eligible and Doris still evaluates the SQL.
        Predicate<FileScanTask> mayMatch = serverTaskFilter(scanSchema, fileFilter);
        // Keep only executable tasks. Close both SDK resources even if conversion fails mid-page.
        List<FileScanTask> keptTasks = new ArrayList<>();
        List<TIcebergResidualExpr> keptResiduals = new ArrayList<>();
        List<String> plannedRawPaths = new ArrayList<>();
        int taskCount = 0;
        int nonTrivialResidualCount = 0;
        int sqlFilterPrunedTasks = 0;
        IcebergScanCredentialResolver.ExtractedCredentials extractedCreds;
        scanContext.checkCancelled();
        try (CloseableIterable<FileScanTask> iterable = scan.planFiles();
                CloseableIterator<FileScanTask> iterator = iterable.iterator()) {
            scanContext.checkCancelled();
            extractedCreds = IcebergScanCredentialResolver.extractAfterPlanning(table, scan);
            while (true) {
                scanContext.checkCancelled();
                if (!iterator.hasNext()) {
                    break;
                }
                scanContext.checkCancelled();
                FileScanTask task = iterator.next();
                taskCount++;
                if (rewriteScope != null && !rewriteScope.contains(task.file().path().toString())) {
                    continue;
                }
                IcebergResidualConverter.ConversionResult residualResult =
                        IcebergResidualConverter.convert(task.residual(), scanSchema, qualifiedTable);
                if (residualResult.isAlwaysFalse()) {
                    continue;
                }
                if (!mayMatch.test(task)) {
                    sqlFilterPrunedTasks++;
                    continue;
                }
                TIcebergResidualExpr residualExpr = residualResult.getExpr();
                if (residualExpr != null) {
                    nonTrivialResidualCount++;
                }
                validateServerEqualityDeleteSchema(task, scanSchema, qualifiedTable);
                keptTasks.add(task);
                keptResiduals.add(residualExpr);
                plannedRawPaths.add(serverTaskPath(task.file().path(), formatVersion));
                if (task.deletes() != null) {
                    for (DeleteFile delete : task.deletes()) {
                        plannedRawPaths.add(serverTaskPath(delete.path(), formatVersion));
                    }
                }
            }
        } catch (IOException | RuntimeException e) {
            scanContext.checkCancelled();
            throw wrapServerPlanningFailure(qualifiedTable, e);
        }
        scanContext.checkCancelled();

        // Table credentials may trigger a REST renewal. A plan with its own credentials
        // must not depend on that renewal, and an empty plan needs no storage access.
        Map<String, String> effectiveToken = Collections.emptyMap();
        if (extractedCreds.isScanScoped()) {
            effectiveToken = IcebergScanCredentialResolver.resolveForPaths(
                    extractedCreds, plannedRawPaths, token -> newUriNormalizer(table, token), qualifiedTable);
        } else if (context != null && !keptTasks.isEmpty()) {
            effectiveToken = extractVendedToken(table, restVendedCredentialsEnabled());
        }
        UnaryOperator<String> uriNormalizer = newUriNormalizer(table, effectiveToken);
        Map<String, String> backendCredentialOverrides = context == null || effectiveToken.isEmpty()
                ? Collections.emptyMap() : storage().vendStorageCredentials(effectiveToken);
        if (extractedCreds.isScanScoped() && !keptTasks.isEmpty() && backendCredentialOverrides.isEmpty()) {
            throw new DorisConnectorException("Cannot normalize Iceberg scan credentials for " + qualifiedTable);
        }
        // A static access key pair must not inherit a previous identity's session token.
        if (backendCredentialOverrides.containsKey("AWS_ACCESS_KEY")
                && !backendCredentialOverrides.containsKey("AWS_TOKEN")) {
            backendCredentialOverrides = new HashMap<>(backendCredentialOverrides);
            backendCredentialOverrides.put("AWS_TOKEN", "");
        }

        long fileSplitSize = sessionLong(session, FILE_SPLIT_SIZE, 0L);
        long targetSplitSize = fileSplitSize > 0
                ? fileSplitSize : determineTargetFileSplitSize(keptTasks, session);
        long boundedCoarseSize = coarseSplitSize > 0
                ? (fileSplitSize > 0 ? coarseSplitSize
                        : determineTargetFileSplitSize(keptTasks, session, coarseSplitSize))
                : coarseSplitSize;

        PerFileScratch scratch = new PerFileScratch();
        List<ConnectorScanRange> ranges = new ArrayList<>();
        Table taskTable = scan.table() instanceof IcebergServerPlannedReadView ? scan.table() : table;
        for (int i = 0; i < keptTasks.size(); i++) {
            FileScanTask task = keptTasks.get(i);
            TIcebergResidualExpr residualExpr = keptResiduals.get(i);
            // A task with a residual cannot advertise BE refinement. Size and weight it like a delete task.
            long taskCoarseSize = residualExpr == null ? boundedCoarseSize : -1L;
            for (FileScanTask splitTask : splitFileTask(task, targetSplitSize, taskCoarseSize)) {
                IcebergScanRange range = buildRangeForTask(
                        splitTask, taskTable, scan.snapshot(), scanSchema, formatVersion, partitioned,
                        orderedPartitionKeys, zone, uriNormalizer, targetSplitSize, taskCoarseSize, rewriteScope,
                        rewritableDeleteSupply, scratch, scanContext::checkCancelled, residualExpr);
                if (range != null) {
                    ranges.add(range);
                }
            }
        }

        long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
        recordServerScanProfile(session, qualifiedTable, elapsedMs, taskCount,
                ranges.size(), extractedCreds, nonTrivialResidualCount, sqlFilterPrunedTasks);
        LOG.debug("Iceberg server-side planScan produced {} ranges ({} tasks, scanCreds={}, residuals={}) for {}",
                ranges.size(), taskCount, extractedCreds.isScanScoped(),
                nonTrivialResidualCount, qualifiedTable);
        return new PlannedScanResult(ranges, backendCredentialOverrides);
    }

    private static Predicate<FileScanTask> serverTaskFilter(Schema schema, Expression filter) {
        if (filter == Expressions.alwaysTrue()) {
            return task -> true;
        }
        InclusiveMetricsEvaluator metrics = new InclusiveMetricsEvaluator(schema, filter, true);
        Map<Integer, ResidualEvaluator> bySpec = new HashMap<>();
        return task -> matchesFileFilter(task.file(), metrics, bySpec.computeIfAbsent(task.file().specId(),
                id -> ResidualEvaluator.of(task.spec(), filter, true)));
    }

    private static String serverTaskPath(CharSequence location, int formatVersion) {
        String path = location.toString();
        // Without the containing manifest a rooted path can be a legacy absolute path or
        // a v4 table-relative one. Guessing could open a different object.
        if (formatVersion >= 4 && path.startsWith("/")) {
            throw new DorisConnectorException("Ambiguous rooted Iceberg v4 REST task path. "
                    + "Use a scheme-qualified URI or a relative path without a leading slash");
        }
        return path;
    }

    private static void validateServerEqualityDeleteSchema(
            FileScanTask task, Schema scanSchema, String tableName) {
        if (task.deletes() == null || task.deletes().isEmpty()) {
            return;
        }
        for (DeleteFile delete : task.deletes()) {
            if (delete.content() != FileContent.EQUALITY_DELETES) {
                continue;
            }
            List<Integer> fieldIds = delete.equalityFieldIds();
            if (fieldIds == null) {
                continue;
            }
            for (Integer fieldId : fieldIds) {
                if (fieldId != null && scanSchema.findField(fieldId) == null) {
                    throw new DorisConnectorException(
                            "Iceberg server-side scan planning for table " + tableName
                                    + " received equality delete referencing field id " + fieldId
                                    + " which is not present in the pinned schema");
                }
            }
        }
    }

    private void recordServerScanProfile(ConnectorSession session, String tableName, long elapsedMs,
            int taskCount, int splitCount, IcebergScanCredentialResolver.ExtractedCredentials credentials,
            int residualCount, int sqlFilterPrunedTasks) {
        if (session == null) {
            return;
        }
        String queryId = session.getQueryId();
        if (queryId == null || queryId.isEmpty()) {
            return;
        }
        Map<String, String> rendered = new LinkedHashMap<>();
        rendered.put("table", tableName);
        rendered.put("planning_mode", "server");
        rendered.put("planning", IcebergScanProfileReporter.prettyMs(elapsedMs));
        rendered.put("file_scan_tasks", String.valueOf(taskCount));
        rendered.put("sql_filter_pruned_tasks", String.valueOf(sqlFilterPrunedTasks));
        rendered.put("splits", String.valueOf(splitCount));
        rendered.put("scan_scoped_credentials", String.valueOf(credentials.isScanScoped()));
        if (credentials.planFingerprint() != null) {
            rendered.put("plan_fingerprint", credentials.planFingerprint());
        }
        rendered.put("residual_tasks", String.valueOf(residualCount));
        ConnectorScanProfile profile = new ConnectorScanProfile(
                IcebergScanProfileReporter.GROUP_NAME, "Table Scan (" + tableName + ")", rendered);
        scanProfileStash.computeIfAbsent(queryId, k -> new CopyOnWriteArrayList<>()).add(profile);
    }

    private static RuntimeException wrapServerPlanningFailure(
            String tableName, Throwable failure) {
        if (failure instanceof CancellationException) {
            return (CancellationException) failure;
        }
        if (failure instanceof DorisConnectorException) {
            return (DorisConnectorException) failure;
        }
        // SDK failures can embed a plan ID and arbitrary server text in the message or cause.
        // RemotePlanTimeoutException is package-private in Iceberg 1.12.
        String category = failure.getClass().getSimpleName();
        if ("RemotePlanTimeoutException".equals(category) || failure instanceof java.net.SocketTimeoutException) {
            category = "timeout";
        }
        return new DorisConnectorException("Iceberg REST server-side scan planning failed for table "
                + tableName + ": " + category);
    }

    private static final class PlannedScanResult {
        private final List<ConnectorScanRange> ranges;
        private final Map<String, String> overlay;

        private PlannedScanResult(List<ConnectorScanRange> ranges, Map<String, String> overlay) {
            this.ranges = ranges;
            this.overlay = overlay == null ? Collections.emptyMap() : Map.copyOf(overlay);
        }

        List<ConnectorScanRange> publish(ConnectorScanRequest request) {
            request.getScanContext().checkCancelled();
            validateReaders(request, rejectRowIdScanWithoutPartitionData(request.getColumns(), ranges));
            if (!overlay.isEmpty()) {
                request.getScanContext().setStorageCredentialOverrides(overlay);
            }
            return ranges;
        }
    }

    /**
     * The class-qualified message of the ROOT cause, a self-contained port of legacy
     * {@code Util.getRootCauseMessage} (the connector cannot import fe-core), used to fill the legacy
     * "Cause: ..." suffix of the "Unable to plan for this table" error.
     */
    private static String rootCauseMessage(Throwable t) {
        if (t == null) {
            return "unknown";
        }
        Throwable p = t;
        while (p.getCause() != null) {
            p = p.getCause();
        }
        String message = p.getMessage();
        return message == null ? p.getClass().getName() : p.getClass().getName() + ": " + message;
    }

    /**
     * Map one {@link FileScanTask} to its BE-ready {@link IcebergScanRange}, applying the rewrite-scope filter
     * (returns {@code null} to skip a data file outside the scope) and the v3 commit-bridge rewritable-delete
     * accumulation. Shared by the synchronous {@link #planScanInternal} loop and the streaming
     * {@code IcebergStreamingSplitSource} so both paths produce byte-identical ranges and never drop a
     * side-effect. The streaming path passes {@code rewritableDeleteSupply=null} (v3 is gated onto the eager
     * path — see {@link #streamingSplitEstimate}), so the accumulation is inert there.
     */
    private IcebergScanRange buildRangeForTask(FileScanTask task, Table table, Snapshot scanSnapshot, Schema scanSchema,
            int formatVersion, boolean partitioned, List<String> orderedPartitionKeys, ZoneId zone,
            UnaryOperator<String> uriNormalizer, long targetSplitSize, long coarseSplitSize, Set<String> rewriteScope,
            Map<String, List<TIcebergDeleteFileDesc>> rewritableDeleteSupply, PerFileScratch scratch,
            Runnable checkCancelled, TIcebergResidualExpr residualExpr) {
        checkCancelled.run();
        DataFile dataFile = task.file();
        if (rewriteScope != null && !rewriteScope.contains(dataFile.path().toString())) {
            return null;
        }
        // First byte-slice of a new data file? (scratch still holds the previous file until buildRange refreshes
        // it below — so capture this BEFORE the buildRange call.) The v3 rewritable-delete supply is identical
        // for every slice of a file, so record it exactly ONCE per file — on the file's first slice, keyed to
        // the new file, so the LAST file in the stream is never dropped.
        boolean firstSliceOfFile = scratch.file != dataFile;
        if (firstSliceOfFile) {
            validateEqualityDeleteKeyTypes(task, table, scanSnapshot, scanSchema, scratch);
        }
        // Use the same per-file target for splitting and proportional scheduling. A file with
        // deletes retains its fallback size even when its neighbors use coarse FE ranges.
        IcebergScanRange range = buildRange(
                table, scanSchema, dataFile, task, formatVersion, partitioned, orderedPartitionKeys,
                zone, uriNormalizer, -1, selectFeSplitSize(task, targetSplitSize, coarseSplitSize),
                scratch, checkCancelled, residualExpr);
        if (rewritableDeleteSupply != null && firstSliceOfFile) {
            // Record this data file's non-equality delete supply keyed on its RAW path (the exact string the BE
            // matches a rewritable set against). An empty list (no old non-eq deletes) contributes nothing.
            List<TIcebergDeleteFileDesc> descs = range.rewritableDeleteDescs();
            if (range.getOriginalPath() != null && descs != null && !descs.isEmpty()) {
                rewritableDeleteSupply.put(range.getOriginalPath(), descs);
            }
        }
        return range;
    }

    private static void validateEqualityDeleteKeyTypes(FileScanTask task, Table table, Snapshot scanSnapshot,
            Schema scanSchema, PerFileScratch scratch) {
        if (task.deletes() == null) {
            return;
        }
        for (DeleteFile delete : task.deletes()) {
            if (delete.content() != FileContent.EQUALITY_DELETES) {
                continue;
            }
            for (int fieldId : delete.equalityFieldIds()) {
                boolean zonedNanosecond = scratch.zonedNanosecondEqualityKeys.computeIfAbsent(fieldId,
                        id -> isZonedNanosecondEqualityKey(id, table, scanSnapshot, scanSchema, scratch));
                if (zonedNanosecond) {
                    throw new DorisConnectorException(String.format(Locale.ROOT,
                            "Iceberg equality deletes on timestamptz_ns are not supported "
                                    + "(field ID %d, data file %s, delete file %s)",
                            fieldId, task.file().path(), delete.path()));
                }
            }
        }
    }

    private static boolean isZonedNanosecondEqualityKey(int fieldId, Table table, Snapshot scanSnapshot,
            Schema scanSchema, PerFileScratch scratch) {
        Type scanType = scanSchema.findType(fieldId);
        if (scanType != null) {
            return isZonedNanosecond(scanType);
        }

        NestedField field = scratch.findHistoricalEqualityKey(table, scanSnapshot, fieldId);
        if (!field.type().isPrimitiveType()) {
            throw new IllegalStateException("Iceberg equality-delete field " + fieldId + " must be primitive");
        }
        Type.PrimitiveType type = field.type().asPrimitiveType();
        return isZonedNanosecond(type)
                || (isWideningPromotion(type, Types.TimestampNanoType.withZone())
                && isZonedNanosecond(withRetainedRelaxations(
                        List.of(field), scratch.retainedEqualitySchemas).get(0).type()));
    }

    private static boolean isZonedNanosecond(Type type) {
        return type instanceof Types.TimestampNanoType nanos && nanos.shouldAdjustToUTC();
    }

    /**
     * Plan the system-table (JNI) scan for a {@code $sys} handle, mirroring legacy
     * {@code IcebergScanNode.doGetSystemTableSplits} + {@code createIcebergSysSplit} + {@code setIcebergParams}:
     * resolve the metadata table ({@link #resolveSysTable}), apply the time-travel pin + predicate through the
     * shared {@link #buildScan} (legacy {@code createTableScan} honors {@code useSnapshot}/{@code useRef} on the
     * metadata-table scan too — iceberg system tables are legal time-travel targets), then serialize each
     * metadata {@code FileScanTask} into a rolling-upgrade-compatible JNI split carrying ONLY
     * {@code serialized_split} + {@code FORMAT_JNI} (see {@link IcebergScanRange#populateRangeParams}). COUNT(*)
     * pushdown does not apply (a metadata table has no snapshot-summary count). The serialized {@code
     * FileScanTask} bytes are consumed verbatim by BE's {@code IcebergSysTableJniScanner}
     * ({@code deserializeFromBase64(...).asDataTask().rows()}); FE unit tests cannot reach the BE classloader, so
     * the cross-version byte compatibility is covered by the P6.8 docker e2e. Live since the iceberg SPI cutover.
     */
    private List<ConnectorScanRange> planSystemTableScan(IcebergTableHandle handle,
            List<ConnectorColumnHandle> columns, Optional<ConnectorExpression> filter,
            ConnectorSession session) {
        return planSystemTableScan(handle, columns, filter, session, new ConnectorScanContext());
    }

    private List<ConnectorScanRange> planSystemTableScan(IcebergTableHandle handle,
            List<ConnectorColumnHandle> columns, Optional<ConnectorExpression> filter,
            ConnectorSession session, ConnectorScanContext scanContext) {
        // One caller-thread auth scope spans the base-table load and metadata planFiles, including
        // the $files manifest-list read. Plaintext tasks retain their serializable original IO.
        // Encrypted metadata keeps authenticated IO decorators local to this FE and publishes only
        // detached row batches; an authenticator-bearing FileIO must never be serialized to JNI.
        // Lazy row pulls re-enter the same authentication boundary in IcebergMetadataSplitSource.
        if (context == null) {
            return doPlanSystemTableScan(handle, columns, filter, session, scanContext);
        }
        try {
            return context.executeAuthenticated(
                    () -> doPlanSystemTableScan(handle, columns, filter, session, scanContext));
        } catch (RuntimeException e) {
            throw e;
        } catch (Exception e) {
            throw new RuntimeException("Failed to plan iceberg system-table scan, error message is:"
                    + e.getMessage(), e);
        }
    }

    private List<ConnectorScanRange> doPlanSystemTableScan(IcebergTableHandle handle,
            List<ConnectorColumnHandle> columns, Optional<ConnectorExpression> filter,
            ConnectorSession session, ConnectorScanContext scanContext) {
        if (handle.isResolvedEmptySnapshot() && !isSnapshotIndependentSystemTable(handle)) {
            // Keep the empty-table fence inside the same auth scope as every other system-table load.
            resolveSysBaseTable(session, handle);
            return Collections.emptyList();
        }
        if (IcebergLabelsSysTable.isLabels(handle)) {
            return doPlanLabelsSystemTableScan(handle, columns, session);
        }
        Table metadataTable = resolveSysTable(session, handle, scanContext);
        if (isPositionDeletesSysTable(handle)) {
            return doPlanPositionDeletesSystemTableScan(handle, metadataTable, columns, filter, session, scanContext);
        }
        TableScan scan = projectedMetadataScan(metadataTable, handle, columns, filter, session);
        List<ConnectorScanRange> ranges = new ArrayList<>();
        if (IcebergEncryptionRead.isEncrypted(((BaseMetadataTable) metadataTable).table())) {
            try (IcebergMetadataSplitSource source = new IcebergMetadataSplitSource(
                    scan::planFiles, scan.schema(), metadataTable.schema(), scanContext, context)) {
                ranges = source.collectForPlanning(64L << 20);
            } catch (IOException failure) {
                throw new IllegalStateException("Failed to close Iceberg metadata rows", failure);
            }
        } else {
            try (CloseableIterable<FileScanTask> tasks = scan.planFiles()) {
                for (FileScanTask task : tasks) {
                    ranges.add(new IcebergScanRange.Builder()
                            .path(SYS_TABLE_DUMMY_PATH)
                            .serializedSplit(IcebergSystemTableSerialization.serializeToBase64(task)).build());
                }
            } catch (IOException failure) {
                throw new IllegalStateException("Failed to enumerate Iceberg metadata tasks", failure);
            }
        }
        LOG.debug("Iceberg planScan produced {} system-table splits for {}.{}${}", ranges.size(),
                handle.getDbName(), handle.getTableName(), handle.getSysTableName());
        return ranges;
    }

    private TableScan projectedMetadataScan(Table table, IcebergTableHandle handle,
            List<ConnectorColumnHandle> columns, Optional<ConnectorExpression> filter, ConnectorSession session) {
        TableScan scan = buildScan(table, handle, filter, session);
        List<String> names = requestedColumnNames(columns);
        // JNI reads each row positionally; a projection must preserve the scan-slot order.
        return names.isEmpty() ? scan : scan.project(projectSystemTableSchema(table.schema(), names, table.name()));
    }

    /** Whether {@code handle} is the {@code $position_deletes} metadata table (the one native-reader sys table). */
    private static boolean isPositionDeletesSysTable(IcebergTableHandle handle) {
        return handle.isSystemTable()
                && MetadataTableType.POSITION_DELETES.name().equalsIgnoreCase(handle.getSysTableName());
    }

    /**
     * The system-table schema projected to the requested columns, in the order BE lists them in
     * required_fields: BE's {@code IcebergSysTableJniScanner} reads projected rows positionally. Built by hand
     * because {@code scan.select(names)} would re-emit the fields in table-schema order. Any dependent metadata
     * fields are appended after the requested columns.
     */
    private static Schema projectSystemTableSchema(Schema schema, List<String> projectedColumns,
            String tableName) {
        List<NestedField> projectedFields = new ArrayList<>(projectedColumns.size());
        Set<Integer> seenFieldIds = new HashSet<>();
        for (String columnName : projectedColumns) {
            NestedField field = schema.findField(columnName);
            if (field == null) {
                throw new RuntimeException("Column " + columnName
                        + " not found in iceberg system table schema " + tableName);
            }
            if (seenFieldIds.add(field.fieldId())) {
                projectedFields.add(field);
            }
        }
        // Iceberg returns split_offsets only when the last offset is smaller than file_size_in_bytes.
        // Without that dependency, even valid offsets such as [4, 2048] are hidden as null. Append it
        // after the requested columns so BE's positional reads keep their original order.
        if (seenFieldIds.contains(DataFile.SPLIT_OFFSETS.fieldId())
                && seenFieldIds.add(DataFile.FILE_SIZE.fieldId())) {
            projectedFields.add(schema.findField(DataFile.FILE_SIZE.fieldId()));
        }
        return new Schema(projectedFields);
    }

    /**
     * Plan {@code t$labels}: one serialized split whose {@code StaticDataTask} carries every catalog label of the
     * base table, read by BE's JNI scanner like any other static metadata table. Labels are not versioned, so
     * the handle's snapshot pin is ignored (as for {@code $snapshots}/{@code $history}); predicates are left to
     * the scan node's conjuncts, the row count being bounded by the catalog response.
     */
    private List<ConnectorScanRange> doPlanLabelsSystemTableScan(IcebergTableHandle handle,
            List<ConnectorColumnHandle> columns, ConnectorSession session) {
        Table base = resolveSysBaseTable(session, handle);
        List<String> projectedColumns = requestedColumnNames(columns);
        Schema projectedSchema = projectedColumns.isEmpty()
                ? IcebergLabelsSysTable.SCHEMA
                : projectSystemTableSchema(IcebergLabelsSysTable.SCHEMA, projectedColumns,
                        base.name() + "$" + IcebergLabelsSysTable.NAME);
        DataTask task = IcebergLabelsDataTask.of(
                base, IcebergLabelsSysTable.SCHEMA, projectedSchema, SYS_TABLE_DUMMY_PATH);
        return Collections.singletonList(new IcebergScanRange.Builder()
                .path(SYS_TABLE_DUMMY_PATH)
                .serializedSplit(IcebergSystemTableSerialization.serializeToBase64(task))
                .build());
    }

    /**
     * Plan a {@code $position_deletes} scan. Port of legacy
     * {@code IcebergScanNode.doGetPositionDeletesSystemTableSplits} (upstream #65135).
     *
     * <p>This is the ONE system table that does not ride the JNI serialized-split path: BE reads it with a
     * native parquet/orc/avro/puffin reader, so FE must emit real file ranges (see
     * {@link IcebergScanRange#populateRangeParams} for the wire shape).
     *
     * <p>Deviations from the JNI sys path above, each forced:
     * <ul>
     *   <li>{@code newBatchScan()}, not {@link #buildScan}'s {@code newScan()} —
     *       {@code PositionDeletesTable.newScan()} THROWS {@code UnsupportedOperationException}. The
     *       time-travel pin and predicate conversion are therefore replicated onto the BatchScan here.</li>
     *   <li>Predicates convert against the METADATA table's schema (file_path/pos/partition/...), best-effort:
     *       an unconvertible conjunct is dropped to a BE residual, mirroring legacy (NOT the fail-loud
     *       all-or-nothing of the write path's WHERE lowering).</li>
     * </ul>
     *
     * <p>Legacy's {@code metricsReporter} + {@code planWith(threadPool)} are dropped, the same documented
     * deviation {@link #buildScan} already makes for every other scan (profile-only; identical file set).
     * Legacy's smooth-upgrade backend guard is deliberately not ported: the engine owns BE compatibility and
     * the connector SPI exposes no backend inventory.
     */
    private List<ConnectorScanRange> doPlanPositionDeletesSystemTableScan(IcebergTableHandle handle,
            Table metadataTable, List<ConnectorColumnHandle> columns, Optional<ConnectorExpression> filter,
            ConnectorSession session, ConnectorScanContext scanContext) {
        BatchScan scan = metadataTable.newBatchScan();
        if (handle.hasSnapshotSelection()) {
            if (handle.getRef() != null) {
                scan = scan.useRef(handle.getRef());
            } else {
                scan = scan.useSnapshot(handle.getSnapshotId());
            }
        }
        if (filter.isPresent()) {
            List<Expression> predicates = IcebergPredicateConverter.forTable(
                    metadataTable, metadataTable.schema(), resolveSessionZone(session),
                    IcebergPredicateConverter.Mode.SCAN).convert(filter.get());
            for (Expression predicate : predicates) {
                scan = scan.filter(predicate);
            }
        }

        List<PositionDeletesScanTask> tasks = new ArrayList<>();
        try (CloseableIterable<ScanTask> scanTasks = scan.planFiles()) {
            for (ScanTask task : scanTasks) {
                if (!(task instanceof PositionDeletesScanTask)) {
                    throw new DorisConnectorException(
                            "Unexpected Iceberg position_deletes scan task: " + task);
                }
                tasks.add((PositionDeletesScanTask) task);
            }
        } catch (IOException e) {
            throw new DorisConnectorException(
                    "Failed to enumerate iceberg position_deletes scan tasks, error message is:"
                            + e.getMessage(), e);
        }

        // Split sizing mirrors legacy determinePositionDeleteTargetSplitSize: an explicit file_split_size wins,
        // else the shared per-table heuristic. PUFFIN is non-splittable in iceberg 1.10.1, so
        // BaseContentScanTask.split() hands a DV task straight back — DVs are never fragmented.
        long fileSplitSize = sessionLong(session, FILE_SPLIT_SIZE, 0L);
        long targetSplitSize = fileSplitSize > 0 ? fileSplitSize
                : determineTargetFileSplitSize(tasks, session);

        boolean partitionRequested = isPositionDeletesPartitionColumnRequested(columns);
        List<NestedField> outputPartitionFields = partitionRequested
                ? getPositionDeletesOutputPartitionFields(metadataTable) : Collections.emptyList();
        boolean enableMappingVarbinary = catalogProps.isEnableMappingVarbinary();
        ZoneId zone = resolveSessionZone(session);
        Map<String, String> vendedToken = context != null
                ? extractVendedToken(metadataTable, restVendedCredentialsEnabled()) : Collections.emptyMap();
        UnaryOperator<String> uriNormalizer = newUriNormalizer(metadataTable, vendedToken);

        List<ConnectorScanRange> ranges = new ArrayList<>();
        for (PositionDeletesScanTask task : tasks) {
            appendPositionDeleteRanges(task, targetSplitSize, metadataTable, outputPartitionFields,
                    enableMappingVarbinary, zone, uriNormalizer, scanContext::checkCancelled, ranges);
        }
        LOG.debug("Iceberg planScan produced {} position_deletes splits for {}.{}", ranges.size(),
                handle.getDbName(), handle.getTableName());
        return ranges;
    }

    void appendPositionDeleteRanges(PositionDeletesScanTask task, long targetSplitSize, Table metadataTable,
            List<NestedField> outputPartitionFields, boolean enableMappingVarbinary, ZoneId zone,
            UnaryOperator<String> uriNormalizer, Runnable checkCancelled, List<ConnectorScanRange> ranges) {
        checkCancelled.run();
        DeleteFile deleteFile = task.file();
        if (deleteFile.keyMetadata() != null && !IcebergEncryptionRead.isEncrypted(metadataTable)) {
            // The base encrypted table was already admitted; only undeclared keys need a forced scope check.
            IcebergEncryptionRead.checkFile(metadataTable, catalogProps, context);
        }
        // An overweight cache entry can be evicted between slices; keep one parent-owned key carrier instead.
        IcebergFileEncryption encryption = fileEncryption(deleteFile, metadataTable, checkCancelled);
        for (PositionDeletesScanTask splitTask : splitPositionDeleteScanTask(task, targetSplitSize)) {
            ranges.add(buildPositionDeleteRange(splitTask, metadataTable, outputPartitionFields,
                    enableMappingVarbinary, zone, uriNormalizer, encryption, checkCancelled));
        }
    }

    @SuppressWarnings("unchecked")
    private static Iterable<PositionDeletesScanTask> splitPositionDeleteScanTask(PositionDeletesScanTask task,
            long targetSplitSize) {
        // Metadata delete scans use the same prefix-walking Avro reader as ordinary data scans.
        if (task.file().format() == FileFormat.AVRO) {
            if (hasExcessAvroOffsets(task.file())) {
                return Collections.singletonList(task);
            }
            targetSplitSize = AvroFileSplitSize.bounded(task.length(), targetSplitSize);
        }
        return ((SplittableScanTask<PositionDeletesScanTask>) task).split(targetSplitSize);
    }

    /**
     * One native range per position-delete split. Port of legacy
     * {@code IcebergScanNode.createIcebergPositionDeleteSysSplit}.
     */
    private IcebergScanRange buildPositionDeleteRange(PositionDeletesScanTask task, Table metadataTable,
            List<NestedField> outputPartitionFields, boolean enableMappingVarbinary, ZoneId zone,
            UnaryOperator<String> uriNormalizer, IcebergFileEncryption encryption, Runnable checkCancelled) {
        checkCancelled.run();
        DeleteFile deleteFile = task.file();
        String originalPath = deleteFile.path().toString();
        IcebergScanRange.Builder builder = new IcebergScanRange.Builder()
                .path(normalizeFileLocation(deleteFile, uriNormalizer))
                .start(task.start())
                .length(task.length())
                .fileSize(deleteFile.fileSizeInBytes())
                // The split's own scheduling weight, mirroring legacy newPositionDeleteSysTableSplit
                // (selfSplitWeight = max(length, 1)).
                .selfSplitWeight(Math.max(task.length(), 1L))
                .targetSplitSize(task.length())
                .encryption(encryption);

        // DV vs plain position-delete file is decided by content ALONE (BE never looks at the file format):
        // a puffin DV still travels as FORMAT_PARQUET, exactly as legacy getNativePositionDeleteFileFormat does.
        TFileFormatType fileFormat = getNativePositionDeleteFileFormat(deleteFile.format());
        if (deleteFile.format() == FileFormat.PUFFIN) {
            Long contentOffset = deleteFile.contentOffset();
            Long contentLength = deleteFile.contentSizeInBytes();
            validateDeletionVectorMetadata(
                    originalPath, deleteFile.fileSizeInBytes(), contentOffset, contentLength);
            builder.positionDeleteSysTableSplit(
                    IcebergScanRange.DeleteFile.CONTENT_DELETION_VECTOR, fileFormat, originalPath);
            builder.positionDeleteDeletionVector(deleteFile.referencedDataFile(),
                    contentOffset, contentLength);
        } else {
            builder.positionDeleteSysTableSplit(
                    IcebergScanRange.DeleteFile.CONTENT_POSITION_DELETE, fileFormat, originalPath);
        }

        builder.partitionSpecId(deleteFile.specId());
        PartitionSpec partitionSpec = metadataTable.specs().get(deleteFile.specId());
        if (partitionSpec == null) {
            throw new DorisConnectorException("Partition spec with specId " + deleteFile.specId()
                    + " not found for table " + metadataTable.name());
        }
        // Only render the partition struct when the query actually projects `partition` — legacy parity, and it
        // keeps the (throwing) binary guard off queries that never asked for it.
        if (partitionSpec.isPartitioned() && deleteFile.partition() != null && !outputPartitionFields.isEmpty()) {
            builder.partitionDataJson(IcebergPartitionUtils.getPartitionDataObjectJson(
                    (PartitionData) deleteFile.partition(), partitionSpec, outputPartitionFields,
                    enableMappingVarbinary, zone));
        }
        return builder.build();
    }

    /**
     * PUFFIN deletion vectors travel through the Parquet path; ordinary delete files retain their format.
     */
    private static TFileFormatType getNativePositionDeleteFileFormat(FileFormat fileFormat) {
        if (fileFormat == FileFormat.PARQUET || fileFormat == FileFormat.PUFFIN) {
            return TFileFormatType.FORMAT_PARQUET;
        } else if (fileFormat == FileFormat.AVRO) {
            return TFileFormatType.FORMAT_AVRO;
        } else if (fileFormat == FileFormat.ORC) {
            return TFileFormatType.FORMAT_ORC;
        }
        throw new UnsupportedOperationException(
                "Unsupported Iceberg position delete file format: " + fileFormat);
    }

    /**
     * Validate an Iceberg deletion-vector blob descriptor before it reaches BE cache lookup / memory allocation.
     * Port of legacy {@code IcebergDeleteFileFilter.validateDeletionVectorMetadata} (upstream #65676): a puffin DV
     * carries {@code content_offset}/{@code content_size_in_bytes} that address a blob inside the puffin file, so a
     * missing, negative, overflowing, or out-of-file-bounds range is malformed metadata we must reject on the FE
     * (fail loud) rather than hand BE an invalid offset/length. Shared by both DV emitters: the normal-scan
     * merge-on-read path ({@link #convertDelete}) and the {@code $position_deletes} split path
     * ({@link #buildPositionDeleteRange}).
     */
    static void validateDeletionVectorMetadata(
            String deleteFilePath, long fileSize, Long contentOffset, Long contentLength) {
        if (contentOffset == null || contentLength == null) {
            throw new IllegalArgumentException(String.format(
                    "Iceberg deletion vector metadata misses content offset or length: %s", deleteFilePath));
        }
        if (fileSize < 0 || contentOffset < 0 || contentLength < 0) {
            throw new IllegalArgumentException(String.format(
                    "Iceberg deletion vector metadata must be non-negative, file: %s, file size: %d, "
                            + "content offset: %d, content length: %d",
                    deleteFilePath, fileSize, contentOffset, contentLength));
        }
        if (contentOffset > Long.MAX_VALUE - contentLength) {
            throw new IllegalArgumentException(String.format(
                    "Iceberg deletion vector metadata range overflows, file: %s, content offset: %d, "
                            + "content length: %d",
                    deleteFilePath, contentOffset, contentLength));
        }
        if (contentOffset + contentLength > fileSize) {
            throw new IllegalArgumentException(String.format(
                    "Iceberg deletion vector metadata range exceeds file size, file: %s, file size: %d, "
                            + "content offset: %d, content length: %d",
                    deleteFilePath, fileSize, contentOffset, contentLength));
        }
    }

    /**
     * The {@code partition} struct's fields on the {@code $position_deletes} metadata table, in output order.
     * These carry the metadata table's REASSIGNED field ids (BaseMetadataTable.transformSpec), which is why
     * {@code getPartitionDataObjectJson} must map values by field id and not by spec position.
     */
    private static List<NestedField> getPositionDeletesOutputPartitionFields(Table metadataTable) {
        NestedField partitionField = metadataTable.schema().findField("partition");
        if (partitionField == null) {
            throw new DorisConnectorException(
                    "Partition field not found in Iceberg position_deletes metadata table schema");
        }
        return partitionField.type().asNestedType().fields();
    }

    /** Whether the query projects the {@code partition} column (legacy read the tuple's slots). */
    private static boolean isPositionDeletesPartitionColumnRequested(List<ConnectorColumnHandle> columns) {
        return requestedColumnNames(columns).stream().anyMatch("partition"::equalsIgnoreCase);
    }

    /**
     * Build the predicate-filtered {@link TableScan}, mirroring legacy {@code createTableScan}: translate the
     * engine-neutral predicate into iceberg {@code Expression}s (self-contained, mirrors legacy
     * {@code IcebergUtils.convertToIcebergExpr}; unpushable conjuncts are dropped → BE residual) and apply
     * each as a separate filter (iceberg ANDs them internally). The fe-core-only {@code metricsReporter}
     * (profile) and {@code planWith(threadPool)} are intentionally dropped — the iceberg SDK default worker
     * pool plans, and the file set is identical (see design deviations). The MVCC / time-travel pin (T07) is
     * applied here ({@code useRef} for a tag/branch, else {@code useSnapshot}), mirroring legacy
     * {@code createTableScan}; COUNT planning reads this pinned scan's manifest list, so the count follows.
     */
    private TableScan buildScan(Table table, IcebergTableHandle handle, Optional<ConnectorExpression> filter,
            ConnectorSession session) {
        Schema selectedSchema = handle.isSystemTable() ? table.schema() : pinnedSchema(table, handle);
        if (!handle.isSystemTable() && IcebergScanPlanning.requiresServerSideScanPlanning(table)) {
            // REST serializes predicates by name. A schema-only rename can make the service
            // prune files by the wrong field even with use-snapshot-schema and a pinned ID.
            // A cached table cannot detect that race. Keep SQL predicates in Doris and still
            // execute the server's per-file filters in planServerSideScan.
            return IcebergServerPlannedReadView.configureScan(table, handle, selectedSchema);
        }
        // Keep the SDK's native Table.newScan implementation unless an actual historical schema needs the
        // metadata-only snapshot fix; catalog-specific Table wrappers may provide their own scan behavior.
        TableScan scan = !handle.isSystemTable() && !selectedSchema.sameSchema(table.schema())
                ? SchemaAwareDataTableScan.newScan(table) : table.newScan();
        // MVCC / time-travel pin: a tag/branch pins by REF (so a later commit to the ref is honored, legacy
        // parity), else by snapshot id (legacy createTableScan: useRef when info.getRef()!=null else useSnapshot).
        if (handle.hasSnapshotPin() && supportsSnapshotSelection(handle)) {
            if (handle.getRef() != null) {
                scan = scan.useRef(handle.getRef());
            } else {
                scan = scan.useSnapshot(handle.getSnapshotId());
            }
        }
        // A latest MVCC pin may pair the current schema with the preceding snapshot after a schema-only commit.
        // Preserve that logical schema explicitly so cache metrics use new field IDs and their initial defaults.
        if (!handle.isSystemTable() && !scan.schema().sameSchema(selectedSchema)) {
            scan = scan.project(selectedSchema);
        }
        if (filter.isPresent()) {
            // Historical predicates must resolve names to the field ids of the generation used for binding;
            // using the current schema drops renamed predicates or can bind a later reused name incorrectly.
            Schema predicateSchema = handle.isSystemTable() && handle.hasSnapshotPin()
                    ? pinnedSchema(table, handle) : selectedSchema;
            List<Expression> predicates =
                    IcebergPredicateConverter.forTable(table, predicateSchema, resolveSessionZone(session),
                            IcebergPredicateConverter.Mode.SCAN).convert(filter.get());
            for (Expression predicate : predicates) {
                scan = scan.filter(predicate);
            }
        }
        return scan;
    }

    /** Whether this table type's scan can actually honor Iceberg's snapshot/ref selection APIs. */
    private static boolean supportsSnapshotSelection(IcebergTableHandle handle) {
        if (!handle.hasSnapshotSelection()) {
            return false;
        }
        if (!handle.isSystemTable()) {
            return true;
        }
        MetadataTableType type = MetadataTableType.from(handle.getSysTableName());
        // Static and ALL_* metadata tables enumerate metadata history independently of a selected snapshot;
        // Iceberg's ALL_* scan also throws from useSnapshot/useRef instead of silently ignoring the pin.
        return type != MetadataTableType.HISTORY
                && type != MetadataTableType.SNAPSHOTS
                && type != MetadataTableType.REFS
                && type != MetadataTableType.METADATA_LOG_ENTRIES
                && type != MetadataTableType.ALL_DATA_FILES
                && type != MetadataTableType.ALL_DELETE_FILES
                && type != MetadataTableType.ALL_FILES
                && type != MetadataTableType.ALL_MANIFESTS
                && type != MetadataTableType.ALL_ENTRIES;
    }

    /** Metadata tables whose rows exist independently of a data snapshot. */
    private static boolean isSnapshotIndependentSystemTable(IcebergTableHandle handle) {
        if (!handle.isSystemTable()) {
            return false;
        }
        if (IcebergLabelsSysTable.isLabels(handle)) {
            // Catalog labels come with the table load, not from a snapshot, so a table with no commit has them.
            return true;
        }
        MetadataTableType type = MetadataTableType.from(handle.getSysTableName());
        // Only metadata_log_entries has a creation row before the first data snapshot; every other metadata
        // table must preserve the resolved-empty fence or a concurrent first append becomes visible.
        return type == MetadataTableType.METADATA_LOG_ENTRIES;
    }

    /**
     * The schema AS OF the handle's pinned schema id (for time-travel reads under schema evolution); the latest
     * schema when there is no pinned id or it is absent from {@code table.schemas()} (defensive — legacy
     * {@code IcebergUtils.getSchema} falls back to {@code table.schema()}).
     *
     * <p><b>INVARIANT (do not break):</b> this dict-schema selector MUST stay byte-identical — same
     * {@code getSchemaId()} lookup, same silent fallback to {@code table.schema()} — to the SLOT-schema
     * selector in {@code IcebergConnectorMetadata.getTableSchema(session, handle, snapshot)}. The field-id
     * dict's top-level names must equal the BE StructNode scan-slot names; a divergence (e.g. hardening ONE
     * side to throw-loud on a missing schemaId while the other silently falls back) would make them resolve
     * DIFFERENT schemas → BE's unconditional {@code children.at(name)} std::out_of_range-SIGABRTs the whole BE
     * on a schema-evolved time-travel read. Because {@code schemas()} is append-only and the {@code schemaId}
     * is the atomic pin threaded into both sides, they resolve the same schema by construction TODAY — keep it
     * that way (reverify #65185 L16).</p>
     */
    private static Schema pinnedSchema(Table table, IcebergTableHandle handle) {
        long schemaId = handle.getSchemaId();
        if (schemaId >= 0) {
            Schema pinned = table.schemas().get((int) schemaId);
            if (pinned != null) {
                return pinned;
            }
        }
        return table.schema();
    }

    /**
     * Build a collapsed COUNT(*) range from current manifest-list aggregates. Summing each data manifest's
     * added and existing row counts gives the count, but all live file metadata must still be checked before
     * selecting a representative range. Old manifest lists without aggregates use the bounded per-file sum.
     * Equality deletes and non-netted position deletes make the optimization unsafe and tell the caller to
     * perform a normal scan.
     */
    private Optional<List<ConnectorScanRange>> planCountPushdown(Table table, TableScan scan,
            Schema scanSchema, int formatVersion, boolean partitioned, List<String> orderedPartitionKeys, ZoneId zone,
            UnaryOperator<String> uriNormalizer, ConnectorSession session, Optional<ConnectorExpression> filter,
            IcebergTableHandle readHandle) {
        Snapshot snapshot = scan.snapshot();
        if (snapshot == null) {
            return Optional.of(Collections.emptyList());
        }

        boolean netPositionDeletes = sessionBool(session, IGNORE_ICEBERG_DANGLING_DELETE, false);
        ManifestDeleteState deleteState = manifestDeleteState(snapshot.deleteManifests(table.io()));
        if (deleteState == ManifestDeleteState.PRESENT && !netPositionDeletes) {
            return Optional.empty();
        }
        OptionalLong positionDeleteRows = deleteState == ManifestDeleteState.NONE
                ? OptionalLong.of(0)
                : livePositionDeleteRowCount(table, snapshot);
        if (!positionDeleteRows.isPresent()
                || (!netPositionDeletes && positionDeleteRows.getAsLong() != 0)) {
            return Optional.empty();
        }

        OptionalLong manifestCount = liveRowCountFromManifests(snapshot.dataManifests(table.io()));
        if (manifestCount.isPresent()) {
            // Compatibility mode nets each live position-delete file's rows once without trusting summary
            // counters; it intentionally cannot distinguish dangling entries, which is why the flag is opt-in.
            OptionalLong visibleRows = subtractPositionDeleteRows(
                    manifestCount.getAsLong(), netPositionDeletes ? positionDeleteRows.getAsLong() : 0);
            if (!visibleRows.isPresent()) {
                return Optional.empty();
            }
            return planManifestCountRange(table, scan, scanSchema, visibleRows.getAsLong(), formatVersion,
                    partitioned, orderedPartitionKeys, zone, uriNormalizer, session, filter,
                    netPositionDeletes, readHandle);
        }

        // Older manifest lists may omit aggregate counters. Preserve correctness by falling back to the
        // bounded per-file enumeration instead of trusting snapshot summary metadata.
        return planCountPushdownFromFileTasks(table, scan, scanSchema, formatVersion, partitioned,
                orderedPartitionKeys, zone, uriNormalizer, session, filter, netPositionDeletes,
                netPositionDeletes ? positionDeleteRows.getAsLong() : 0, readHandle);
    }

    /**
     * The capability probe behind {@link #canServeMetadataOnlyCount}: the delete gate of
     * {@link #planCountPushdown} plus the requirement that the data manifests really carry aggregate row
     * counters. Live data-file key metadata is streamed from the manifests without constructing file tasks
     * or opening data files. Older manifest lists without row counters return {@code false}, even though
     * {@code planCountPushdown} still serves them through its bounded per-file fallback. Never derives the
     * count from snapshot summary fields — those are writer-provided hints, not a query result.
     */
    private static boolean canProveCountFromManifests(Table table, TableScan scan, ConnectorSession session) {
        Snapshot snapshot = scan.snapshot();
        if (snapshot == null) {
            // No snapshot (empty table, or a pinned empty snapshot) is an exact count of 0 without any read.
            return true;
        }
        boolean netPositionDeletes = sessionBool(session, IGNORE_ICEBERG_DANGLING_DELETE, false);
        ManifestDeleteState deleteState = manifestDeleteState(snapshot.deleteManifests(table.io()));
        if (deleteState == ManifestDeleteState.PRESENT && !netPositionDeletes) {
            return false;
        }
        OptionalLong positionDeleteRows;
        try {
            positionDeleteRows = deleteState == ManifestDeleteState.NONE
                    ? OptionalLong.of(0)
                    : livePositionDeleteRowCount(table, snapshot);
        } catch (EncryptedCountException e) {
            // Capability probing reports unsupported encryption as false; execution must still reject it.
            return false;
        }
        if (!positionDeleteRows.isPresent()
                || (!netPositionDeletes && positionDeleteRows.getAsLong() != 0)) {
            return false;
        }
        List<ManifestFile> dataManifests = snapshot.dataManifests(table.io());
        OptionalLong manifestCount = liveRowCountFromManifests(dataManifests);
        if (!manifestCount.isPresent()
                || !subtractPositionDeleteRows(manifestCount.getAsLong(),
                        netPositionDeletes ? positionDeleteRows.getAsLong() : 0).isPresent()) {
            return false;
        }
        // Key classification happens after decoding. Bypass the SDK byte cache even for a table that
        // looks plaintext, or a rejected COUNT could retain file keys and bypass revoked manifest access.
        // Aggregate counters do not expose per-file encryption. Check every live entry before advertising
        // COUNT support, including encrypted files after a plaintext representative; retain no file list.
        for (ManifestFile manifest : dataManifests) {
            try (ManifestReader<DataFile> reader = ManifestFiles.read(manifest,
                    new IcebergScanFileIO(table.io(), () -> { }), table.specs())
                    .select(Collections.singletonList(DataFile.KEY_METADATA.name()))) {
                for (DataFile file : reader) {
                    if (file.keyMetadata() != null) {
                        return false;
                    }
                }
            } catch (IOException e) {
                throw new DorisConnectorException(
                        "Failed to inspect iceberg data manifest " + manifest.path() + ": " + e.getMessage(), e);
            }
        }
        return true;
    }

    private Optional<List<ConnectorScanRange>> planManifestCountRange(Table table, TableScan scan,
            Schema scanSchema, long exactCount,
            int formatVersion, boolean partitioned, List<String> orderedPartitionKeys, ZoneId zone,
            UnaryOperator<String> uriNormalizer, ConnectorSession session, Optional<ConnectorExpression> filter,
            boolean netPositionDeletes, IcebergTableHandle readHandle) {
        if (!isManifestCacheEnabled()) {
            return buildManifestCountRange(
                    table, scanSchema, scan.planFiles(), exactCount, formatVersion, partitioned,
                    orderedPartitionKeys, zone, uriNormalizer, netPositionDeletes);
        }
        String statsQueryId = session != null ? session.getQueryId() : null;
        try {
            return buildManifestCountRange(
                    table, scanSchema,
                    manifestFileScanTasks(scan, session, table, filter, statsQueryId, readHandle),
                    exactCount, formatVersion, partitioned, orderedPartitionKeys, zone, uriNormalizer,
                    netPositionDeletes);
        } catch (CancellationException | EncryptedCountException e) {
            // Cancellation and deterministic encryption rejection must not restart planning through the SDK.
            throw e;
        } catch (Exception e) {
            requireActiveManifestScheduler(session);
            LOG.warn("Iceberg count-pushdown representative plan with manifest cache failed, "
                    + "falling back to SDK scan: {}", e.getMessage(), e);
            manifestCache.recordFailure(statsQueryId);
            // The SDK retry must own a new iterable because a lazy cache failure may leave the first one partial.
            return buildManifestCountRange(
                    table, scanSchema, scan.planFiles(), exactCount, formatVersion, partitioned,
                    orderedPartitionKeys, zone, uriNormalizer, netPositionDeletes);
        }
    }

    private Optional<List<ConnectorScanRange>> buildManifestCountRange(
            Table table, Schema scanSchema, CloseableIterable<FileScanTask> tasks, long exactCount,
            int formatVersion, boolean partitioned, List<String> orderedPartitionKeys, ZoneId zone,
            UnaryOperator<String> uriNormalizer, boolean netPositionDeletes) {
        FileScanTask representative = null;
        try (CloseableIterable<FileScanTask> closeableTasks = tasks) {
            for (FileScanTask task : closeableTasks) {
                // Manifest totals cannot prove that later files are plaintext; inspect every live file.
                checkCountFileEncryption(task);
                // Data-manifest rows and the separately netted live delete files are authoritative, but retain
                // this defensive check for malformed metadata before exposing the aggregate as a query result.
                if (hasNonIgnorableTaskDeletes(task, netPositionDeletes) || task.file().recordCount() < 0) {
                    return Optional.empty();
                }
                if (representative == null) {
                    representative = task;
                }
            }
        } catch (IOException e) {
            throw new RuntimeException("Failed to plan iceberg count-pushdown file, error message is:"
                    + e.getMessage(), e);
        }
        if (representative == null) {
            return exactCount == 0 ? Optional.of(Collections.emptyList()) : Optional.empty();
        }
        return Optional.of(Collections.singletonList(buildRange(
                table, scanSchema, representative.file(), representative, formatVersion, partitioned,
                orderedPartitionKeys, zone, uriNormalizer, exactCount, -1, null)));
    }

    private Optional<List<ConnectorScanRange>> planCountPushdownFromFileTasks(
            Table table, TableScan scan, Schema scanSchema, int formatVersion, boolean partitioned,
            List<String> orderedPartitionKeys, ZoneId zone, UnaryOperator<String> uriNormalizer,
            ConnectorSession session, Optional<ConnectorExpression> filter, boolean netPositionDeletes,
            long positionDeleteRows, IcebergTableHandle readHandle) {
        if (!isManifestCacheEnabled()) {
            return accumulateCountPushdownFileTasks(
                    table, scanSchema, scan.planFiles(), formatVersion, partitioned,
                    orderedPartitionKeys, zone, uriNormalizer, netPositionDeletes, positionDeleteRows);
        }
        String statsQueryId = session != null ? session.getQueryId() : null;
        try {
            return accumulateCountPushdownFileTasks(
                    table, scanSchema,
                    manifestFileScanTasks(scan, session, table, filter, statsQueryId, readHandle), formatVersion,
                    partitioned, orderedPartitionKeys, zone, uriNormalizer, netPositionDeletes,
                    positionDeleteRows);
        } catch (CancellationException | EncryptedCountException e) {
            // Cancellation and deterministic encryption rejection must not restart planning through the SDK.
            throw e;
        } catch (Exception e) {
            requireActiveManifestScheduler(session);
            LOG.warn("Iceberg count-pushdown plan with manifest cache failed, falling back to SDK scan: {}",
                    e.getMessage(), e);
            manifestCache.recordFailure(statsQueryId);
            // The retry owns a fresh accumulator so rows consumed before a lazy cache failure are never counted
            // twice and the SDK fallback remains an exact restart.
            return accumulateCountPushdownFileTasks(
                    table, scanSchema, scan.planFiles(), formatVersion, partitioned,
                    orderedPartitionKeys, zone, uriNormalizer, netPositionDeletes, positionDeleteRows);
        }
    }

    private Optional<List<ConnectorScanRange>> accumulateCountPushdownFileTasks(
            Table table, Schema scanSchema, CloseableIterable<FileScanTask> tasks, int formatVersion,
            boolean partitioned, List<String> orderedPartitionKeys, ZoneId zone,
            UnaryOperator<String> uriNormalizer, boolean netPositionDeletes, long positionDeleteRows) {
        FileScanTask representative = null;
        long exactCount = 0;
        try (CloseableIterable<FileScanTask> closeableTasks = tasks) {
            for (FileScanTask task : closeableTasks) {
                checkCountFileEncryption(task);
                if (hasNonIgnorableTaskDeletes(task, netPositionDeletes) || task.file().recordCount() < 0) {
                    return Optional.empty();
                }
                try {
                    exactCount = Math.addExact(exactCount, task.file().recordCount());
                } catch (ArithmeticException e) {
                    return Optional.empty();
                }
                if (representative == null) {
                    representative = task;
                }
            }
        } catch (IOException e) {
            throw new RuntimeException("Failed to plan iceberg count-pushdown file, error message is:"
                    + e.getMessage(), e);
        }
        OptionalLong visibleRows = subtractPositionDeleteRows(exactCount, positionDeleteRows);
        if (!visibleRows.isPresent()) {
            return Optional.empty();
        }
        if (representative == null) {
            return visibleRows.getAsLong() == 0
                    ? Optional.of(Collections.emptyList()) : Optional.empty();
        }
        // targetSplitSize = -1: the count-pushdown collapse emits a single range, so its scheduling weight is
        // irrelevant and PluginDrivenSplit keeps SplitWeight.standard().
        return Optional.of(Collections.singletonList(buildRange(
                table, scanSchema, representative.file(), representative, formatVersion, partitioned,
                orderedPartitionKeys, zone, uriNormalizer, visibleRows.getAsLong(), -1, null)));
    }

    private static void checkCountFileEncryption(FileScanTask task) {
        if (task.file().keyMetadata() != null) {
            // COUNT scheduling has already disabled streaming on the assumption of one collapsed range.
            // Falling back would retain all tasks/ranges before dispatch rejects unsupported encryption.
            throw new EncryptedCountException();
        }
        if (task.deletes() != null) {
            for (DeleteFile delete : task.deletes()) {
                // An encrypted delete also prevents metadata-only COUNT, even for plaintext data.
                // Returning a normal fallback would eagerly retain every range before the RPC fence.
                if (delete.keyMetadata() != null) {
                    throw new EncryptedCountException();
                }
            }
        }
    }

    private static final class EncryptedCountException extends DorisConnectorException {
        private static final long serialVersionUID = 1L;

        private EncryptedCountException() {
            super("Iceberg encryption [COUNT_READ_UNAVAILABLE]");
        }
    }

    private static boolean hasNonIgnorableTaskDeletes(FileScanTask task, boolean netPositionDeletes) {
        if (task.deletes() == null) {
            return false;
        }
        for (DeleteFile delete : task.deletes()) {
            if (delete.keyMetadata() != null || !netPositionDeletes
                    || delete.content() != FileContent.POSITION_DELETES) {
                return true;
            }
        }
        return false;
    }

    private enum ManifestDeleteState {
        NONE,
        PRESENT,
        UNKNOWN
    }

    private static ManifestDeleteState manifestDeleteState(List<ManifestFile> manifests) {
        for (ManifestFile manifest : manifests) {
            Integer addedFiles = manifest.addedFilesCount();
            Integer existingFiles = manifest.existingFilesCount();
            if (manifest.content() != ManifestContent.DELETES || addedFiles == null || existingFiles == null
                    || addedFiles < 0 || existingFiles < 0) {
                return ManifestDeleteState.UNKNOWN;
            }
            if (addedFiles > 0 || existingFiles > 0) {
                return ManifestDeleteState.PRESENT;
            }
        }
        return ManifestDeleteState.NONE;
    }

    private static OptionalLong livePositionDeleteRowCount(Table table, Snapshot snapshot) {
        long exactCount = 0;
        for (ManifestFile manifest : snapshot.deleteManifests(table.io())) {
            // Preserve the SDK byte-cache bypass while projecting only fields needed for metadata-only COUNT.
            try (ManifestReader<DeleteFile> reader = ManifestFiles.readDeleteManifest(
                    manifest, new IcebergScanFileIO(table.io(), () -> { }), table.specs())
                    .select(List.of("content", "record_count", "key_metadata"))) {
                for (DeleteFile delete : reader) {
                    // Netting delete counts happens before file-task planning. Keep the same early
                    // encryption rejection here so COUNT cannot escape through the manifest shortcut.
                    if (delete.keyMetadata() != null) {
                        throw new EncryptedCountException();
                    }
                    if (delete.content() != FileContent.POSITION_DELETES || delete.recordCount() < 0) {
                        return OptionalLong.empty();
                    }
                    try {
                        exactCount = Math.addExact(exactCount, delete.recordCount());
                    } catch (ArithmeticException e) {
                        return OptionalLong.empty();
                    }
                }
            } catch (IOException e) {
                throw new DorisConnectorException(
                        "Failed to inspect iceberg delete manifest " + manifest.path() + ": " + e.getMessage(), e);
            }
        }
        return OptionalLong.of(exactCount);
    }

    private static OptionalLong subtractPositionDeleteRows(long dataRows, long positionDeleteRows) {
        try {
            long visibleRows = Math.subtractExact(dataRows, positionDeleteRows);
            return visibleRows >= 0 ? OptionalLong.of(visibleRows) : OptionalLong.empty();
        } catch (ArithmeticException e) {
            return OptionalLong.empty();
        }
    }

    private static OptionalLong liveRowCountFromManifests(List<ManifestFile> manifests) {
        long exactCount = 0;
        for (ManifestFile manifest : manifests) {
            Long addedRows = manifest.addedRowsCount();
            Long existingRows = manifest.existingRowsCount();
            if (manifest.content() != ManifestContent.DATA || addedRows == null || existingRows == null
                    || addedRows < 0 || existingRows < 0) {
                return OptionalLong.empty();
            }
            try {
                exactCount = Math.addExact(exactCount, addedRows);
                exactCount = Math.addExact(exactCount, existingRows);
            } catch (ArithmeticException e) {
                return OptionalLong.empty();
            }
        }
        return OptionalLong.of(exactCount);
    }

    /**
     * Per-file scratch for {@link #buildRange}: the values identical for every byte-slice of one data file
     * ({@code TableScanUtil.splitFiles} cuts a file into k slices whose {@code FileScanTask}s all return the
     * SAME {@code DataFile} instance from {@code file()}, and emits them consecutively). Computed once on a
     * file change and reused across the file's slices, collapsing the per-slice partition-JSON / identity-map /
     * delete-carrier recompute to per-file (PERF-11 / C12); the k ranges then share the same immutable
     * {@code partitionValues} / {@code deleteCarriers} instances (C15a). The eager loop and the streaming
     * source each own one instance. Equality-key type checks and history are reused across files in that scan.
     * {@code file == null} = fresh / unused.
     */
    @VisibleForTesting
    static final class PerFileScratch {
        private final Map<Integer, Boolean> zonedNanosecondEqualityKeys = new HashMap<>();
        private List<Schema> retainedEqualitySchemas;
        private Iterator<Schema> remainingEqualitySchemas;
        private Map<Integer, Schema> visitedEqualitySchemas;
        private DataFile file;
        private Integer partitionSpecId;
        private String partitionDataJson;
        private String rawPartitionKey;
        private Map<String, String> partitionValues = Collections.emptyMap();
        // The table's CURRENT spec isPartitioned() — scan-invariant, memoized with the rest so the display
        // gate (see IcebergScanRange#getScannedPartitionKey) costs one table.spec() per file, not per slice.
        private boolean countsAsScannedPartition;
        private List<IcebergScanRange.DeleteFile> deleteCarriers = Collections.emptyList();
        private IcebergFileEncryption encryption;
        private String fileFormat;
        private Long firstRowId;
        private Long lastUpdatedSequenceNumber;
        private String rawDataPath;
        private String normalizedPath;

        NestedField findHistoricalEqualityKey(Table table, Snapshot scanSnapshot, int fieldId) {
            if (remainingEqualitySchemas == null) {
                retainedEqualitySchemas = metadataSchemaHistory(table);
                remainingEqualitySchemas = historicalSchemas(table, scanSnapshot, retainedEqualitySchemas);
                visitedEqualitySchemas = new LinkedHashMap<>();
            }
            for (Schema schema : visitedEqualitySchemas.values()) {
                NestedField field = schema.findField(fieldId);
                if (field != null) {
                    return field;
                }
            }
            while (remainingEqualitySchemas.hasNext()) {
                Schema schema = remainingEqualitySchemas.next();
                if (visitedEqualitySchemas.putIfAbsent(schema.schemaId(), schema) != null) {
                    continue;
                }
                NestedField field = schema.findField(fieldId);
                if (field != null) {
                    return field;
                }
            }
            throw new IllegalStateException(
                    "Iceberg equality-delete field " + fieldId + " is absent from schema history");
        }

        private static Iterator<Schema> historicalSchemas(
                Table table, Snapshot scanSnapshot, List<Schema> retainedSchemas) {
            Map<Integer, Schema> schemasById = table.schemas();
            // Resolve parents on demand. An unloaded ancestor can trigger a full REST snapshot fetch.
            Stream<Schema> lineage = Stream.iterate(
                            scanSnapshot, Objects::nonNull,
                            snapshot -> snapshot.parentId() == null ? null : table.snapshot(snapshot.parentId()))
                    .map(Snapshot::schemaId)
                    .filter(Objects::nonNull)
                    .map(schemaId -> {
                        Schema schema = schemasById.get(schemaId);
                        if (schema == null) {
                            throw new IllegalStateException(
                                    "Iceberg snapshot schema " + schemaId + " is absent from table metadata");
                        }
                        return schema;
                    });
            return Stream.concat(lineage, Lists.reverse(retainedSchemas).stream()).iterator();
        }
    }

    /**
     * Build the BE-ready {@link IcebergScanRange} for one {@link FileScanTask}, mirroring legacy
     * {@code IcebergScanNode.createIcebergSplit} + {@code setIcebergParams}: the file path/offset/size, the
     * per-file format (native parquet/orc/avro), the table format version, the v3 row-lineage fields, and — for a
     * partitioned table — the partition spec-id, the all-fields {@code partition_data_json}, and the ordered
     * identity {@code partitionValues} that become columns-from-path.
     *
     * <p>The per-file-invariant work is memoized through {@code scratch} (keyed by the shared {@code DataFile}
     * instance) and reused across the file's byte-slices; only {@code start} / {@code length} / the
     * size-proportional {@code selfSplitWeight} are per-slice. A {@code null} scratch (the single
     * count-pushdown range) computes without caching. Byte-identical to the former per-slice recompute.</p>
     */
    private IcebergScanRange buildRange(Table table, Schema scanSchema, DataFile dataFile,
            FileScanTask task, int formatVersion, boolean partitioned,
            List<String> orderedPartitionKeys, ZoneId zone,
            UnaryOperator<String> uriNormalizer, long pushDownRowCount, long targetSplitSize,
            PerFileScratch scratch) {
        return buildRange(table, scanSchema, dataFile, task, formatVersion, partitioned, orderedPartitionKeys,
                zone, uriNormalizer, pushDownRowCount, targetSplitSize, scratch, () -> { }, null);
    }

    private IcebergScanRange buildRange(Table table, Schema scanSchema, DataFile dataFile,
            FileScanTask task, int formatVersion, boolean partitioned,
            List<String> orderedPartitionKeys, ZoneId zone,
            UnaryOperator<String> uriNormalizer, long pushDownRowCount, long targetSplitSize,
            PerFileScratch scratch, Runnable checkCancelled, TIcebergResidualExpr residualExpr) {
        checkCancelled.run();
        PerFileScratch file = (scratch != null && scratch.file == dataFile)
                ? scratch
                : computePerFileInvariants(
                        table, scanSchema, dataFile, task, formatVersion, partitioned,
                        orderedPartitionKeys, zone, uriNormalizer, scratch, checkCancelled);
        // M-2 size-proportional weight numerator = this split's byte length + the byte size of every
        // merge-on-read delete file applying to it, mirroring legacy IcebergSplit.selfSplitWeight (ctor sets
        // = length; setDeleteFileFilters adds Σ delete fileSizeInBytes). The delete-size sum is file-invariant
        // but the task.length() term is per byte-slice, so the whole weight stays per-slice (NEVER memoized).
        // The denominator (targetSplitSize) is passed in; for the single count-pushdown range it is -1 →
        // PluginDrivenSplit keeps SplitWeight.standard() (one range, weight irrelevant).
        long selfSplitWeight = task.length();
        if (task.deletes() != null) {
            for (DeleteFile delete : task.deletes()) {
                selfSplitWeight += delete.fileSizeInBytes();
            }
        }
        checkCancelled.run();
        return new IcebergScanRange.Builder()
                .path(file.normalizedPath)
                .originalPath(file.rawDataPath)
                .start(task.start())
                .length(task.length())
                .fileSize(dataFile.fileSizeInBytes())
                .fileFormat(file.fileFormat)
                .encryption(file.encryption)
                .residualExpr(residualExpr)
                .formatVersion(formatVersion)
                .partitionSpecId(file.partitionSpecId)
                .partitionDataJson(file.partitionDataJson)
                .rawPartitionKey(file.rawPartitionKey)
                .firstRowId(file.firstRowId)
                .lastUpdatedSequenceNumber(file.lastUpdatedSequenceNumber)
                .partitionValues(file.partitionValues)
                .countsAsScannedPartition(file.countsAsScannedPartition)
                .deleteFiles(file.deleteCarriers)
                .pushDownRowCount(pushDownRowCount)
                .selfSplitWeight(selfSplitWeight)
                .targetSplitSize(targetSplitSize)
                .build();
    }

    /**
     * Compute {@link #buildRange}'s per-file invariants and, when {@code scratch} is non-null, store them into
     * it so the file's remaining byte-slices reuse them. Uses {@code task.deletes()} (identical across a
     * file's slices) for the delete carriers. Mirrors the former inline per-slice computation exactly — same
     * partition-JSON / identity-map ordering, same fail-loud on a non-parquet/orc/avro file, same v3 row-lineage —
     * so the memoized range is byte-identical to the per-slice recompute. The scratch fields are assigned only
     * after the fail-loud check, so a rejected file never leaves a half-populated scratch.
     */
    private PerFileScratch computePerFileInvariants(Table table, Schema scanSchema, DataFile dataFile,
            FileScanTask task, int formatVersion, boolean partitioned,
            List<String> orderedPartitionKeys, ZoneId zone,
            UnaryOperator<String> uriNormalizer, PerFileScratch scratch, Runnable checkCancelled) {
        perFileInvariantComputeCount++;
        // Imported files may carry keys without a table-level declaration; they still require the full
        // default-off, HMS/REST v3/v4 and Standard-manager contract before publishing any key descriptor.
        boolean encryptedFiles = dataFile.keyMetadata() != null;
        if (!encryptedFiles && task.deletes() != null) {
            for (DeleteFile delete : task.deletes()) {
                // A long plaintext prefix must observe cancellation even during encryption preflight.
                checkCancelled.run();
                if (delete.keyMetadata() != null) {
                    encryptedFiles = true;
                    break;
                }
            }
        }
        if (encryptedFiles) {
            // Known encrypted tables were admitted at resolution. Repeating that inventory proof for
            // every file costs O(files * backends); dispatch rechecks the actual assigned target instead.
            if (!IcebergEncryptionRead.isEncrypted(table)) {
                IcebergEncryptionRead.checkFile(table, catalogProps, context);
            }
        }
        Integer partitionSpecId = null;
        String partitionDataJson = null;
        String rawPartitionKey = null;
        Map<String, String> partitionValues = Collections.emptyMap();
        if (partitioned && dataFile.partition() instanceof PartitionData) {
            PartitionData partitionData = (PartitionData) dataFile.partition();
            int specId = dataFile.specId();
            PartitionSpec spec = table.specs().get(specId);
            partitionSpecId = specId;
            try {
                partitionDataJson = IcebergPartitionUtils.getPartitionDataJson(partitionData, spec, zone);
            } catch (UnsupportedOperationException e) {
                // A historical partition field whose source column was dropped has no serializable type. Only
                // row IDs need the tuple, so the file stays readable and a row-ID scan is rejected per call; the
                // raw values still count the file's partition in EXPLAIN partition=N/M and sql_block_rule.
                rawPartitionKey = IcebergPartitionUtils.getRawPartitionKey(partitionData);
            }
            // Order the identity values as the path_partition_keys list (legacy getOrderedPathPartitionKeys),
            // filtered to keys this file carries — so columns-from-path matches legacy ordering exactly.
            Map<String, String> identityMap =
                    IcebergPartitionUtils.getIdentityPartitionInfoMap(
                            partitionData, spec, scanSchema, zone);
            Map<String, String> ordered = new LinkedHashMap<>();
            for (String key : orderedPartitionKeys) {
                if (identityMap.containsKey(key)) {
                    ordered.put(key, identityMap.get(key));
                }
            }
            partitionValues = ordered;
        }
        // Validate the physical format before publishing a native range. An unsupported data file must
        // fail here, rather than inherit the scan-level Parquet default and reach the wrong reader.
        // Metadata tables legitimately use JNI and take a separate path; normal data ranges always
        // carry their own explicit Parquet/ORC/Avro format, including mixed-format snapshots.
        String fileFormat = dataFile.format().name().toLowerCase(Locale.ROOT);
        if (!"parquet".equals(fileFormat) && !"orc".equals(fileFormat) && !"avro".equals(fileFormat)) {
            throw new IllegalStateException(
                    String.format("Unsupported format name: %s for iceberg table.", fileFormat));
        }
        Long firstRowId = null;
        Long lastUpdatedSequenceNumber = null;
        if (formatVersion >= 3) {
            // -1 means a file carried over from a v2->v3 upgrade (no row lineage). The sequence-number guard is
            // asymmetric (legacy): it also requires first_row_id to be present.
            firstRowId = dataFile.firstRowId() != null ? dataFile.firstRowId() : -1L;
            lastUpdatedSequenceNumber =
                    dataFile.fileSequenceNumber() != null && dataFile.firstRowId() != null
                            ? dataFile.fileSequenceNumber() : -1L;
        }
        // The range path BE opens is scheme-normalized (legacy createIcebergSplit:852 normalizes via the
        // 2-arg LocationPath.of(path, storagePropertiesMap)); original_file_path stays raw so BE can match
        // position-delete entries against the raw iceberg path (legacy setOriginalFilePath:304).
        String rawDataPath = dataFile.path().toString();
        // Queue limits run later; cache eviction cannot release keys still retained by this task's delete list.
        IcebergEncryptionPlanBudget encryptionBudget = newEncryptionPlanBudget(encryptedFiles);
        encryptionBudget.addCarrier(dataFile);
        IcebergFileEncryption encryption = fileEncryption(dataFile, table, checkCancelled);
        encryptionBudget.addEncryption(encryption);
        // Only a data-file key constrains this format: plaintext ORC may have independently encrypted deletes.
        if (encryption != null && !"parquet".equals(fileFormat) && !"avro".equals(fileFormat)) {
            throw new IllegalArgumentException("Iceberg encryption [UNSUPPORTED_FILE_FORMAT]");
        }
        PerFileScratch file = scratch != null ? scratch : new PerFileScratch();
        file.file = dataFile;
        file.partitionSpecId = partitionSpecId;
        file.partitionDataJson = partitionDataJson;
        file.rawPartitionKey = rawPartitionKey;
        file.partitionValues = partitionValues;
        // Display-only gate (see IcebergScanRange#getScannedPartitionKey): a table whose CURRENT spec is
        // unpartitioned reports no partitions, so the old-spec partitions its files still carry must not
        // start showing up in EXPLAIN partition=N/M or in a sql_block_rule partition_num check.
        file.countsAsScannedPartition = table.spec().isPartitioned();
        file.fileFormat = fileFormat;
        file.firstRowId = firstRowId;
        file.lastUpdatedSequenceNumber = lastUpdatedSequenceNumber;
        file.rawDataPath = rawDataPath;
        file.normalizedPath = normalizeFileLocation(dataFile, uriNormalizer);
        file.deleteCarriers = buildDeleteFiles(task, table, uriNormalizer, checkCancelled, encryptionBudget);
        file.encryption = encryption;
        return file;
    }

    /**
     * Translate a scan task's merge-on-read deletes ({@code task.deletes()}) into the typed delete carriers,
     * mirroring legacy {@code IcebergScanNode.getDeleteFileFilters} + {@code IcebergDeleteFileFilter}. Empty
     * for v1 / no-delete files (v1 has no delete files, so {@code task.deletes()} is always empty there).
     */
    private List<IcebergScanRange.DeleteFile> buildDeleteFiles(FileScanTask task, Table table,
            UnaryOperator<String> uriNormalizer, Runnable checkCancelled, IcebergEncryptionPlanBudget budget) {
        List<DeleteFile> deletes = task.deletes();
        if (deletes == null || deletes.isEmpty()) {
            return Collections.emptyList();
        }
        List<IcebergScanRange.DeleteFile> result = new ArrayList<>(Math.min(deletes.size(), 64));
        for (DeleteFile delete : deletes) {
            // Each uncached delete may open a footer and invoke KMS, even inside a single file task.
            checkCancelled.run();
            budget.addCarrier(delete);
            IcebergFileEncryption encryption = fileEncryption(delete, table, checkCancelled);
            budget.addEncryption(encryption);
            result.add(convertDelete(delete, uriNormalizer, encryption));
        }
        return result;
    }

    IcebergEncryptionPlanBudget newEncryptionPlanBudget(boolean encryptedFiles) {
        // A plaintext prefix must not postpone the budget when a later delete already declares encryption.
        return new IcebergEncryptionPlanBudget(IcebergEncryptionPlanBudget.MAX_RETAINED_BYTES, encryptedFiles);
    }

    private IcebergFileEncryption fileEncryption(ContentFile<?> file, Table table, Runnable checkCancelled) {
        checkCancelled.run();
        IcebergFileEncryption key = file instanceof DeleteFile ? deleteFileEncryption((DeleteFile) file)
                : IcebergFileEncryption.fromMetadata(file.keyMetadata());
        if (key == null || file.format() != FileFormat.PARQUET
                || context == null
                || !context.getConnectorConfig().containsKey(IcebergParquetColumnKeys.PROVIDER_CONFIG)) {
            return key;
        }
        return IcebergSnapshotTableOperations.fileEncryption(table, file,
                () -> key.withColumnKeys(IcebergParquetColumnKeys.read(
                        table.io(), file, context, properties, checkCancelled)));
    }

    private static IcebergFileEncryption deleteFileEncryption(DeleteFile delete) {
        if (delete.keyMetadata() != null && delete.format() != FileFormat.PARQUET
                && delete.format() != FileFormat.AVRO
                && !(delete.format() == FileFormat.PUFFIN && delete.content() == FileContent.POSITION_DELETES)) {
            throw new IllegalArgumentException("Iceberg encryption [UNSUPPORTED_FILE_FORMAT]");
        }
        // Deletes have their own key/AAD even when their data file is plaintext. Decode the
        // descriptor independently so a split never substitutes its data key for a delete key.
        return IcebergFileEncryption.fromMetadata(delete.keyMetadata());
    }

    /**
     * Convert one iceberg {@link DeleteFile} into a BE-facing carrier, a faithful port of legacy
     * {@code getDeleteFileFilters} + {@code IcebergDeleteFileFilter.create*} + {@code setIcebergParams}:
     * <ul>
     *   <li>{@code POSITION_DELETES} whose format is {@code PUFFIN} → a deletion vector (content 3) carrying
     *       the blob {@code content_offset}/{@code content_size_in_bytes} (plus any position bounds);</li>
     *   <li>other {@code POSITION_DELETES} → a position delete (content 1) with the [lower,upper] bounds;</li>
     *   <li>{@code EQUALITY_DELETES} → an equality delete (content 2) with the delete-file's equality
     *       field-ids (read straight from delete metadata — correct independent of the T06 data dictionary).</li>
     * </ul>
     * The delete path is normalized through the scan-scoped {@code uriNormalizer} (legacy
     * {@code LocationPath.of(path,config).toStorageLocation()}), which bakes in the per-table vended token
     * (empty for non-REST) so a REST object-store deletion path normalizes via the vended map (T09).
     * Package-private for direct unit testing.
     */
    IcebergScanRange.DeleteFile convertDelete(DeleteFile delete, UnaryOperator<String> uriNormalizer) {
        return convertDelete(delete, uriNormalizer, deleteFileEncryption(delete));
    }

    private IcebergScanRange.DeleteFile convertDelete(DeleteFile delete, UnaryOperator<String> uriNormalizer,
            IcebergFileEncryption encryption) {
        String path = normalizeFileLocation(delete, uriNormalizer);
        FileContent content = delete.content();
        if (content == FileContent.POSITION_DELETES) {
            Long lowerBound = readPositionBound(delete.lowerBounds());
            Long upperBound = readPositionBound(delete.upperBounds());
            if (delete.format() == FileFormat.PUFFIN) {
                Long contentOffset = delete.contentOffset();
                Long contentLength = delete.contentSizeInBytes();
                validateDeletionVectorMetadata(
                        delete.path().toString(), delete.fileSizeInBytes(), contentOffset, contentLength);
                return IcebergScanRange.DeleteFile.deletionVector(path, lowerBound, upperBound,
                        contentOffset, contentLength, delete.fileSizeInBytes()).withEncryption(encryption);
            }
            return IcebergScanRange.DeleteFile.positionDelete(path, deleteFileFormat(delete.format()),
                    lowerBound, upperBound, delete.fileSizeInBytes()).withEncryption(encryption);
        } else if (content == FileContent.EQUALITY_DELETES) {
            return IcebergScanRange.DeleteFile.equalityDelete(path, deleteFileFormat(delete.format()),
                    delete.equalityFieldIds(), delete.fileSizeInBytes()).withEncryption(encryption);
        }
        // Defensive (legacy parity): delete files are only position or equality; DATA content here is a bug.
        throw new IllegalStateException("Unknown delete content: " + content);
    }

    /**
     * Decode the position [lower|upper] bound from a delete file's bounds map, mirroring legacy
     * {@code IcebergDeleteFileFilter.createPositionDelete}: read the {@code DELETE_FILE_POS} field's bytes and
     * decode them. Returns {@code null} when the bound is absent, or is the {@code -1} sentinel (legacy stores
     * {@code orElse(-1L)} and emits the thrift bound only when present), so {@link #convertDelete} sets the
     * thrift bound only when a real one exists.
     */
    private static Long readPositionBound(Map<Integer, ByteBuffer> bounds) {
        if (bounds == null) {
            return null;
        }
        ByteBuffer buf = bounds.get(MetadataColumns.DELETE_FILE_POS.fieldId());
        if (buf == null) {
            return null;
        }
        Long value = Conversions.fromByteBuffer(MetadataColumns.DELETE_FILE_POS.type(), buf);
        return (value == null || value == -1L) ? null : value;
    }

    /**
     * Map an iceberg delete-file format to BE's file-format type, mirroring legacy {@code setDeleteFileFormat}:
     * parquet/orc/avro are emitted; any other format (notably {@code PUFFIN} deletion vectors) leaves the
     * thrift {@code file_format} unset ({@code null} here).
     */
    private static TFileFormatType deleteFileFormat(FileFormat format) {
        if (format == FileFormat.PARQUET) {
            return TFileFormatType.FORMAT_PARQUET;
        } else if (format == FileFormat.AVRO) {
            return TFileFormatType.FORMAT_AVRO;
        } else if (format == FileFormat.ORC) {
            return TFileFormatType.FORMAT_ORC;
        }
        return null;
    }

    /** Resolve table-relative physical locations before storage-scheme normalization. */
    private UnaryOperator<String> newUriNormalizer(Table table, Map<String, String> vendedToken) {
        UnaryOperator<String> normalize = newUriNormalizer(vendedToken);
        // Metadata-table properties omit the format version; native delete-table ranges use the base version.
        Table base = table instanceof BaseMetadataTable ? ((BaseMetadataTable) table).table() : table;
        if (getFormatVersion(base) < 4) {
            return normalize;
        }
        FileIO io = table.io();
        // Reuse the bound view: nesting relative resolvers would rebase filesystem-rooted manifest version probes.
        IcebergV4FileIO paths = IcebergV4FileIO.find(io);
        if (paths == null) {
            paths = new IcebergV4FileIO(io, table.location());
        }
        return new V4UriNormalizer(paths, normalize);
    }

    private static String normalizeFileLocation(ContentFile<?> file, UnaryOperator<String> normalizer) {
        return normalizer instanceof V4UriNormalizer ? ((V4UriNormalizer) normalizer).apply(file)
                : normalizer.apply(file.location());
    }

    private static final class V4UriNormalizer implements UnaryOperator<String> {
        private final IcebergV4FileIO paths;
        private final UnaryOperator<String> delegate;

        private V4UriNormalizer(IcebergV4FileIO paths, UnaryOperator<String> delegate) {
            this.paths = paths;
            this.delegate = delegate;
        }

        @Override
        public String apply(String path) {
            return delegate.apply(paths.resolveLocation(path));
        }

        private String apply(ContentFile<?> file) {
            // Keep original_file_path raw while resolving physical opens using the producing manifest's version.
            return delegate.apply(paths.resolveContentFile(file));
        }
    }

    /**
     * Build the scan-scoped URI normalizer once (where the per-table vended token is extracted) and thread it
     * through the per-file range builders, instead of re-deriving the vended storage config per data/delete
     * file. Each application normalizes a raw iceberg storage path (the data file BE opens, or a delete file)
     * to BE's canonical scheme via the engine seam (legacy goes through {@code LocationPath.of(path,
     * storagePropertiesMap).toStorageLocation()}; the connector cannot import fe-core's {@code LocationPath}).
     * BE's scheme-dispatched S3 factory only opens {@code s3://}, so an un-normalized {@code oss://}/{@code
     * cos://}/{@code obs://}/{@code s3a://} path fails the native read (data file) or silently drops the deletes
     * (merge-on-read wrong rows). Mirrors paimon's {@code normalizeUri} (FIX-URI-NORMALIZE), which normalizes
     * both the data-file and deletion-vector paths. The {@code vendedToken} (empty for non-REST / no context)
     * is the per-table vended credential map, baked into the normalizer so a REST object-store path normalizes
     * via the vended map (T09); when empty the seam folds to the catalog's static storage map, byte-equivalent
     * to legacy for non-vended catalogs. A {@code null} context (offline unit tests) yields an identity
     * normalizer that preserves the raw path (paimon parity).
     */
    UnaryOperator<String> newUriNormalizer(Map<String, String> vendedToken) {
        return context != null ? storage().newStorageUriNormalizer(vendedToken) : UnaryOperator.identity();
    }

    /**
     * Whether this catalog requests REST vended credentials, gating {@link #extractVendedToken}. Faithfully
     * reproduces legacy {@code IcebergVendedCredentialsProvider.isVendedCredentialsEnabled}, which is TWO-part:
     * the metastore is REST ({@code metastoreProperties instanceof IcebergRestProperties}) AND the flag
     * {@code iceberg.rest.vended-credentials-enabled} is true. The {@code instanceof} is mirrored by the flavor
     * check (the flag is declared only on {@code IcebergRestProperties}, so on a non-REST flavor legacy ignores
     * it and never vends) — without it a non-REST catalog that erroneously carries the flag would extract vended
     * creds that legacy suppresses. Same flag T05 uses to inject the REST delegation header.
     */
    private boolean restVendedCredentialsEnabled() {
        return restVendedCredentialsEnabled(properties);
    }

    /**
     * Package-static form shared with {@link IcebergWritePlanProvider} (the write sink applies the same
     * vended-credentials gate to its hadoop config / output path). Pure function of the catalog properties.
     */
    static boolean restVendedCredentialsEnabled(Map<String, String> properties) {
        // Bound rather than read raw so the flag has ONE reader: the same holder the catalog assembly uses to
        // decide whether to send the delegation header. The bind is behind the flavor check, so it happens only
        // for a REST catalog, and only on the per-table paths below (never per split).
        return IcebergCatalogProperties.TYPE_REST.equals(IcebergCatalogProperties.of(properties).getFlavor())
                && IcebergRestMetaStoreProperties.of(properties).isVendedCredentialsEnabled();
    }

    /**
     * Extracts the raw per-table vended credential token from a REST catalog table's {@link FileIO}, a faithful
     * port of legacy {@code IcebergVendedCredentialsProvider.extractRawVendedCredentials} (iceberg SDK only, no
     * fe-core import): the FileIO's own {@code properties()} plus, when the FileIO
     * {@link SupportsStorageCredentials}, every server-vended {@link StorageCredential}'s {@code config()}. The
     * gate is the catalog flag ({@code vendedEnabled}) checked BEFORE extraction, equivalent to legacy's
     * "metastore is REST and vended enabled" guard; returns empty when disabled, the table/FileIO is null, so
     * the downstream {@code vendStorageCredentials} / {@code normalizeStorageUri} overlays are no-ops for
     * non-REST reads. Renewable S3 tables use the same credential source as FE request signing.
     */
    static Map<String, String> extractVendedToken(Table table, boolean vendedEnabled) {
        return extractVendedToken(table, vendedEnabled, null);
    }

    static Map<String, String> extractVendedToken(Table table, boolean vendedEnabled, String outputPath) {
        if (!vendedEnabled || table == null || table.io() == null) {
            return Collections.emptyMap();
        }
        FileIO fileIO = table.io();
        Map<String, String> properties = fileIO.properties();
        // REST credentials live outside properties(). Authentication decorators must not hide them from BE.
        while (fileIO instanceof IcebergV4FileIO.Delegating || fileIO instanceof IcebergV4FileIO) {
            fileIO = fileIO instanceof IcebergV4FileIO.Delegating
                    ? ((IcebergV4FileIO.Delegating) fileIO).delegate() : ((IcebergV4FileIO) fileIO).delegate();
        }
        if (fileIO instanceof VendedS3FileIO) {
            // Native scans have one credential map per node, chosen before split enumeration.
            String root = outputPath != null ? outputPath : IcebergWritePlanProvider.storageLocation(table);
            return ((VendedS3FileIO) fileIO).propertiesFor(root);
        }
        Map<String, String> ioProps = new HashMap<>(properties);
        if (fileIO instanceof SupportsStorageCredentials) {
            for (StorageCredential storageCredential : ((SupportsStorageCredentials) fileIO).credentials()) {
                ioProps.putAll(storageCredential.config());
            }
        }
        return ioProps;
    }

    /**
     * Scan-node-level (not per-range) properties consumed by the generic {@code PluginDrivenScanNode}:
     * <ul>
     *   <li>{@code file_format_type=jni} — makes the parent default the per-range format to {@code FORMAT_JNI},
     *       which each native range overrides to parquet/orc/avro in {@code populateRangeParams} (mirrors paimon).</li>
     *   <li>{@code path_partition_keys} — the case-preserved, comma-joined identity partition columns, so FE marks
     *       those slots as partition columns and excludes them from the file-decode set; without it BE
     *       double-fills the partition columns (decode-from-file AND append-from-path) and DCHECKs (CI #968880).
     *       Emitted only when the table is partitioned (an empty value would split into a single "" key).</li>
     *   <li>{@code iceberg.schema_evolution} (T06) — the base64 field-id schema dictionary
     *       ({@code current_schema_id = -1} + one {@code history_schema_info} entry), built from the requested
     *       columns so BE field-id-matches file&harr;table columns across rename/reorder (see
     *       {@link IcebergSchemaUtils}). Emitted unconditionally (legacy {@code createScanRangeLocations}
     *       always sets the dict). {@link #populateScanLevelParams} applies it.</li>
     *   <li>{@code location.*} (T09) — the BE-canonical storage credentials: the catalog's static creds
     *       (all flavors) plus, for a REST vended catalog, the per-table vended overlay (legacy precedence).
     *       Without these BE opens the object store with no creds (403). See {@link #extractVendedToken}.</li>
     * </ul>
     * The serialized-table key (JNI system-table path) lands in a later task.
     */
    @Override
    public Map<String, String> getScanNodeProperties(
            ConnectorSession session,
            ConnectorTableHandle handle,
            List<ConnectorColumnHandle> columns,
            Optional<ConnectorExpression> filter) {
        IcebergTableHandle iceHandle = (IcebergTableHandle) handle;
        Table table = resolveTable(session, iceHandle);
        Map<String, String> props = new LinkedHashMap<>();
        boolean systemTable = iceHandle.isSystemTable();
        boolean serverPlanned = !systemTable && IcebergScanPlanning.requiresServerSideScanPlanning(table);
        Schema scanSchema = null;
        TableScan exactScan = null;
        Set<Integer> applicableEqualityDeleteFieldIds = Collections.emptySet();
        boolean hasApplicableEqualityDeletes = false;
        if (!systemTable) {
            scanSchema = pinnedSchema(table, iceHandle);
            exactScan = buildScan(table, iceHandle, filter, session);
            if (!serverPlanned) {
                try {
                    applicableEqualityDeleteFieldIds = cachedApplicableEqualityDeleteFieldIds(
                            table, exactScan, session, iceHandle);
                } catch (RuntimeException e) {
                    throw IcebergExceptionUtils.wrapMetadataReadFailure(iceHandle, e);
                }
                hasApplicableEqualityDeletes = !applicableEqualityDeleteFieldIds.isEmpty();
            } else {
                props.put(SERVER_PLANNING_MODE_PROP, "server");
                props.put(ScanNodePropertyKeys.REQUIRED_CURRENT_BACKEND_SEMANTICS,
                        "Iceberg server-side scan filters");
            }
            Optional<Map<Integer, List<String>>> nameMapping = IcebergSchemaUtils.extractNameMapping(table);
            if (requiresCurrentScanSemantics(
                    table, exactScan, scanSchema, columns, hasApplicableEqualityDeletes, nameMapping)) {
                props.put(ScanNodePropertyKeys.REQUIRED_CURRENT_BACKEND_SEMANTICS,
                        "Current Iceberg scan semantics");
            }
        }
        // This is only the scan-level native-reader default, not the format of the table's files.
        // Every normal Iceberg range carries its own validated Parquet/ORC/Avro format, which BE prefers
        // over this default (including mixed-format snapshots and row-id fetches). Do not enumerate
        // data manifests here just to infer a format: scanning starts in planScan/streamSplits.
        // Keep JNI for metadata tables, whose serialized splits use the Java system-table reader.
        // Lazy scans can dispatch a plaintext prefix before discovering any keyed data/delete range.
        // Protect the shared params now: BE initializes aggregate pushdown only once per scanner.
        props.put(ScanNodePropertyKeys.FILE_FORMAT_TYPE,
                systemTable ? "jni" : IcebergEncryptionRead.isEncrypted(table) ? "parquet_pme" : "parquet");
        // [D-065] System (metadata) tables ($snapshots/$files/...) read via the JNI serialized-split path
        // (planSystemTableScan): the metadata-table schema travels INSIDE the serialized FileScanTask, so BE
        // needs neither the base-table path_partition_keys (a metadata table is not base-spec partitioned ->
        // emitting them would double-fill/DCHECK) nor the field-id schema-evolution dict. Worse, building the
        // dict for a sys handle uses the BASE schema keyed off the requested META columns ->
        // IcebergSchemaUtils throws ("requested column not found"). So skip BOTH for a sys handle, keeping
        // file_format_type=jni and the location.* credential overlay (BE still needs creds to read the
        // metadata files). Mirrors paimon, whose getScanNodeProperties skips both for a metadata table
        // (empty partitionKeys + null schema-dict table). resolveTable still loads the base table here for
        // the credential overlay below (the metadata table shares the base table's FileIO).
        if (!systemTable) {
            List<String> partitionKeys =
                    IcebergPartitionUtils.getIdentityPartitionColumns(table, scanSchema);
            if (!partitionKeys.isEmpty()) {
                props.put(ScanNodePropertyKeys.PATH_PARTITION_KEYS, String.join(",", partitionKeys));
                // A plugin can be upgraded on its own. Keep the legacy property for old engines
                // and let updated engines classify comma-containing names without splitting them.
                if (partitionKeys.stream().anyMatch(key -> key.contains(","))) {
                    props.put(ScanNodePropertyKeys.PATH_PARTITION_KEYS + ".json",
                            JsonUtil.mapper().valueToTree(partitionKeys).toString());
                }
            }
        }
        // Static storage credentials (T09, all flavors): the catalog's bound fe-filesystem StorageProperties,
        // normalized to BE-canonical scan keys (AWS_* for object stores, hadoop/dfs for HDFS) and shipped under
        // location.*. BLOCKER: BE's native (FILE_S3) reader understands ONLY the canonical keys, so the raw
        // catalog aliases (s3.access_key, oss.access_key, …) must be translated before they leave FE — copying
        // them verbatim gives BE no usable creds (403 on a private bucket). Mirrors paimon getScanNodeProperties
        // + legacy IcebergScanNode.getLocationProperties (backendStorageProperties). Empty for no context
        // (offline tests) or a REST-vended catalog (whose static storage map is empty by design) -> no static
        // overlay, just the vended one below.
        if (context != null) {
            Map<String, String> backendStorageProps = new HashMap<>();
            for (StorageProperties sp : IcebergCatalogFactory.selectEffectiveStorages(
                    storage().getStorageProperties())) {
                sp.toBackendProperties().ifPresent(b -> backendStorageProps.putAll(b.toMap()));
            }
            backendStorageProps.forEach((k, v) -> props.put(ScanNodePropertyKeys.LOCATION_PREFIX + k, v));
        }
        // Vended-credential overlay (T09, REST per-table token): the raw token is extracted from the live,
        // snapshot-pinned table's FileIO (gated on the catalog flag iceberg.rest.vended-credentials-enabled,
        // legacy IcebergVendedCredentialsProvider parity), then normalized to BE-facing AWS_* keys by the engine
        // (the connector cannot import fe-core's StorageProperties). Vended overlays static (legacy precedence —
        // a colliding location.* key takes the vended value). Skipped when no context (offline tests) or the
        // table yields no vended token (flag off / non-REST -> empty -> no-op).
        // Labels are carried in the task and an empty pin produces no ranges. Neither should
        // depend on a storage credential request. Table admission above still applies to both.
        boolean emptyScan = iceHandle.isResolvedEmptySnapshot() && !isSnapshotIndependentSystemTable(iceHandle);
        // Server plans choose between scan and table credentials only after task enumeration.
        if (context != null && !serverPlanned && !emptyScan && !IcebergLabelsSysTable.isLabels(iceHandle)) {
            Map<String, String> vendedBeProps =
                    storage().vendStorageCredentials(extractVendedToken(table, restVendedCredentialsEnabled()));
            vendedBeProps.forEach((k, v) -> props.put(ScanNodePropertyKeys.LOCATION_PREFIX + k, v));
        }
        // Field-id schema dictionary (T06). Under a time-travel pin (T07, Option A): the query slots carry the
        // PINNED schema's names, but the generic node builds the column handles from the LATEST schema (the pin
        // lands after buildColumnHandles), so a column renamed between the pinned snapshot and now would be
        // dropped from `columns` -> the dict would miss that BE scan slot -> BE StructNode DCHECK crash. Build
        // the dict from the FULL pinned schema (a guaranteed superset of the BE slots — iceberg projection is
        // BE-tuple-driven, so `columns` only feeds the dict). See P6-T07 design §6. Without a pin, keep T06's
        // pruned-by-requested-columns dict (CI #969249).
        //
        // Row-lineage (format-version >= 3): _row_id / _last_updated_sequence_number are GENERATED BE scan slots
        // (they reach BE column_names) but are NOT in schema.columns(), so requestedColumnNames — keyed off the
        // iceberg column handles — never carries them. encodeSchemaEvolutionProp(appendRowLineage=true) appends
        // them to the dict root so BE's StructNode children map contains them; else the ParquetReader's
        // unconditional children.at("_row_id") std::out_of_range-SIGABRTs the whole BE.
        //
        // Partition evolution (#65870) needs NO further widening here: a column that a newer spec turns into an
        // identity partition column — and that older files may still store physically — is declared in
        // path_partition_keys (unioned over ALL specs, see IcebergPartitionUtils.getIdentityPartitionColumns), so
        // FileQueryScanNode.classifyColumn categorizes it PARTITION_KEY, i.e. a NON-file slot filled from
        // columns_from_path. BE resolves through this dict only the slots it decodes FROM the file, so such a
        // column is never looked up in it whether or not the query projects it.
        boolean enableVarbinary = catalogProps.isEnableMappingVarbinary();
        boolean enableTimestampTz = catalogProps.isEnableMappingTimestampTz();
        if (!systemTable) {
            String dict;
            boolean appendRowLineage = getFormatVersion(table) >= 3;
            // The catalog's type-mapping flags control the Doris scalar types represented in the dictionary.
            // In particular, enable.mapping.timestamp_tz decides whether an initial default keeps its trailing
            // offset, while enable.mapping.varbinary decides the binary-like storage class. Thread both into
            // every branch so the default and current field type match BE's read.
            if (hasApplicableEqualityDeletes) {
                List<NestedField> equalityFields = schemaForPotentialEqualityDeletes(
                        table, exactScan.snapshot(), scanSchema, applicableEqualityDeleteFieldIds);
                dict = IcebergSchemaUtils.encodeEqualitySchemaEvolutionProp(
                        table, scanSchema, equalityFields, appendRowLineage,
                        enableVarbinary, enableTimestampTz);
            } else if (serverPlanned || iceHandle.hasSnapshotPin()) {
                // Server-planned residuals and equality deletes may reference unprojected columns by
                // field id without reading local manifests, so emit the full pinned schema dictionary.
                dict = IcebergSchemaUtils.encodeSchemaEvolutionProp(
                        table, scanSchema, Collections.emptyList(), appendRowLineage,
                        enableVarbinary, enableTimestampTz);
            } else if (iceHandle.isTopnLazyMaterialize()) {
                // Top-N lazy materialization (M-4): BE re-fetches the non-projected columns of the surviving
                // rows by the synthesized row-id, so the dict must span the FULL latest schema, not just the
                // pruned slots — otherwise a lazily re-fetched column on a schema-evolved table has no
                // field-id entry and the native read drops/mis-reads it. An empty requested list builds the
                // dict over every top-level column (legacy initSchemaInfoForAllColumn parity).
                dict = IcebergSchemaUtils.encodeSchemaEvolutionProp(
                        table, table.schema(), Collections.emptyList(), appendRowLineage,
                        enableVarbinary, enableTimestampTz);
            } else {
                dict = IcebergSchemaUtils.encodeSchemaEvolutionProp(
                        table, table.schema(), requestedColumnNames(columns),
                        appendRowLineage, enableVarbinary, enableTimestampTz);
            }
            props.put(SCHEMA_EVOLUTION_PROP, dict);
        } else if (isPositionDeletesSysTable(iceHandle)) {
            // The native position-delete row reader depends on the current nested-default and requiredness
            // semantics, so rolling upgrades must not route this system-table scan to an older backend.
            // Metadata-only projections never materialize `row`, so fencing those scans needlessly reduces
            // rolling-upgrade availability without preserving a reader invariant.
            if (requestsColumn(columns, "row")) {
                props.put(ScanNodePropertyKeys.REQUIRED_CURRENT_BACKEND_SEMANTICS,
                        "Current Iceberg position delete semantics");
            }
            // [D-065] narrowed: $position_deletes is the ONE system table BE reads with a NATIVE reader, so
            // the "schema rides inside the serialized FileScanTask" rationale above does not hold for it — no
            // FileScanTask is serialized on this path. The native reader resolves the `row` column through
            // params.history_schema_info: without the dict, it degrades to name matching, which
            // mis-reads a renamed column under schema evolution. Skipping the dict here would be silent wrong
            // data, so emit it.
            //
            // Built from the METADATA table (its own schema keyed by its own requested columns) — feeding the
            // BASE schema keyed off META columns is exactly what makes IcebergSchemaUtils throw "requested
            // column not found", per the comment above. The metadata table delegates properties() to the base
            // table, so the name mapping resolved inside is the base table's, matching legacy.
            //
            // appendRowLineage=false: that flag exists for the DATA-file ParquetReader's unconditional
            // children.at("_row_id") lookup; the position-delete reader opens the DELETE file, whose schema
            // carries no row-lineage columns.
            //
            // Built from the base table ALREADY resolved above, not via resolveSysTable: that helper does a
            // second loadTable and — by its own contract — carries NO auth wrap, because its only other caller
            // (planSystemTableScan) supplies one. This method has no such scope, so calling it here would fail
            // a kerberized catalog at plan time. createMetadataTableInstance is a pure local construction over
            // an already-loaded table, so this is also one fewer remote round-trip.
            Table metadataTable = MetadataTableUtils.createMetadataTableInstance(
                    table, MetadataTableType.POSITION_DELETES);
            props.put(SCHEMA_EVOLUTION_PROP, IcebergSchemaUtils.encodeSchemaEvolutionProp(
                    metadataTable, metadataTable.schema(), requestedColumnNames(columns), false,
                    enableVarbinary, enableTimestampTz));
        }
        // Pushed-predicate EXPLAIN prop (explain gap): serialize the iceberg Expression form of each pushed
        // conjunct so appendExplainInfo can re-emit the legacy `icebergPredicatePushdown=` block. Same converter
        // as buildScan (current schema + session zone) → byte-identical strings. A system table has no
        // base-spec pushdown path (its converter would key off the wrong schema), so skip it — mirroring the
        // schema-dict gate above. Absent / no convertible conjunct → no prop → no EXPLAIN line (legacy parity:
        // IcebergScanNode `if (!pushdownIcebergPredicates.isEmpty())`).
        if (!systemTable && filter.isPresent()) {
            Schema predicateSchema = iceHandle.hasSnapshotPin() ? pinnedSchema(table, iceHandle) : table.schema();
            List<Expression> pushed = IcebergPredicateConverter.forTable(
                    table, predicateSchema, resolveSessionZone(session),
                    IcebergPredicateConverter.Mode.SCAN).convert(filter.get());
            if (!pushed.isEmpty()) {
                StringBuilder sb = new StringBuilder();
                for (Expression predicate : pushed) {
                    if (sb.length() > 0) {
                        sb.append('\n');
                    }
                    sb.append(predicate);
                }
                props.put(PUSHDOWN_PREDICATES_PROP, sb.toString());
            }
        }
        // Carry the queryId for the per-scan `manifest cache:` VERBOSE line ONLY when the cache is enabled
        // (omitted otherwise -> appendExplainInfo prints no line, legacy notContains parity). Skip system tables:
        // they have no manifest-level planning path. FE-only, like PUSHDOWN_PREDICATES_PROP.
        if (!systemTable && !serverPlanned && isManifestCacheEnabled()) {
            props.put(MANIFEST_CACHE_QUERYID_PROP, session.getQueryId());
        }
        return props;
    }

    /**
     * The case-preserved names of the requested (pruned) columns — the authoritative Doris scan slots the field-id
     * dictionary keys its {@code -1} entry off (so its top-level names == the BE scan-slot names BY
     * CONSTRUCTION; CI #969249). The names come straight from the {@link IcebergColumnHandle}s
     * {@code IcebergConnectorMetadata.getColumnHandles} produced, minus the synthesized
     * {@code _file} / {@code _pos} / hidden row-id columns, which are not in the table schema. An empty list
     * (count-only scan / no column handles) makes the dictionary fall back to all top-level columns.
     */
    private static List<String> requestedColumnNames(List<ConnectorColumnHandle> columns) {
        if (columns == null || columns.isEmpty()) {
            return Collections.emptyList();
        }
        List<String> names = new ArrayList<>(columns.size());
        for (ConnectorColumnHandle column : columns) {
            String name = ((IcebergColumnHandle) column).getName();
            if (!ICEBERG_FILE_PATH_COL.equalsIgnoreCase(name)
                    && !ICEBERG_ROW_POSITION_COL.equalsIgnoreCase(name)
                    && !DORIS_ICEBERG_ROWID_COL.equalsIgnoreCase(name)) {
                names.add(name);
            }
        }
        return names;
    }

    private static boolean requestsColumn(List<ConnectorColumnHandle> columns, String requestedName) {
        if (columns == null || columns.isEmpty()) {
            return true;
        }
        for (ConnectorColumnHandle column : columns) {
            if (requestedName.equalsIgnoreCase(((IcebergColumnHandle) column).getName())) {
                return true;
            }
        }
        return false;
    }

    @VisibleForTesting
    static Set<Integer> applicableEqualityDeleteFieldIds(Table table, TableScan scan) {
        Snapshot snapshot = scan.snapshot();
        if (snapshot == null || "0".equals(snapshot.summary().get(TOTAL_EQUALITY_DELETES))) {
            return Collections.emptySet();
        }
        Set<Integer> fieldIds = new HashSet<>();
        for (ManifestFile manifest : snapshot.deleteManifests(table.io())) {
            if (!manifest.hasAddedFiles() && !manifest.hasExistingFiles()) {
                continue;
            }
            // Equality-field discovery also needs the byte-cache bypass before encryption is classified.
            try (ManifestReader<DeleteFile> reader = ManifestFiles.readDeleteManifest(
                    manifest, new IcebergScanFileIO(table.io(), () -> { }), table.specs())
                    .select(List.of("content", "equality_ids"))) {
                for (DeleteFile deleteFile : reader) {
                    if (deleteFile.content() == FileContent.EQUALITY_DELETES) {
                        fieldIds.addAll(deleteFile.equalityFieldIds());
                    }
                }
            } catch (IOException e) {
                throw new DorisConnectorException(
                        "Failed to read iceberg delete manifest " + manifest.path() + ": " + e.getMessage(), e);
            }
        }
        return fieldIds;
    }

    private Set<Integer> cachedApplicableEqualityDeleteFieldIds(Table table, TableScan scan,
            ConnectorSession session, IcebergTableHandle readHandle) {
        Snapshot snapshot = scan.snapshot();
        if (snapshot == null || "0".equals(snapshot.summary().get(TOTAL_EQUALITY_DELETES))) {
            return Collections.emptySet();
        }
        Supplier<Set<Integer>> loader = () -> {
            Semaphore permits = IcebergStatementScope.manifestReadBudget(session, manifestReadConcurrency(session));
            ConnectorTaskScheduler scheduler = manifestReadScheduler(session);
            IcebergManifestReadContext reads = new IcebergManifestReadContext(context, permits,
                    () -> scheduler != null && scheduler.isClosed(), IcebergStatementScope.readTableLeaseFactory(
                            session, readHandle.getDbName(), readHandle.getTableName()));
            try {
                return reads.read("equality-delete fields for " + table.name(),
                        () -> applicableEqualityDeleteFieldIds(table, scan));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                CancellationException cancelled = new CancellationException("Interrupted while reading delete fields");
                cancelled.initCause(e);
                throw cancelled;
            }
        };
        if (manifestCache == null) {
            return loader.get();
        }
        // Snapshot contents are immutable, so this compact projection can be shared even when the optional
        // full manifest cache is disabled; a loader failure must still escape and remain retryable.
        return manifestCache.getOrLoadEqualityDeleteFieldIds(
                table.location(), snapshot.snapshotId(), loader);
    }

    /**
     * Build a schema carrier that can resolve the field IDs referenced by live equality delete files. Reading
     * delete manifests does not enumerate data files or byte-split tasks, and retained state is bounded by the
     * number of equality keys rather than the table's entire schema history.
     *
     * <p>Schema IDs are identifiers, not a sequence: Iceberg reuses an ID when evolution returns to an earlier
     * schema, so a schema's position in the metadata list does not tell when it was last active, and the list may
     * also hold schemas committed after a time-travel or branch target. The scan snapshot's parent chain is
     * therefore searched first, so the definition active on that lineage wins; the whole metadata list, newest
     * first, is the fallback for schema-only changes and expired ancestors. The selected definition keeps its name
     * and initial default but takes the relaxations its field has in any retained schema
     * ({@link #withRetainedRelaxations}): a delete committed after a schema-only promotion or required-to-optional
     * change follows the relaxed definition even when no snapshot records it. Current fields remain first,
     * allowing a dropped/re-added name to resolve the projected field by name while a live historical equality key
     * resolves by its stable field ID.</p>
     */
    @VisibleForTesting
    static List<NestedField> schemaForPotentialEqualityDeletes(
            Table table, TableScan scan, Schema scanSchema) {
        return schemaForPotentialEqualityDeletes(
                table, scan.snapshot(), scanSchema, applicableEqualityDeleteFieldIds(table, scan));
    }

    @VisibleForTesting
    static List<NestedField> schemaForPotentialEqualityDeletes(
            Table table, Snapshot scanSnapshot, Schema scanSchema, Set<Integer> equalityFieldIds) {
        Set<Integer> missing = new HashSet<>(equalityFieldIds);
        missing.removeAll(TypeUtil.indexById(scanSchema.asStruct()).keySet());
        if (missing.isEmpty()) {
            return scanSchema.columns();
        }

        List<NestedField> fields = new ArrayList<>(scanSchema.columns());
        List<Schema> metadataSchemas = metadataSchemaHistory(table);
        // Snapshots on one lineage mostly share a schema, so each schema is indexed at most once.
        Set<Integer> lineageSchemaIds = new HashSet<>();
        for (Snapshot snapshot = scanSnapshot; snapshot != null && !missing.isEmpty();
                snapshot = snapshot.parentId() == null ? null : table.snapshot(snapshot.parentId())) {
            Integer schemaId = snapshot.schemaId();
            if (schemaId == null || !lineageSchemaIds.add(schemaId)) {
                continue;
            }
            Schema lineageSchema = table.schemas().get(schemaId);
            if (lineageSchema == null) {
                throw new IllegalStateException(
                        "Iceberg snapshot schema " + schemaId + " is absent from table metadata");
            }
            addHistoricalEqualityFields(fields, missing, lineageSchema, metadataSchemas);
        }
        for (int index = metadataSchemas.size() - 1; index >= 0 && !missing.isEmpty(); index--) {
            addHistoricalEqualityFields(fields, missing, metadataSchemas.get(index), metadataSchemas);
        }
        if (!missing.isEmpty()) {
            throw new IllegalStateException(
                    "Iceberg equality-delete fields are absent from schema history: " + missing);
        }
        return fields;
    }

    private static List<Schema> metadataSchemaHistory(Table table) {
        if (table instanceof HasTableOperations) {
            return ((HasTableOperations) table).operations().current().schemas();
        }
        return new ArrayList<>(table.schemas().values());
    }

    /**
     * A writer commits with the schema that is current at commit, so a key dropped before its delete commits loses
     * the schema-only changes made before the drop from every snapshot. Field IDs are never reused and a field
     * only relaxes compatibly, by promotion or from required to optional, so each field of the selected definition
     * takes the widest promotion of its type ({@link #widestPromotion}) and the optionality it has in any retained
     * schema; neither depends on the order of the schemas. A field required in every retained schema stays
     * required; a rebuilt field keeps its initial default in the promoted type ({@link #promotedDefault}) and drops
     * its write default, which no reader uses and whose stale value may not fit the promoted type.
     */
    private static List<NestedField> withRetainedRelaxations(List<NestedField> fields, List<Schema> schemas) {
        List<NestedField> relaxed = new ArrayList<>(fields.size());
        for (NestedField field : fields) {
            Type type = field.type();
            boolean optional = field.isOptional();
            List<Type.PrimitiveType> promotions = new ArrayList<>();
            for (Schema schema : schemas) {
                NestedField retained = schema.findField(field.fieldId());
                if (retained == null) {
                    continue;
                }
                optional |= retained.isOptional();
                if (type.isPrimitiveType() && retained.type().isPrimitiveType()
                        && isWideningPromotion(type.asPrimitiveType(), retained.type().asPrimitiveType())) {
                    promotions.add(retained.type().asPrimitiveType());
                }
            }
            if (type.isPrimitiveType()) {
                type = widestPromotion(field, promotions);
            }
            if (type.isStructType()) {
                type = Types.StructType.of(withRetainedRelaxations(type.asStructType().fields(), schemas));
            }
            relaxed.add(type.equals(field.type()) && optional == field.isOptional()
                    ? field : Types.NestedField.from(field).ofType(type).isOptional(optional)
                            .withInitialDefault(promotedDefault(field.initialDefaultLiteral(), field.type(), type))
                            .withWriteDefault((Literal<?>) null)
                            .build());
        }
        return relaxed;
    }

    /**
     * The promotion of {@code field} that every other one in {@code promotions} promotes to. Evolution moves a
     * field only along promotions, so its retained promotions form a chain unless the current schema was set back
     * to an earlier one and the field was then promoted differently: DATE to both TIMESTAMP and TIMESTAMP_NS, or
     * UNKNOWN to two unrelated types. Neither type then holds the other's values exactly, and the metadata does not
     * record which one a delete file was written in, so planning fails instead of comparing in either.
     */
    private static Type.PrimitiveType widestPromotion(NestedField field, List<Type.PrimitiveType> promotions) {
        Type.PrimitiveType widest = field.type().asPrimitiveType();
        for (Type.PrimitiveType promotion : promotions) {
            if (isWideningPromotion(widest, promotion)) {
                widest = promotion;
            }
        }
        for (Type.PrimitiveType promotion : promotions) {
            if (!isWideningPromotion(promotion, widest)) {
                throw new IllegalStateException("Iceberg equality-delete field " + field.fieldId() + " ("
                        + field.name() + ") was promoted to both " + widest + " and " + promotion
                        + " in schema history");
            }
        }
        return widest;
    }

    /**
     * {@link TypeUtil#isPromotionAllowed} plus the v3 promotions that the SDK's schema update does not implement yet
     * but the format allows: UNKNOWN to any primitive type, and DATE to an unzoned TIMESTAMP or TIMESTAMP_NS.
     */
    private static boolean isWideningPromotion(Type.PrimitiveType from, Type.PrimitiveType to) {
        if (TypeUtil.isPromotionAllowed(from, to)) {
            return true;
        }
        if (from.typeId() == Type.TypeID.UNKNOWN) {
            return true;
        }
        if (from.typeId() != Type.TypeID.DATE) {
            return false;
        }
        return to.typeId() == Type.TypeID.TIMESTAMP && !((Types.TimestampType) to).shouldAdjustToUTC()
                || to.typeId() == Type.TypeID.TIMESTAMP_NANO && !((Types.TimestampNanoType) to).shouldAdjustToUTC();
    }

    /**
     * {@code value}, the initial default of a field of type {@code from}, in the type {@code to} the field is rebuilt
     * with. NestedField casts the initial default to its type, which converts the literals of the SDK promotions,
     * but in Iceberg 1.12.0 a DATE literal converts only to DATE: a DATE default moves to midnight of its day in the
     * promoted TIMESTAMP or TIMESTAMP_NS, and a date outside that type's range throws, as the format requires.
     */
    private static Literal<?> promotedDefault(Literal<?> value, Type from, Type to) {
        if (value == null || from.typeId() != Type.TypeID.DATE || to.equals(from)) {
            return value;
        }
        return Literal.of(DateTimeUtil.microsFromTimestamp(
                DateTimeUtil.dateFromDays((Integer) value.value()).atStartOfDay())).to(to);
    }

    private static void addHistoricalEqualityFields(List<NestedField> fields, Set<Integer> missingFieldIds,
            Schema historicalSchema, List<Schema> retainedSchemas) {
        Map<Integer, NestedField> historicalFields = TypeUtil.indexById(historicalSchema.asStruct());
        Set<Integer> selectedFieldIds = new HashSet<>();
        for (Integer fieldId : missingFieldIds) {
            NestedField field = historicalFields.get(fieldId);
            if (field != null) {
                if (!field.type().isPrimitiveType()) {
                    throw new IllegalStateException(
                            "Iceberg equality-delete field " + fieldId + " must be primitive");
                }
                selectedFieldIds.add(fieldId);
            }
        }
        if (selectedFieldIds.isEmpty()) {
            return;
        }
        Schema selectedSchema = TypeUtil.select(historicalSchema, selectedFieldIds);
        mergeHistoricalEqualityFields(fields, withRetainedRelaxations(selectedSchema.columns(), retainedSchemas));
        missingFieldIds.removeAll(selectedFieldIds);
    }

    private static void mergeHistoricalEqualityFields(
            List<NestedField> fields, List<NestedField> historicalFields) {
        for (NestedField historicalField : historicalFields) {
            int currentIndex = -1;
            for (int index = 0; index < fields.size(); index++) {
                if (fields.get(index).fieldId() == historicalField.fieldId()) {
                    currentIndex = index;
                    break;
                }
            }
            if (currentIndex < 0) {
                fields.add(historicalField);
                continue;
            }
            NestedField currentField = fields.get(currentIndex);
            Type mergedType = mergeHistoricalEqualityType(currentField.type(), historicalField.type());
            if (mergedType != currentField.type()) {
                fields.set(currentIndex,
                        Types.NestedField.from(currentField).ofType(mergedType).build());
            }
        }
    }

    private static Type mergeHistoricalEqualityType(Type currentType, Type historicalType) {
        if (currentType.typeId() != historicalType.typeId()) {
            throw new IllegalStateException("Iceberg equality-delete ancestor type changed from "
                    + historicalType + " to " + currentType);
        }
        switch (currentType.typeId()) {
            case STRUCT:
                List<NestedField> mergedFields =
                        new ArrayList<>(currentType.asStructType().fields());
                mergeHistoricalEqualityFields(mergedFields, historicalType.asStructType().fields());
                return mergedFields.equals(currentType.asStructType().fields())
                        ? currentType : Types.StructType.of(mergedFields);
            case LIST:
                Types.ListType currentList = currentType.asListType();
                Types.ListType historicalList = historicalType.asListType();
                if (currentList.elementId() != historicalList.elementId()) {
                    throw new IllegalStateException(
                            "Iceberg equality-delete list element field ID changed");
                }
                Type mergedElement = mergeHistoricalEqualityType(
                        currentList.elementType(), historicalList.elementType());
                if (mergedElement == currentList.elementType()) {
                    return currentType;
                }
                return currentList.isElementOptional()
                        ? Types.ListType.ofOptional(currentList.elementId(), mergedElement)
                        : Types.ListType.ofRequired(currentList.elementId(), mergedElement);
            case MAP:
                Types.MapType currentMap = currentType.asMapType();
                Types.MapType historicalMap = historicalType.asMapType();
                if (currentMap.keyId() != historicalMap.keyId()
                        || currentMap.valueId() != historicalMap.valueId()) {
                    throw new IllegalStateException(
                            "Iceberg equality-delete map field IDs changed");
                }
                Type mergedKey = mergeHistoricalEqualityType(
                        currentMap.keyType(), historicalMap.keyType());
                Type mergedValue = mergeHistoricalEqualityType(
                        currentMap.valueType(), historicalMap.valueType());
                if (mergedKey == currentMap.keyType() && mergedValue == currentMap.valueType()) {
                    return currentType;
                }
                return currentMap.isValueOptional()
                        ? Types.MapType.ofOptional(currentMap.keyId(), currentMap.valueId(),
                                mergedKey, mergedValue)
                        : Types.MapType.ofRequired(currentMap.keyId(), currentMap.valueId(),
                                mergedKey, mergedValue);
            default:
                if (!currentType.equals(historicalType)) {
                    throw new IllegalStateException("Iceberg equality-delete field type changed from "
                            + historicalType + " to " + currentType);
                }
                return currentType;
        }
    }

    private static boolean requiresCurrentScanSemantics(
            Table table, TableScan scan, Schema scanSchema, List<ConnectorColumnHandle> columns,
            boolean hasApplicableEqualityDeletes,
            Optional<Map<Integer, List<String>>> nameMapping) {
        if (requiresMetadataColumns(columns)) {
            return true;
        }
        if (hasApplicableEqualityDeletes) {
            return true;
        }
        Set<Integer> projectedFieldIds = projectedFieldIds(scanSchema, columns);
        Set<Integer> topLevelFieldIds = new HashSet<>();
        for (NestedField field : scanSchema.columns()) {
            topLevelFieldIds.add(field.fieldId());
        }
        Map<Integer, NestedField> fields = TypeUtil.indexById(scanSchema.asStruct());
        for (Integer fieldId : projectedFieldIds) {
            NestedField field = fields.get(fieldId);
            if (field != null && field.initialDefault() != null
                    && (!topLevelFieldIds.contains(fieldId) || field.type().isNestedType())) {
                return true;
            }
        }
        if (hasProjectedNameAliasCollision(scanSchema, projectedFieldIds, nameMapping)) {
            return true;
        }
        return selectedHistoryRequiresMissingRequiredFieldRejection(
                table, scanSchema, projectedFieldIds, scan.snapshot());
    }

    @VisibleForTesting
    static Set<Integer> projectedFieldIds(
            Schema scanSchema, List<ConnectorColumnHandle> columns) {
        Set<Integer> projected = new HashSet<>();
        if (columns == null || columns.isEmpty()) {
            projected.addAll(TypeUtil.indexById(scanSchema.asStruct()).keySet());
            return projected;
        }
        Map<Integer, NestedField> fieldsById = TypeUtil.indexById(scanSchema.asStruct());
        for (ConnectorColumnHandle column : columns) {
            IcebergColumnHandle icebergColumn = (IcebergColumnHandle) column;
            NestedField field = scanSchema.findField(icebergColumn.getFieldId());
            if (field == null) {
                continue;
            }
            if (icebergColumn.hasProjectedFieldIds()) {
                Set<Integer> scopedFieldIds = icebergColumn.getProjectedFieldIds();
                Set<Integer> selectableFieldIds = fieldAndDescendantIds(field);
                for (Integer scopedFieldId : scopedFieldIds) {
                    NestedField scopedField = fieldsById.get(scopedFieldId);
                    if (scopedField == null || !selectableFieldIds.contains(scopedFieldId)) {
                        throw new IllegalStateException("Projected Iceberg field ID " + scopedFieldId
                                + " does not belong to top-level field " + field.fieldId());
                    }
                    projected.add(scopedFieldId);
                    if (scopedField.type().isNestedType()) {
                        Set<Integer> descendants = fieldAndDescendantIds(scopedField);
                        descendants.remove(scopedField.fieldId());
                        if (Collections.disjoint(scopedFieldIds, descendants)) {
                            // The access path terminates at this complex field, so the entire subtree is
                            // projected. An ancestor with a selected descendant must remain scoped instead.
                            projected.addAll(descendants);
                        }
                    }
                }
                continue;
            }
            projected.addAll(fieldAndDescendantIds(field));
        }
        return projected;
    }

    private static Set<Integer> fieldAndDescendantIds(NestedField field) {
        // TypeUtil.getProjectedIds deliberately omits list/map-typed fields when their element/value is
        // nested. Doris access paths retain those field IDs, so use Iceberg's complete ID index for scoping.
        return new HashSet<>(TypeUtil.indexById(Types.StructType.of(field)).keySet());
    }

    @VisibleForTesting
    static boolean selectedHistoryRequiresMissingRequiredFieldRejection(
            Table table, Schema scanSchema, Set<Integer> projectedFieldIds,
            Snapshot selectedSnapshot) {
        if (!schemaHistoryRequiresMissingRequiredFieldRejection(
                scanSchema, projectedFieldIds, table.schemas().values())) {
            return false;
        }
        // Snapshot schema IDs are optional and proving ancestry is O(snapshot count). Once schema history
        // exposes a requiredness hazard, conservatively fence every non-empty selected snapshot.
        return selectedSnapshot != null;
    }

    private static boolean schemaHistoryRequiresMissingRequiredFieldRejection(
            Schema scanSchema, Set<Integer> projectedFieldIds,
            Iterable<Schema> historicalSchemas) {
        Map<Integer, NestedField> currentFields = TypeUtil.indexById(scanSchema.asStruct());
        Map<Integer, Integer> parentById = TypeUtil.indexParents(scanSchema.asStruct());
        Set<Integer> collectionWrapperIds = new HashSet<>();
        collectCollectionWrapperFieldIds(scanSchema.asStruct(), collectionWrapperIds);
        for (Schema historicalSchema : historicalSchemas) {
            Map<Integer, NestedField> historicalFields =
                    TypeUtil.indexById(historicalSchema.asStruct());
            for (Integer fieldId : projectedFieldIds) {
                NestedField field = currentFields.get(fieldId);
                if (field == null || collectionWrapperIds.contains(fieldId)
                        || field.initialDefault() != null || field.isOptional()) {
                    continue;
                }
                NestedField historicalField = historicalFields.get(fieldId);
                if (historicalField != null) {
                    if (historicalField.isOptional()) {
                        return true;
                    }
                    continue;
                }
                NestedField highestMissing = field;
                Integer parentId = parentById.get(fieldId);
                while (parentId != null && !historicalFields.containsKey(parentId)) {
                    highestMissing = Objects.requireNonNull(currentFields.get(parentId),
                            "Iceberg parent field " + parentId + " is absent from scan schema");
                    parentId = parentById.get(parentId);
                }
                if (!collectionWrapperIds.contains(highestMissing.fieldId())
                        && highestMissing.isRequired()
                        && highestMissing.initialDefault() == null) {
                    return true;
                }
            }
        }
        return false;
    }

    private static void collectCollectionWrapperFieldIds(Type type, Set<Integer> result) {
        switch (type.typeId()) {
            case STRUCT:
                for (NestedField field : type.asStructType().fields()) {
                    collectCollectionWrapperFieldIds(field.type(), result);
                }
                break;
            case LIST:
                result.add(type.asListType().elementId());
                collectCollectionWrapperFieldIds(type.asListType().elementType(), result);
                break;
            case MAP:
                result.add(type.asMapType().keyId());
                result.add(type.asMapType().valueId());
                collectCollectionWrapperFieldIds(type.asMapType().keyType(), result);
                collectCollectionWrapperFieldIds(type.asMapType().valueType(), result);
                break;
            default:
                break;
        }
    }

    private static boolean hasProjectedNameAliasCollision(
            Schema schema, Set<Integer> projectedFieldIds,
            Optional<Map<Integer, List<String>>> nameMapping) {
        if (!nameMapping.isPresent()) {
            return false;
        }
        Set<Integer> collisions = new HashSet<>();
        collectNameAliasCollisions(schema.asStruct(), nameMapping.get(), collisions);
        collisions.retainAll(projectedFieldIds);
        return !collisions.isEmpty();
    }

    private static void collectNameAliasCollisions(
            Type type, Map<Integer, List<String>> nameMapping, Set<Integer> collisions) {
        switch (type.typeId()) {
            case STRUCT:
                List<NestedField> fields = type.asStructType().fields();
                for (NestedField field : fields) {
                    for (String alias : nameMapping.getOrDefault(
                            field.fieldId(), Collections.emptyList())) {
                        for (NestedField sibling : fields) {
                            if (sibling.fieldId() != field.fieldId()
                                    && sibling.name().equalsIgnoreCase(alias)) {
                                collisions.add(field.fieldId());
                                collisions.add(sibling.fieldId());
                            }
                        }
                    }
                    collectNameAliasCollisions(field.type(), nameMapping, collisions);
                }
                break;
            case LIST:
                collectNameAliasCollisions(type.asListType().elementType(), nameMapping, collisions);
                break;
            case MAP:
                collectNameAliasCollisions(type.asMapType().keyType(), nameMapping, collisions);
                collectNameAliasCollisions(type.asMapType().valueType(), nameMapping, collisions);
                break;
            default:
                break;
        }
    }

    /**
     * Apply the scan-level field-id schema dictionary (T06) built in {@link #getScanNodeProperties} to the real
     * {@link TFileScanRangeParams} (the same props map is round-tripped by the generic
     * {@code PluginDrivenScanNode}). Delegates to {@link IcebergSchemaUtils#applySchemaEvolution}, which fails
     * loud on a decode error (the prop is produced by us — silently dropping it would re-introduce the silent
     * wrong-rows BLOCKER on schema-evolved native reads).
     */
    @Override
    public void populateScanLevelParams(TFileScanRangeParams params, Map<String, String> nodeProperties) {
        // #65784: advertise v2 iceberg scan semantics for every iceberg scan this connector plans (data AND
        // system tables), mirroring legacy IcebergScanNode.createScanRangeLocations ->
        // enableCurrentIcebergScanSemantics(). BE reads it via supports_iceberg_scan_semantics_v2 to opt into
        // authoritative name mapping + recursive logical initial-default materialization.
        params.setIcebergScanSemanticsVersion(ICEBERG_SCAN_SEMANTICS_VERSION);
        IcebergSchemaUtils.applySchemaEvolution(params, nodeProperties.get(SCHEMA_EVOLUTION_PROP));
    }

    @Override
    public void appendExplainInfo(StringBuilder output, String prefix, Map<String, String> nodeProperties) {
        if ("server".equals(nodeProperties.get(SERVER_PLANNING_MODE_PROP))) {
            output.append(prefix).append("scanPlanningMode=server\n");
        }
        // Per-scan manifest cache stats (VERBOSE only — the generic node calls this at VERBOSE). Emitted iff the
        // FE-only queryId prop is present (i.e. the cache is enabled), draining THIS scan's tally from the shared
        // per-catalog cache. Rendered BEFORE the pushdown block AND its early-return below, so a cache-enabled
        // scan with no pushed predicate still prints the line — legacy IcebergScanNode emitted it independently
        // of the `icebergPredicatePushdown=` block.
        String manifestCacheQueryId = nodeProperties.get(MANIFEST_CACHE_QUERYID_PROP);
        if (manifestCacheQueryId != null && manifestCache != null) {
            long[] stats = manifestCache.takeStats(manifestCacheQueryId);
            output.append(prefix).append("manifest cache: hits=").append(stats[0])
                    .append(", misses=").append(stats[1])
                    .append(", failures=").append(stats[2]).append("\n");
        }
        String encoded = nodeProperties.get(PUSHDOWN_PREDICATES_PROP);
        if (encoded == null || encoded.isEmpty()) {
            return;
        }
        StringBuilder sb = new StringBuilder();
        for (String predicate : encoded.split("\n")) {
            sb.append(prefix).append(prefix).append(predicate).append("\n");
        }
        output.append(String.format("%sicebergPredicatePushdown=\n%s\n", prefix, sb));
    }

    /**
     * Read back the delete-file paths carried by one range's {@code iceberg_params}, for the VERBOSE
     * per-backend EXPLAIN block ({@code deleteFileNum}/{@code deleteSplitNum}). Verbatim port of legacy
     * {@code IcebergScanNode.getDeleteFiles} (and the shape of paimon's {@code getDeleteFiles}): every
     * delete file's path, including equality deletes (the equality-vs-non-equality split legacy keeps in
     * {@code deleteFilesByReferencedDataFile} is only for the write/rewrite path, not this count). Returns
     * empty when the range carries no iceberg params or no delete files (v1 / no-delete table).
     */
    @Override
    public List<String> getDeleteFiles(TTableFormatFileDesc tableFormatParams) {
        List<String> deleteFiles = new ArrayList<>();
        if (tableFormatParams == null || !tableFormatParams.isSetIcebergParams()) {
            return deleteFiles;
        }
        TIcebergFileDesc icebergParams = tableFormatParams.getIcebergParams();
        if (icebergParams == null || !icebergParams.isSetDeleteFiles()) {
            return deleteFiles;
        }
        List<TIcebergDeleteFileDesc> icebergDeleteFiles = icebergParams.getDeleteFiles();
        if (icebergDeleteFiles == null) {
            return deleteFiles;
        }
        for (TIcebergDeleteFileDesc deleteFile : icebergDeleteFiles) {
            if (deleteFile != null && deleteFile.isSetPath()) {
                deleteFiles.add(deleteFile.getPath());
            }
        }
        return deleteFiles;
    }

    /**
     * Reads the real table format version, mirroring legacy {@code IcebergUtils.getFormatVersion} (and the
     * connector's {@code IcebergConnectorMetadata.getFormatVersion}): from a {@link BaseTable}'s current
     * metadata when available, else the {@code format-version} table property, defaulting to 2.
     */
    private static int getFormatVersion(Table table) {
        int formatVersion = 2;
        if (table instanceof IcebergServerPlannedReadView) {
            return ((IcebergServerPlannedReadView) table).formatVersion();
        }
        if (table instanceof BaseTable) {
            formatVersion = ((BaseTable) table).operations().current().formatVersion();
        } else if (table != null && table.properties() != null) {
            String version = table.properties().get(TableProperties.FORMAT_VERSION);
            if (version != null) {
                try {
                    formatVersion = Integer.parseInt(version);
                } catch (NumberFormatException ignored) {
                    // keep the default
                }
            }
        }
        return formatVersion;
    }

    /**
     * The byte-offset-split {@link FileScanTask}s of one scan plus the scan-level weight denominator (legacy
     * {@code IcebergScanNode.targetSplitSize}). The denominator is threaded into each normal data-file range's
     * {@link IcebergScanRange#getTargetSplitSize()} so {@code FederationBackendPolicy} schedules splits by byte
     * size, not uniformly by count (M-2). Immutable holder (provider may be reused → no mutable field);
     * {@link #close()} closes the underlying iterable so {@code planScanInternal}'s try-with-resources frees it.
     */
    private static final class SplitPlan implements Closeable {
        private final CloseableIterable<FileScanTask> tasks;
        private final long targetSplitSize;
        private final long coarseSplitSize;

        SplitPlan(CloseableIterable<FileScanTask> tasks, long targetSplitSize, long coarseSplitSize) {
            this.tasks = tasks;
            this.targetSplitSize = targetSplitSize;
            this.coarseSplitSize = coarseSplitSize;
        }

        @Override
        public void close() throws IOException {
            tasks.close();
        }
    }

    /**
     * Enumerate + byte-offset-split the data files of a built scan via the iceberg SDK
     * {@code TableScanUtil.splitFiles} (the legacy {@code IcebergScanNode.splitFiles} algorithm — NOT fe-core
     * {@code FileSplitter}). A positive {@code file_split_size} session var forces that granularity directly;
     * otherwise the tasks are materialized once and split at the {@link #determineTargetFileSplitSize}
     * heuristic. Batch mode is deferred (paimon parity). Returns the split tasks plus the weight denominator
     * (M-2): the forced {@code file_split_size} (that path slices to it) or the heuristic {@code targetSplitSize}
     * (legacy {@code IcebergScanNode.targetSplitSize}, the same value used to slice — legacy reuses it for both).
     */
    static long selectFeSplitSize(FileScanTask task, long fallbackSize, long coarseSize) {
        // Avro walks prefix blocks at every range start, including scans with row deletes.
        if (task.file().format() == FileFormat.AVRO) {
            return AvroFileSplitSize.bounded(task.length(), fallbackSize);
        }
        return canUseCoarseSplit(task, coarseSize) ? coarseSize : fallbackSize;
    }

    private static boolean canUseCoarseSplit(FileScanTask task, long coarseSize) {
        FileFormat format = task.file().format();
        return coarseSize > 0 && (format == FileFormat.PARQUET || format == FileFormat.ORC)
                && task.deletes().isEmpty();
    }

    private static CloseableIterable<FileScanTask> splitFileTasks(
            CloseableIterable<FileScanTask> tasks, long fallbackSize, long coarseSize) {
        Preconditions.checkArgument(fallbackSize > 0, "Split size must be positive: %s", fallbackSize);
        // Preserve the SDK iterable's lazy enumeration and close ownership while selecting per file.
        Iterable<FileScanTask> splits = FluentIterable.from(tasks)
                .transformAndConcat(task -> splitFileTask(task, fallbackSize, coarseSize));
        return CloseableIterable.combine(splits, tasks);
    }

    private static Iterable<FileScanTask> splitFileTask(FileScanTask task, long fallbackSize, long coarseSize) {
        DataFile file = task.file();
        // Iceberg's offset-aware splitter ignores targetSize and emits every stored
        // offset. Keep such Avro files whole rather than rewalking their prefix per block.
        if (hasExcessAvroOffsets(file)) {
            return Collections.singletonList(task);
        }
        // The BE keeps a single reader for encrypted Parquet, so preserve its SDK splits.
        if (canUseCoarseSplit(task, coarseSize) && task.start() == 0
                && task.length() == file.fileSizeInBytes() && task.length() <= coarseSize
                && (file.format() != FileFormat.PARQUET || file.keyMetadata() == null)) {
            // The SDK ignores the target size when offsets are stored in the file metadata.
            // Keep the whole file so the BE can coalesce adjacent physical granules.
            return Collections.singletonList(task);
        }
        return task.split(selectFeSplitSize(task, fallbackSize, coarseSize));
    }

    private static boolean hasExcessAvroOffsets(ContentFile<?> file) {
        // Both SDK splitters ignore target size when stored offsets are present.
        return file.format() == FileFormat.AVRO && file.splitOffsets() != null
                && file.splitOffsets().size() > AvroFileSplitSize.MAX_SPLITS;
    }

    private SplitPlan splitFiles(TableScan scan, ConnectorSession session, long coarseSplitSize) {
        long fileSplitSize = sessionLong(session, FILE_SPLIT_SIZE, 0L);
        if (fileSplitSize > 0) {
            // This remains the fallback granularity and weight denominator for ineligible files.
            // Eligible files select the dedicated coarse target for both splitting and weighting.
            return new SplitPlan(splitFileTasks(scan.planFiles(), fileSplitSize, coarseSplitSize),
                    fileSplitSize, coarseSplitSize);
        }
        List<FileScanTask> fileScanTasks = new ArrayList<>();
        try (CloseableIterable<FileScanTask> planned = scan.planFiles()) {
            for (FileScanTask task : planned) {
                fileScanTasks.add(task);
            }
        } catch (IOException e) {
            throw new RuntimeException("Failed to materialize iceberg file scan tasks, error message is:"
                    + e.getMessage(), e);
        }
        long targetSplitSize = determineTargetFileSplitSize(fileScanTasks, session);
        // Apply the non-batch count bound after choosing the dedicated target. Otherwise a
        // 2 GiB file with max_file_split_num=1 would still produce four 512 MiB FE ranges.
        long boundedCoarseSize = coarseSplitSize > 0
                ? determineTargetFileSplitSize(fileScanTasks, session, coarseSplitSize) : coarseSplitSize;
        return new SplitPlan(
                splitFileTasks(CloseableIterable.withNoopClose(fileScanTasks), targetSplitSize, boundedCoarseSize),
                targetSplitSize, boundedCoarseSize);
    }

    /**
     * Gate between the two file-enumeration paths (port of legacy {@code IcebergScanNode.planFileScanTask}). By
     * default ({@code meta.cache.iceberg.manifest.enable} off) and whenever no manifest cache is wired, this is
     * the iceberg SDK {@code splitFiles} path — byte-identical to T02. When the manifest cache is enabled it
     * re-plans at the manifest level so the per-manifest data/delete reads hit {@link IcebergManifestCache};
     * any failure falls back to {@code splitFiles} (legacy parity), so a cache bug can never break a query.
     */
    private SplitPlan planFileScanTask(TableScan scan, ConnectorSession session, Table table,
            Optional<ConnectorExpression> filter,
            IcebergTableHandle readHandle, long coarseSplitSize) {
        if (!isManifestCacheEnabled()) {
            return splitFiles(scan, session, coarseSplitSize);
        }
        try {
            return planFileScanTaskWithManifestCache(scan, session, table, filter, readHandle, coarseSplitSize);
        } catch (CancellationException e) {
            // A stopped query must not restart file planning through the SDK fallback.
            throw e;
        } catch (Exception e) {
            requireActiveManifestScheduler(session);
            LOG.warn("Iceberg plan with manifest cache failed, falling back to SDK scan: {}", e.getMessage(), e);
            // Mirror the legacy manifestCacheFailures bump so VERBOSE EXPLAIN can report the fallback.
            manifestCache.recordFailure(session.getQueryId());
            return splitFiles(scan, session, coarseSplitSize);
        }
    }

    /**
     * Synchronous (below-batch-threshold) manifest-cache planning: materialize the shared lazy
     * {@link #manifestFileScanTasks} enumeration into a list, because {@link #determineTargetFileSplitSize}
     * (the per-table heuristic that gives small tables good BE parallelism) needs the whole task list. Byte
     * identical to the pre-PERF-04 body; the streaming ({@link #streamSplits}) and COUNT(*)
     * ({@link #planCountPushdown}) paths consume the same enumeration LAZILY instead (bounded FE heap). Uses the
     * stats-tallying cache overload — this path runs on the single planning thread. The predicate / metrics /
     * schema use the table's CURRENT schema (legacy parity).
     */
    private SplitPlan planFileScanTaskWithManifestCache(TableScan scan,
            ConnectorSession session, Table table, Optional<ConnectorExpression> filter,
            IcebergTableHandle readHandle, long coarseSplitSize) throws IOException {
        // Null-safe queryId (offline tests pass a null session): a null id selects the no-stats cache overload,
        // matching the pre-PERF-04 body, which read scan.snapshot() and returned early for an empty table BEFORE
        // ever calling session.getQueryId().
        String statsQueryId = session != null ? session.getQueryId() : null;
        List<FileScanTask> tasks = new ArrayList<>();
        try (CloseableIterable<FileScanTask> whole =
                manifestFileScanTasks(scan, session, table, filter, statsQueryId, readHandle)) {
            for (FileScanTask task : whole) {
                tasks.add(task);
            }
        }
        long targetSplitSize = determineTargetFileSplitSize(tasks, session);
        long boundedCoarseSize = coarseSplitSize > 0
                ? determineTargetFileSplitSize(tasks, session, coarseSplitSize) : coarseSplitSize;
        return new SplitPlan(
                splitFileTasks(CloseableIterable.withNoopClose(tasks), targetSplitSize, boundedCoarseSize),
                targetSplitSize, boundedCoarseSize);
    }

    /**
     * Shared manifest-level enumeration. Build the complete delete index before delivering data tasks, then
     * read matching data manifests through the bounded prefetcher and prune individual files lazily. Caching
     * only changes lookup/load functions; disabled caches retain results solely within the current window.
     * {@code statsQueryId} is nullable and records accesses only when caching is enabled.
     */
    private CloseableIterable<FileScanTask> manifestFileScanTasks(TableScan scan,
            ConnectorSession session, Table table, Optional<ConnectorExpression> filter, String statsQueryId,
            IcebergTableHandle readHandle) {
        return manifestFileScanTasks(scan, session, table, filter, statsQueryId,
                new ManifestReadControl(true), readHandle);
    }

    private CloseableIterable<FileScanTask> manifestFileScanTasks(TableScan scan,
            ConnectorSession session, Table table, Optional<ConnectorExpression> filter, String statsQueryId,
            ManifestReadControl readControl, IcebergTableHandle readHandle) {
        return manifestFileScanTasks(scan, session, table, filter, statsQueryId, readControl, readHandle,
                new ConnectorScanContext());
    }

    private CloseableIterable<FileScanTask> manifestFileScanTasks(TableScan scan,
            ConnectorSession session, Table table, Optional<ConnectorExpression> filter, String statsQueryId,
            ManifestReadControl readControl, IcebergTableHandle readHandle, ConnectorScanContext scanContext) {
        return manifestFileScanTasks(scan, session, table, filter, statsQueryId, readControl,
                readHandle, scanContext, null);
    }

    private CloseableIterable<FileScanTask> manifestFileScanTasks(TableScan scan,
            ConnectorSession session, Table table, Optional<ConnectorExpression> filter, String statsQueryId,
            ManifestReadControl readControl, IcebergTableHandle readHandle, ConnectorScanContext scanContext,
            ScanMetrics scanMetrics) {
        scanContext.checkCancelled();
        ConnectorTaskScheduler scheduler = requireActiveManifestScheduler(session);
        // Cache policy only selects how immutable contents are obtained. Admission, completion order,
        // cancellation and the retained-result window are identical with and without a cache.
        Snapshot snapshot = scan.snapshot();
        if (snapshot == null) {
            return CloseableIterable.withNoopClose(Collections.emptyList());
        }
        List<ManifestFile> data = snapshot.dataManifests(table.io());
        List<ManifestFile> deletes = snapshot.deleteManifests(table.io());
        if (scanMetrics != null) {
            scanMetrics.totalDataManifests().increment(data.size());
            scanMetrics.totalDeleteManifests().increment(deletes.size());
        }
        boolean cacheEnabled = isManifestCacheEnabled();
        Schema scanSchema = scan.schema();
        Expression filterExpr = combineFilter(filter, table, scanSchema, session);
        Map<Integer, PartitionSpec> specsById = SchemaAwareDataTableScan.specsFor(scan);
        boolean caseSensitive = true;

        Map<Integer, ResidualEvaluator> residualEvaluators = new HashMap<>();
        specsById.forEach((id, spec) -> residualEvaluators.put(id,
                ResidualEvaluator.of(spec, filterExpr, caseSensitive)));
        InclusiveMetricsEvaluator metricsEvaluator =
                new InclusiveMetricsEvaluator(scanSchema, filterExpr, caseSensitive);
        String schemaJson = SchemaParser.toJson(scanSchema);

        Function<ManifestFile, IcebergManifestLoader.ReadFilter> filters = manifest -> {
            PartitionSpec spec = specsById.get(manifest.partitionSpecId());
            // Evaluators and the lazy type adapter belong to one loading worker, never to a shared cache.
            InclusiveMetricsEvaluator metrics = new InclusiveMetricsEvaluator(scanSchema, filterExpr, caseSensitive);
            ResidualEvaluator residual = ResidualEvaluator.of(spec, filterExpr, caseSensitive);
            Predicate<ContentFile<?>> predicate = file -> matchesFileFilter(file, metrics, residual);
            return new IcebergManifestLoader.ReadFilter(spec, predicate, () -> {
                if (scanMetrics != null) {
                    if (manifest.content() == ManifestContent.DATA) {
                        scanMetrics.skippedDataFiles().increment();
                    } else {
                        scanMetrics.skippedDeleteFiles().increment();
                    }
                }
            });
        };

        // Every scan in this statement shares admission, including eager delete-manifest reads.
        int concurrency = manifestReadConcurrency(session);
        Semaphore readPermits = IcebergStatementScope.manifestReadBudget(session, concurrency);
        IcebergManifestReader reader = cacheEnabled ? IcebergStatementScope.manifestReader(session,
                readHandle.getDbName(), readHandle.getTableName(), manifestCache, table, statsQueryId) : null;
        boolean statementOwned = session != null && session.getStatementScope() != ConnectorStatementScope.NONE;
        Supplier<AutoCloseable> retainLoadOwner = cacheEnabled ? reader::retain
                : IcebergStatementScope.readTableLeaseFactory(session,
                        readHandle.getDbName(), readHandle.getTableName());
        Function<ManifestFile, ManifestCacheValue> cached = cacheEnabled
                ? manifest -> reader.cachedOnly(manifest, statsQueryId) : manifest -> null;
        Function<ManifestFile, ManifestCacheValue> deleteLoader = cacheEnabled
                ? manifest -> reader.read(manifest, statsQueryId)
                : IcebergManifestLoader.uncachedLoader(table, null, filters, scanContext::checkCancelled);
        Function<ManifestFile, CompletionStage<ManifestCacheValue>> sharedDeleteLoader = cacheEnabled
                ? manifest -> reader.readFuture(manifest, statsQueryId)
                : manifest -> CompletableFuture.completedFuture(deleteLoader.apply(manifest));
        try {
            // Build the complete index before delivering data. Both manifest kinds use the same inclusive
            // row-to-partition projection and bounded loader; delete loading does not require BE demand.
            List<DeleteFile> deleteFiles = new ArrayList<>();
            Set<Integer> equalityFields = new HashSet<>();
            if (!deletes.isEmpty()) {
                CloseableIterable<ManifestFile> matchingDeletes = getMatchingManifest(deletes, specsById, filterExpr,
                        scanContext::checkCancelled, scanMetrics, true);
                try (IcebergManifestPrefetcher prefetcher = new IcebergManifestPrefetcher(
                        matchingDeletes.iterator(), concurrency, cached, deleteLoader, context, readPermits, () -> true,
                        scheduler, sharedDeleteLoader, retainLoadOwner, false)) {
                    scanContext.whenCancelled(prefetcher::cancel);
                    while (prefetcher.hasNext()) {
                        IcebergManifestPrefetcher.LoadedManifest loaded = prefetcher.next();
                        scanContext.checkCancelled();
                        int specId = loaded.manifest.partitionSpecId();
                        ResidualEvaluator residual = residualEvaluators.get(specId);
                        // Manifest summaries only reject whole manifests. Match the SDK's per-file row and
                        // partition pruning before indexing, after type adaptation, without changing cached values.
                        for (DeleteFile file : loaded.files.forScan(specsById.get(specId)).getDeleteFiles()) {
                            scanContext.checkCancelled();
                            if (!cacheEnabled || matchesFileFilter(file, metricsEvaluator, residual)) {
                                deleteFiles.add(cacheEnabled ? IcebergManifestLoader.copyDeleteForIndex(file) : file);
                                if (!cacheEnabled && file.content() == FileContent.EQUALITY_DELETES) {
                                    equalityFields.addAll(file.equalityFieldIds());
                                }
                            } else if (scanMetrics != null) {
                                scanMetrics.skippedDeleteFiles().increment();
                            }
                        }
                    }
                } catch (IOException e) {
                    throw new RuntimeException("Failed to close Iceberg delete manifests", e);
                }
            }
            DeleteFileIndex deleteIndex = DeleteFileIndex.builderFor(deleteFiles)
                    .resolveFilePaths(table.io())
                    .schemasById(table.schemas())
                    .specsById(specsById)
                    .caseSensitive(caseSensitive)
                    .scanMetrics(scanMetrics == null ? ScanMetrics.noop() : scanMetrics)
                    .build();

            // Read statistics for predicates, retain requested/equality-key statistics in the window, then
            // discard internal equality-key maps only after delete association. Shared cached values stay complete.
            Set<Integer> requiredStats = deleteIndex.hasEqualityDeletes() ? equalityFields : Collections.emptySet();
            boolean hasPredicate = filterExpr != Expressions.alwaysTrue();
            SchemaAwareDataTableScan.DataFileProjection dataProjection = cacheEnabled ? null
                    : SchemaAwareDataTableScan.dataFileProjection(scan, requiredStats, hasPredicate);
            Function<ManifestFile, ManifestCacheValue> loader = cacheEnabled ? deleteLoader
                    : IcebergManifestLoader.uncachedLoader(table, dataProjection.manifestColumns(), filters,
                            dataProjection::copyForManifest, scanContext::checkCancelled);
            Function<ManifestFile, CompletionStage<ManifestCacheValue>> sharedLoader = cacheEnabled ? sharedDeleteLoader
                    : manifest -> CompletableFuture.completedFuture(loader.apply(manifest));

            scanContext.checkCancelled();
            CloseableIterable<ManifestFile> matching =
                    getMatchingManifest(data, specsById, filterExpr, scanContext::checkCancelled, scanMetrics, false);
            CloseableIterable<ManifestFile> dataManifests = CloseableIterable.filter(matching,
                    manifest -> manifest.content() == ManifestContent.DATA
                            && specsById.containsKey(manifest.partitionSpecId())
                            && residualEvaluators.containsKey(manifest.partitionSpecId()));
            return new CloseableIterable<FileScanTask>() {
                private ManifestFileScanTaskIterator iterator;
                private boolean closed;

                @Override
                public synchronized CloseableIterator<FileScanTask> iterator() {
                    if (closed) {
                        throw new CancellationException("Iceberg manifest source is closed");
                    }
                    if (iterator != null) {
                        throw new IllegalStateException("Iceberg manifest source is single-pass");
                    }
                    IcebergManifestPrefetcher prefetcher = new IcebergManifestPrefetcher(
                            dataManifests.iterator(), concurrency,
                            cached, loader, context, readPermits, readControl::allowPrefetch, scheduler,
                            sharedLoader, retainLoadOwner);
                    scanContext.whenCancelled(prefetcher::cancel);
                    scanContext.checkCancelled();
                    iterator = new ManifestFileScanTaskIterator(prefetcher, specsById,
                            residualEvaluators, metricsEvaluator, deleteIndex, schemaJson,
                            scanContext::checkCancelled, scanMetrics, cacheEnabled, dataProjection);
                    return iterator;
                }

                @Override
                public void close() throws IOException {
                    ManifestFileScanTaskIterator active;
                    synchronized (this) {
                        if (closed) {
                            return;
                        }
                        closed = true;
                        active = iterator;
                    }
                    try {
                        if (active != null) {
                            active.close();
                        }
                    } finally {
                        try {
                            dataManifests.close();
                        } finally {
                            if (cacheEnabled && !statementOwned) {
                                reader.close();
                            }
                        }
                    }
                }
            };
        } catch (RuntimeException | Error failure) {
            if (cacheEnabled && !statementOwned) {
                try {
                    reader.close();
                } catch (RuntimeException cleanupFailure) {
                    failure.addSuppressed(cleanupFailure);
                }
            }
            throw failure;
        }
    }

    private static boolean matchesFileFilter(ContentFile<?> file, InclusiveMetricsEvaluator metrics,
            ResidualEvaluator residual) {
        return metrics.eval(file) && !residual.residualFor(file.partition()).equals(Expressions.alwaysFalse());
    }

    private static int manifestReadConcurrency(ConnectorSession session) {
        int concurrency = (int) sessionLong(session, "iceberg_manifest_load_concurrency", 8);
        if (concurrency < 1 || concurrency > 64) {
            throw new IllegalArgumentException("iceberg_manifest_load_concurrency must be between 1 and 64");
        }
        return concurrency;
    }

    private ConnectorTaskScheduler manifestReadScheduler(ConnectorSession session) {
        // Offline callers have no query lifetime or task groups, including empty-table planning.
        if (session == null) {
            return null;
        }
        return context == null ? session.getTaskScheduler(ConnectorTaskScheduler.Stage.METADATA)
                : context.getMetadataTaskScheduler(session);
    }

    private ConnectorTaskScheduler requireActiveManifestScheduler(ConnectorSession session) {
        ConnectorTaskScheduler scheduler = manifestReadScheduler(session);
        if (scheduler != null && scheduler.isClosed()) {
            throw new CancellationException("Iceberg query task group is closed");
        }
        return scheduler;
    }

    /**
     * Lazy flat-map iterator behind {@link #manifestFileScanTasks}: walks the matching data manifests, reads
     * each through the selected loader on demand, and yields the surviving (metrics + residual pruned)
     * {@link BaseFileScanTask}s one file at a time so the consumer never holds the whole table's task list. Not
     * thread-safe: single-pass, driven by ONE consumer (the sync materialize loop, the streaming pump, or the
     * COUNT file validation). {@code schemaJson}/{@code currentSpecJson} are hoisted loop invariants (constant per
     * table / per manifest spec), byte-identical to the pre-PERF-04 per-file computation.
     */
    private final class ManifestFileScanTaskIterator implements CloseableIterator<FileScanTask> {
        private final IcebergManifestPrefetcher manifestIt;
        private volatile boolean closed;
        private final Map<Integer, PartitionSpec> specsById;
        private final Map<Integer, ResidualEvaluator> residualEvaluators;
        private final InclusiveMetricsEvaluator metricsEvaluator;
        private final DeleteFileIndex deleteIndex;
        private final String schemaJson;
        private final Runnable checkCancelled;
        private final ScanMetrics scanMetrics;
        private final boolean filterFiles;
        private final SchemaAwareDataTableScan.DataFileProjection dataProjection;

        private Iterator<DataFile> dataFileIt;
        private ResidualEvaluator currentResidual;
        private String currentSpecJson;
        private FileScanTask next;

        ManifestFileScanTaskIterator(IcebergManifestPrefetcher manifestIt,
                Map<Integer, PartitionSpec> specsById, Map<Integer, ResidualEvaluator> residualEvaluators,
                InclusiveMetricsEvaluator metricsEvaluator, DeleteFileIndex deleteIndex, String schemaJson,
                Runnable checkCancelled, ScanMetrics scanMetrics, boolean filterFiles,
                SchemaAwareDataTableScan.DataFileProjection dataProjection) {
            this.manifestIt = manifestIt;
            this.specsById = specsById;
            this.residualEvaluators = residualEvaluators;
            this.metricsEvaluator = metricsEvaluator;
            this.deleteIndex = deleteIndex;
            this.schemaJson = schemaJson;
            this.checkCancelled = checkCancelled;
            this.scanMetrics = scanMetrics;
            this.filterFiles = filterFiles;
            this.dataProjection = dataProjection;
        }

        @Override
        public boolean hasNext() {
            advance();
            return next != null;
        }

        @Override
        public FileScanTask next() {
            advance();
            if (next == null) {
                throw new NoSuchElementException();
            }
            FileScanTask result = next;
            next = null;
            return result;
        }

        // Cached manifests are pruned here. Uncached readers already pruned before copying their results.
        private void advance() {
            while (!closed && next == null) {
                checkCancelled.run();
                if (dataFileIt != null && dataFileIt.hasNext()) {
                    DataFile dataFile = dataFileIt.next();
                    if (filterFiles && !matchesFileFilter(dataFile, metricsEvaluator, currentResidual)) {
                        if (scanMetrics != null) {
                            scanMetrics.skippedDataFiles().increment();
                        }
                        continue;
                    }
                    DeleteFile[] deletes = deleteIndex.forDataFile(dataFile.dataSequenceNumber(), dataFile);
                    DataFile taskFile = dataProjection == null ? dataFile : dataProjection.forTask(dataFile);
                    if (scanMetrics != null) {
                        ScanMetricsUtil.fileTask(scanMetrics, taskFile, deletes);
                    }
                    next = new BaseFileScanTask(taskFile, deletes, schemaJson, currentSpecJson, currentResidual);
                    return;
                }
                if (!manifestIt.hasNext()) {
                    return;
                }
                IcebergManifestPrefetcher.LoadedManifest loaded = manifestIt.next();
                ManifestFile manifest = loaded.manifest;
                if (manifest.content() != ManifestContent.DATA) {
                    dataFileIt = null;
                    continue;
                }
                PartitionSpec spec = specsById.get(manifest.partitionSpecId());
                ResidualEvaluator residual = residualEvaluators.get(manifest.partitionSpecId());
                if (spec == null || residual == null) {
                    dataFileIt = null;
                    continue;
                }
                currentResidual = residual;
                currentSpecJson = PartitionSpecParser.toJson(spec);
                dataFileIt = loaded.files.forScan(spec).getDataFiles().iterator();
            }
        }

        @Override
        public void close() throws IOException {
            closed = true;
            manifestIt.close();
        }
    }

    /**
     * Combine the pushed predicate into one iceberg {@link Expression} for manifest-level pruning, mirroring
     * legacy {@code conjuncts.stream().map(convertToIcebergExpr).filter(nonNull).reduce(alwaysTrue, and)}. Reuses
     * the T02 {@link IcebergPredicateConverter} on the scan-bound schema; an absent filter is
     * {@code alwaysTrue()} (scan everything).
     */
    private Expression combineFilter(Optional<ConnectorExpression> filter, Table table,
            Schema schema, ConnectorSession session) {
        if (!filter.isPresent()) {
            return Expressions.alwaysTrue();
        }
        List<Expression> predicates =
                IcebergPredicateConverter.forTable(table, schema, resolveSessionZone(session),
                        IcebergPredicateConverter.Mode.SCAN).convert(filter.get());
        Expression combined = Expressions.alwaysTrue();
        for (Expression predicate : predicates) {
            combined = Expressions.and(combined, predicate);
        }
        return combined;
    }

    /**
     * Port of legacy {@code IcebergUtils.getMatchingManifest}: keep only the data manifests whose partition
     * summaries can match {@code dataFilter} (a {@link ManifestEvaluator} over the spec-projected filter) and
     * that still hold added/existing files. Uses a per-call {@link HashMap} evaluator memo (single-threaded
     * iteration) in place of legacy's Caffeine {@code LoadingCache} — semantically identical.
     */
    private static CloseableIterable<ManifestFile> getMatchingManifest(List<ManifestFile> dataManifests,
            Map<Integer, PartitionSpec> specsById, Expression dataFilter) {
        return getMatchingManifest(dataManifests, specsById, dataFilter, () -> {});
    }

    private static CloseableIterable<ManifestFile> getMatchingManifest(List<ManifestFile> dataManifests,
            Map<Integer, PartitionSpec> specsById, Expression dataFilter, Runnable checkCancelled) {
        return getMatchingManifest(dataManifests, specsById, dataFilter, checkCancelled, null, false);
    }

    private static CloseableIterable<ManifestFile> getMatchingManifest(List<ManifestFile> manifests,
            Map<Integer, PartitionSpec> specsById, Expression dataFilter, Runnable checkCancelled,
            ScanMetrics scanMetrics, boolean deleteManifests) {
        Map<Integer, ManifestEvaluator> evalCache = new HashMap<>();
        Counter skipped = scanMetrics == null ? null
                : deleteManifests ? scanMetrics.skippedDeleteManifests() : scanMetrics.skippedDataManifests();
        CloseableIterable<ManifestFile> matching = CloseableIterable.filter(
                CloseableIterable.withNoopClose(manifests),
                manifest -> {
                    checkCancelled.run();
                    boolean matches = evalCache.computeIfAbsent(manifest.partitionSpecId(), specId -> {
                        PartitionSpec spec = specsById.get(specId);
                        return ManifestEvaluator.forPartitionFilter(
                                Expressions.and(Expressions.alwaysTrue(),
                                        Projections.inclusive(spec, true).project(dataFilter)),
                                spec, true);
                    }).eval(manifest);
                    if (!matches && skipped != null) {
                        skipped.increment();
                    }
                    return matches;
                });
        CloseableIterable<ManifestFile> live = CloseableIterable.filter(matching, manifest -> {
            boolean hasLiveFiles = manifest.hasAddedFiles() || manifest.hasExistingFiles();
            if (!hasLiveFiles && skipped != null) {
                skipped.increment();
            }
            return hasLiveFiles;
        });
        return scanMetrics == null ? live : CloseableIterable.count(deleteManifests
                ? scanMetrics.scannedDeleteManifests() : scanMetrics.scannedDataManifests(), live);
    }

    /**
     * Parsed-result retention gate: the manifest cache is used iff it is wired AND its spec is enabled
     * ({@code enable && ttl-second != 0 && capacity != 0}). Bounded loading is independent of this policy.
     * The {@code .ttl-second}/{@code .capacity} properties feed ONLY this formula (legacy quirk); the cache
     * itself is fixed no-TTL / capacity 100000. Parsing is best-effort (blank/unparseable falls back to the
     * default) via the shared {@link CacheSpec}, matching the legacy fe-core behavior.
     */
    private boolean isManifestCacheEnabled() {
        if (manifestCache == null) {
            return false;
        }
        CacheSpec spec = CacheSpec.fromProperties(properties,
                IcebergConnector.MANIFEST_CACHE_ENABLE, DEFAULT_MANIFEST_CACHE_ENABLE,
                IcebergConnector.MANIFEST_CACHE_TTL_SECOND, DEFAULT_MANIFEST_CACHE_TTL_SECOND,
                IcebergConnector.MANIFEST_CACHE_CAPACITY, DEFAULT_MANIFEST_CACHE_CAPACITY);
        return CacheSpec.isCacheEnabled(spec.isEnable(), spec.getTtlSecond(), spec.getCapacity());
    }

    /**
     * Port of legacy {@code IcebergScanNode.determineTargetFileSplitSize} + {@code applyMaxFileSplitNumLimit}
     * (non-batch path), reading the split-size knobs from the session-property channel. Start at
     * {@code max_initial_file_split_size}, escalate to {@code max_file_split_size} once total content exceeds
     * {@code max_file_split_size * max_initial_file_split_num}, then raise the size so the split count stays
     * under {@code max_file_split_num}.
     *
     * <p>Accumulates {@code ScanTaskUtil.contentSizeInBytes(task.file())}, matching legacy. For a data file
     * that is just {@code fileSizeInBytes()} — but for a PUFFIN deletion vector the two differ sharply
     * ({@code fileSizeInBytes()} is the whole puffin file, which packs many DV blobs, so summing it would
     * over-count ~N-fold and prematurely escalate the target size). Widened to {@code ContentScanTask} so the
     * {@code $position_deletes} path can share it, exactly as legacy widened the same method.
     */
    private long determineTargetFileSplitSize(List<? extends ContentScanTask<?>> tasks,
            ConnectorSession session) {
        return determineTargetFileSplitSize(tasks, session, -1);
    }

    private long determineTargetFileSplitSize(List<? extends ContentScanTask<?>> tasks,
            ConnectorSession session, long coarseSplitSize) {
        long maxInitialSplitSize = sessionLong(session, MAX_INITIAL_FILE_SPLIT_SIZE,
                DEFAULT_MAX_INITIAL_FILE_SPLIT_SIZE);
        long maxSplitSize = sessionLong(session, MAX_FILE_SPLIT_SIZE, DEFAULT_MAX_FILE_SPLIT_SIZE);
        long maxInitialSplitNum = sessionLong(session, MAX_INITIAL_FILE_SPLIT_NUM,
                DEFAULT_MAX_INITIAL_FILE_SPLIT_NUM);
        long maxFileSplitNum = sessionLong(session, MAX_FILE_SPLIT_NUM, DEFAULT_MAX_FILE_SPLIT_NUM);
        long total = 0;
        boolean exceedInitialThreshold = false;
        for (ContentScanTask<?> task : tasks) {
            total += ScanTaskUtil.contentSizeInBytes(task.file());
            if (!exceedInitialThreshold && total >= maxSplitSize * maxInitialSplitNum) {
                exceedInitialThreshold = true;
            }
        }
        long result = coarseSplitSize > 0 ? coarseSplitSize
                : exceedInitialThreshold ? maxSplitSize : maxInitialSplitSize;
        if (maxFileSplitNum > 0 && total > 0) {
            long minSplitSizeForMaxNum = (total + maxFileSplitNum - 1) / maxFileSplitNum;
            result = Math.max(result, minSplitSizeForMaxNum);
        }
        return result;
    }

    private static long sessionLong(ConnectorSession session, String key, long defaultValue) {
        if (session == null) {
            return defaultValue;
        }
        String raw = session.getSessionProperties().get(key);
        if (raw == null || raw.trim().isEmpty()) {
            return defaultValue;
        }
        try {
            return Long.parseLong(raw.trim());
        } catch (NumberFormatException e) {
            return defaultValue;
        }
    }

    private static boolean sessionBool(ConnectorSession session, String key, boolean defaultValue) {
        if (session == null) {
            return defaultValue;
        }
        String raw = session.getSessionProperties().get(key);
        if (raw == null || raw.trim().isEmpty()) {
            return defaultValue;
        }
        return Boolean.parseBoolean(raw.trim());
    }

    private static boolean requiresRowId(List<ConnectorColumnHandle> columns) {
        return columns.stream()
                .filter(column -> column instanceof IcebergColumnHandle)
                .anyMatch(column -> DORIS_ICEBERG_ROWID_COL.equalsIgnoreCase(((IcebergColumnHandle) column).getName()));
    }

    /**
     * Rejects a scan that produces Iceberg row IDs (DELETE, UPDATE, MERGE) when a file's partition tuple could not
     * be serialized. Row IDs carry the partition of the delete files BE writes, and a missing value must not become
     * a NULL partition. Checked on every call, like {@link #validateMetadataColumnReader}, because the scan reuse
     * key leaves the projection out.
     */
    private static List<ConnectorScanRange> rejectRowIdScanWithoutPartitionData(
            List<ConnectorColumnHandle> columns, List<ConnectorScanRange> ranges) {
        if (requiresRowId(columns)) {
            for (ConnectorScanRange range : ranges) {
                rejectRowIdRangeWithoutPartitionData((IcebergScanRange) range);
            }
        }
        return ranges;
    }

    private static void rejectRowIdRangeWithoutPartitionData(IcebergScanRange range) {
        if (range.isPartitionDataUnavailable()) {
            throw new DorisConnectorException("Cannot produce Iceberg row IDs with unsupported partition types in spec "
                    + range.getPartitionSpecId() + ". Rewrite historical data files before DELETE or UPDATE.");
        }
    }

    private static boolean requiresMetadataColumns(List<ConnectorColumnHandle> columns) {
        return columns.stream()
                .filter(column -> column instanceof IcebergColumnHandle)
                .map(column -> ((IcebergColumnHandle) column).getName())
                .anyMatch(name -> ICEBERG_FILE_PATH_COL.equalsIgnoreCase(name)
                        || ICEBERG_ROW_POSITION_COL.equalsIgnoreCase(name));
    }

    private static void validateMetadataColumnReader(
            ConnectorSession session, List<ConnectorColumnHandle> columns) {
        if (!requiresMetadataColumns(columns)) {
            return;
        }
        if (sessionBool(session, FORCE_JNI_SCANNER, false)) {
            throw new DorisConnectorException(
                    "Iceberg metadata columns are only supported by FileScannerV2 native Parquet/ORC/Avro reader; "
                            + "actual reader is JNI");
        }
    }

    // The session time zone drives zone-adjusted (timestamptz) literal pushdown. Delegates to the shared
    // IcebergTimeUtils (Doris alias map, mirrors fe-core TimeUtils.getTimeZone()) so aliases like CST/PRC/EST
    // match legacy instead of throwing; null/blank/genuinely-invalid -> UTC. Package-private for unit testing.
    static ZoneId resolveSessionZone(ConnectorSession session) {
        return IcebergTimeUtils.resolveSessionZone(session);
    }

    /**
     * Loads the live Iceberg {@link Table} through the {@link IcebergCatalogOps} seam, wrapped in the
     * FE-injected authentication context when present — so the Kerberos UGI applies (mirrors
     * {@code IcebergConnectorMetadata} and paimon's {@code PaimonScanPlanProvider.resolveTable}). A
     * {@code null} context (offline unit tests / simple-auth) resolves directly.
     */
    private Table resolveTable(ConnectorSession session, IcebergTableHandle handle) {
        // Per-statement scope (PERF-07): metadata binding and scan planning share one frozen metadata
        // generation. wrapTableForScan reapplies the Kerberos FileIO wrapper per consumer.
        // Resolve the per-request ops before the auth scope so a session=user fail-closed surfaces verbatim (it
        // re-validates the credential even on a scope hit).
        IcebergCatalogOps ops = catalogOpsResolver.apply(session);
        Supplier<Table> directLoader = () -> {
            try {
                return context == null ? ops.loadTable(handle.getDbName(), handle.getTableName())
                        : context.executeAuthenticated(
                                () -> ops.loadTable(handle.getDbName(), handle.getTableName()));
            } catch (Exception e) {
                throw IcebergExceptionUtils.wrapTableLoadFailure(
                        handle, e, "Failed to load table for scan, error message is:");
            }
        };
        Table raw = tableCache == null
                ? resourceTracker == null
                        ? IcebergStatementScope.sharedTable(
                                session, handle.getDbName(), handle.getTableName(), directLoader)
                        : IcebergStatementScope.sharedTrackedTable(
                                session, handle.getDbName(), handle.getTableName(), resourceTracker, directLoader,
                                table -> IcebergConnector.cachedTableCleanup(table, catalogProps.getFlavor()))
                : IcebergStatementScope.sharedBorrowedTable(
                        session, handle.getDbName(), handle.getTableName(),
                        () -> tableCache.borrow(
                                TableIdentifier.of(handle.getDbName(), handle.getTableName()), directLoader),
                        directLoader);
        IcebergEncryptionRead.check(raw, catalogProps, context);
        return wrapTableForScan(raw);
    }

    private static void rejectServerSideScanPlanning(Table table, IcebergTableHandle handle) {
        IcebergScanPlanning.rejectServerSideScanPlanning(table, handle.getDbName() + "." + handle.getTableName());
    }

    /**
     * Loads the RAW iceberg table for {@code handle} through the cross-query {@link IcebergTableCache} when
     * enabled (the connector disables it for credential-dependent catalogs), else a direct remote
     * {@code loadTable}. No wrap and no auth scope here — {@link #resolveTable} owns both.
     */
    /**
     * Routes a resolved data table's {@code io()} through the plugin-side Kerberos {@code doAs}
     * ({@link IcebergAuthenticatedFileIO} via {@link IcebergAuthenticatedTableOperations}) — the scan-side
     * mirror of the write path ({@code IcebergConnectorTransaction.openTransaction}). Scan planning reads the
     * manifest list and manifests through {@code table.io()} ({@code SnapshotScan.planFiles},
     * {@code streamingSplitEstimate}'s {@code dataManifests}, the streaming source's lazy iteration) — on the
     * CALLING thread for small tables and fanned onto iceberg's shared worker pool ({@code ParallelIterable})
     * for multi-manifest tables, which never inherits a caller-thread {@code doAs}. Wrapping at the FileIO
     * seam is thread-agnostic: the factory-time {@code doAs} captures the secured FileSystem, so later
     * {@code newStream()} on ANY thread stays authenticated (see {@link IcebergAuthenticatedFileIO}). Legacy
     * parity: {@code IcebergScanNode} wrapped {@code doGetSplits} AND its streaming callbacks in
     * {@code preExecutionAuthenticator.execute}; single-UGI fe-core made thread-level cover enough there,
     * while the plugin's child-first UGI copy does not (CI: SELECT after INSERT on
     * test_iceberg_hadoop_catalog_kerberos failed SASL reading snap-*.avro at plan time).
     *
     * <p>Non-Kerberos catalogs ({@code getPluginAuthenticator() == null}) and offline tests (plain context /
     * non-{@link BaseTable} fakes) pass through unchanged. REST catalogs can also inherit Kerberos settings from
     * XML; credential extraction reads through this decorator while file operations stay authenticated.
     * Plaintext system-table tasks bypass this wrap because they serialize IO to JNI. Encrypted metadata
     * tables use it locally and send only detached rows; authenticator-bearing IO never reaches JNI.
     * Package-private for unit testing.
     */
    Table wrapTableForScan(Table table) {
        if (IcebergScanPlanning.requiresServerSideScanPlanning(table)) {
            return table;
        }
        table = IcebergSnapshotTableOperations.v4ReadTable(table);
        if (!(context instanceof TcclPinningConnectorContext) || !(table instanceof BaseTable)) {
            return table;
        }
        HadoopAuthenticator auth = ((TcclPinningConnectorContext) context).getPluginAuthenticator();
        if (auth == null) {
            return table;
        }
        BaseTable baseTable = (BaseTable) table;
        TableOperations rawOps = baseTable.operations();
        FileIO scanIO = rawOps.io();
        IcebergV4FileIO paths = IcebergV4FileIO.find(scanIO);
        if (paths != null) {
            // Keep authentication below path resolution so native version probes neither nest resolvers
            // nor bypass doAs. The captured operations retain this metadata generation's location.
            scanIO = paths.withDelegate(new IcebergAuthenticatedFileIO(paths.delegate(), auth));
        } else {
            scanIO = new IcebergAuthenticatedFileIO(scanIO, auth);
        }
        // Keep the table's metrics reporter and REST catalog labels: every scan of a Kerberos catalog runs on this
        // wrapper.
        return new BaseTable(new IcebergAuthenticatedTableOperations(
                rawOps, scanIO), table.name(), baseTable.reporter(),
                baseTable.labels());
    }

    /**
     * Resolve the metadata table for a system-table handle, mirroring
     * {@code IcebergConnectorMetadata.loadSysTable} (and legacy {@code IcebergSysExternalTable.getSysIcebergTable}):
     * load the BASE table and build the metadata-table instance ({@code MetadataTableUtils}).
     * {@code getSysTableName()} is the already-validated lowercase name, so {@code MetadataTableType.from}
     * never returns null. Synchronous planning and engine metadata binding own the caller's auth scope;
     * lazy encrypted row pulls additionally re-enter it in {@link IcebergMetadataSplitSource}. Only detached
     * encrypted rows are serialized, so their authenticated IO decorators stay on this FE.
     */
    private Table resolveSysTable(ConnectorSession session, IcebergTableHandle handle,
            ConnectorScanContext scanContext) {
        Table table = resolveSysBaseTable(session, handle);
        if (IcebergEncryptionRead.isEncrypted(table)) {
            // This request's cancellation must reach metadata IO without entering shared catalog state.
            BaseTable base = (BaseTable) table;
            TableOperations operations = base.operations();
            table = new BaseTable(new IcebergSnapshotTableOperations(operations, operations.current(),
                    new IcebergScanFileIO(base.io(), scanContext::checkCancelled)),
                    base.name(), base.reporter(), base.labels());
            if (MetadataTableType.PARTITIONS == MetadataTableType.from(handle.getSysTableName())) {
                // SDK partitions materializes before row batching, so enforce its aggregate budget first.
                return new DorisPartitionsTable(table, DorisPartitionsTable.MAX_AGGREGATION_BYTES,
                        scanContext::checkCancelled);
            }
        }
        return MetadataTableUtils.createMetadataTableInstance(
                table,
                MetadataTableType.from(handle.getSysTableName()));
    }

    /** The base table a system-table scan reads, shared with metadata binding; see {@link #resolveSysTable}. */
    private Table resolveSysBaseTable(ConnectorSession session, IcebergTableHandle handle) {
        IcebergCatalogOps ops = catalogOpsResolver.apply(session);
        Supplier<Table> directLoader = () -> {
            try {
                return ops.loadTable(handle.getDbName(), handle.getTableName());
            } catch (RuntimeException failure) {
                throw IcebergExceptionUtils.wrapTableAbsenceFailure(handle, failure);
            }
        };
        // Keep the raw base shared with metadata binding and ordinary scan properties. The caller already owns
        // the auth scope, and avoiding a fresh load prevents system-table slots and rows crossing generations.
        Table base = tableCache == null
                ? resourceTracker == null
                        ? IcebergStatementScope.sharedTable(session, handle.getDbName(), handle.getTableName(),
                                directLoader)
                        : IcebergStatementScope.sharedTrackedTable(session, handle.getDbName(), handle.getTableName(),
                                resourceTracker, directLoader,
                                table -> IcebergConnector.cachedTableCleanup(table, catalogProps.getFlavor()))
                : IcebergStatementScope.sharedBorrowedTable(session, handle.getDbName(), handle.getTableName(),
                        () -> tableCache.borrow(TableIdentifier.of(handle.getDbName(), handle.getTableName()),
                                directLoader),
                        directLoader);
        rejectServerSideScanPlanning(base, handle);
        IcebergEncryptionRead.check(base, catalogProps, context);
        // Encrypted metadata is materialized into keyless rows on this FE, so authenticated decorators
        // stay local. Plain metadata still serializes the SDK's original IO-bearing task to JNI.
        return IcebergEncryptionRead.isEncrypted(base)
                ? wrapTableForScan(base) : IcebergSnapshotTableOperations.v4ReadTable(base);
    }

    /** This catalog's engine-owned storage services (see {@link ConnectorContext#getStorageContext()}). */
    private ConnectorStorageContext storage() {
        return context.getStorageContext();
    }

    /**
     * Statement-scoped cache key for one Iceberg scan.
     *
     * <p>Includes every input that changes the planned file list: table identity, the typed
     * time-travel pin (snapshot id / ref / schema id), the rewrite-file scope, the pushed filter
     * and the COUNT pushdown flag. System tables are excluded upstream, and session variables are
     * statement-constant, so both stay out of the key.
     */
    private static final class IcebergScanReuseKey {
        private final String dbName;
        private final String tableName;
        private final long snapshotId;
        private final String ref;
        private final long schemaId;
        private final List<String> rewriteFileScope;
        private final Optional<ConnectorExpression> filter;
        private final boolean countPushdown;
        private final long coarseSplitSize;

        private final Set<Integer> projection;

        private IcebergScanReuseKey(IcebergTableHandle handle, ConnectorScanRequest request, Set<Integer> projection) {
            this.projection = projection;
            this.dbName = handle.getDbName();
            this.tableName = handle.getTableName();
            this.snapshotId = handle.getSnapshotId();
            this.ref = handle.getRef();
            this.schemaId = handle.getSchemaId();
            // System tables are bypassed in planScan before this key is built, so sysTableName is
            // always null here; if the system-table bypass is ever relaxed, add it back.
            this.rewriteFileScope = handle.getRewriteFileScope() == null
                    ? Collections.emptyList()
                    : handle.getRewriteFileScope().stream().sorted()
                            .collect(Collectors.toList());
            this.filter = request.getFilter();
            this.countPushdown = request.isCountPushdown();
            this.coarseSplitSize = request.getCoarseSplitSize();
        }

        @Override
        public boolean equals(Object object) {
            if (this == object) {
                return true;
            }
            if (!(object instanceof IcebergScanReuseKey)) {
                return false;
            }
            IcebergScanReuseKey that = (IcebergScanReuseKey) object;
            return snapshotId == that.snapshotId
                    && schemaId == that.schemaId
                    && countPushdown == that.countPushdown
                    && coarseSplitSize == that.coarseSplitSize
                    && Objects.equals(dbName, that.dbName)
                    && Objects.equals(tableName, that.tableName)
                    && Objects.equals(ref, that.ref)
                    && Objects.equals(projection, that.projection)
                    && Objects.equals(rewriteFileScope, that.rewriteFileScope)
                    && Objects.equals(filter, that.filter);
        }

        @Override
        public int hashCode() {
            return Objects.hash(dbName, tableName, snapshotId, ref, schemaId,
                    rewriteFileScope, filter, countPushdown, coarseSplitSize, projection);
        }

        @Override
        public String toString() {
            return "IcebergScanReuseKey{db=" + dbName + ", table=" + tableName
                    + ", snapshot=" + snapshotId + "}";
        }
    }
}
