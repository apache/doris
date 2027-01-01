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
import org.apache.doris.connector.spi.ConnectorStatementScope;
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.pushdown.ConnectorExpression;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.options.Options;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.schema.SchemaManager;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.CatalogEnvironment;
import org.apache.paimon.table.FallbackReadFileStoreTable;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FileStoreTableFactory;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.source.RawFile;
import org.apache.paimon.table.system.ReadOptimizedTable;
import org.apache.paimon.table.system.SystemTableLoader;
import org.apache.paimon.types.ArrayType;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypeChecks;
import org.apache.paimon.types.DataTypeFamily;
import org.apache.paimon.types.DataTypeRoot;
import org.apache.paimon.types.DecimalType;
import org.apache.paimon.types.MapType;
import org.apache.paimon.types.RowType;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.BiPredicate;
import java.util.function.Supplier;
import java.util.stream.Collectors;

/** Resolves the pinned scan table, schema history and backend-safe table for a statement. */
final class PaimonScanTableResolver {
    private final PaimonCatalogProperties catalogProps;
    private final PaimonCatalogOps catalogOps;
    private final ConnectorContext context;
    private final PaimonSchemaAtMemo schemaAtMemo;

    PaimonScanTableResolver(PaimonCatalogProperties catalogProps, PaimonCatalogOps catalogOps,
            ConnectorContext context, PaimonSchemaAtMemo schemaAtMemo) {
        this.catalogProps = catalogProps;
        this.catalogOps = catalogOps;
        this.context = context;
        this.schemaAtMemo = schemaAtMemo;
    }

    // The one system table whose deferred BE-side plan must inherit the catalog's authorization —
    // see authorizeDeferredScan.
    private static final String PAIMON_FILES_SYSTEM_TABLE = "files";

    /**
     * Returns the handle's transient Paimon {@link Table}, reloading it from the catalog seam
     * when the transient reference is null (e.g. after a serialization round-trip across the
     * FE/BE boundary or plan reuse). Delegates to the single sys-aware {@link PaimonTableResolver}
     * shared with the metadata path, so a deserialized SYSTEM handle reloads its own (sys) Table
     * via the 4-arg sys {@link Identifier} instead of silently scanning the base table.
     * Package-private for direct unit testing.
     *
     * <p>NOTE: the reloaded Table may come from a different {@link org.apache.paimon.catalog.Catalog}
     * instance than the one that produced the handle. That is acceptable for this fallback safety
     * net (it is not snapshot-consistent with the handle's originating catalog).
     */
    Table resolveTable(PaimonTableHandle paimonHandle) {
        // M-11: wrap the (possibly remote) reload in executeAuthenticated (D-052) so the scan path's
        // table resolution runs under the FE-injected Kerberos UGI, matching the metadata twin. The
        // transient-table fast path issues no RPC. The FileIO split planning is wrapped separately in
        // planSplits (iceberg fourth-locus parity — the un-wrapped plan-time manifest read is exactly
        // what failed SASL on iceberg's kerberos CI). When there is no context (offline unit tests
        // via the 2-arg ctor), resolve directly — same convention as getScanNodeProperties above.
        try {
            if (context == null) {
                return PaimonTableResolver.resolve(catalogOps, paimonHandle);
            }
            return context.executeAuthenticated(() -> PaimonTableResolver.resolve(catalogOps, paimonHandle));
        } catch (Exception e) {
            throw new RuntimeException("Failed to load Paimon table: " + paimonHandle, e);
        }
    }

    /**
     * Resolves the live {@link Table} for the SCAN path and pins it to the handle's snapshot when
     * the handle carries scan options (set by {@code applySnapshot}'s time-travel / MVCC pin). The
     * pin is applied here (NOT in the metadata {@code resolveTable}) so BOTH the planned splits AND
     * the JNI serialized-table read see the same pinned version, while schema/column/partition
     * metadata reads keep resolving the latest table.
     *
     * <p>{@code Table.copy(dynamicOptions)} layers the paimon scan options (e.g.
     * {@code scan.snapshot-id}) over the resolved table — the same mechanism legacy paimon used.
     */
    Table resolveScanTable(PaimonTableHandle paimonHandle) {
        Table table = resolveTable(paimonHandle);
        if (!paimonHandle.isSystemTable() && PaimonTableDecorators.isChainTable(table)) {
            // A chain table reads a partition its main branch lacks from its snapshot and delta branches.
            // Doris plans neither those partitions nor the chain splits yet, so it would read them as empty.
            throw new DorisConnectorException("Reading Paimon chain table " + paimonHandle.getDatabaseName() + "."
                    + paimonHandle.getTableName() + " (chain-table.enabled) is not supported yet");
        }
        return withBoundSchemaAuthentication(paimonHandle, () -> applyScanOptions(paimonHandle, table));
    }

    private <T> T withBoundSchemaAuthentication(PaimonTableHandle handle, Supplier<T> action) {
        if (context == null || (handle.getScanOptions().isEmpty()
                && PaimonTableOptions.extractCompatible(catalogProps.getRaw()).isEmpty())) {
            return action.get();
        }
        // Historical and statement schema restoration read FileIO after table resolution leaves its scope.
        try {
            return context.executeAuthenticated(action::get);
        } catch (RuntimeException e) {
            throw e;
        } catch (Exception e) {
            throw new RuntimeException("Failed to restore Paimon statement schema", e);
        }
    }

    Map<String, String> effectiveScanOptions(PaimonTableHandle handle) {
        Map<String, String> options = handle.getScanOptions();
        // An explicit catalog value may equal latest's value but differ from the historical schema.
        return PaimonScanParams.withCatalogOptions(options,
                PaimonTableOptions.extractCompatible(catalogProps.getRaw()));
    }

    private Table applyScanOptions(PaimonTableHandle paimonHandle, Table table) {
        Map<String, String> scanOptions = effectiveScanOptions(paimonHandle);
        Table finalTable = table;
        if (scanOptions != null && !scanOptions.isEmpty() && !paimonHandle.isSystemTable()) {
            // System wrappers are rebuilt below from their schema-bound source. Copying the wrapper
            // first would time-travel inside the SDK before historical field options can be restored.
            if (table instanceof FileStoreTable
                    && PaimonScanParams.preservesBoundSchema(scanOptions)) {
                // A statement fence owns data visibility, not schema time travel. Reusing Table.copy
                // here would roll schema-only ALTERs back to the data snapshot's older schema.
                finalTable = PaimonScanParams.applyOptionsWithoutTimeTravel(
                        (FileStoreTable) table, scanOptions);
            } else if (PaimonScanParams.isOptionsPin(scanOptions)) {
                // An @options pin owns the whole scan-startup state: applyOptions strips the internal
                // markers and nulls out the absent members of paimon's inherited read-state family, so a
                // scan.mode / tag persisted on the base table cannot leak into this relation's read.
                finalTable = PaimonScanParams.applyOptions(table, scanOptions);
            } else {
                // FIX-INCR-SCAN-RESET: for an @incr read, reapply legacy's null reset of
                // scan.snapshot-id/scan.mode here (the single Table.copy chokepoint shared by both the
                // native/JNI scan path and the JNI serialized-table path) so a stale persisted pin on the
                // base table cannot hijack incremental-between. Non-incremental pins pass through unchanged.
                finalTable = PaimonScanParams.copyWithHistoricalSchema(table,
                        PaimonIncrementalScanParams.applyResetsIfIncremental(scanOptions));
            }
        }
        finalTable = PaimonReaderOptions.runtimeSafeTable(finalTable);
        finalTable = runtimeSafeSystemTable(paimonHandle, finalTable, scanOptions);
        // This is the last common boundary before planning and serialization. Normalize and
        // validate only after relation > catalog > physical precedence is established.
        PaimonReaderOptions.validateEffectiveTable(finalTable);
        return finalTable;
    }

    private Table runtimeSafeSystemTable(
            PaimonTableHandle handle, Table systemTable, Map<String, String> scanOptions) {
        if (!handle.isSystemTable()) {
            return systemTable;
        }
        try {
            Table dataTable = PaimonTableResolver.resolveSystemSource(catalogOps, handle, context);
            // System wrappers hide the fallback pair from instanceof checks. Retain the exact source
            // resolved here so split-limit safety applies after transient handles are reloaded too.
            handle.setSystemTableSource(dataTable);
            return PaimonReaderOptions.runtimeSafeSystemTable(
                    handle.getSysTableName(), systemTable, dataTable, scanOptions);
        } catch (IllegalArgumentException e) {
            // Validation details must reach the SQL boundary so users can correct unsafe table options.
            throw new DorisConnectorException(e.getMessage(), e);
        } catch (Exception e) {
            throw new DorisConnectorException("Failed to validate Paimon system table source", e);
        }
    }

    long resolvePaimonGeneration(PaimonTableHandle handle, Table table) {
        Map<String, String> scanOptions = effectiveScanOptions(handle);
        if (PaimonScanParams.isPinnedEmptyScan(scanOptions)) {
            return -1L;
        }
        String pinnedSnapshotId = scanOptions.get(CoreOptions.SCAN_SNAPSHOT_ID.key());
        if (pinnedSnapshotId != null) {
            // The resolved handle already owns this scan's immutable data identity. Re-reading the
            // table's live latest pointer here would both add remote I/O for every alias and make two
            // aliases pinned to the same snapshot miss reuse when a later commit advances latest.
            return Long.parseLong(pinnedSnapshotId);
        }
        if (catalogOps == null) {
            return -1L;
        }
        if (context == null) {
            return catalogOps.latestSnapshotId(table).orElse(-1L);
        }
        try {
            return context.executeAuthenticated(() -> catalogOps.latestSnapshotId(table).orElse(-1L));
        } catch (RuntimeException e) {
            throw e;
        } catch (Exception e) {
            throw new RuntimeException("Failed to resolve latest Paimon snapshot", e);
        }
    }

    // System tables may defer authorized enumeration to the BE. Keep the wrapper and source together.
    static boolean canReuseScan(ConnectorSession session, PaimonTableHandle handle) {
        return session != null && session.isExternalScanTaskReuseEnabled() && !handle.isSystemTable()
                && session.getStatementScope() != null && session.getStatementScope() != ConnectorStatementScope.NONE;
    }

    /** Resolve one data table for each full relation identity in a statement. */
    Table resolveScanTableConsistent(ConnectorSession session, PaimonTableHandle paimonHandle) {
        if (canReuseScan(session, paimonHandle)) {
            String memoKey = PaimonScanUtils.SCAN_REUSE_NAMESPACE + ":tables:"
                    + session.getCatalogId() + ":" + session.getQueryId();
            Map<PaimonTableResolutionKey, Table> tables = session.getStatementScope().computeIfAbsent(
                    memoKey, () -> new ConcurrentHashMap<>());
            PaimonTableResolutionKey key = new PaimonTableResolutionKey(
                    paimonHandle, effectiveScanOptions(paimonHandle));
            return tables.computeIfAbsent(key, ignored -> resolveScanTable(paimonHandle));
        }
        return resolveScanTable(paimonHandle);
    }

    FileStoreTable rustSource(Table table, PaimonTableHandle handle) {
        if (!handle.isSystemTable()) {
            return table instanceof FileStoreTable ? (FileStoreTable) table : null;
        }
        boolean audit = "audit_log".equals(handle.getSysTableName());
        if (!audit && !"ro".equals(handle.getSysTableName())) {
            return null;
        }
        Table source = withSchemaHistoryAuthentication(() -> resolveTimestampHistoryTable(table, handle));
        if (!(source instanceof FileStoreTable)) {
            return null;
        }
        FileStoreTable base = (FileStoreTable) source;
        // The C audit entry point accepts current-state merge groups only. Java owns
        // incremental row kinds and the overlapping groups of first-row and DV scans.
        if (audit && (handle.getScanOptions().containsKey("incremental-between")
                || handle.getScanOptions().containsKey("incremental-between-timestamp")
                || base.coreOptions().deletionVectorsEnabled()
                || base.coreOptions().mergeEngine() == CoreOptions.MergeEngine.FIRST_ROW)) {
            return null;
        }
        return base;
    }

    List<Predicate> predicates(ConnectorSession session, Table table, PaimonTableHandle handle,
            Optional<ConnectorExpression> filter) {
        if (filter.isEmpty()) {
            return Collections.emptyList();
        }
        // Split pruning and the serialized JNI predicate must agree on pre-cast values.
        CastHistory history = castHistory(session, table, handle);
        return new PaimonPredicateConverter(table.rowType(), history.timestampRepair, history.residualColumns)
                .convert(filter.get());
    }

    static boolean containsTimestampType(DataType type) {
        return containsType(type, leaf -> leaf instanceof org.apache.paimon.types.TimestampType
                || leaf instanceof org.apache.paimon.types.LocalZonedTimestampType);
    }

    private static boolean containsType(DataType type, java.util.function.Predicate<DataType> match) {
        if (type instanceof RowType) {
            return ((RowType) type).getFields().stream().anyMatch(field -> containsType(field.type(), match));
        }
        if (type instanceof ArrayType) {
            return containsType(((ArrayType) type).getElementType(), match);
        }
        if (type instanceof MapType) {
            MapType map = (MapType) type;
            return containsType(map.getKeyType(), match) || containsType(map.getValueType(), match);
        }
        return match.test(type);
    }

    boolean requiresTimestampPrecisionRepair(ConnectorSession session, Table table, PaimonTableHandle handle) {
        return containsTimestampType(table.rowType()) && castHistory(session, table, handle).timestampRepair;
    }

    private static final class CastHistory {
        private final Set<String> residualColumns = new HashSet<>();
        private boolean timestampRepair;
    }

    private record HistoryKey(PaimonTableResolutionKey relation,
            com.google.common.base.Equivalence.Wrapper<Object> generation) {
    }

    private CastHistory castHistory(ConnectorSession session, Table table, PaimonTableHandle handle) {
        // Initial data schemas need neither a remote history lookup nor another authentication.
        // An independent fallback branch can still have evolved even when the main ID is zero.
        if (!handle.isSystemTable() && table instanceof FileStoreTable data
                && !PaimonScanUtils.usesFallbackRead(data, handle) && data.schema().id() == 0) {
            return new CastHistory();
        }
        Supplier<CastHistory> lookup = () -> withSchemaHistoryAuthentication(() -> {
            CastHistory result = new CastHistory();
            Table source = resolveTimestampHistoryTable(table, handle);
            if (source instanceof FileStoreTable data) {
                collectHistory(data, data.rowType(), handle.isSystemTable() ? null : handle, result);
            }
            return result;
        });
        if (session == null || session.getStatementScope() == null
                || session.getStatementScope() == ConnectorStatementScope.NONE) {
            return lookup.get();
        }
        String memoKey = PaimonScanUtils.SCAN_REUSE_NAMESPACE + ":cast-history:"
                + session.getCatalogId() + ":" + session.getQueryId();
        Map<HistoryKey, CastHistory> history = session.getStatementScope().computeIfAbsent(
                memoKey, () -> new ConcurrentHashMap<>());
        // System wrappers and non-reused aliases can resolve different generations of the same relation.
        HistoryKey key = new HistoryKey(new PaimonTableResolutionKey(handle, effectiveScanOptions(handle)),
                handle.isSystemTable() || !session.isExternalScanTaskReuseEnabled()
                        ? com.google.common.base.Equivalence.identity().wrap(handle) : null);
        return history.computeIfAbsent(key, ignored -> lookup.get());
    }

    <T> T withSchemaHistoryAuthentication(Supplier<T> action) {
        if (context == null) {
            return action.get();
        }
        try {
            return context.executeAuthenticated(action::get);
        } catch (RuntimeException e) {
            throw e;
        } catch (Exception e) {
            throw new RuntimeException("Failed to access Paimon table files", e);
        }
    }

    private void collectHistory(FileStoreTable table, RowType visible, PaimonTableHandle handle, CastHistory result) {
        FileStoreTable base = PaimonTableDecorators.unwrapToFallbackOrBase(table);
        if (base instanceof FallbackReadFileStoreTable pair) {
            // The same schema ID may denote unrelated files on the two branches. Neither
            // branch may populate the catalog cache under the logical pair's handle.
            collectHistory(pair.wrapped(), visible, null, result);
            collectHistory(pair.other(), visible, null, result);
            return;
        }
        if (base.schema().id() == 0) {
            return;
        }
        RowType current = table.rowType();
        SchemaManager manager = base.schemaManager();
        for (long id : manager.listAllIds()) {
            if (id == base.schema().id()) {
                continue;
            }
            List<DataField> fields = committedFields(handle, manager, id);
            Map<Integer, DataType> oldTypes = new HashMap<>();
            for (DataField field : fields) {
                oldTypes.put(field.id(), field.type());
            }
            for (int i = 0; i < current.getFieldCount(); i++) {
                DataField field = current.getFields().get(i);
                DataType old = oldTypes.get(field.id());
                if (old == null || old.equalsIgnoreNullable(field.type())) {
                    continue;
                }
                boolean narrowed = hasTimestampPrecisionNarrowing(old, field.type());
                result.timestampRepair |= narrowed;
                if (narrowed || needsSdkCast(old, field.type())) {
                    // The two fallback branches share ordinals but may have different names.
                    result.residualColumns.add(visible.getFields().get(i).name().toLowerCase(Locale.ROOT));
                }
            }
        }
    }

    RowType historicalType(PaimonTableHandle handle, FileStoreTable branch, long id) {
        return new RowType(committedFields(handle, branch.schemaManager(), id));
    }

    private List<DataField> committedFields(PaimonTableHandle handle, SchemaManager manager, long id) {
        if (handle == null) {
            return manager.schema(id).fields();
        }
        // Share immutable schema files with the native schema dictionary across statements.
        return schemaAtMemo.getOrLoad(handle, id, () -> {
            TableSchema schema = manager.schema(id);
            return new PaimonCatalogOps.PaimonSchemaSnapshot(
                    id, schema.fields(), schema.partitionKeys(), schema.primaryKeys());
        }).fields();
    }

    static boolean hasTimestampPrecisionNarrowing(DataType historicalType, DataType currentType) {
        return hasTimestampPrecisionNarrowing(historicalType, currentType, 0);
    }

    static boolean hasTimestampPrecisionNarrowing(
            DataType historicalType, DataType currentType, int minimumHistoricalPrecision) {
        return anyTypeChange(historicalType, currentType,
                (from, to) -> narrowsTimestamp(from, to, minimumHistoricalPrecision));
    }

    static boolean needsSdkCast(DataType historicalType, DataType currentType) {
        return anyTypeChange(historicalType, currentType, PaimonScanTableResolver::requiresSdkLeafCast);
    }

    private static boolean requiresSdkLeafCast(DataType from, DataType to) {
        // A second projected column can switch the entire split to the SDK. Keep native casts
        // only where that switch preserves the value (e.g. INT to TIMESTAMP means epoch seconds
        // in Paimon, whereas Doris parses a calendar date).
        if (from.equalsIgnoreNullable(to)) {
            return false;
        }
        if (from.is(DataTypeFamily.INTEGER_NUMERIC) && to.is(DataTypeFamily.INTEGER_NUMERIC)) {
            return from.defaultSize() > to.defaultSize();
        }
        if (from.is(DataTypeRoot.FLOAT) && to.is(DataTypeRoot.DOUBLE)) {
            return false;
        }
        if (from instanceof DecimalType oldDecimal && to instanceof DecimalType newDecimal) {
            return oldDecimal.getScale() > newDecimal.getScale()
                    || oldDecimal.getPrecision() - oldDecimal.getScale()
                    > newDecimal.getPrecision() - newDecimal.getScale();
        }
        // Even an equal-width VARCHAR to CHAR can require padding.
        if (from.isAnyOf(DataTypeRoot.CHAR, DataTypeRoot.VARCHAR) && to.is(DataTypeRoot.VARCHAR)) {
            return DataTypeChecks.getLength(from) > DataTypeChecks.getLength(to);
        }
        // The SDK must apply the declared precision when the file and table clocks differ.
        if (PaimonScanProjection.containsNanosecondTimestamp(from)
                || PaimonScanProjection.containsNanosecondTimestamp(to)) {
            return true;
        }
        // Same-family timestamps have dedicated precision handling, including the ORC check.
        return from.getTypeRoot() != to.getTypeRoot()
                || !from.isAnyOf(DataTypeRoot.TIMESTAMP_WITHOUT_TIME_ZONE, DataTypeRoot.TIMESTAMP_WITH_LOCAL_TIME_ZONE);
    }

    private static boolean narrowsTimestamp(DataType historicalType, DataType currentType,
            int minimumHistoricalPrecision) {
        if ((historicalType instanceof org.apache.paimon.types.TimestampType
                || historicalType instanceof org.apache.paimon.types.LocalZonedTimestampType)
                && (currentType instanceof org.apache.paimon.types.TimestampType
                || currentType instanceof org.apache.paimon.types.LocalZonedTimestampType)) {
            // Paimon also casts between timestamp families before truncating precision.
            int historicalPrecision = DataTypeChecks.getPrecision(historicalType);
            int currentPrecision = DataTypeChecks.getPrecision(currentType);
            return historicalPrecision > currentPrecision && historicalPrecision >= minimumHistoricalPrecision;
        }
        return false;
    }

    private static boolean anyTypeChange(DataType historicalType, DataType currentType,
            BiPredicate<DataType, DataType> match) {
        if (historicalType instanceof RowType && currentType instanceof RowType) {
            RowType historicalRow = (RowType) historicalType;
            Map<Integer, DataField> currentFields = new HashMap<>();
            for (DataField field : ((RowType) currentType).getFields()) {
                currentFields.put(field.id(), field);
            }
            for (DataField historicalField : historicalRow.getFields()) {
                DataField currentField = currentFields.get(historicalField.id());
                if (currentField != null && anyTypeChange(historicalField.type(), currentField.type(), match)) {
                    return true;
                }
            }
            return false;
        }
        if (historicalType instanceof ArrayType && currentType instanceof ArrayType) {
            return anyTypeChange(((ArrayType) historicalType).getElementType(),
                    ((ArrayType) currentType).getElementType(), match);
        }
        if (historicalType instanceof MapType && currentType instanceof MapType) {
            MapType from = (MapType) historicalType;
            MapType to = (MapType) currentType;
            return anyTypeChange(from.getKeyType(), to.getKeyType(), match)
                    || anyTypeChange(from.getValueType(), to.getValueType(), match);
        }
        return match.test(historicalType, currentType);
    }

    boolean supportsBlobAnchor(PaimonTableHandle handle, FileStoreTable table, RowType readType,
            DataFileMeta anchor, Map<Long, Boolean> schemaCasts) {
        // Companion-file planning bypasses convertToRawFiles, but the anchor has the same casts.
        return anchor.schemaId() == table.schema().id() || !schemaCasts.computeIfAbsent(anchor.schemaId(),
                id -> needsSdkCast(historicalType(handle, table, id), readType));
    }

    // One instance per branch per scan. Building a RowType validates every field name, so
    // rebuilding it for each split would make planning proportional to splits times table width.
    final class NativeCastChecks {
        private final PaimonTableHandle handle;
        private final FileStoreTable branch;
        private final long currentSchemaId;
        private final Supplier<RowType> projection;
        private final Supplier<Set<Integer>> fieldIds;
        private final Map<Long, Boolean> casts;
        private final Map<Long, Boolean> orcTimestamps = new HashMap<>();

        NativeCastChecks(PaimonTableHandle handle, FileStoreTable branch, Map<Long, Boolean> casts,
                Supplier<RowType> projection) {
            this.handle = handle;
            this.branch = branch;
            this.currentSchemaId = branch.schema().id();
            this.casts = casts;
            this.projection = com.google.common.base.Suppliers.memoize(projection::get);
            this.fieldIds = com.google.common.base.Suppliers.memoize(() -> this.projection.get().getFields().stream()
                    .map(DataField::id).collect(Collectors.toSet()));
        }

        boolean requiresSdkCast(List<RawFile> files, boolean readsTimestamp) {
            for (RawFile file : files) {
                long id = file.schemaId();
                if (id != currentSchemaId && casts.computeIfAbsent(id, key -> withSchemaHistoryAuthentication(() ->
                        needsSdkCast(historicalType(handle, branch, key), projection.get())))) {
                    return true;
                }
                // Legacy ORC can require timezone conversion even for the current schema.
                if (readsTimestamp && file.path().endsWith(".orc")
                        && orcTimestamps.computeIfAbsent(id, key -> withSchemaHistoryAuthentication(() ->
                                PaimonNativeReadChecks.needsOrcTimestampCast(branch, projection.get(),
                                        fieldIds.get(), () -> historicalType(handle, branch, key))))) {
                    return true;
                }
            }
            return false;
        }
    }

    OptionalInt backendManifestParallelism(PaimonTableHandle handle, Table scanTable) {
        Table planningTable = scanTable;
        if (handle.isSystemTable()) {
            Table source = handle.getSystemTableSource();
            if (source == null) {
                source = handle.getSysBaseTable();
            }
            if (source != null) {
                // System wrappers hide their manifest planner, so send its FE-safe value out of
                // band; a smaller BE can lower the same hidden planner after deserialization.
                planningTable = prepareSystemSource(handle, source);
            }
        }
        return PaimonReaderOptions.backendManifestParallelismCap(planningTable);
    }

    Table prepareSystemSource(PaimonTableHandle handle, Table source) {
        // These later property transformations can reopen schema files on the retained source,
        // after tableForBackend has already left its authentication and plugin classloader scope.
        return withBoundSchemaAuthentication(handle, () -> {
            Table prepared = source;
            if (source instanceof FileStoreTable
                    && PaimonScanParams.resolvesSnapshotOnBackend(handle.getSysTableName())) {
                // JNI rebuilds the wrapper from this second payload, so it needs the same catalog
                // visibility bound as the serialized table before either loader is removed.
                prepared = pinCatalogSnapshot((FileStoreTable) source, (FileStoreTable) source);
            }
            return PaimonReaderOptions.runtimeSafeSystemSource(prepared, effectiveScanOptions(handle));
        });
    }

    /**
     * Build the Paimon table object that is serialized to the BE.
     *
     * <p>Every table loaded from a metastore-backed Paimon catalog (HMS / DLF) carries a Paimon
     * {@code HiveCatalogLoader} in its {@link CatalogEnvironment}. The BE only reads — via
     * FE-resolved splits and the object store — and never needs the catalog, yet deserializing that
     * loader forces the whole Hive metastore stack onto the BE classpath: {@code HiveConf}, the
     * metastore API, and, when a system table resolves its latest snapshot, even the metastore
     * client (DLF's {@code ProxyMetaStoreClient} and its REST stack). So we serialize a catalog-less
     * table to the BE:
     * <ul>
     *   <li>data table: drop the catalog loader. A {@link FileStoreTable} is fully defined by
     *       fileIO / location / schema / catalogEnvironment, and its dynamic options (time travel,
     *       incremental) are merged into the schema by {@code copy(...)} — which
     *       {@link #resolveScanTable} has already applied — so rebuilding from
     *       fileIO / location / schema preserves everything except the catalog loader.</li>
     *   <li>system table (e.g. {@code $snapshots}): rebuild it over a catalog-less data table so
     *       {@code SnapshotManager#latestSnapshotId} lists the snapshot directory on the filesystem
     *       instead of calling the metastore. The base table is the one the FE-side wrapper was
     *       built over ({@link PaimonTableHandle#getSysBaseTable()}), and for the system tables that
     *       pick their snapshot on the BE ({@link PaimonScanParams#resolvesSnapshotOnBackend}) what
     *       the catalog would have done there is done here instead: see
     *       {@link #authorizeDeferredScan} and {@link #pinCatalogSnapshot}. Every other system table
     *       reads what the FE already planned, so it is handed over untouched. The relation-scoped
     *       scan params {@link #resolveScanTable} applied to the original wrapper are re-applied to
     *       the rebuilt one by {@link #reapplyScanParams}.</li>
     * </ul>
     */
    // Package-private for direct unit testing (PaimonBackendBoundTableTest).
    Table tableForBackend(PaimonTableHandle handle, Table scanTable) {
        return withBoundSchemaAuthentication(handle, () -> buildBackendTable(handle, scanTable));
    }

    private Table buildBackendTable(PaimonTableHandle handle, Table scanTable) {
        if (scanTable instanceof FileStoreTable) {
            // resolveScanTable's copy(...) merged the relation's dynamic options into the schema,
            // and the rebuild below goes through that schema, so this branch needs no re-application.
            return dropCatalogLoader((FileStoreTable) scanTable);
        }
        if (!handle.isSystemTable()) {
            return scanTable;
        }
        // The very same base table the FE-side wrapper was built over, so that the BE never sees a
        // different schema generation than the one this query was planned with.
        FileStoreTable dataTable = handle.getSysBaseTable();
        if (dataTable == null) {
            return scanTable;
        }
        String sysTableType = handle.getSysTableName();
        boolean resolvesOnBackend = PaimonScanParams.resolvesSnapshotOnBackend(sysTableType);
        if (PAIMON_FILES_SYSTEM_TABLE.equalsIgnoreCase(sysTableType)
                || "file_indexes".equalsIgnoreCase(sysTableType)) {
            authorizeDeferredScan(dataTable);
        }
        FileStoreTable preparedDataTable = dataTable;
        if (resolvesOnBackend) {
            preparedDataTable = pinCatalogSnapshot(preparedDataTable, dataTable);
        }
        Map<String, String> scanOptions = effectiveScanOptions(handle);
        boolean optionsAppliedToSource = PaimonScanParams.isOptionsPin(scanOptions);
        if (optionsAppliedToSource) {
            // Fallback snapshot translation consults each branch catalog, so options must be
            // resolved while both loaders are still present and only then made BE-safe.
            // Rebuild the backend wrapper with the same schema provenance used during binding and planning.
            preparedDataTable = (FileStoreTable) PaimonReaderOptions.runtimeSafeSystemSource(
                    preparedDataTable, scanOptions);
        }
        FileStoreTable baseForBackend = dropCatalogLoader(preparedDataTable);
        Table catalogLessSysTable = SystemTableLoader.load(sysTableType, baseForBackend);
        if (catalogLessSysTable == null) {
            return scanTable;
        }
        return reapplyScanParams(catalogLessSysTable, dataTable, resolvesOnBackend,
                optionsAppliedToSource ? Collections.emptyMap() : scanOptions);
    }

    /**
     * Re-apply the relation-scoped scan params to a rebuilt system-table wrapper.
     *
     * <p>{@link #resolveScanTable} applies {@code @incr} / {@code @options} to the wrapper the
     * handle carries, and every Paimon system table delegates {@code copy(...)} to the data table it
     * wraps. The wrapper rebuilt above is a different object, so the same copy has to be redone on
     * it, otherwise the BE would materialize its splits against the unpinned latest state. The
     * branches mirror {@link #resolveScanTable}'s exactly — one chokepoint's worth of logic applied
     * to two different objects.
     *
     * <p>This runs last on purpose: an explicit relation option outranks anything this class pins on
     * the rebuilt table, and {@code copy(...)} lets the option win. An incremental relation outranks
     * {@link #pinCatalogSnapshot} the same way but cannot inherit its bound, so it is bound to the
     * catalog's snapshot separately by {@link PaimonIncrementalScanParams#bindRangeToCatalog}.
     *
     * <p>The {@code @options} family is applied to the catalog-backed source before this method is
     * reached. That ordering is required for fallback tables because Paimon's snapshot translation
     * must consult each branch's catalog-visible pointer before the loaders are removed.
     */
    private Table reapplyScanParams(Table rebuiltSysTable, FileStoreTable dataTable,
            boolean resolvesOnBackend, Map<String, String> scanOptions) {
        if (scanOptions == null || scanOptions.isEmpty()) {
            return rebuiltSysTable;
        }
        if (PaimonScanParams.isOptionsPin(scanOptions)) {
            return PaimonScanParams.applyOptions(rebuiltSysTable, scanOptions);
        }
        Map<String, String> params = resolvesOnBackend
                ? PaimonIncrementalScanParams.bindRangeToCatalog(scanOptions, dataTable)
                : scanOptions;
        return rebuiltSysTable.copy(PaimonIncrementalScanParams.applyResetsIfIncremental(params));
    }

    /**
     * {@code $files} and {@code $file_indexes} plan only partition-level splits on the FE and re-plan
     * the base table on the BE through {@code DataTableScan#plan()}
     * ({@code FilesTable.FilesRead#createReader}). That
     * deferred plan normally authorizes itself through the catalog loader
     * ({@code CatalogEnvironment#tableQueryAuth} -&gt; {@code Catalog#authTableQuery}); once the
     * loader is dropped it silently allows everything. So authorize here, while the loader is still
     * around. Paimon discards the predicates the call returns (row level access control is a TODO in
     * {@code AbstractDataTableScan#authQuery}), so running it on the FE loses nothing.
     *
     * <p>Only {@code $files} and {@code $file_indexes} may do this: {@code auth(null)} means "every column" to
     * {@code Catalog#authTableQuery}, and the system tables that keep planning on the FE
     * ({@code $ro}, {@code $row_tracking}, {@code $audit_log}, {@code $binlog}) already authorize
     * themselves through {@code DataTableBatchScan} with the slot projection the query really reads.
     * Authorizing those again for every column would reject a user allowed to read only some of the
     * base columns. {@code $partitions} never reaches {@code plan()} on either side
     * ({@code listPartitionEntries} does not authorize), so it has no authorization to transfer.
     *
     * <p>A {@code scan.fallback-branch} table has to be authorized branch by branch.
     * {@code FallbackReadFileStoreTable#newScan} builds a {@code FallbackReadScan} over both
     * branches' own scans, so each authorizes itself, and {@code FileStoreTableFactory#create} gives
     * the fallback branch a {@link CatalogEnvironment} of its own carrying a branch-qualified
     * {@code Identifier}. Since the pair delegates {@code catalogEnvironment()} to its main branch,
     * authorizing the pair would check the main branch alone and never the fallback one - and once
     * its loader is dropped that missing check turns into a permanent allow, letting a user denied on
     * the fallback branch read the fallback rows of {@code $files}.
     */
    // Package-private for direct unit testing (PaimonBackendBoundTableTest).
    static void authorizeDeferredScan(FileStoreTable dataTable) {
        FileStoreTable undecorated = PaimonTableDecorators.unwrapToFallbackOrBase(dataTable);
        if (undecorated instanceof FallbackReadFileStoreTable) {
            FallbackReadFileStoreTable fallbackReadTable = (FallbackReadFileStoreTable) undecorated;
            authorizeBranch(fallbackReadTable.wrapped());
            authorizeBranch(fallbackReadTable.other());
            return;
        }
        authorizeBranch(undecorated);
    }

    private static void authorizeBranch(FileStoreTable branch) {
        CoreOptions options = branch.coreOptions();
        if (options.queryAuthEnabled()) {
            branch.catalogEnvironment().tableQueryAuth(options).auth(null);
        }
    }

    /**
     * For catalogs that manage versions themselves (Paimon REST / DLF REST) the committed snapshot
     * is the one the catalog points at, not the newest file in the snapshot directory: Paimon
     * publishes the snapshot file before the pointer moves, and a rollback leaves newer files
     * behind. Without the catalog loader {@code SnapshotManager} falls back to listing that
     * directory, so the BE could plan on a snapshot the catalog has not published while the FE
     * planned on the previous one. Pin the catalog-visible snapshot instead.
     *
     * <p>Only for {@link PaimonScanParams#resolvesSnapshotOnBackend} system tables, because only
     * those pick their snapshot inside the BE reader. Every other system table materializes the
     * splits the FE already planned, so pinning them would bind nothing that is not already bound.
     * The pin goes through {@code copyWithoutTimeTravel}, so it bounds which snapshot the BE plans
     * on without rewinding the BE's schema to that snapshot.
     *
     * <p>Known gap: {@code scan.snapshot-id} only bounds plans that go through
     * {@code DataTableScan}. {@code $snapshots} ({@code SnapshotManager#snapshotsWithinRange}) and
     * {@code $buckets} ({@code SnapshotReader#bucketEntries}) ignore it, so on the BE they observe
     * the snapshot directory rather than the catalog's pointer. Both are read-only metadata tables,
     * so this shows up only as a transient extra row inside the publication window of a
     * version-managed catalog.
     *
     * <p>Known gap: {@code $files} is planned in two phases and only the second one can be pinned.
     * The FE emits one marker split per partition of {@code SnapshotManager#latestSnapshot()} at
     * split generation time ({@code FilesTable.FilesScan#innerPlan} -&gt;
     * {@code SnapshotReader#partitions}), and that path reads {@code ManifestsReader#read(null, ..)},
     * which ignores {@code scan.snapshot-id} - so the marker set cannot be bound to the pin, and
     * {@code FilesSplit} is private to {@code FilesTable}, so Doris cannot emit a snapshot
     * independent marker either. A commit landing between initialization and split generation that
     * drops a partition therefore hides that partition's rows even though the BE stays on the older
     * snapshot. Paimon's two-phase plan has this gap regardless: before the pin the BE resolved the
     * latest snapshot at read time, i.e. across a strictly wider window, so this only moves which
     * side of the window the mismatch falls on.
     *
     * <p>A fallback pair is pinned branch by branch. Its branches may expose different committed
     * pointers, and pinning the pair through its delegated main catalog would otherwise translate
     * the fallback id against uncommitted snapshot files after that branch loader is removed.
     */
    // Package-private for direct unit testing (PaimonBackendBoundTableTest).
    static FileStoreTable pinCatalogSnapshot(FileStoreTable catalogLessTable, FileStoreTable dataTable) {
        return pinCatalogSnapshotOfBranches(PaimonTableDecorators.unwrapToFallbackOrBase(catalogLessTable),
                PaimonTableDecorators.unwrapToFallbackOrBase(dataTable));
    }

    private static FileStoreTable pinCatalogSnapshotOfBranches(FileStoreTable target, FileStoreTable source) {
        if (source instanceof FallbackReadFileStoreTable) {
            if (!(target instanceof FallbackReadFileStoreTable)) {
                throw new IllegalStateException("Catalog-less Paimon table lost its fallback branch");
            }
            FallbackReadFileStoreTable sourcePair = (FallbackReadFileStoreTable) source;
            FallbackReadFileStoreTable targetPair = (FallbackReadFileStoreTable) target;
            // A chain table nests its snapshot and delta branches in a pair of their own; pin those too.
            return PaimonTableDecorators.rebuildFallbackPair(targetPair,
                    pinCatalogSnapshotOfBranches(targetPair.wrapped(), sourcePair.wrapped()),
                    pinCatalogSnapshotOfBranches(targetPair.other(), sourcePair.other()));
        }
        return pinCatalogSnapshotBranch(target, source);
    }

    private static FileStoreTable pinCatalogSnapshotBranch(
            FileStoreTable target, FileStoreTable source) {
        if (!source.catalogEnvironment().supportsVersionManagement()) {
            return target;
        }
        Long snapshotId = source.snapshotManager().latestSnapshotId();
        if (snapshotId == null) {
            return target;
        }
        // Without time travel: pin which snapshot the BE plans on, leave schema resolution alone.
        return target.copyWithoutTimeTravel(
                Collections.singletonMap(CoreOptions.SCAN_SNAPSHOT_ID.key(), String.valueOf(snapshotId)));
    }

    /**
     * Return an equivalent {@link FileStoreTable} without the catalog loader, so the BE never
     * deserializes a {@code HiveCatalogLoader} (and snapshot loading uses the filesystem instead of
     * the catalog's metastore). fileIO / location / schema (and the schema's options) are preserved.
     *
     * <p>A {@code scan.fallback-branch} table must be rebuilt branch by branch.
     * {@link FallbackReadFileStoreTable} exposes only its main branch through {@code schema()}, and
     * the plain {@code FileStoreTableFactory#create} re-expands the fallback branch from
     * {@code SchemaManager(fallbackBranch).latest()} instead of the object the FE captured. That
     * would ship a main/fallback pair from two different generations: after external DDL publishes
     * a new schema on both branches, the FE keeps planning on the cached M1/F1 while the BE gets
     * M1/F2 and fails in {@code FallbackReadFileStoreTable#validateSchema}. So rebuild each branch
     * from the schema the FE really planned with, and re-wrap.
     */
    // Package-private for direct unit testing (PaimonBackendBoundTableTest).
    static FileStoreTable dropCatalogLoader(FileStoreTable dataTable) {
        if (dataTable.catalogEnvironment().catalogLoader() == null) {
            return dataTable;
        }
        return dropCatalogLoaderOfBranches(PaimonTableDecorators.unwrapToFallbackOrBase(dataTable));
    }

    private static FileStoreTable dropCatalogLoaderOfBranches(FileStoreTable table) {
        if (table instanceof FallbackReadFileStoreTable) {
            // A chain table nests its snapshot and delta branches in a pair of their own; rebuild those too.
            FallbackReadFileStoreTable pair = (FallbackReadFileStoreTable) table;
            return PaimonTableDecorators.rebuildFallbackPair(pair,
                    dropCatalogLoaderOfBranches(pair.wrapped()), dropCatalogLoaderOfBranches(pair.other()));
        }
        return rebuildWithoutCatalogLoader(table);
    }

    private static FileStoreTable rebuildWithoutCatalogLoader(FileStoreTable branch) {
        // The factory invokes copy(Map) before returning, so selectors can rewind a schema-only
        // ALTER and fail field-option validation before the bound schema can be restored.
        Map<String, String> factoryOptions = new HashMap<>(branch.schema().options());
        PaimonScanParams.inheritedReadStateKeys().forEach(factoryOptions::remove);
        return FileStoreTableFactory.createWithoutFallbackBranch(
                branch.fileIO(), branch.location(), branch.schema().copy(factoryOptions), new Options(),
                CatalogEnvironment.empty()).copy(branch.schema());
    }

    Table resolveTimestampHistoryTable(Table table, PaimonTableHandle handle) {
        if (handle.isSystemTable() && Arrays.asList("audit_log", "binlog", "row_tracking")
                .contains(handle.getSysTableName())) {
            Table pinned = handle.getSystemTableSource();
            if (pinned == null) {
                pinned = handle.getSysBaseTable();
            }
            return pinned == null ? prepareSystemSource(handle, reloadBaseTable(handle))
                    : prepareSystemSource(handle, pinned);
        }
        return resolveSchemaDictTable(table, handle);
    }

    /**
     * Resolves the {@link FileStoreTable} whose schema dictionary BE needs to field-id-match the native
     * data files for {@code table}. A normal data table IS the FileStoreTable. A read-optimized system
     * table ({@code $ro} &rarr; {@link ReadOptimizedTable}) is NOT a {@code FileStoreTable} (it wraps one)
     * but reads the BASE table's data files with the BASE field ids, so its dict must come from the base
     * FileStoreTable, reloaded here via the 2-arg base {@link Identifier}.
     *
     * <p>Restores legacy {@code PaimonScanNode} parity: legacy set {@code history_schema_info} for ANY
     * paimon table (incl. {@code $ro}) in {@code doInitialize}, so BE always took the field-id path. The
     * SPI connector had gated the dict on {@code instanceof FileStoreTable} and so emitted nothing for
     * {@code $ro}; with no {@code history_schema_info} BE's {@code gen_table_info_node_by_field_id} fell
     * into the legacy name-matching branch {@code by_parquet_name(tuple_descriptor, ...)} and dereferenced
     * a still-null tuple descriptor ({@code table_schema_change_helper.cpp:94}) &rarr; a SIGSEGV that
     * aborted the whole BE.
     *
     * <p>Returns {@code null} for a table with no native data files (metadata system tables take the JNI
     * path and never consult the dict), preserving the prior "emit nothing" behavior for those.
     */
    Table resolveSchemaDictTable(Table table, PaimonTableHandle handle) {
        if (table instanceof FileStoreTable) {
            return table;
        }
        if (table instanceof ReadOptimizedTable) {
            FileStoreTable pinnedSource = handle.getSysBaseTable();
            // A reloaded source still needs the bound schema and data selector; otherwise the
            // native dictionary can disagree with the wrapper after either cache or handle reload.
            return withBoundSchemaAuthentication(handle, () -> PaimonReaderOptions.runtimeSafeSystemSource(
                    pinnedSource == null ? reloadBaseTable(handle) : pinnedSource, effectiveScanOptions(handle)));
        }
        return null;
    }

    /**
     * Reloads the BASE data table for a system handle via the 2-arg base {@link Identifier}, under the
     * FE-injected authenticator (D-052) when a context is present — mirroring {@link #resolveTable}'s
     * reload. Used to obtain the underlying {@link FileStoreTable} of a {@code $ro} read so its schema
     * dictionary can be emitted.
     */
    Table reloadBaseTable(PaimonTableHandle handle) {
        Identifier baseId = Identifier.create(handle.getDatabaseName(), handle.getTableName());
        try {
            if (context == null) {
                return catalogOps.getTable(baseId);
            }
            return context.executeAuthenticated(() -> catalogOps.getTable(baseId));
        } catch (Exception e) {
            throw new RuntimeException("Failed to load Paimon base table for schema dict: " + baseId, e);
        }
    }

    /** Full identity used to resolve one statement-scoped Paimon {@link Table}. */
    static final class PaimonTableResolutionKey {
        private final String databaseName;
        private final String tableName;
        private final String systemTableName;
        private final String branchName;
        private final Map<String, String> scanOptions;

        PaimonTableResolutionKey(PaimonTableHandle handle, Map<String, String> effectiveScanOptions) {
            this.databaseName = handle.getDatabaseName();
            this.tableName = handle.getTableName();
            this.systemTableName = handle.getSysTableName();
            this.branchName = handle.getBranchName();
            this.scanOptions = effectiveScanOptions == null
                    ? Collections.emptyMap()
                    : Collections.unmodifiableMap(new HashMap<>(effectiveScanOptions));
        }

        @Override
        public boolean equals(Object object) {
            if (this == object) {
                return true;
            }
            if (!(object instanceof PaimonTableResolutionKey)) {
                return false;
            }
            PaimonTableResolutionKey that = (PaimonTableResolutionKey) object;
            return Objects.equals(databaseName, that.databaseName)
                    && Objects.equals(tableName, that.tableName)
                    && Objects.equals(systemTableName, that.systemTableName)
                    && Objects.equals(branchName, that.branchName)
                    && Objects.equals(scanOptions, that.scanOptions);
        }

        @Override
        public int hashCode() {
            return Objects.hash(databaseName, tableName, systemTableName, branchName, scanOptions);
        }
    }
}
