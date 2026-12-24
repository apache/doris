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

package org.apache.doris.datasource.iceberg;

import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.UserException;
import org.apache.doris.common.security.authentication.ExecutionAuthenticator;
import org.apache.doris.datasource.CacheException;
import org.apache.doris.datasource.CatalogIf;
import org.apache.doris.datasource.ExternalCatalog;
import org.apache.doris.datasource.ExternalTable;
import org.apache.doris.datasource.NameMapping;
import org.apache.doris.datasource.SchemaCacheValue;
import org.apache.doris.datasource.SessionContext;
import org.apache.doris.datasource.hive.HMSExternalCatalog;
import org.apache.doris.datasource.iceberg.cache.IcebergManifestLoader;
import org.apache.doris.datasource.iceberg.cache.ManifestCacheValue;
import org.apache.doris.datasource.metacache.AbstractExternalMetaCache;
import org.apache.doris.datasource.metacache.CacheSpec;
import org.apache.doris.datasource.metacache.ExternalMetaCacheBudgetManager;
import org.apache.doris.datasource.metacache.MetaCacheEntry;
import org.apache.doris.datasource.metacache.MetaCacheEntryDef;
import org.apache.doris.datasource.metacache.MetaCacheEntryInvalidation;
import org.apache.doris.datasource.metacache.MetaCacheSizeEstimate;
import org.apache.doris.datasource.metacache.MetaCacheSizeEstimator;
import org.apache.doris.mtmv.MTMVRelatedTableIf;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.qe.ConnectContext;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.apache.iceberg.ManifestContent;
import org.apache.iceberg.ManifestFiles;
import org.apache.iceberg.ManifestReader;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.view.View;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.Closeable;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;
import javax.annotation.Nullable;

/**
 * Iceberg engine implementation of {@link AbstractExternalMetaCache}.
 *
 * <p>Registered entries:
 * <ul>
 *   <li>{@code table}: loaded Iceberg {@link Table} instances per Doris table mapping</li>
 *   <li>{@code snapshot}: immutable snapshot projections keyed by a stable metadata generation</li>
 *   <li>{@code view}: loaded Iceberg {@link View} instances</li>
 *   <li>{@code manifest}: parsed manifest payload ({@link ManifestCacheValue}) keyed by
 *   manifest path, content type and inherited first row ID</li>
 *   <li>{@code schema}: schema cache keyed by table identity + schema id</li>
 * </ul>
 *
 * <p>Manifest entry keys are path-based and intentionally not table-scoped. This allows
 * shared manifests to reuse one cache entry across tables in the same catalog.
 *
 * <p>Invalidation behavior:
 * <ul>
 *   <li>catalog invalidation clears all entries and drops Iceberg {@link ManifestFiles} IO cache</li>
 *   <li>db/table invalidation clears table/snapshot/view/schema entries, while keeping manifest entries</li>
 *   <li>partition-level invalidation falls back to table-level invalidation</li>
 * </ul>
 */
public class IcebergExternalMetaCache extends AbstractExternalMetaCache {
    private static final Logger LOG = LogManager.getLogger(IcebergExternalMetaCache.class);

    public static final String ENGINE = "iceberg";
    public static final String ENTRY_TABLE = "table";
    public static final String ENTRY_SNAPSHOT = "snapshot";
    public static final String ENTRY_PARTITION = "partition";
    public static final String ENTRY_VIEW = "view";
    public static final String ENTRY_MANIFEST = "manifest";
    public static final String ENTRY_SCHEMA = "schema";
    private static final long DEFAULT_MANIFEST_CACHE_CAPACITY = 100_000L;

    private final EntryHandle<NameMapping, IcebergTableCacheValue> tableEntry;
    private final EntryHandle<IcebergSnapshotEntryKey, IcebergSnapshotCacheValue> snapshotEntry;
    private final EntryHandle<NameMapping, View> viewEntry;
    private final EntryHandle<IcebergSnapshotEntryKey, IcebergPartitionInfo> partitionEntry;
    private final EntryHandle<IcebergManifestEntryKey, ManifestCacheValue> manifestEntry;
    private final EntryHandle<IcebergSchemaCacheKey, SchemaCacheValue> schemaEntry;
    private final IcebergFileIOTracker fileIoTracker = new IcebergFileIOTracker();

    public IcebergExternalMetaCache(ExecutorService refreshExecutor) {
        this(refreshExecutor, new ExternalMetaCacheBudgetManager(java.util.OptionalLong.empty()));
    }

    public IcebergExternalMetaCache(ExecutorService refreshExecutor, ExternalMetaCacheBudgetManager budgetManager) {
        super(ENGINE, refreshExecutor, budgetManager);
        tableEntry = registerEntry(MetaCacheEntryDef.of(ENTRY_TABLE, NameMapping.class, IcebergTableCacheValue.class,
                this::loadTableCacheValue, defaultEntryCacheSpec(),
                MetaCacheEntryInvalidation.forNameMapping(nameMapping -> nameMapping))
                .withSizeEstimator(this::prepareTableForCachePublication)
                .withReplacementListener(this::retireTableGeneration)
                .withUnpublishedValueRetirer(IcebergTableCacheValue::retire)
                .withRemovalListener(value -> {
                    value.retire();
                    return Boolean.TRUE;
                }, (key, token) -> invalidateRelatedEntriesOnTableRemoval(key))
                .withStrongValues());
        snapshotEntry = registerEntry(MetaCacheEntryDef.contextualOnly(ENTRY_SNAPSHOT,
                IcebergSnapshotEntryKey.class, IcebergSnapshotCacheValue.class, defaultEntryCacheSpec(),
                MetaCacheEntryInvalidation.forNameMapping(IcebergSnapshotEntryKey::getNameMapping))
                .withSizeEstimator((key, value) -> value.prepareForCachePublication(key)));
        partitionEntry = registerEntry(MetaCacheEntryDef.contextualOnly(ENTRY_PARTITION,
                IcebergSnapshotEntryKey.class, IcebergPartitionInfo.class, defaultEntryCacheSpec(),
                MetaCacheEntryInvalidation.forNameMapping(IcebergSnapshotEntryKey::getNameMapping))
                .withSizeEstimator((key, value) -> IcebergCacheSizeEstimator.estimateSnapshotEntry(key,
                        new IcebergSnapshotCacheValue(value,
                                new IcebergSnapshot(key.getSnapshotId(), 0)))));
        viewEntry = registerEntry(MetaCacheEntryDef.of(ENTRY_VIEW, NameMapping.class, View.class, this::loadView,
                defaultEntryCacheSpec(), MetaCacheEntryInvalidation.forNameMapping(nameMapping -> nameMapping)));
        manifestEntry = registerEntry(MetaCacheEntryDef.contextualOnly(ENTRY_MANIFEST, IcebergManifestEntryKey.class,
                ManifestCacheValue.class,
                CacheSpec.of(false, CacheSpec.CACHE_NO_TTL, DEFAULT_MANIFEST_CACHE_CAPACITY))
                .withSizeEstimator((key, value) -> MetaCacheSizeEstimator.estimateSafely(
                        "iceberg_manifest_preparation_failed",
                        () -> IcebergCacheSizeEstimator.estimateManifestEntry(key, value))));
        // Schema values are keyed by an immutable (table uuid, schemaId) pair, so a timed
        // refresh can never observe new content; it would also invoke the default loader
        // outside the catalog execution authenticator scope. Misses load contextually.
        schemaEntry = registerEntry(MetaCacheEntryDef.of(ENTRY_SCHEMA, IcebergSchemaCacheKey.class,
                SchemaCacheValue.class, this::loadSchemaCacheValue, defaultSchemaCacheSpec(), false,
                MetaCacheEntryInvalidation.forNameMapping(IcebergSchemaCacheKey::getNameMapping)));
    }

    public Table getIcebergTable(ExternalTable dorisTable) {
        NameMapping nameMapping = dorisTable.getOrBuildNameMapping();
        IcebergTableCacheValue.Lease lease = statementLease(nameMapping);
        if (lease != null) {
            return lease.getIcebergTable();
        }
        throw new IllegalStateException("Iceberg table access outside a statement must use a scoped borrower");
    }

    ThreadPoolExecutor getIcebergTableExecutor(ExternalTable dorisTable) {
        IcebergTableCacheValue.Lease lease = statementLease(dorisTable.getOrBuildNameMapping());
        if (lease == null || lease.getPlanningExecutor() == null) {
            return dorisTable.getCatalog().getThreadPoolWithPreAuth();
        }
        return lease.getPlanningExecutor();
    }

    <T> T withIcebergTable(ExternalTable dorisTable, Function<Table, T> action) {
        return withIcebergTableGeneration(dorisTable,
                (table, enableMappingVarbinary, enableMappingTimestampTz) -> action.apply(table));
    }

    <T> T withIcebergTableGeneration(ExternalTable dorisTable, TableGenerationAction<T> action) {
        NameMapping nameMapping = dorisTable.getOrBuildNameMapping();
        IcebergTableCacheValue.Lease lease = statementLease(nameMapping);
        if (lease != null) {
            IcebergTableCacheValue value = lease.getValue();
            return executeForGeneration(value, nameMapping.getCtlId(), ignored -> action.apply(
                    lease.getIcebergTable(), value.isEnableMappingVarbinary(), value.isEnableMappingTimestampTz()));
        }
        try (IcebergTableCacheValue.Lease operationLease = borrow(nameMapping)) {
            IcebergTableCacheValue value = operationLease.getValue();
            return executeForGeneration(value, nameMapping.getCtlId(), ignored -> action.apply(
                    operationLease.getIcebergTable(), value.isEnableMappingVarbinary(),
                    value.isEnableMappingTimestampTz()));
        }
    }

    @FunctionalInterface
    interface TableGenerationAction<T> {
        T apply(Table table, boolean enableMappingVarbinary, boolean enableMappingTimestampTz);
    }

    @VisibleForTesting
    Table getWritableIcebergTable(ExternalTable dorisTable) {
        return getWritableIcebergTable(dorisTable, null);
    }

    /**
     * Acquire a writable table for a caller that retains the {@code IcebergMetadataOps} of the
     * generation its operation was dispatched on (a DDL method of that ops instance, a DML
     * transaction). The acquisition fails when the catalog has moved to a different generation,
     * so the caller's later updates - executed through its retained ops and authenticator -
     * can never operate a newer generation's handle.
     */
    @VisibleForTesting
    Table getWritableIcebergTable(ExternalTable dorisTable, @Nullable IcebergMetadataOps expectedOps) {
        NameMapping nameMapping = dorisTable.getOrBuildNameMapping();
        CatalogIf catalog = getCatalog(nameMapping.getCtlId());
        if (catalog == null) {
            throw new RuntimeException("Cannot find catalog " + nameMapping.getCtlId()
                    + " when loading a writable Iceberg table");
        }
        // DDL/actions must start from the live catalog generation. DML that was planned against a
        // retained read generation wraps this live table separately in IcebergTransaction. The
        // authenticator, ops and loaded handle must all come from that one generation, so the
        // acquisition is re-validated afterwards: a concurrent property/credential ALTER can reset
        // and reinitialize the catalog mid-flight without retiring this engine's cache group.
        ExecutionAuthenticator authenticator = requireExecutionAuthenticator(catalog);
        IcebergMetadataOps ops = resolveMetadataOps(catalog);
        if (expectedOps != null && ops != expectedOps) {
            throw catalogGenerationMoved(nameMapping);
        }
        SessionContext sessionContext = SessionContext.current();
        Table table = execute(authenticator, () -> sessionContext.getDelegatedCredential().isPresent()
                ? ops.loadTable(sessionContext, nameMapping.getRemoteDbName(), nameMapping.getRemoteTblName())
                : ops.loadTable(nameMapping.getRemoteDbName(), nameMapping.getRemoteTblName()));
        ensureCatalogGenerationStable(catalog, ops, authenticator, nameMapping);
        trackManifestFileIo(nameMapping, ops, table);
        return table;
    }

    public WritableTableLease acquireWritableIcebergTable(ExternalTable dorisTable) {
        return acquireWritableIcebergTable(dorisTable, null);
    }

    public WritableTableLease acquireWritableIcebergTable(
            ExternalTable dorisTable, @Nullable IcebergMetadataOps expectedOps) {
        NameMapping nameMapping = dorisTable.getOrBuildNameMapping();
        MetaCacheEntry<IcebergManifestEntryKey, ManifestCacheValue> retainedManifestEntry =
                manifestEntry.get(nameMapping.getCtlId());
        CatalogIf catalog = getCatalog(nameMapping.getCtlId());
        if (catalog == null) {
            throw new RuntimeException("Cannot find catalog " + nameMapping.getCtlId()
                    + " when loading a writable Iceberg table");
        }
        if (catalog instanceof IcebergExternalCatalog) {
            IcebergExternalCatalog icebergCatalog = (IcebergExternalCatalog) catalog;
            try (IcebergExternalCatalog.TableLoadContext context = icebergCatalog.beginTableLoad()) {
                IcebergMetadataOps ops = context.getOps();
                if (expectedOps != null && ops != expectedOps) {
                    throw catalogGenerationMoved(nameMapping);
                }
                Table table;
                try {
                    SessionContext sessionContext = SessionContext.current();
                    table = sessionContext.getDelegatedCredential().isPresent()
                            ? context.loadTable(sessionContext,
                                    nameMapping.getRemoteDbName(), nameMapping.getRemoteTblName())
                            : context.loadTable(nameMapping.getRemoteDbName(), nameMapping.getRemoteTblName());
                } catch (Exception e) {
                    throw new RuntimeException(ExceptionUtils.getRootCauseMessage(e), e);
                }
                // REST, Glue and S3 Tables SDK trackers own their per-table FileIO. Doris only
                // retains the catalog generation here so the tracker outlives this table lease.
                try (TableResourceOwner owner = new TableResourceOwner(() -> { })) {
                    ensureCatalogGenerationStable(catalog, ops, context.getAuthenticator(), nameMapping,
                            context.isEnableMappingVarbinary(), context.isEnableMappingTimestampTz());
                    owner.add(context.promote()::close);
                    IcebergRuntimeContext runtimeContext = new IcebergRuntimeContext(
                            context.getAuthenticator(), ops, ops.getThreadPoolWithPreAuth(),
                            retainedManifestEntry,
                            context.getMetastoreProperties(), context.getStorageProperties());
                    WritableTableLease lease = new WritableTableLease(
                            table, ops, runtimeContext, context.isEnableMappingVarbinary(),
                            context.isEnableMappingTimestampTz(), owner.cleanup());
                    trackManifestFileIo(nameMapping, ops, table);
                    owner.transfer();
                    return lease;
                }
            }
        }
        if (catalog instanceof HMSExternalCatalog) {
            HMSExternalCatalog hmsCatalog = (HMSExternalCatalog) catalog;
            try (HMSExternalCatalog.IcebergTableLoadContext context = hmsCatalog.beginIcebergTableLoad()) {
                IcebergMetadataOps ops = context.getOps();
                if (expectedOps != null && ops != expectedOps) {
                    throw catalogGenerationMoved(nameMapping);
                }
                boolean enableMappingVarbinary = context.isEnableMappingVarbinary();
                boolean enableMappingTimestampTz = context.isEnableMappingTimestampTz();
                Table table;
                try {
                    table = context.loadTable(nameMapping.getRemoteDbName(), nameMapping.getRemoteTblName());
                } catch (Exception e) {
                    throw new RuntimeException(ExceptionUtils.getRootCauseMessage(e), e);
                }
                // The SDK tracker is the sole FileIO close owner; the cache value retains its
                // catalog generation until every borrower releases the frozen table.
                try (TableResourceOwner owner = new TableResourceOwner(() -> { })) {
                    ensureCatalogGenerationStable(catalog, ops, context.getAuthenticator(), nameMapping,
                            enableMappingVarbinary, enableMappingTimestampTz);
                    owner.add(context.promote()::close);
                    IcebergRuntimeContext runtimeContext = new IcebergRuntimeContext(
                            context.getAuthenticator(), ops, context.getExecutor(),
                            retainedManifestEntry,
                            context.getMetastoreProperties(), context.getStorageProperties());
                    WritableTableLease lease = new WritableTableLease(
                            table, ops, runtimeContext, enableMappingVarbinary,
                            enableMappingTimestampTz, owner.cleanup());
                    trackManifestFileIo(nameMapping, ops, table);
                    owner.transfer();
                    return lease;
                }
            }
        }
        throw new RuntimeException("Only support 'hms' and 'iceberg' type for iceberg table");
    }

    Table getQueryScopedIcebergTable(ExternalTable dorisTable) {
        NameMapping nameMapping = dorisTable.getOrBuildNameMapping();
        IcebergTableCacheValue tableValue = statementValue(nameMapping);
        return createQueryTable(nameMapping, tableValue);
    }

    /** Resolve the current table generation, exposing the handle and its captured context together. */
    IcebergTableCacheValue getTableCacheValue(ExternalTable dorisTable) {
        NameMapping nameMapping = dorisTable.getOrBuildNameMapping();
        return statementValue(nameMapping);
    }

    /** Query-scoped view of an already-resolved generation; see {@link #getTableCacheValue}. */
    Table createQueryScopedTable(ExternalTable dorisTable, IcebergTableCacheValue tableValue) {
        return createQueryTable(dorisTable.getOrBuildNameMapping(), tableValue);
    }

    private Table createQueryTable(
            NameMapping nameMapping, IcebergTableCacheValue tableValue) {
        boolean isolateForQueries = tableValue.isQueryIsolationPrepared()
                || snapshotEntry.get(nameMapping.getCtlId()).isWeightAccounting();
        if (!isolateForQueries) {
            return tableValue.getIcebergTable();
        }
        Table queryTable = tableValue.newQueryScopedTable();
        IcebergSnapshotCacheValue.loadQueryMetadataForStatement(queryTable);
        return queryTable;
    }

    public IcebergSnapshotCacheValue getSnapshotCache(ExternalTable dorisTable) {
        NameMapping nameMapping = dorisTable.getOrBuildNameMapping();
        IcebergTableCacheValue.Lease statementLease = statementLease(nameMapping);
        if (statementLease != null) {
            return getSnapshotCache(dorisTable, nameMapping, statementLease.getValue());
        }
        try (IcebergTableCacheValue.Lease operationLease = borrow(nameMapping)) {
            return getSnapshotCache(dorisTable, nameMapping, operationLease.getValue())
                    .withoutRetainedTable();
        }
    }

    /** The action must return metadata derived from the snapshot rather than retain its table. */
    public <T> T withSnapshotCacheValue(
            ExternalTable dorisTable, Function<IcebergSnapshotCacheValue, T> action) {
        NameMapping nameMapping = dorisTable.getOrBuildNameMapping();
        IcebergTableCacheValue.Lease statementLease = statementLease(nameMapping);
        if (statementLease != null) {
            return action.apply(getSnapshotCache(dorisTable, nameMapping, statementLease.getValue()));
        }
        try (IcebergTableCacheValue.Lease operationLease = borrow(nameMapping)) {
            return action.apply(getSnapshotCache(dorisTable, nameMapping, operationLease.getValue()));
        }
    }

    /** Build a snapshot bound to an action's retained writable generation without another lookup. */
    public IcebergSnapshotCacheValue getSnapshotForWritableLease(
            ExternalTable dorisTable, WritableTableLease lease) {
        Table table = lease.getTable();
        return execute(lease.getAuthenticator(), () -> loadSnapshotProjection(
                dorisTable, table, table, IcebergSnapshotCacheValue.retainCurrentSnapshotJson(table),
                true, lease.getAuthenticator(), lease.isEnableMappingVarbinary(),
                lease.isEnableMappingTimestampTz())
                .bindCapturedAuthenticator(lease.getAuthenticator())
                .bindRuntimeContext(lease.getRuntimeContext())
                .bindSchemaMappingOptions(lease.isEnableMappingVarbinary(),
                        lease.isEnableMappingTimestampTz()));
    }

    private IcebergSnapshotCacheValue getSnapshotCache(
            ExternalTable dorisTable, NameMapping nameMapping, IcebergTableCacheValue tableValue) {
        Table retainedTable = tableValue.getRetainedIcebergTable();
        Optional<IcebergSnapshotEntryKey> optionalKey =
                IcebergSnapshotEntryKey.tryCreate(nameMapping, retainedTable);
        if (IcebergUtils.useSessionCatalog(dorisTable) || retainedTable.io() instanceof VendedS3FileIO
                || !optionalKey.isPresent()) {
            boolean isolateForQueries = tableValue.isQueryIsolationPrepared();
            return executeForGeneration(tableValue, nameMapping.getCtlId(),
                    authenticator -> loadSnapshotProjection(
                            dorisTable,
                            isolateForQueries ? tableValue.newQueryScopedTable()
                                    : tableValue.getIcebergTable(),
                            tableValue.getRetainedIcebergTable(),
                            tableValue.getRetainedCurrentSnapshotJson(), isolateForQueries,
                            authenticator, tableValue.isEnableMappingVarbinary(),
                            tableValue.isEnableMappingTimestampTz())
                            .bindCapturedAuthenticator(authenticator)
                            .bindRuntimeContext(tableValue.getRuntimeContext())
                            .bindSourceGeneration(tableValue)
                            .bindSchemaMappingOptions(tableValue.isEnableMappingVarbinary(),
                                    tableValue.isEnableMappingTimestampTz()));
        }
        IcebergSnapshotEntryKey key = optionalKey.get();
        MetaCacheEntry<IcebergSnapshotEntryKey, IcebergSnapshotCacheValue> entry =
                snapshotEntry.get(nameMapping.getCtlId());
        boolean isolateForQueries = tableValue.isQueryIsolationPrepared()
                || entry.isWeightAccounting();
        Function<IcebergSnapshotEntryKey, IcebergSnapshotCacheValue> projectionLoader =
                ignored -> executeForGeneration(tableValue, nameMapping.getCtlId(), authenticator -> {
                    Table projectionTable = isolateForQueries
                            ? tableValue.newQueryScopedTable() : tableValue.getIcebergTable();
                    IcebergSnapshotCacheValue value = loadSnapshotProjection(
                            dorisTable, projectionTable,
                            tableValue.getRetainedIcebergTable(),
                            tableValue.getRetainedCurrentSnapshotJson(), isolateForQueries,
                            authenticator, tableValue.isEnableMappingVarbinary(),
                            tableValue.isEnableMappingTimestampTz())
                            .bindCapturedAuthenticator(authenticator)
                            .bindRuntimeContext(tableValue.getRuntimeContext())
                            .bindSourceGeneration(tableValue)
                            .bindSchemaMappingOptions(tableValue.isEnableMappingVarbinary(),
                                    tableValue.isEnableMappingTimestampTz());
                    if (entry.isWeightAccounting()) {
                        value.prepareForCachePublication(key);
                    }
                    return value;
                });
        IcebergSnapshotCacheValue snapshotValue = entry.get(key, projectionLoader);
        if (!sharesOperationalResources(tableValue, snapshotValue)) {
            // A hit frozen on a previous handle of the same metadata generation keeps that handle's
            // FileIO (vended credentials). Whether or not the base entry publishes handles, scans
            // bind to the projection, so rebuild it from the handle this lookup just obtained.
            entry.invalidateKeyIfSame(key, snapshotValue);
            snapshotValue = entry.get(key, projectionLoader);
        }
        MetaCacheEntry<NameMapping, IcebergTableCacheValue> tables =
                tableEntry.getIfInitialized(nameMapping.getCtlId());
        if (tables == null) {
            // The catalog group was retired mid-lookup; the caller keeps its immutable value and
            // nothing published remains to revalidate against.
            entry.invalidateKeyIfSame(key, snapshotValue);
            return snapshotValue;
        }
        IcebergTableCacheValue currentTable = tables.peekIfPresent(nameMapping);
        if (tables.isEffectivelyEnabled()
                && (currentTable == null || !tableValue.isSameOperationalGeneration(currentTable))) {
            // A query may have captured the previous table immediately before refresh publication,
            // or loaded through a table handle that was never admitted (weight rejection). It can
            // use that immutable value, but must not republish a projection no later lookup can
            // reach or one frozen on superseded operational resources. (An ineffective table entry
            // never publishes; its physically keyed projections stay reusable and are revalidated
            // against the fresh handle above.)
            entry.invalidateKeyIfSame(key, snapshotValue);
        }
        return snapshotValue;
    }

    @VisibleForTesting
    IcebergSnapshotCacheValue getSnapshotCacheWithRetainedTableForTest(ExternalTable dorisTable) {
        NameMapping nameMapping = dorisTable.getOrBuildNameMapping();
        try (IcebergTableCacheValue.Lease operationLease = borrow(nameMapping)) {
            return getSnapshotCache(dorisTable, nameMapping, operationLease.getValue());
        }
    }

    public List<Snapshot> getSnapshotList(ExternalTable dorisTable) {
        Table icebergTable = getQueryScopedIcebergTable(dorisTable);
        List<Snapshot> snapshots = com.google.common.collect.Lists.newArrayList();
        com.google.common.collect.Iterables.addAll(snapshots, icebergTable.snapshots());
        return snapshots;
    }

    public View getIcebergView(ExternalTable dorisTable) {
        NameMapping nameMapping = dorisTable.getOrBuildNameMapping();
        return viewEntry.get(nameMapping.getCtlId()).get(nameMapping);
    }

    public IcebergSchemaCacheValue getIcebergViewSchemaCacheValue(ExternalTable dorisTable, long schemaId) {
        try {
            return dorisTable.getCatalog().getExecutionAuthenticator().execute(() -> {
                View view = getIcebergView(dorisTable);
                Schema viewSchema = schemaId == IcebergUtils.NEWEST_SCHEMA_ID
                        ? view.schema() : view.schemas().get((int) schemaId);
                Preconditions.checkNotNull(viewSchema,
                        "Schema for view %s.%s is null", dorisTable.getDbName(), dorisTable.getName());
                NameMapping nameMapping = dorisTable.getOrBuildNameMapping();
                boolean enableMappingVarbinary = dorisTable.getCatalog().getEnableMappingVarbinary();
                boolean enableMappingTimestampTz = dorisTable.getCatalog().getEnableMappingTimestampTz();
                // View UUIDs isolate recreated views; mapping options identify the schema projection.
                IcebergSchemaCacheKey key = new IcebergSchemaCacheKey(
                        nameMapping, "view:" + view.uuid(), viewSchema.schemaId(),
                        enableMappingVarbinary, enableMappingTimestampTz);
                return (IcebergSchemaCacheValue) schemaEntry.get(nameMapping.getCtlId()).get(key, ignored -> {
                    IcebergSchemaCacheValue value = new IcebergSchemaCacheValue(
                            IcebergUtils.parseSchema(viewSchema, enableMappingVarbinary, enableMappingTimestampTz),
                            Collections.emptyList());
                    value.validateSchema();
                    return value;
                });
            });
        } catch (Exception e) {
            throw new RuntimeException(ExceptionUtils.getRootCauseMessage(e), e);
        }
    }

    public IcebergSchemaCacheValue getIcebergSchemaCacheValue(NameMapping nameMapping, long schemaId) {
        IcebergTableCacheValue.Lease statementLease = statementLease(nameMapping);
        if (statementLease != null) {
            return getIcebergSchemaCacheValue(nameMapping, schemaId, statementLease.getValue());
        }
        try (IcebergTableCacheValue.Lease operationLease = borrow(nameMapping)) {
            return getIcebergSchemaCacheValue(nameMapping, schemaId, operationLease.getValue());
        }
    }

    private IcebergSchemaCacheValue getIcebergSchemaCacheValue(
            NameMapping nameMapping, long schemaId, IcebergTableCacheValue tableValue) {
        return getIcebergSchemaCacheValue(nameMapping, schemaId, tableValue.getRetainedIcebergTable(),
                tableValue.getAuthenticator(), tableValue.isEnableMappingVarbinary(),
                tableValue.isEnableMappingTimestampTz(), tableValue.getRuntimeContext());
    }

    IcebergSchemaCacheValue getIcebergSchemaCacheValue(
            NameMapping nameMapping, long schemaId, Table retainedTable) {
        CatalogIf<?> catalog = getCatalog(nameMapping.getCtlId());
        if (!(catalog instanceof ExternalCatalog)) {
            return getIcebergSchemaCacheValue(nameMapping, schemaId, retainedTable,
                    new ExecutionAuthenticator() { }, false, false, null);
        }
        ExecutionAuthenticator authenticator = requireExecutionAuthenticator(catalog);
        ExternalCatalog externalCatalog = (ExternalCatalog) catalog;
        return getIcebergSchemaCacheValue(nameMapping, schemaId, retainedTable, authenticator,
                externalCatalog.getEnableMappingVarbinary(), externalCatalog.getEnableMappingTimestampTz(), null);
    }

    IcebergSchemaCacheValue getIcebergSchemaCacheValue(NameMapping nameMapping, long schemaId, Table retainedTable,
            ExecutionAuthenticator authenticator,
            boolean enableMappingVarbinary, boolean enableMappingTimestampTz) {
        return getIcebergSchemaCacheValue(nameMapping, schemaId, retainedTable, authenticator,
                enableMappingVarbinary, enableMappingTimestampTz, null);
    }

    IcebergSchemaCacheValue getIcebergSchemaCacheValue(NameMapping nameMapping, long schemaId, Table retainedTable,
            ExecutionAuthenticator authenticator,
            boolean enableMappingVarbinary, boolean enableMappingTimestampTz,
            @Nullable IcebergRuntimeContext runtimeContext) {
        Optional<IcebergSnapshotEntryKey> generation = IcebergSnapshotEntryKey.tryCreate(nameMapping, retainedTable);
        if (!generation.isPresent()) {
            return (IcebergSchemaCacheValue) loadSchemaCacheValue(
                    new IcebergSchemaCacheKey(nameMapping, "", schemaId,
                            retainedTable.spec().specId(), retainedTable.schema().schemaId(),
                            enableMappingVarbinary, enableMappingTimestampTz),
                    retainedTable, authenticator, runtimeContext);
        }
        IcebergSchemaCacheKey key = new IcebergSchemaCacheKey(
                nameMapping, generation.get().getTableUuid(), schemaId, retainedTable.spec().specId(),
                retainedTable.schema().schemaId(),
                enableMappingVarbinary, enableMappingTimestampTz);
        MetaCacheEntry<IcebergSchemaCacheKey, SchemaCacheValue> entry = schemaEntry.get(nameMapping.getCtlId());
        SchemaCacheValue schemaCacheValue = entry
                .get(key, ignored -> loadSchemaCacheValue(key, retainedTable, authenticator, runtimeContext));
        MetaCacheEntry<NameMapping, IcebergTableCacheValue> tables =
                tableEntry.getIfInitialized(nameMapping.getCtlId());
        if (tables == null) {
            entry.invalidateKeyIfSame(key, schemaCacheValue);
            return (IcebergSchemaCacheValue) schemaCacheValue;
        }
        IcebergTableCacheValue currentTable = tables.peekIfPresent(nameMapping);
        Optional<IcebergSnapshotEntryKey> currentGeneration = currentTable == null
                ? Optional.empty()
                : IcebergSnapshotEntryKey.tryCreate(nameMapping, currentTable.getRetainedIcebergTable());
        if (tables.isEffectivelyEnabled() && (!currentGeneration.isPresent()
                || !currentGeneration.get().getTableUuid().equals(generation.get().getTableUuid()))) {
            // No published base table (replaced, expired or rejected at admission) can vouch for
            // this projection; keep it out of the count-bounded schema cache.
            entry.invalidateKeyIfSame(key, schemaCacheValue);
        }
        return (IcebergSchemaCacheValue) schemaCacheValue;
    }

    public ManifestCacheValue getManifestCacheValue(ExternalTable dorisTable,
            org.apache.iceberg.ManifestFile manifest,
            Table icebergTable,
            @Nullable IcebergRuntimeContext runtimeContext,
            Consumer<Boolean> cacheHitRecorder) {
        NameMapping nameMapping = dorisTable.getOrBuildNameMapping();
        IcebergManifestEntryKey key = IcebergManifestEntryKey.of(manifest);
        MetaCacheEntry<IcebergManifestEntryKey, ManifestCacheValue> retainedManifestEntry =
                resolveManifestEntry(nameMapping.getCtlId(), runtimeContext);
        return getManifestCacheValue(retainedManifestEntry, key,
                ignored -> loadManifestCacheValue(
                        manifest, icebergTable, key.getContent(), retainedManifestEntry),
                cacheHitRecorder);
    }

    @VisibleForTesting
    ManifestCacheValue getManifestCacheValue(long catalogId, @Nullable IcebergRuntimeContext runtimeContext,
            IcebergManifestEntryKey key, Function<IcebergManifestEntryKey, ManifestCacheValue> loader,
            Consumer<Boolean> cacheHitRecorder) {
        return getManifestCacheValue(resolveManifestEntry(catalogId, runtimeContext), key, loader, cacheHitRecorder);
    }

    private ManifestCacheValue getManifestCacheValue(
            MetaCacheEntry<IcebergManifestEntryKey, ManifestCacheValue> manifestEntry,
            IcebergManifestEntryKey key, Function<IcebergManifestEntryKey, ManifestCacheValue> loader,
            Consumer<Boolean> cacheHitRecorder) {
        boolean hit = manifestEntry.peekIfPresent(key) != null;
        if (cacheHitRecorder != null) {
            cacheHitRecorder.accept(hit);
        }
        return manifestEntry.get(key, loader);
    }

    private MetaCacheEntry<IcebergManifestEntryKey, ManifestCacheValue> resolveManifestEntry(
            long catalogId, @Nullable IcebergRuntimeContext runtimeContext) {
        return runtimeContext == null ? manifestEntry.get(catalogId) : runtimeContext.getManifestEntry();
    }

    @Override
    public boolean supportsInvalidationWithoutCatalogEntries() {
        // Retained writers can refill SDK caches after refresh retires the Doris entry group.
        return true;
    }

    @Override
    public void invalidateCatalog(long catalogId) {
        // Collect while the entries are still enumerable, drop only after the entries are
        // detached: a load racing a pre-detach drop could repopulate the SDK content cache
        // for a FileIO this reset already cleaned.
        List<FileIO> retainedFileIos = collectManifestFileIos(catalogId);
        super.invalidateCatalog(catalogId);
        dropManifestFileIoCaches(retainedFileIos);
    }

    @Override
    public void invalidateCatalogEntries(long catalogId) {
        // A retained table generation also retains this group's manifest entry. Retire the
        // complete group so pre-reset scans hold a closed entry: they may finish by loading
        // directly, but can neither consume nor publish the replacement generation's payloads.
        invalidateCatalog(catalogId);
    }

    private IcebergTableCacheValue loadTableCacheValue(NameMapping nameMapping) {
        return loadTableCacheValue(nameMapping, SessionContext.empty());
    }

    private IcebergTableCacheValue loadTableCacheValue(NameMapping nameMapping, SessionContext sessionContext) {
        MetaCacheEntry<IcebergManifestEntryKey, ManifestCacheValue> retainedManifestEntry =
                manifestEntry.get(nameMapping.getCtlId());
        CatalogIf catalog = getCatalog(nameMapping.getCtlId());
        if (catalog == null) {
            throw new RuntimeException(String.format("Cannot find catalog %d when loading table %s/%s.",
                    nameMapping.getCtlId(), nameMapping.getLocalDbName(), nameMapping.getLocalTblName()));
        }

        if (catalog instanceof IcebergExternalCatalog) {
            IcebergExternalCatalog icebergCatalog = (IcebergExternalCatalog) catalog;
            try (IcebergExternalCatalog.TableLoadContext context = icebergCatalog.beginTableLoad()) {
                IcebergMetadataOps ops = context.getOps();
                boolean enableMappingVarbinary = context.isEnableMappingVarbinary();
                boolean enableMappingTimestampTz = context.isEnableMappingTimestampTz();
                Table table;
                try {
                    table = sessionContext.getDelegatedCredential().isPresent()
                            ? context.loadTable(sessionContext,
                                    nameMapping.getRemoteDbName(), nameMapping.getRemoteTblName())
                            : context.loadTable(nameMapping.getRemoteDbName(), nameMapping.getRemoteTblName());
                } catch (Exception e) {
                    throw new RuntimeException(ExceptionUtils.getRootCauseMessage(e), e);
                }
                try (TableResourceOwner owner = new TableResourceOwner(() -> { })) {
                    ensureCatalogGenerationStable(catalog, ops, context.getAuthenticator(), nameMapping,
                            enableMappingVarbinary, enableMappingTimestampTz);
                    try (TableResourceOwner catalogOwner = new TableResourceOwner(context.promote()::close)) {
                        IcebergTableCacheValue value = execute(context.getAuthenticator(), () -> createLoadedTableValue(
                                nameMapping, table, ops, ops.getThreadPoolWithPreAuth(), context.getAuthenticator(),
                                retainedManifestEntry,
                                context.getMetastoreProperties(), context.getStorageProperties(),
                                enableMappingVarbinary, enableMappingTimestampTz,
                                owner, catalogOwner.cleanup()));
                        owner.transfer();
                        catalogOwner.transfer();
                        return value;
                    }
                }
            }
        }
        if (catalog instanceof HMSExternalCatalog) {
            HMSExternalCatalog hmsCatalog = (HMSExternalCatalog) catalog;
            try (HMSExternalCatalog.IcebergTableLoadContext context = hmsCatalog.beginIcebergTableLoad()) {
                IcebergMetadataOps ops = context.getOps();
                boolean enableMappingVarbinary = context.isEnableMappingVarbinary();
                boolean enableMappingTimestampTz = context.isEnableMappingTimestampTz();
                Table table;
                try {
                    table = context.loadTable(nameMapping.getRemoteDbName(), nameMapping.getRemoteTblName());
                } catch (Exception e) {
                    throw new RuntimeException(ExceptionUtils.getRootCauseMessage(e), e);
                }
                try (TableResourceOwner owner = new TableResourceOwner(() -> { })) {
                    ensureCatalogGenerationStable(catalog, ops, context.getAuthenticator(), nameMapping,
                            enableMappingVarbinary, enableMappingTimestampTz);
                    try (TableResourceOwner catalogOwner = new TableResourceOwner(context.promote()::close)) {
                        IcebergTableCacheValue value = execute(context.getAuthenticator(), () -> createLoadedTableValue(
                                nameMapping, table, ops, context.getExecutor(), context.getAuthenticator(),
                                retainedManifestEntry,
                                context.getMetastoreProperties(), context.getStorageProperties(),
                                enableMappingVarbinary, enableMappingTimestampTz,
                                owner, catalogOwner.cleanup()));
                        owner.transfer();
                        catalogOwner.transfer();
                        return value;
                    }
                }
            }
        }

        throw new RuntimeException("Only support 'hms' and 'iceberg' type for iceberg table");
    }

    private IcebergTableCacheValue createLoadedTableValue(NameMapping nameMapping, Table table,
            IcebergMetadataOps ops,
            ThreadPoolExecutor planningExecutor, ExecutionAuthenticator authenticator,
            MetaCacheEntry<IcebergManifestEntryKey, ManifestCacheValue> retainedManifestEntry,
            org.apache.doris.datasource.property.metastore.MetastoreProperties metastoreProperties,
            Map<org.apache.doris.datasource.property.storage.StorageProperties.Type,
                    org.apache.doris.datasource.property.storage.StorageProperties> storageProperties,
            boolean enableMappingVarbinary, boolean enableMappingTimestampTz,
            TableResourceOwner tableOwner, Runnable cleanup) {
        trackManifestFileIo(nameMapping, ops, table);
        IcebergTableCacheValue loaded = new IcebergTableCacheValue(
                table, planningExecutor, () -> null, tableOwner.cleanup(), cleanup);
        try {
            loaded.bindAuthenticator(authenticator);
            loaded.bindRuntimeContext(new IcebergRuntimeContext(
                    authenticator, ops, planningExecutor, retainedManifestEntry,
                    metastoreProperties, storageProperties));
            loaded.bindSchemaMappingOptions(enableMappingVarbinary, enableMappingTimestampTz);
            MetaCacheEntry<NameMapping, IcebergTableCacheValue> currentEntry =
                    tableEntry.getIfInitialized(nameMapping.getCtlId());
            IcebergTableCacheValue currentValue = currentEntry == null
                    ? null : currentEntry.peekIfPresent(nameMapping);
            if (currentValue != null && currentValue.sharesFileIoIdentity(table)) {
                // Adopt the current generation's cleanup token before cache publication. If this
                // load is rejected, its reference is released without closing the shared FileIO;
                // if it replaces current, the last retired generation closes the FileIO once.
                if (!loaded.shareTableCleanupWith(currentValue)) {
                    // The exact shared FileIO was closed after peek but before ownership could be
                    // retained. Suppress the duplicate close and reject this unusable generation.
                    loaded.abandonTableCleanup();
                    tableOwner.transfer();
                    throw catalogGenerationMoved(nameMapping);
                }
                tableOwner.transfer();
            }
            if (currentEntry != null && currentEntry.isWeightAccounting()) {
                prepareTableForCachePublication(nameMapping, loaded);
            }
            return loaded;
        } catch (RuntimeException | Error e) {
            loaded.retire();
            throw e;
        }
    }

    private IcebergTableCacheValue statementValue(NameMapping nameMapping) {
        IcebergTableCacheValue.Lease lease = statementLease(nameMapping);
        if (lease != null) {
            return lease.getValue();
        }
        throw new IllegalStateException("Iceberg table generation access requires a statement scope");
    }

    @Nullable
    private IcebergTableCacheValue.Lease statementLease(NameMapping nameMapping) {
        ConnectContext connectContext = ConnectContext.get();
        StatementContext statementContext = connectContext == null ? null : connectContext.getStatementContext();
        if (statementContext == null) {
            return null;
        }
        String resourceKey = "iceberg-table:" + nameMapping.getCtlId() + "\u0000"
                + nameMapping.getRemoteDbName() + "\u0000" + nameMapping.getRemoteTblName();
        return statementContext.getOrRegisterStatementResource(resourceKey, () -> borrow(nameMapping));
    }

    /** Retain the exact statement generation until asynchronous split planning actually terminates. */
    public Closeable retainStatementTableGenerationForAsyncPlanning(ExternalTable dorisTable) {
        IcebergTableCacheValue.Lease statementLease = statementLease(dorisTable.getOrBuildNameMapping());
        if (statementLease == null) {
            throw new IllegalStateException("Iceberg asynchronous planning requires a statement scope");
        }
        return statementLease.retain();
    }

    private IcebergTableCacheValue.Lease borrow(NameMapping nameMapping) {
        SessionContext sessionContext = SessionContext.current();
        CatalogIf<?> catalog = getCatalog(nameMapping.getCtlId());
        boolean delegated = sessionContext.getDelegatedCredential().isPresent()
                && catalog instanceof IcebergUserSessionCatalog
                && ((IcebergUserSessionCatalog) catalog).useSessionCatalog(sessionContext);
        boolean vended = catalog instanceof IcebergRestExternalCatalog
                && ((IcebergRestExternalCatalog) catalog).isVendedCredentialsEnabled();
        if (delegated || vended) {
            // A live REST table carries its session. Re-enter the SDK on the next statement so a
            // rejected session can be replaced, while retaining one lease throughout this statement.
            IcebergTableCacheValue value = loadTableCacheValue(nameMapping,
                    delegated ? sessionContext : SessionContext.empty());
            IcebergTableCacheValue.Lease lease = value.tryAcquire();
            value.releaseCacheReference();
            value.releaseLoaderReference();
            return java.util.Objects.requireNonNull(lease);
        }
        MetaCacheEntry<NameMapping, IcebergTableCacheValue> entry = tableEntry.get(nameMapping.getCtlId());
        while (true) {
            IcebergTableCacheValue value = entry.get(nameMapping);
            IcebergTableCacheValue.Lease lease = value.tryAcquire();
            if (entry.peekIfPresent(nameMapping) != value) {
                // Disabled, weight-rejected and invalidation-suppressed loads have no cache owner.
                // Retire that owner here; the just-acquired lease remains the sole use boundary.
                value.releaseCacheReference();
            }
            value.releaseLoaderReference();
            if (lease != null) {
                return lease;
            }
        }
    }

    @VisibleForTesting
    IcebergTableCacheValue.Lease borrowForTest(NameMapping nameMapping) {
        return borrow(nameMapping);
    }

    private static ExecutionAuthenticator requireExecutionAuthenticator(CatalogIf<?> catalog) {
        if (!(catalog instanceof ExternalCatalog)) {
            throw new RuntimeException("Iceberg metadata cache requires an external catalog");
        }
        // A credential/storage ALTER can leave the catalog reset-to-uninitialized while queries,
        // actions or transactions still retain this external table. The authenticator exists
        // again only after lazy initialization, which the loads below used to trigger
        // implicitly, so initialize before capturing the generation's execution context.
        ((ExternalCatalog) catalog).makeSureInitialized();
        return ((ExternalCatalog) catalog).getExecutionAuthenticator();
    }

    private <T> T execute(ExecutionAuthenticator authenticator, Callable<T> task) {
        try {
            return authenticator.execute(task);
        } catch (Exception e) {
            throw new RuntimeException(ExceptionUtils.getRootCauseMessage(e), e);
        }
    }

    /**
     * Validate that the catalog still serves the generation this acquisition started from. The
     * check runs after the external load and before the result is used or published, so a
     * concurrent reset turns into a clean retryable failure instead of a handle spliced with the
     * next generation's execution context.
     */
    private void ensureCatalogGenerationStable(CatalogIf<?> catalog, IcebergMetadataOps ops,
            ExecutionAuthenticator authenticator, NameMapping nameMapping) {
        ExternalCatalog externalCatalog = (ExternalCatalog) catalog;
        ensureCatalogGenerationStable(catalog, ops, authenticator, nameMapping,
                externalCatalog.getEnableMappingVarbinary(), externalCatalog.getEnableMappingTimestampTz());
    }

    private void ensureCatalogGenerationStable(CatalogIf<?> catalog, IcebergMetadataOps ops,
            ExecutionAuthenticator authenticator, NameMapping nameMapping,
            boolean enableMappingVarbinary, boolean enableMappingTimestampTz) {
        boolean stable;
        try {
            // Read without re-initializing: a catalog that was reset mid-flight must count as
            // unstable here, not get quietly reinitialized by the validation itself.
            stable = resolveMetadataOps(catalog) == ops
                    && ((ExternalCatalog) catalog).getExecutionAuthenticator() == authenticator
                    && ((ExternalCatalog) catalog).getEnableMappingVarbinary() == enableMappingVarbinary
                    && ((ExternalCatalog) catalog).getEnableMappingTimestampTz() == enableMappingTimestampTz;
        } catch (RuntimeException e) {
            stable = false;
        }
        if (!stable) {
            throw catalogGenerationMoved(nameMapping);
        }
    }

    private static CatalogGenerationChangedException catalogGenerationMoved(NameMapping nameMapping) {
        return new CatalogGenerationChangedException(String.format(
                "Catalog %d was reset while acquiring iceberg table %s.%s, please retry.",
                nameMapping.getCtlId(), nameMapping.getLocalDbName(), nameMapping.getLocalTblName()));
    }

    /** Signals that writable acquisition must restart before any metadata mutation begins. */
    public static final class CatalogGenerationChangedException extends RuntimeException {
        public CatalogGenerationChangedException(String message) {
            super(message);
        }
    }

    MetaCacheSizeEstimate prepareTableForCachePublication(
            NameMapping nameMapping, IcebergTableCacheValue value) {
        return value.prepareForCachePublication(nameMapping);
    }

    private View loadView(NameMapping nameMapping) {
        CatalogIf catalog = getCatalog(nameMapping.getCtlId());
        if (!(catalog instanceof IcebergExternalCatalog)) {
            return null;
        }
        IcebergMetadataOps ops = (IcebergMetadataOps) (((IcebergExternalCatalog) catalog).getMetadataOps());
        try {
            return ((ExternalCatalog) catalog).getExecutionAuthenticator().execute(
                    () -> ops.loadView(nameMapping.getRemoteDbName(), nameMapping.getRemoteTblName()));
        } catch (Exception e) {
            throw new RuntimeException(ExceptionUtils.getRootCauseMessage(e), e);
        }
    }

    private ManifestCacheValue loadManifestCacheValue(org.apache.iceberg.ManifestFile manifest, Table icebergTable,
            ManifestContent content,
            MetaCacheEntry<IcebergManifestEntryKey, ManifestCacheValue> retainedManifestEntry) {
        if (manifest == null || icebergTable == null) {
            String manifestPath = manifest == null ? "null" : manifest.path();
            throw new CacheException("Manifest cache loader context is missing for %s",
                    null, manifestPath);
        }
        try {
            if (content == ManifestContent.DELETES) {
                return loadDeleteFiles(manifest, icebergTable, retainedManifestEntry.isWeightAccounting());
            }
            return loadDataFiles(manifest, icebergTable, retainedManifestEntry.isWeightAccounting());
        } catch (IOException e) {
            throw new CacheException("Failed to read manifest %s", e, manifest.path());
        } finally {
            // invalidateCatalog drops the Iceberg SDK cache after retiring this entry. A retained
            // generation may nevertheless finish a direct load after that drop and recreate the
            // per-FileIO content cache. Every such retired load drops again on completion, so the
            // last reader leaves no SDK cache belonging to the retired generation.
            if (retainedManifestEntry.isClosed()) {
                dropManifestFileIoCache(icebergTable.io());
            }
        }
    }

    private SchemaCacheValue loadSchemaCacheValue(IcebergSchemaCacheKey key) {
        ExternalTable dorisTable = findExternalTable(key.getNameMapping(), ENGINE);
        return dorisTable.initSchemaAndUpdateTime(key).orElseThrow(() ->
                new CacheException("failed to load iceberg schema cache value for: %s.%s.%s, schemaId: %s",
                        null, key.getNameMapping().getCtlId(), key.getNameMapping().getLocalDbName(),
                        key.getNameMapping().getLocalTblName(), key.getSchemaId()));
    }

    private SchemaCacheValue loadSchemaCacheValue(IcebergSchemaCacheKey key, Table retainedTable,
            ExecutionAuthenticator authenticator, @Nullable IcebergRuntimeContext runtimeContext) {
        ExternalTable dorisTable = findExternalTable(key.getNameMapping(), ENGINE);
        dorisTable.setUpdateTime(System.currentTimeMillis());
        boolean isView = dorisTable instanceof IcebergExternalTable
                && ((IcebergExternalTable) dorisTable).isView();
        SchemaCacheValue value = (isView
                ? loadViewSchemaCacheValue(key, Preconditions.checkNotNull(runtimeContext,
                        "Retained Iceberg view schema load requires its catalog generation"))
                : Optional.of(IcebergUtils.buildTableSchemaCacheValue(
                        dorisTable, key.getSchemaId(), retainedTable, authenticator,
                        key.isEnableMappingVarbinary(), key.isEnableMappingTimestampTz())))
                .orElseThrow(() ->
                new CacheException("failed to load iceberg schema cache value for: %s.%s.%s, schemaId: %s",
                        null, key.getNameMapping().getCtlId(), key.getNameMapping().getLocalDbName(),
                        key.getNameMapping().getLocalTblName(), key.getSchemaId()));
        // Contextual miss loaders bypass the default-loader schema validator; ambiguous
        // case-insensitive column names must be rejected on this path too.
        value.validateSchema();
        return value;
    }

    Optional<SchemaCacheValue> loadViewSchemaCacheValue(
            IcebergSchemaCacheKey key, IcebergRuntimeContext runtimeContext) {
        return Optional.of(execute(runtimeContext.getAuthenticator(), () -> {
            View retainedView = runtimeContext.getMetadataOps().loadViewWithinCatalogGeneration(
                    key.getNameMapping().getRemoteDbName(), key.getNameMapping().getRemoteTblName());
            return IcebergUtils.buildViewSchemaCacheValue(retainedView, key.getSchemaId(),
                    key.isEnableMappingVarbinary(), key.isEnableMappingTimestampTz());
        }));
    }

    private void retireTableGeneration(NameMapping nameMapping,
            @Nullable IcebergTableCacheValue previousValue, IcebergTableCacheValue currentValue) {
        if (previousValue == null) {
            return;
        }
        try {
            if (previousValue.isSameOperationalGeneration(currentValue)) {
                if (previousValue.sharesFileIoIdentity(currentValue.getRetainedIcebergTable())) {
                    return;
                }
            }
            MetaCacheEntry<IcebergSnapshotEntryKey, IcebergSnapshotCacheValue> snapshots =
                    snapshotEntry.getIfInitialized(nameMapping.getCtlId());
            if (snapshots != null) {
                // Projections of another metadata generation are unreachable. Projections of the same
                // generation frozen on a previous handle keep that handle's FileIO (vended credentials)
                // and location provider; scans bind to them, so they must be rebuilt from the new handle.
                snapshots.invalidateIf((key, value) -> key.getNameMapping().equals(nameMapping)
                        && (!key.belongsTo(currentValue) || !sharesOperationalResources(currentValue, value)));
            }
            MetaCacheEntry<IcebergSnapshotEntryKey, IcebergPartitionInfo> partitions =
                    partitionEntry.getIfInitialized(nameMapping.getCtlId());
            if (partitions != null) {
                // Partition maps retain no FileIO; preserve reuse across handles of the same
                // physical generation, but retire maps no latest reader can reach anymore.
                partitions.invalidateIf(key -> key.getNameMapping().equals(nameMapping)
                        && !key.belongsTo(currentValue));
            }
            Optional<String> currentUuid = currentValue.getTableUuid();
            MetaCacheEntry<IcebergSchemaCacheKey, SchemaCacheValue> schemas =
                    schemaEntry.getIfInitialized(nameMapping.getCtlId());
            if (schemas != null) {
                schemas.invalidateIf(key -> key.getNameMapping().equals(nameMapping)
                        && (!key.getTableUuid().equals(currentUuid)
                                || key.isEnableMappingVarbinary() != currentValue.isEnableMappingVarbinary()
                                || key.isEnableMappingTimestampTz()
                                        != currentValue.isEnableMappingTimestampTz()));
            }
        } finally {
            // Caffeine REPLACED notifications intentionally do not run the removal listener because
            // the cache reservation transfers to the new generation. Resource ownership does not:
            // retire the old value here and let active statement/async leases delay physical close.
            previousValue.retire();
        }
    }

    private void invalidateRelatedEntriesOnTableRemoval(NameMapping nameMapping) {
        MetaCacheEntry<IcebergSnapshotEntryKey, IcebergSnapshotCacheValue> snapshots =
                snapshotEntry.getIfInitialized(nameMapping.getCtlId());
        if (snapshots != null) {
            snapshots.invalidateIf(key -> key.getNameMapping().equals(nameMapping));
        }
        MetaCacheEntry<IcebergSnapshotEntryKey, IcebergPartitionInfo> partitions =
                partitionEntry.getIfInitialized(nameMapping.getCtlId());
        if (partitions != null) {
            partitions.invalidateIf(key -> key.getNameMapping().equals(nameMapping));
        }
        MetaCacheEntry<IcebergSchemaCacheKey, SchemaCacheValue> schemas =
                schemaEntry.getIfInitialized(nameMapping.getCtlId());
        if (schemas != null) {
            schemas.invalidateIf(key -> key.getNameMapping().equals(nameMapping));
        }
    }

    private static boolean sharesOperationalResources(
            IcebergTableCacheValue currentValue, @Nullable IcebergSnapshotCacheValue projection) {
        if (projection == null) {
            return false;
        }
        Optional<Table> retainedTable = projection.getRetainedIcebergTable();
        // Count-mode projections do not retain a table handle; nothing to rebind (and nothing is
        // planned through a frozen generation, so a stale captured context is inert).
        if (!retainedTable.isPresent()) {
            return true;
        }
        // The captured execution context must match as well: after an auth-only ALTER the frozen
        // handle is operationally equivalent but unplannable under the new context, and serving
        // it would make every retried statement hit the same rejected projection until expiry.
        return currentValue.sharesFileIoIdentity(retainedTable.get())
                && currentValue.getAuthenticator() == projection.getCapturedAuthenticator()
                && currentValue.isEnableMappingVarbinary() == projection.isEnableMappingVarbinary()
                && currentValue.isEnableMappingTimestampTz() == projection.isEnableMappingTimestampTz();
    }

    public static final class WritableTableLease implements AutoCloseable {
        private final Table table;
        private final IcebergMetadataOps ops;
        private final IcebergRuntimeContext runtimeContext;
        private final boolean enableMappingVarbinary;
        private final boolean enableMappingTimestampTz;
        private final ReferenceCountedCleanup cleanup;
        private final AtomicBoolean closed = new AtomicBoolean();

        WritableTableLease(Table table, IcebergMetadataOps ops, IcebergRuntimeContext runtimeContext,
                boolean enableMappingVarbinary, boolean enableMappingTimestampTz, Runnable cleanup) {
            this(table, ops, runtimeContext, enableMappingVarbinary, enableMappingTimestampTz,
                    new ReferenceCountedCleanup(cleanup));
        }

        private WritableTableLease(Table table, IcebergMetadataOps ops, IcebergRuntimeContext runtimeContext,
                boolean enableMappingVarbinary, boolean enableMappingTimestampTz,
                ReferenceCountedCleanup cleanup) {
            this.table = table;
            this.ops = ops;
            this.runtimeContext = runtimeContext;
            this.enableMappingVarbinary = enableMappingVarbinary;
            this.enableMappingTimestampTz = enableMappingTimestampTz;
            this.cleanup = cleanup;
        }

        /** Retain the exact catalog generation for asynchronous work owned by the caller. */
        public WritableTableLease retain() {
            Preconditions.checkState(!closed.get(), "Writable Iceberg table lease is already closed");
            cleanup.retain();
            return new WritableTableLease(table, ops, runtimeContext,
                    enableMappingVarbinary, enableMappingTimestampTz, cleanup);
        }

        public Table getTable() {
            return table;
        }

        public IcebergMetadataOps getOps() {
            return ops;
        }

        public ExecutionAuthenticator getAuthenticator() {
            return runtimeContext.getAuthenticator();
        }

        public IcebergRuntimeContext getRuntimeContext() {
            return runtimeContext;
        }

        boolean isEnableMappingVarbinary() {
            return enableMappingVarbinary;
        }

        boolean isEnableMappingTimestampTz() {
            return enableMappingTimestampTz;
        }

        @Override
        public void close() {
            if (closed.compareAndSet(false, true)) {
                cleanup.release();
            }
        }
    }

    private static final class ReferenceCountedCleanup {
        private final AtomicInteger references = new AtomicInteger(1);
        private final Runnable cleanup;

        private ReferenceCountedCleanup(Runnable cleanup) {
            this.cleanup = cleanup;
        }

        private void retain() {
            int current;
            do {
                current = references.get();
                Preconditions.checkState(current > 0, "Writable Iceberg table lease is already closed");
            } while (!references.compareAndSet(current, current + 1));
        }

        private void release() {
            if (references.decrementAndGet() == 0) {
                cleanup.run();
            }
        }
    }

    private static final class TableResourceOwner implements AutoCloseable {
        private final List<Runnable> cleanups = new ArrayList<>();
        private final AtomicBoolean released = new AtomicBoolean();
        private boolean transferred;

        private TableResourceOwner(Runnable cleanup) {
            cleanups.add(cleanup);
        }

        private void add(Runnable cleanup) {
            cleanups.add(cleanup);
        }

        private Runnable cleanup() {
            return this::release;
        }

        private void transfer() {
            transferred = true;
        }

        private void release() {
            if (!released.compareAndSet(false, true)) {
                return;
            }
            RuntimeException failure = null;
            for (Runnable cleanup : cleanups) {
                try {
                    cleanup.run();
                } catch (RuntimeException e) {
                    if (failure == null) {
                        failure = e;
                    } else {
                        failure.addSuppressed(e);
                    }
                }
            }
            if (failure != null) {
                throw failure;
            }
        }

        @Override
        public void close() {
            if (!transferred) {
                release();
            }
        }
    }

    private IcebergSnapshotCacheValue loadSnapshotProjection(
            ExternalTable dorisTable, Table projectionTable, Table retainedTable,
            String retainedCurrentSnapshotJson, boolean isolateForQueries,
            ExecutionAuthenticator authenticator,
            boolean enableMappingVarbinary, boolean enableMappingTimestampTz) {
        if (!(dorisTable instanceof MTMVRelatedTableIf)) {
            throw new RuntimeException(String.format("Table %s.%s is not a valid MTMV related table.",
                    dorisTable.getDbName(), dorisTable.getName()));
        }
        try {
            IcebergSnapshot latestIcebergSnapshot = IcebergUtils.getLatestIcebergSnapshot(projectionTable);
            // Ordinary scans and SQL-cache versions need only this frozen metadata generation.
            // Partition consumers load the separate, generation-keyed and budgeted view on demand.
            IcebergPartitionInfo icebergPartitionInfo = IcebergPartitionInfo.empty();
            boolean validRelatedTable = IcebergUtils.isValidRelatedTable(projectionTable);
            Optional<Map<Integer, List<String>>> nameMapping =
                    IcebergUtils.getNameMapping(projectionTable);
            IcebergSnapshotCacheValue value = isolateForQueries
                    ? new IcebergSnapshotCacheValue(
                            icebergPartitionInfo, latestIcebergSnapshot, nameMapping,
                            retainedTable, retainedCurrentSnapshotJson)
                    : new IcebergSnapshotCacheValue(
                            icebergPartitionInfo, latestIcebergSnapshot, nameMapping,
                            retainedTable);
            if (validRelatedTable) {
                NameMapping tableIdentity = dorisTable.getOrBuildNameMapping();
                String displayName = dorisTable.getCatalog().getName() + "." + dorisTable.getDbName()
                        + "." + dorisTable.getName();
                Optional<IcebergSnapshotEntryKey> key = IcebergSnapshotEntryKey.tryCreate(tableIdentity, retainedTable);
                boolean useSharedCache = key.isPresent() && !IcebergUtils.useSessionCatalog(dorisTable);
                // Retained work can start after reset retired the group. Capture an existing entry
                // when applicable; direct loads need only the retained metadata and authenticator.
                MetaCacheEntry<IcebergSnapshotEntryKey, IcebergPartitionInfo> partitions = useSharedCache
                        ? partitionEntry.getIfInitialized(key.get().getNameMapping().getCtlId()) : null;
                Supplier<IcebergPartitionInfo> loader = () -> {
                    try {
                        Table table = IcebergSnapshotCacheValue.createQueryScopedTable(
                                retainedTable, retainedCurrentSnapshotJson);
                        return IcebergUtils.loadPartitionInfo(displayName, table,
                                latestIcebergSnapshot.getSnapshotId(), latestIcebergSnapshot.getSchemaId(),
                                authenticator, enableMappingVarbinary, enableMappingTimestampTz);
                    } catch (AnalysisException e) {
                        throw new RuntimeException(e.getMessage(), e);
                    }
                };
                value.withPartitionInfoLoader(partitions != null
                        ? () -> getPartitionInfo(key.get(), partitions, loader) : loader);
            }
            return value;
        } catch (AnalysisException e) {
            throw new RuntimeException(ExceptionUtils.getRootCauseMessage(e), e);
        } catch (UserException e) {
            // AnalysisException subclasses UserException, so the more specific type comes first.
            throw new RuntimeException(e.getMessage(), e);
        }
    }

    private IcebergPartitionInfo getPartitionInfo(IcebergSnapshotEntryKey key,
            MetaCacheEntry<IcebergSnapshotEntryKey, IcebergPartitionInfo> partitions,
            Supplier<IcebergPartitionInfo> loader) {
        if (!canCachePartitionInfo(key)) {
            // A pinned old projection can still read its immutable generation after retirement.
            return loader.get();
        }
        IcebergPartitionInfo info = partitions.get(key, ignored -> loader.get());
        if (!canCachePartitionInfo(key)) {
            // Replacement can race the load, including a count-mode contextual miss. Do not leave
            // the superseded map published after returning it to the query that still owns it.
            partitions.invalidateKeyIfSame(key, info);
        }
        return info;
    }

    private boolean canCachePartitionInfo(IcebergSnapshotEntryKey key) {
        MetaCacheEntry<NameMapping, IcebergTableCacheValue> tables =
                tableEntry.getIfInitialized(key.getNameMapping().getCtlId());
        if (tables == null) {
            return false;
        }
        if (!tables.isEffectivelyEnabled()) {
            // A disabled table entry never publishes handles; physical keys still permit reuse.
            return true;
        }
        IcebergTableCacheValue current = tables.peekIfPresent(key.getNameMapping());
        return current != null && key.belongsTo(current);
    }

    private IcebergMetadataOps resolveMetadataOps(CatalogIf catalog) {
        if (catalog instanceof HMSExternalCatalog) {
            return ((HMSExternalCatalog) catalog).getIcebergMetadataOps();
        } else if (catalog instanceof IcebergExternalCatalog) {
            return (IcebergMetadataOps) (((IcebergExternalCatalog) catalog).getMetadataOps());
        }
        throw new RuntimeException("Only support 'hms' and 'iceberg' type for iceberg table");
    }

    /**
     * Execute on the authenticated context captured with the table generation, falling back to
     * the catalog's current authenticator for values that predate the capture. A concurrent
     * property ALTER resets the catalog before retiring the group, so a lookup that already
     * owns the old generation must not resolve authentication from the resetting catalog.
     */
    private <T> T executeForGeneration(IcebergTableCacheValue tableValue, long catalogId,
            Function<ExecutionAuthenticator, T> task) {
        ExecutionAuthenticator authenticator = tableValue.getAuthenticator();
        if (authenticator == null) {
            CatalogIf<?> catalog = getCatalog(catalogId);
            if (!(catalog instanceof ExternalCatalog)) {
                throw new RuntimeException("Iceberg metadata cache requires an external catalog");
            }
            ((ExternalCatalog) catalog).makeSureInitialized();
            authenticator = ((ExternalCatalog) catalog).getExecutionAuthenticator();
        }
        ExecutionAuthenticator generationAuthenticator = authenticator;
        try {
            return generationAuthenticator.execute(() -> task.apply(generationAuthenticator));
        } catch (Exception e) {
            throw new RuntimeException(ExceptionUtils.getRootCauseMessage(e), e);
        }
    }

    private <T> T executeAuthenticated(long catalogId, Callable<T> task) {
        CatalogIf<?> catalog = getCatalog(catalogId);
        if (catalog == null) {
            throw new RuntimeException("Cannot find catalog " + catalogId + " when loading Iceberg metadata.");
        }
        return executeAuthenticated(catalog, task);
    }

    private <T> T executeAuthenticated(CatalogIf<?> catalog, Callable<T> task) {
        if (!(catalog instanceof ExternalCatalog)) {
            throw new RuntimeException("Iceberg metadata cache requires an external catalog");
        }
        try {
            return ((ExternalCatalog) catalog).getExecutionAuthenticator().execute(task);
        } catch (Exception e) {
            throw new RuntimeException(ExceptionUtils.getRootCauseMessage(e), e);
        }
    }

    @Override
    protected Map<String, String> catalogPropertyCompatibilityMap() {
        Map<String, String> compatibility = new java.util.HashMap<>(
                singleCompatibilityMap(ExternalCatalog.SCHEMA_CACHE_TTL_SECOND, ENTRY_SCHEMA));
        compatibility.put("meta.cache.iceberg.table.enable", "meta.cache.iceberg.snapshot.enable");
        compatibility.put("meta.cache.iceberg.table.ttl-second", "meta.cache.iceberg.snapshot.ttl-second");
        compatibility.put("meta.cache.iceberg.table.capacity", "meta.cache.iceberg.snapshot.capacity");
        return compatibility;
    }

    private ManifestCacheValue loadDataFiles(
            org.apache.iceberg.ManifestFile manifest, Table table, boolean accountRetainedSize)
            throws IOException {
        ManifestCacheValue.Builder builder = ManifestCacheValue.dataFilesBuilder(accountRetainedSize);
        Map<Integer, PartitionSpec> specs = IcebergManifestLoader.manifestReadSpecs(manifest, table, table.io());
        try (ManifestReader<org.apache.iceberg.DataFile> reader = specs == null
                ? ManifestFiles.read(manifest, table.io())
                : ManifestFiles.read(manifest, table.io(), specs)) {
            for (org.apache.iceberg.DataFile dataFile : reader) {
                builder.addDataFile(dataFile.copy());
            }
        }
        return builder.build();
    }

    private ManifestCacheValue loadDeleteFiles(
            org.apache.iceberg.ManifestFile manifest, Table table, boolean accountRetainedSize)
            throws IOException {
        ManifestCacheValue.Builder builder = ManifestCacheValue.deleteFilesBuilder(accountRetainedSize);
        // Cache the manifest's physical partition types, just as loadDataFiles does. Current table
        // specs may promote a DATE to nanos or erase a dropped field before query-local adaptation.
        Map<Integer, PartitionSpec> specs = IcebergManifestLoader.manifestReadSpecs(manifest, table, table.io());
        try (ManifestReader<org.apache.iceberg.DeleteFile> reader = ManifestFiles.readDeleteManifest(manifest,
                table.io(), specs)) {
            for (org.apache.iceberg.DeleteFile deleteFile : reader) {
                builder.addDeleteFile(deleteFile.copy());
            }
        }
        return builder.build();
    }

    private void trackManifestFileIo(NameMapping nameMapping, IcebergMetadataOps ops, Table table) {
        try {
            fileIoTracker.track(nameMapping.getCtlId(), ops, table.io());
        } catch (Exception e) {
            // Cache bookkeeping must not reject a custom metadata-only table whose IO is unavailable.
            LOG.warn("Failed to track iceberg FileIO for manifest cache cleanup", e);
        }
    }

    /**
     * Collect tracked catalog IO as well as IO still retained by cached values. A snapshot value can outlive
     * its weighted/expired/collected table entry while retaining the same frozen table graph, so
     * both entries are enumerated; identity de-duplication keeps the later drop pass bounded.
     */
    private List<FileIO> collectManifestFileIos(long catalogId) {
        IdentityHashMap<FileIO, Boolean> seen = new IdentityHashMap<>();
        // Writes can outlive every read-cache entry while the captured catalog generation still owns IO.
        List<FileIO> fileIos = fileIoTracker.snapshot(catalogId);
        fileIos.forEach(fileIO -> seen.put(fileIO, Boolean.TRUE));
        MetaCacheEntry<NameMapping, IcebergTableCacheValue> tables = tableEntry.getIfInitialized(catalogId);
        if (tables != null) {
            tables.forEach((key, value) -> collectManifestFileIo(seen, fileIos,
                    value == null ? null : value.getIcebergTable()));
        }
        MetaCacheEntry<IcebergSnapshotEntryKey, IcebergSnapshotCacheValue> snapshots =
                snapshotEntry.getIfInitialized(catalogId);
        if (snapshots != null) {
            snapshots.forEach((key, value) -> collectManifestFileIo(seen, fileIos,
                    value == null ? null : value.getRetainedIcebergTable().orElse(null)));
        }
        return fileIos;
    }

    private void collectManifestFileIo(IdentityHashMap<FileIO, Boolean> seen, List<FileIO> fileIos,
            @Nullable Table table) {
        if (table == null) {
            return;
        }
        try {
            FileIO fileIo = table.io();
            if (fileIo != null && seen.put(fileIo, Boolean.TRUE) == null) {
                fileIos.add(fileIo);
            }
        } catch (Exception e) {
            LOG.warn("Failed to resolve iceberg table FileIO for manifest cache cleanup", e);
        }
    }

    private void dropManifestFileIoCaches(List<FileIO> fileIos) {
        for (FileIO fileIo : fileIos) {
            dropManifestFileIoCache(fileIo);
        }
    }

    private void dropManifestFileIoCache(FileIO fileIo) {
        try {
            ManifestFiles.dropCache(fileIo);
            IcebergAuthenticatedFileIO.dropCache(fileIo);
        } catch (Exception e) {
            LOG.warn("Failed to drop iceberg manifest files cache", e);
        }
    }

}
