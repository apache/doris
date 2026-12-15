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

package org.apache.doris.datasource.paimon;

import org.apache.doris.datasource.CacheException;
import org.apache.doris.datasource.ExternalCatalog;
import org.apache.doris.datasource.ExternalDatabase;
import org.apache.doris.datasource.ExternalTable;
import org.apache.doris.datasource.ExternalUtil;
import org.apache.doris.datasource.NameMapping;
import org.apache.doris.datasource.SchemaCacheValue;
import org.apache.doris.datasource.hive.HMSExternalTable;
import org.apache.doris.datasource.metacache.AbstractExternalMetaCache;
import org.apache.doris.datasource.metacache.ExternalMetaCacheBudgetManager;
import org.apache.doris.datasource.metacache.MetaCacheEntry;
import org.apache.doris.datasource.metacache.MetaCacheEntryDef;
import org.apache.doris.datasource.metacache.MetaCacheEntryInvalidation;
import org.apache.doris.datasource.metacache.paimon.PaimonLatestSnapshotProjectionLoader;
import org.apache.doris.datasource.metacache.paimon.PaimonPartitionInfoLoader;
import org.apache.doris.datasource.metacache.paimon.PaimonTableLoader;

import org.apache.paimon.table.Table;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Predicate;
import javax.annotation.Nullable;

/**
 * Paimon engine implementation of {@link AbstractExternalMetaCache}.
 *
 * <p>Registered entries:
 * <ul>
 *   <li>{@code table}: loaded Paimon table handle per table mapping</li>
 *   <li>{@code snapshot}: immutable partition projection keyed by a captured snapshot/schema fence</li>
 *   <li>{@code schema}: schema cache keyed by table identity + schema id</li>
 * </ul>
 *
 * <p>The latest main-branch snapshot is captured once as a fence and loaded through an independent
 * contextual entry. Branch/tag/options projections remain statement-local and are not aliased to
 * this main-snapshot key.
 *
 * <p>Invalidation behavior:
 * <ul>
 *   <li>db/table invalidation clears table, snapshot and schema entries by matching local names</li>
 *   <li>partition-level invalidation falls back to table-level invalidation</li>
 * </ul>
 */
public class PaimonExternalMetaCache extends AbstractExternalMetaCache {
    public static final String ENGINE = "paimon";
    public static final String ENTRY_TABLE = "table";
    public static final String ENTRY_SNAPSHOT = "snapshot";
    public static final String ENTRY_SCHEMA = "schema";

    private final EntryHandle<NameMapping, PaimonTableCacheValue> tableEntry;
    private final EntryHandle<PaimonSnapshotEntryKey, PaimonSnapshotCacheValue> snapshotEntry;
    private final EntryHandle<PaimonSchemaCacheKey, SchemaCacheValue> schemaEntry;
    private final PaimonTableLoader tableLoader;
    private final PaimonLatestSnapshotProjectionLoader latestSnapshotProjectionLoader;
    // Serializes fence capture plus observation-number assignment per owner: a capture that
    // pauses between reading the fence and taking its number could otherwise outnumber a later
    // capture that already published a newer fence, replacing it with the older one. Entries are
    // retired together with their owners.
    private final java.util.concurrent.ConcurrentHashMap<LatestFenceOwner, Object> fenceCaptureLocks =
            new java.util.concurrent.ConcurrentHashMap<>();
    // Most recently observed latest fence per (table, generation); see getSnapshotCache.
    private final AtomicLong fenceObservations = new AtomicLong();
    private final ConcurrentHashMap<LatestFenceOwner, ObservedFence> latestObservedFences =
            new ConcurrentHashMap<>();

    public PaimonExternalMetaCache(ExecutorService refreshExecutor) {
        this(refreshExecutor, new ExternalMetaCacheBudgetManager(java.util.OptionalLong.empty()));
    }

    public PaimonExternalMetaCache(ExecutorService refreshExecutor, ExternalMetaCacheBudgetManager budgetManager) {
        super(ENGINE, refreshExecutor, budgetManager);
        tableLoader = new PaimonTableLoader();
        latestSnapshotProjectionLoader = new PaimonLatestSnapshotProjectionLoader(
                new PaimonPartitionInfoLoader(), this::getPaimonSchemaCacheValuePreAuthenticated);
        tableEntry = registerEntry(MetaCacheEntryDef.of(ENTRY_TABLE, NameMapping.class, PaimonTableCacheValue.class,
                this::loadTableCacheValue, defaultEntryCacheSpec(),
                MetaCacheEntryInvalidation.forNameMapping(nameMapping -> nameMapping))
                .withSizeEstimator((key, value) -> value.prepareForCachePublication(key))
                .withReplacementListener(this::retireTableGeneration)
                .withRemovalListener(PaimonTableCacheValue::getGeneration, this::retireRemovedTableGeneration));
        snapshotEntry = registerEntry(MetaCacheEntryDef.contextualOnly(ENTRY_SNAPSHOT,
                PaimonSnapshotEntryKey.class, PaimonSnapshotCacheValue.class, defaultEntryCacheSpec(),
                MetaCacheEntryInvalidation.forNameMapping(PaimonSnapshotEntryKey::getNameMapping))
                .withSizeEstimator((key, value) -> value.prepareForCachePublication(key)));
        // Schema values are keyed by an immutable (generation, schemaId) pair, so a timed
        // refresh can never observe new content; it would also invoke the default loader
        // outside the catalog execution authenticator scope. Misses load contextually.
        schemaEntry = registerEntry(MetaCacheEntryDef.of(ENTRY_SCHEMA, PaimonSchemaCacheKey.class,
                SchemaCacheValue.class, this::loadSchemaCacheValue, defaultSchemaCacheSpec(), false,
                MetaCacheEntryInvalidation.forNameMapping(PaimonSchemaCacheKey::getNameMapping)));
    }

    @Override
    public boolean supportsInvalidationWithoutCatalogEntries() {
        // Paimon's SDK CachingCatalog can be populated by direct paths such as metadata TVFs
        // before this Doris engine creates a catalog entry group.
        return true;
    }

    public Table getPaimonTable(ExternalTable dorisTable) {
        NameMapping nameMapping = dorisTable.getOrBuildNameMapping();
        return tableEntry.get(nameMapping.getCtlId()).get(nameMapping).getPaimonTable();
    }

    public Table getPaimonTable(NameMapping nameMapping) {
        return tableEntry.get(nameMapping.getCtlId()).get(nameMapping).getPaimonTable();
    }

    @Override
    public void invalidateTable(long catalogId, String dbName, String tableName) {
        try {
            invalidatePaimonTables(catalogId, nameMapping -> matchTable(nameMapping, dbName, tableName));
        } finally {
            super.invalidateTable(catalogId, dbName, tableName);
        }
    }

    @Override
    public void invalidateTable(ExternalTable table) {
        try {
            tableLoader.invalidate(table.getOrBuildNameMapping());
        } finally {
            super.invalidateTable(table.getCatalog().getId(), table.getDbName(), table.getName());
        }
    }

    @Override
    public void invalidateDb(long catalogId, String dbName) {
        try {
            // Match the SDK's own entries independently of Doris tableEntry: direct metadata
            // paths can populate the SDK before any Doris table handle exists.
            tableLoader.invalidateDatabase(catalogId, dbName);
        } finally {
            super.invalidateDb(catalogId, dbName);
        }
    }

    @Override
    public void invalidateDb(ExternalDatabase<?> database) {
        try {
            tableLoader.invalidateDatabase(database);
        } finally {
            super.invalidateDb(database.getCatalog().getId(), database.getFullName());
        }
    }

    private void invalidatePaimonTables(long catalogId, Predicate<NameMapping> predicate) {
        MetaCacheEntry<NameMapping, PaimonTableCacheValue> tables = tableEntry.getIfInitialized(catalogId);
        if (tables == null) {
            return;
        }
        List<NameMapping> nameMappings = new ArrayList<>();
        tables.forEach((nameMapping, ignored) -> {
            if (predicate.test(nameMapping)) {
                nameMappings.add(nameMapping);
            }
        });
        nameMappings.forEach(tableLoader::invalidate);
    }

    public PaimonSnapshotCacheValue getSnapshotCache(ExternalTable dorisTable) {
        NameMapping nameMapping = dorisTable.getOrBuildNameMapping();
        MetaCacheEntry<NameMapping, PaimonTableCacheValue> tables = tableEntry.get(nameMapping.getCtlId());
        PaimonTableCacheValue tableValue = tables.get(nameMapping);
        if (!tables.isEffectivelyEnabled()) {
            // Projections are keyed by the synthetic generation of a published table handle. An
            // ineffective table entry publishes nothing, so nothing keyed by this load could ever
            // be looked up again: serve it directly instead of churning the snapshot entry.
            PaimonSnapshot fence = loadLatestSnapshotFence(nameMapping, tableValue).getSnapshot();
            return executeForGeneration(tableValue, nameMapping,
                    () -> latestSnapshotProjectionLoader.loadAtFence(
                            nameMapping, fence, tableValue.getGeneration()))
                    .bindCapturedAuthenticator(tableValue.getAuthenticator());
        }
        LatestFenceOwner owner = new LatestFenceOwner(nameMapping, tableValue.getGeneration());
        // Serve the memoized latest projection of this table generation while it is still
        // published: the latest read is as stale-until-TTL/refresh as the cached table
        // handle itself and costs no snapshot IO, preserving the pre-existing external
        // metadata cache contract. The fence is re-observed only when no projection of this
        // generation is reachable anymore (first read, expiry, weight eviction, explicit
        // invalidation), which is also when rollback ordering below matters.
        ObservedFence observed = latestObservedFences.get(owner);
        if (observed != null) {
            PaimonSnapshotCacheValue memoized =
                    snapshotEntry.get(nameMapping.getCtlId()).peekIfPresent(observed.key);
            if (memoized != null) {
                return memoized;
            }
        }
        // Order fence observations, not snapshot ids: a rollback moves the latest snapshot
        // backwards, and a concurrent call may finish after a later observation (reversed
        // completion). Either way the most recently observed fence is the one future lookups
        // read. Capture and number assignment are serialized per owner so the observation order
        // always matches the fence-read order; without this, a capture pausing between the read
        // and the increment could replace a newer already-published fence with an older one.
        MetaCacheEntry<PaimonSnapshotEntryKey, PaimonSnapshotCacheValue> entry =
                snapshotEntry.get(nameMapping.getCtlId());
        Object captureLock = fenceCaptureLocks.computeIfAbsent(owner, ignored -> new Object());
        PaimonSnapshotEntryKey key = null;
        PaimonSnapshotCacheValue snapshotValue = null;
        try {
            PaimonSnapshot fence;
            long observation;
            synchronized (captureLock) {
                fence = loadLatestSnapshotFence(nameMapping, tableValue).getSnapshot();
                observation = fenceObservations.incrementAndGet();
            }
            key = PaimonSnapshotEntryKey.of(nameMapping, fence, tableValue.getGeneration());
            PaimonSnapshotEntryKey loadKey = key;
            AtomicBoolean loaded = new AtomicBoolean();
            snapshotValue = entry.get(key,
                    ignored -> executeForGeneration(tableValue, nameMapping, () -> {
                        loaded.set(true);
                        return latestSnapshotProjectionLoader.loadAtFence(
                                nameMapping, fence, tableValue.getGeneration())
                                .bindCapturedAuthenticator(tableValue.getAuthenticator());
                    }));
            ObservedFence latest = latestObservedFences.compute(owner, (ignored, current) ->
                    current == null || current.observation < observation
                            ? new ObservedFence(observation, loadKey) : current);
            if (loaded.get()) {
                retireSupersededLatestProjections(entry, owner, latest.key);
            }
            return snapshotValue;
        } finally {
            if (!isCurrentTableGeneration(nameMapping, tableValue.getGeneration())) {
                // A generation that is not published (rejected admission, replaced or invalidated
                // mid-load) can never be observed again; drop everything this call registered -
                // including on the failure paths of the fence read and the projection load, where
                // every retried lookup would otherwise strand a fresh capture-lock owner - so
                // persistently rejected tables cannot grow either map, and a delayed
                // old-generation load cannot resurrect an owner catalog cleanup already removed.
                if (key != null && snapshotValue != null) {
                    entry.invalidateKeyIfSame(key, snapshotValue);
                }
                latestObservedFences.remove(owner);
                fenceCaptureLocks.remove(owner, captureLock);
            }
        }
    }

    /**
     * Only the projection of the most recently observed latest fence of a table generation is
     * reachable: every later call re-reads the fence and looks up that key. After a load, retire
     * every other projection of the generation, including this load itself when a concurrent call
     * observed a later fence and finished first, so a busy table never accumulates projections.
     */
    private static void retireSupersededLatestProjections(
            MetaCacheEntry<PaimonSnapshotEntryKey, PaimonSnapshotCacheValue> entry,
            LatestFenceOwner owner, PaimonSnapshotEntryKey latestKey) {
        entry.invalidateIf(key -> owner.owns(key) && !key.equals(latestKey));
    }

    private void forgetObservedFences(NameMapping nameMapping, java.util.function.LongPredicate retiredGeneration) {
        latestObservedFences.keySet().removeIf(owner -> owner.nameMapping.equals(nameMapping)
                && retiredGeneration.test(owner.generation));
        fenceCaptureLocks.keySet().removeIf(owner -> owner.nameMapping.equals(nameMapping)
                && retiredGeneration.test(owner.generation));
    }

    private static final class LatestFenceOwner {
        private final NameMapping nameMapping;
        private final long generation;

        private LatestFenceOwner(NameMapping nameMapping, long generation) {
            this.nameMapping = nameMapping;
            this.generation = generation;
        }

        private boolean owns(PaimonSnapshotEntryKey key) {
            return key.getTableGeneration() == generation && key.getNameMapping().equals(nameMapping);
        }

        @Override
        public boolean equals(Object object) {
            if (!(object instanceof LatestFenceOwner)) {
                return false;
            }
            LatestFenceOwner that = (LatestFenceOwner) object;
            return generation == that.generation && nameMapping.equals(that.nameMapping);
        }

        @Override
        public int hashCode() {
            return java.util.Objects.hash(nameMapping, generation);
        }
    }

    private static final class ObservedFence {
        private final long observation;
        private final PaimonSnapshotEntryKey key;

        private ObservedFence(long observation, PaimonSnapshotEntryKey key) {
            this.observation = observation;
            this.key = key;
        }
    }

    /**
     * Load a projection for a relation-scoped effective table. The caller derived
     * {@code effectiveTable} from {@code tableGeneration}'s base handle, so the load and any later
     * hydration of the returned value must run under that generation's captured execution context:
     * re-resolving the catalog here could pair the retained handle with the resources of a
     * concurrent property/credential ALTER, or fail while reset closes the old generation.
     */
    public PaimonSnapshotCacheValue loadSnapshotProjection(ExternalTable dorisTable, Table effectiveTable,
            PaimonTableCacheValue tableGeneration) {
        NameMapping nameMapping = dorisTable.getOrBuildNameMapping();
        return executeForGeneration(tableGeneration, nameMapping,
                () -> latestSnapshotProjectionLoader.load(nameMapping, effectiveTable))
                .bindCapturedAuthenticator(tableGeneration.getAuthenticator());
    }

    /** Resolve the current table generation, exposing the handle and its captured context together. */
    public PaimonTableCacheValue getTableCacheValue(ExternalTable dorisTable) {
        NameMapping nameMapping = dorisTable.getOrBuildNameMapping();
        return tableEntry.get(nameMapping.getCtlId()).get(nameMapping);
    }

    public PaimonSnapshotCacheValue loadLatestSnapshotFence(ExternalTable dorisTable) {
        NameMapping nameMapping = dorisTable.getOrBuildNameMapping();
        PaimonTableCacheValue tableValue = tableEntry.get(nameMapping.getCtlId()).get(nameMapping);
        return loadLatestSnapshotFence(nameMapping, tableValue);
    }

    /**
     * Hydrate a statement fence into a full projection. The fence retains the physical table of
     * the generation it was captured from, so hydration runs under the fence's captured execution
     * context instead of re-resolving the catalog's current one, and the returned value carries
     * the same context forward for later schema hydration.
     */
    public PaimonSnapshotCacheValue loadSnapshotAtFence(
            ExternalTable dorisTable, PaimonSnapshotCacheValue fenceValue) {
        NameMapping nameMapping = dorisTable.getOrBuildNameMapping();
        return executeForCapturedAuthenticator(fenceValue.getCapturedAuthenticator(), nameMapping,
                () -> latestSnapshotProjectionLoader.loadAtFence(nameMapping, fenceValue.getSnapshot()))
                .bindCapturedAuthenticator(fenceValue.getCapturedAuthenticator());
    }

    /** Effective-table sibling of {@link #loadSnapshotAtFence(ExternalTable, PaimonSnapshotCacheValue)}. */
    public PaimonSnapshotCacheValue loadSnapshotAtFence(
            ExternalTable dorisTable, Table effectiveTable, PaimonSnapshotCacheValue fenceValue) {
        NameMapping nameMapping = dorisTable.getOrBuildNameMapping();
        return executeForCapturedAuthenticator(fenceValue.getCapturedAuthenticator(), nameMapping,
                () -> latestSnapshotProjectionLoader.loadEffectiveAtFence(
                        nameMapping, effectiveTable, fenceValue.getSnapshot()))
                .bindCapturedAuthenticator(fenceValue.getCapturedAuthenticator());
    }

    public PaimonSchemaCacheValue getPaimonSchemaCacheValue(NameMapping nameMapping, long schemaId) {
        PaimonTableCacheValue tableValue = tableEntry.get(nameMapping.getCtlId()).get(nameMapping);
        return getPaimonSchemaCacheValue(nameMapping, schemaId, tableValue.getGeneration(),
                tableValue.getPaimonTable(), tableValue.getAuthenticator());
    }

    PaimonSchemaCacheValue getPaimonSchemaCacheValue(
            NameMapping nameMapping, long schemaId, long tableGeneration, Table retainedTable) {
        return getPaimonSchemaCacheValue(nameMapping, schemaId, tableGeneration, retainedTable, null);
    }

    PaimonSchemaCacheValue getPaimonSchemaCacheValue(NameMapping nameMapping, long schemaId,
            long tableGeneration, Table retainedTable,
            @Nullable org.apache.doris.common.security.authentication.ExecutionAuthenticator authenticator) {
        return getPaimonSchemaCacheValueInternal(nameMapping, schemaId, tableGeneration, retainedTable,
                load -> executeForCapturedAuthenticator(authenticator, nameMapping, load));
    }

    /**
     * Schema resolution for a projection load that is already running inside the caller's
     * captured authenticated context: re-resolving the catalog here could observe a concurrent
     * property reset, so the load executes directly.
     */
    private PaimonSchemaCacheValue getPaimonSchemaCacheValuePreAuthenticated(
            NameMapping nameMapping, long schemaId, long tableGeneration, Table retainedTable) {
        return getPaimonSchemaCacheValueInternal(nameMapping, schemaId, tableGeneration, retainedTable,
                load -> {
                    try {
                        return load.call();
                    } catch (Exception e) {
                        throw new CacheException("failed to load paimon schema %s.%s.%s: %s",
                                e, nameMapping.getCtlId(), nameMapping.getLocalDbName(),
                                nameMapping.getLocalTblName(), e.getMessage());
                    }
                });
    }

    private PaimonSchemaCacheValue getPaimonSchemaCacheValueInternal(NameMapping nameMapping, long schemaId,
            long tableGeneration, Table retainedTable,
            java.util.function.Function<java.util.concurrent.Callable<SchemaCacheValue>,
                    SchemaCacheValue> executor) {
        java.util.concurrent.Callable<SchemaCacheValue> load =
                () -> loadSchemaCacheValue(new PaimonSchemaCacheKey(
                        nameMapping, tableGeneration, schemaId), retainedTable);
        java.util.function.Supplier<SchemaCacheValue> authenticated = () -> executor.apply(load);
        PaimonSchemaCacheKey key = new PaimonSchemaCacheKey(nameMapping, tableGeneration, schemaId);
        if (tableGeneration <= 0L || !tableEntry.get(nameMapping.getCtlId()).isEffectivelyEnabled()) {
            // See getSnapshotCache: without a published table handle no generation-keyed
            // projection is reachable again.
            return (PaimonSchemaCacheValue) authenticated.get();
        }
        MetaCacheEntry<PaimonSchemaCacheKey, SchemaCacheValue> entry = schemaEntry.get(nameMapping.getCtlId());
        SchemaCacheValue schemaCacheValue = entry.get(key, ignored -> authenticated.get());
        if (!isCurrentTableGeneration(nameMapping, tableGeneration)) {
            entry.invalidateKeyIfSame(key, schemaCacheValue);
        }
        return (PaimonSchemaCacheValue) schemaCacheValue;
    }

    /**
     * Snapshot and schema projections are keyed by the synthetic generation of the base table
     * handle they were derived from. A generation that is no longer published (replaced, expired,
     * or never admitted because its weight estimate was rejected) can never be looked up again,
     * so its projections must not stay behind in the child entries.
     */
    private boolean isCurrentTableGeneration(NameMapping nameMapping, long tableGeneration) {
        // Revalidation must never re-prepare a retired catalog group (or throw out of a lookup
        // that already holds a valid value): an absent group simply means "not current".
        MetaCacheEntry<NameMapping, PaimonTableCacheValue> tables =
                tableEntry.getIfInitialized(nameMapping.getCtlId());
        PaimonTableCacheValue currentTable = tables == null ? null : tables.peekIfPresent(nameMapping);
        return currentTable != null && currentTable.getGeneration() == tableGeneration;
    }

    private PaimonTableCacheValue loadTableCacheValue(NameMapping nameMapping) {
        try {
            // One catalog generation must supply the loaded table and the captured execution
            // context together: reading the authenticator only after the load could pair the old
            // generation's table with the context a concurrent ALTER installed mid-flight (an
            // ordinary credential ALTER does not retire this engine's cache group). Capture
            // first, load, then re-validate before publication; a mid-flight reset fails the
            // miss (the caller retries against the reinitialized catalog) instead of publishing
            // a spliced synthetic generation that every later fence and schema hydration would
            // deliberately trust.
            ExternalCatalog catalog = tableLoader.catalog(nameMapping);
            // A credential/storage ALTER can leave the catalog reset-to-uninitialized while a
            // query still retains this external table. The authenticator exists again only after
            // lazy initialization, which the load below used to trigger implicitly, so
            // initialize before capturing the generation's execution context.
            catalog.makeSureInitialized();
            org.apache.doris.common.security.authentication.ExecutionAuthenticator authenticator =
                    catalog.getExecutionAuthenticator();
            Table table = PaimonTableLoader.load(catalog, nameMapping, null);
            ensureCatalogGenerationStable(catalog, authenticator, nameMapping);
            return new PaimonTableCacheValue(table, PaimonHmsReadCatalog.fileAuthenticator(table, authenticator));
        } catch (java.io.IOException e) {
            throw new CacheException("failed to load paimon table %s.%s.%s: %s",
                    e, nameMapping.getCtlId(), nameMapping.getLocalDbName(),
                    nameMapping.getLocalTblName(), e.getMessage());
        }
    }

    private void ensureCatalogGenerationStable(ExternalCatalog catalog,
            org.apache.doris.common.security.authentication.ExecutionAuthenticator authenticator,
            NameMapping nameMapping) {
        boolean stable;
        try {
            stable = tableLoader.catalog(nameMapping) == catalog
                    && catalog.getExecutionAuthenticator() == authenticator;
        } catch (Exception e) {
            stable = false;
        }
        if (!stable) {
            throw new CacheException("catalog %s was reset while loading paimon table %s.%s, please retry",
                    null, nameMapping.getCtlId(), nameMapping.getLocalDbName(),
                    nameMapping.getLocalTblName());
        }
    }

    /**
     * Execute on the authenticated context captured with the table generation, falling back to
     * the catalog's current authenticator for values that predate the capture.
     */
    private <T> T executeForGeneration(PaimonTableCacheValue tableValue,
            NameMapping nameMapping, java.util.concurrent.Callable<T> task) {
        return executeForCapturedAuthenticator(tableValue.getAuthenticator(), nameMapping, task);
    }

    private <T> T executeForCapturedAuthenticator(
            @Nullable org.apache.doris.common.security.authentication.ExecutionAuthenticator authenticator,
            NameMapping nameMapping, java.util.concurrent.Callable<T> task) {
        if (authenticator == null) {
            return executeAuthenticated(nameMapping, task);
        }
        try {
            return authenticator.execute(task);
        } catch (Exception e) {
            throw new CacheException("failed to load authenticated paimon metadata %s.%s.%s: %s",
                    e, nameMapping.getCtlId(), nameMapping.getLocalDbName(),
                    nameMapping.getLocalTblName(), e.getMessage());
        }
    }

    private ExternalTable resolveSchemaTable(PaimonSchemaCacheKey key) {
        ExternalTable owner = findExternalTable(key.getNameMapping(), ENGINE);
        ExternalTable reader = ExternalUtil.resolveForRead(owner);
        if (owner instanceof HMSExternalTable && !(reader instanceof PaimonExternalTable)) {
            throw new CacheException("HMS table %s no longer uses Paimon", null, key.getNameMapping());
        }
        return reader;
    }

    private SchemaCacheValue loadSchemaCacheValue(PaimonSchemaCacheKey key) {
        ExternalTable dorisTable = resolveSchemaTable(key);
        return dorisTable.initSchemaAndUpdateTime(key).orElseThrow(() ->
                new CacheException("failed to load paimon schema cache value for: %s.%s.%s, schemaId: %s",
                        null, key.getNameMapping().getCtlId(), key.getNameMapping().getLocalDbName(),
                        key.getNameMapping().getLocalTblName(), key.getSchemaId()));
    }

    private SchemaCacheValue loadSchemaCacheValue(PaimonSchemaCacheKey key, Table retainedTable) {
        ExternalTable dorisTable = resolveSchemaTable(key);
        if (!(dorisTable instanceof PaimonExternalTable)) {
            SchemaCacheValue fallback = loadSchemaCacheValue(key);
            fallback.validateSchema();
            return fallback;
        }
        dorisTable.setUpdateTime(System.currentTimeMillis());
        SchemaCacheValue value =
                ((PaimonExternalTable) dorisTable).loadSchemaForCache(retainedTable, key.getSchemaId());
        // Contextual miss loaders bypass the default-loader schema validator; ambiguous
        // case-insensitive column names must be rejected on this path too.
        value.validateSchema();
        return value;
    }

    private PaimonSnapshotCacheValue loadLatestSnapshotFence(
            NameMapping nameMapping, PaimonTableCacheValue tableValue) {
        return executeForGeneration(tableValue, nameMapping,
                () -> latestSnapshotProjectionLoader.loadFence(nameMapping, tableValue.getPaimonTable()))
                .bindCapturedAuthenticator(tableValue.getAuthenticator());
    }

    private <T> T executeAuthenticated(NameMapping nameMapping, java.util.concurrent.Callable<T> task) {
        return tableLoader.executeAuthenticated(nameMapping, task);
    }

    private void retireTableGeneration(NameMapping nameMapping,
            @Nullable PaimonTableCacheValue previousValue, PaimonTableCacheValue currentValue) {
        forgetObservedFences(nameMapping, generation -> generation != currentValue.getGeneration());
        MetaCacheEntry<PaimonSnapshotEntryKey, PaimonSnapshotCacheValue> snapshots =
                snapshotEntry.getIfInitialized(nameMapping.getCtlId());
        if (snapshots != null) {
            snapshots.invalidateIf(key -> key.getNameMapping().equals(nameMapping)
                    && key.getTableGeneration() != currentValue.getGeneration());
        }
        MetaCacheEntry<PaimonSchemaCacheKey, SchemaCacheValue> schemas =
                schemaEntry.getIfInitialized(nameMapping.getCtlId());
        if (schemas != null) {
            schemas.invalidateIf(key -> key.getNameMapping().equals(nameMapping)
                    && key.getTableGeneration() != currentValue.getGeneration());
        }
    }

    /**
     * An admitted table handle left the entry through eviction, expiry, collection or explicit
     * invalidation without a successor being published. Its synthetic generation can never be
     * looked up again, so the projections keyed by it are garbage. The callback is delayed and
     * fenced by the removed generation: it never touches the generation currently published.
     */
    private void retireRemovedTableGeneration(NameMapping nameMapping, @Nullable Long removedGeneration) {
        MetaCacheEntry<NameMapping, PaimonTableCacheValue> tables =
                tableEntry.getIfInitialized(nameMapping.getCtlId());
        PaimonTableCacheValue currentValue = tables == null ? null : tables.peekIfPresent(nameMapping);
        long currentGeneration = currentValue == null ? -1L : currentValue.getGeneration();
        if (removedGeneration != null && removedGeneration == currentGeneration) {
            // The removed handle was republished; its projections are addressable again.
            return;
        }
        // A collected value left no generation behind: everything that is not derived from the
        // currently published handle is unreachable.
        java.util.function.LongPredicate retired = removedGeneration == null
                ? generation -> generation != currentGeneration
                : generation -> generation == removedGeneration;
        forgetObservedFences(nameMapping, retired);
        MetaCacheEntry<PaimonSnapshotEntryKey, PaimonSnapshotCacheValue> snapshots =
                snapshotEntry.getIfInitialized(nameMapping.getCtlId());
        if (snapshots != null) {
            snapshots.invalidateIf(key -> key.getNameMapping().equals(nameMapping)
                    && retired.test(key.getTableGeneration()));
        }
        MetaCacheEntry<PaimonSchemaCacheKey, SchemaCacheValue> schemas =
                schemaEntry.getIfInitialized(nameMapping.getCtlId());
        if (schemas != null) {
            schemas.invalidateIf(key -> key.getNameMapping().equals(nameMapping)
                    && retired.test(key.getTableGeneration()));
        }
    }

    @Override
    public void invalidateCatalog(long catalogId) {
        latestObservedFences.keySet().removeIf(owner -> owner.nameMapping.getCtlId() == catalogId);
        fenceCaptureLocks.keySet().removeIf(owner -> owner.nameMapping.getCtlId() == catalogId);
        super.invalidateCatalog(catalogId);
    }

    @Override
    public void onCatalogPermanentlyRemoved(long catalogId) {
        // A lookup racing the drop may re-insert a fence owner after invalidateCatalog cleaned
        // the map; this hook runs even when the entry group is already retired and the id is
        // never reused, so the owners cannot leak for the FE lifetime.
        latestObservedFences.keySet().removeIf(owner -> owner.nameMapping.getCtlId() == catalogId);
        fenceCaptureLocks.keySet().removeIf(owner -> owner.nameMapping.getCtlId() == catalogId);
    }

    @Override
    public void invalidateCatalogEntries(long catalogId) {
        try {
            tableLoader.invalidateCatalog(catalogId);
        } finally {
            latestObservedFences.keySet().removeIf(owner -> owner.nameMapping.getCtlId() == catalogId);
            fenceCaptureLocks.keySet().removeIf(owner -> owner.nameMapping.getCtlId() == catalogId);
            super.invalidateCatalogEntries(catalogId);
        }
    }

    @Override
    protected Map<String, String> catalogPropertyCompatibilityMap() {
        Map<String, String> compatibility = new java.util.HashMap<>(
                singleCompatibilityMap(ExternalCatalog.SCHEMA_CACHE_TTL_SECOND, ENTRY_SCHEMA));
        compatibility.put("meta.cache.paimon.table.enable", "meta.cache.paimon.snapshot.enable");
        compatibility.put("meta.cache.paimon.table.ttl-second", "meta.cache.paimon.snapshot.ttl-second");
        compatibility.put("meta.cache.paimon.table.capacity", "meta.cache.paimon.snapshot.capacity");
        return compatibility;
    }
}
