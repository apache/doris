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

package org.apache.doris.datasource;

import org.apache.doris.catalog.Env;
import org.apache.doris.common.Config;
import org.apache.doris.common.ThreadPoolManager;
import org.apache.doris.common.cache.NereidsSortedPartitionsCacheManager;
import org.apache.doris.common.util.FairTaskExecutor;
import org.apache.doris.connector.cache.CacheSpec;
import org.apache.doris.connector.cache.CatalogMetaCache;
import org.apache.doris.connector.cache.MetaCache;
import org.apache.doris.connector.cache.MetaCacheCleanup;
import org.apache.doris.connector.cache.MetaCacheGovernance;
import org.apache.doris.connector.spi.ConnectorTaskScheduler;
import org.apache.doris.datasource.doris.DorisExternalMetaCache;
import org.apache.doris.datasource.doris.RemoteDorisExternalCatalog;
import org.apache.doris.datasource.metacache.ExternalCatalogMetaCache;
import org.apache.doris.datasource.metacache.ExternalMetaCache;
import org.apache.doris.datasource.metacache.MetaCacheEntryDef;
import org.apache.doris.datasource.metacache.MetaCacheEntryInvalidation;
import org.apache.doris.datasource.metacache.MetaCacheEntryStats;
import org.apache.doris.datasource.mvcc.PluginDrivenPartitionView;
import org.apache.doris.fs.FileSystemCache;
import org.apache.doris.nereids.util.MoreFieldsThread;

import com.github.benmanes.caffeine.cache.stats.CacheStats;
import com.google.common.collect.Maps;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.Function;
import javax.annotation.Nullable;

/**
 * Cache meta of external catalog
 * 1. Meta for hive meta store, mainly for partition.
 * 2. Table Schema cache.
 * 3. Row count cache.
 */
public class ExternalMetaCacheMgr {
    private static final Logger LOG = LogManager.getLogger(ExternalMetaCacheMgr.class);
    private static final String ENTRY_SCHEMA = "schema";
    private static final String ENGINE_DEFAULT = "default";
    private static final String ENGINE_DORIS = "doris";

    /**
     * Executors for loading caches
     * 1. rowCountRefreshExecutor
     * For row count cache.
     * Row count cache is an async loading cache, and we can ignore the result
     * if cache missing or thread pool is full.
     * So use a separate executor for this cache.
     * <p>
     * 2.  commonRefreshExecutor
     * For other caches. Other caches are sync loading cache.
     * But commonRefreshExecutor will be used for async refresh.
     * That is, if cache entry is missing, the cache value will be loaded in caller thread, sychronously.
     * if cache entry need refresh, it will be reloaded in commonRefreshExecutor.
     * <p>
     * 3. fileListingExecutor
     * File listing is a heavy operation, so use a separate executor for it.
     * A scan submits a refresh directly. If the queue is full it keeps the current listing and a later hit retries.
     */
    private ExecutorService rowCountRefreshExecutor;
    private ExecutorService commonRefreshExecutor;
    private ExecutorService fileListingExecutor;
    // This executor is used to schedule the getting split tasks
    private ExecutorService scheduleExecutor;
    private FairTaskExecutor splitTaskExecutor;
    private FairTaskExecutor metadataTaskExecutor;
    private final Map<String, ExternalMetaCache> cacheTypes = Maps.newConcurrentMap();

    // all catalogs could share the same fsCache.
    private FileSystemCache fsCache;
    // all external table row count cache.
    private ExternalRowCountCache rowCountCache;

    public ExternalMetaCacheMgr(boolean isCheckpointCatalog) {
        // The cache module is parent-first across connector plugins, so resource cleanup shares one FE owner.
        MetaCacheCleanup.configureResourceReclaimer((description, cleanup) -> ExternalResourceReclaimer.getInstance()
                .submit(description, cleanup));
        MetaCacheGovernance.configureGlobalMaxWeight(configuredGlobalMaxWeight());
        rowCountRefreshExecutor = newThreadPool(isCheckpointCatalog,
                Config.max_external_cache_loader_thread_pool_size,
                Config.max_external_cache_loader_thread_pool_size * 1000,
                "RowCountRefreshExecutor", 0, true);

        // Cache hits submit refreshes before returning the current value. If full, reject so a later hit can retry.
        commonRefreshExecutor = newThreadPool(isCheckpointCatalog,
                Config.max_external_cache_loader_thread_pool_size,
                Config.max_external_cache_loader_thread_pool_size * 10000,
                "CommonRefreshExecutor", 0, true);
        // At most one queued listing per worker. A hot scan must never wait for queue capacity.
        fileListingExecutor = newThreadPool(isCheckpointCatalog,
                Config.max_external_cache_loader_thread_pool_size,
                Config.max_external_cache_loader_thread_pool_size,
                "FileListingExecutor", 0, true);
        if (!isCheckpointCatalog) {
            // Only the serving catalog installs the process-wide policy.
            MetaCacheGovernance.configureAutoRefresh(refreshInterval(), commonRefreshExecutor, fileListingExecutor);
        }

        ThreadPoolExecutor splitExecutor = newThreadPool(isCheckpointCatalog,
                Config.max_external_cache_loader_thread_pool_size,
                Config.max_external_cache_loader_thread_pool_size * 1000,
                "scheduleExecutor", 10, true);
        // Split tasks resubmit themselves under backpressure. Blocking admission would pin both
        // the planning thread (before its timeout wait) and workers needed to drain a full pool.
        splitExecutor.setRejectedExecutionHandler(new ThreadPoolExecutor.AbortPolicy());
        scheduleExecutor = splitExecutor;

        fsCache = new FileSystemCache();
        rowCountCache = new ExternalRowCountCache(rowCountRefreshExecutor);
        registerBuiltinEngineCaches();
    }

    /**
     * {@link Config#external_cache_refresh_time_minutes} as the refresh interval of the metadata caches. The
     * conversion saturates: {@code Duration.ofMinutes} and {@code Duration.toNanos} overflow for an extreme value,
     * and FE or an external catalog would fail to start.
     */
    public static Duration refreshInterval() {
        return Duration.ofNanos(TimeUnit.MINUTES.toNanos(Config.external_cache_refresh_time_minutes));
    }

    private static OptionalLong configuredGlobalMaxWeight() {
        String configured = Config.external_meta_cache_max_weight;
        long parsed = CacheSpec.parseWeight(configured, "external_meta_cache_max_weight",
                true, Runtime.getRuntime().maxMemory());
        if (configured.trim().endsWith("%") && parsed == 0L) {
            throw new IllegalArgumentException(
                    "external_meta_cache_max_weight percentage must be greater than 0%");
        }
        return parsed == 0L ? OptionalLong.empty() : OptionalLong.of(parsed);
    }

    private ThreadPoolExecutor newThreadPool(boolean isCheckpointCatalog, int numThread, int queueSize,
            String poolName, int timeoutSeconds,
            boolean needRegisterMetric) {
        String executorNamePrefix = isCheckpointCatalog ? "Checkpoint" : "NotCheckpoint";
        String realPoolName = executorNamePrefix + poolName;
        // Business threads require a fixed size thread pool and use queues to store unprocessed tasks.
        // Checkpoint threads have almost no business and need to be released in a timely manner to avoid thread leakage
        if (isCheckpointCatalog) {
            return ThreadPoolManager.newDaemonCacheThreadPool(numThread, realPoolName, needRegisterMetric);
        } else {
            return ThreadPoolManager.newDaemonFixedThreadPool(numThread, queueSize, realPoolName, timeoutSeconds,
                    needRegisterMetric);
        }
    }

    public ExecutorService getFileListingExecutor() {
        return fileListingExecutor;
    }

    public synchronized FairTaskExecutor getQueryTaskExecutor(ConnectorTaskScheduler.Stage stage) {
        if (stage == ConnectorTaskScheduler.Stage.SPLIT) {
            if (splitTaskExecutor == null) {
                splitTaskExecutor = newFairTaskExecutor("SplitTask", Config.external_scan_split_threads);
            }
            return splitTaskExecutor;
        }
        if (metadataTaskExecutor == null) {
            metadataTaskExecutor = newFairTaskExecutor("MetadataTask", Config.external_scan_metadata_threads);
        }
        return metadataTaskExecutor;
    }

    private FairTaskExecutor newFairTaskExecutor(String name, int threads) {
        java.util.concurrent.atomic.AtomicInteger sequence = new java.util.concurrent.atomic.AtomicInteger();
        FairTaskExecutor executor = new FairTaskExecutor(threads, task -> {
            Thread worker = new MoreFieldsThread(task);
            worker.setName(name + "-" + sequence.incrementAndGet());
            worker.setDaemon(true);
            worker.setContextClassLoader(ExternalMetaCacheMgr.class.getClassLoader());
            return worker;
        });
        ThreadPoolManager.registerFairTaskExecutorMetric(name, executor);
        return executor;
    }

    public ExecutorService getScheduleExecutor() {
        return scheduleExecutor;
    }

    ExternalMetaCache engine(String engine) {
        ExternalMetaCache cache = cacheTypes.get(engine);
        if (cache == null) {
            throw new IllegalArgumentException(String.format("unsupported external meta cache engine '%s'", engine));
        }
        return cache;
    }

    public DorisExternalMetaCache doris(long catalogId) {
        prepareCatalogByEngine(catalogId, ENGINE_DORIS);
        return (DorisExternalMetaCache) engine(ENGINE_DORIS);
    }

    public void prepareCatalog(long catalogId) {
        CatalogIf<?> catalog = getCatalog(catalogId);
        if (catalog == null) {
            logMissingCatalogSkip(catalogId, "prepareCatalog");
            return;
        }
        synchronized (catalog) {
            Map<String, String> catalogProperties = findCatalogProperties(catalog);
            routeCatalogEngines(catalogId, cache -> cache.initCatalog(catalogId, catalogProperties));
        }
    }

    public void prepareCatalogByEngine(long catalogId, String engine) {
        CatalogIf<?> catalog = getCatalog(catalogId);
        if (catalog == null) {
            logMissingCatalogSkip(catalogId, "prepareCatalogByEngine");
            return;
        }
        // Property snapshot and runtime publication share ALTER's retirement monitor. A snapshot captured
        // before ALTER must never reinstall an obsolete catalog budget after its old runtime was removed.
        synchronized (catalog) {
            Map<String, String> catalogProperties = findCatalogProperties(catalog);
            routeSpecifiedEngine(engine, cache -> cache.initCatalog(catalogId, catalogProperties));
        }
    }

    public void invalidateCatalog(long catalogId) {
        CatalogIf<?> catalog = getCatalog(catalogId);
        invalidateCatalogCaches(catalogId, catalog == null ? null : catalog.getName(), "invalidateCatalog",
                cache -> cache.invalidateCatalogEntries(catalogId));
    }

    private void invalidateCatalogCaches(long catalogId, String catalogName, String operation,
            Consumer<ExternalMetaCache> invalidation) {
        try {
            try {
                routeCatalogEngines(catalogId, cache -> safeInvalidate(
                        cache, catalogId, operation, () -> invalidation.accept(cache)));
            } finally {
                if (catalogName != null) {
                    Env.getCurrentEnv().onCatalogChanged(catalogName);
                } else {
                    // Legacy ID-only removals may reach this after the catalog has been unpublished.
                    invalidateSortedPartitionsCache();
                }
            }
        } finally {
            rowCountCache.invalidateCatalog(catalogId);
        }
    }

    public void invalidateCatalogByEngine(long catalogId, String engine) {
        routeSpecifiedEngine(engine, cache -> safeInvalidate(
                cache, catalogId, "invalidateCatalogByEngine",
                () -> cache.invalidateCatalogEntries(catalogId)));
    }

    public void removeCatalog(long catalogId) {
        CatalogIf<?> catalog = getCatalog(catalogId);
        removeCatalog(catalogId, catalog == null ? null : catalog.getName());
    }

    /** Retirement can follow unpublication, so retain the owner's name without looking it up again. */
    public void removeCatalog(long catalogId, String catalogName) {
        invalidateCatalogCaches(catalogId, catalogName, "removeCatalog", cache -> cache.invalidateCatalog(catalogId));
    }

    public void removeCatalogByEngine(long catalogId, String engine) {
        routeSpecifiedEngine(engine, cache -> safeInvalidate(
                cache, catalogId, "removeCatalogByEngine",
                () -> cache.invalidateCatalog(catalogId)));
    }

    public boolean isEngineRegistered(String engine) {
        return cacheTypes.containsKey(engine);
    }

    /**
     * Invalidates database metadata without evicting row counts. Passive object-cache resets use this directly;
     * mutation paths must add their row-count barrier after upstream metadata has been invalidated.
     */
    public void invalidateDbMetadataCache(long catalogId, String dbName) {
        try {
            routeCatalogEngines(catalogId, cache -> safeInvalidate(
                    cache, catalogId, "invalidateDbMetadataCache", () -> cache.invalidateDb(catalogId, dbName)));
        } finally {
            // Loaded database refreshes call this directly; notify every derived query cache here.
            CatalogIf<?> catalog = getCatalog(catalogId);
            if (catalog != null) {
                Env.getCurrentEnv().onDatabaseChanged(catalog.getName(), dbName);
            }
        }
    }

    public void invalidateDb(long catalogId, long dbId, String dbName) {
        try {
            invalidateDbMetadataCache(catalogId, dbName);
        } finally {
            // Keep row-count invalidation last: it fences loads published before the metadata invalidation.
            rowCountCache.invalidateDb(catalogId, dbId);
        }
    }

    private void invalidateTableMetadataCache(long catalogId, String dbName, String tableName, long resolvedTableId) {
        try {
            routeCatalogEngines(catalogId, cache -> safeInvalidate(
                    cache, catalogId, "invalidateTableMetadataCache",
                    () -> cache.invalidateTable(catalogId, dbName, tableName)));
        } finally {
            CatalogIf<?> catalog = getCatalog(catalogId);
            if (catalog != null) {
                if (resolvedTableId != -1L) {
                    Env.getCurrentEnv().onResolvedExternalTableChanged(
                            catalog.getName(), dbName, tableName, resolvedTableId);
                } else {
                    Env.getCurrentEnv().onTableChanged(catalog.getName(), dbName, tableName);
                }
            }
        }
    }

    public void invalidateTable(long catalogId, long dbId, String dbName,
            long tableId, String tableName) {
        invalidateTable(catalogId, dbId, dbName, tableId, tableName, false);
    }

    private void invalidateTable(long catalogId, long dbId, String dbName,
            long tableId, String tableName, boolean resolvedCanonical) {
        try {
            invalidateTableMetadataCache(catalogId, dbName, tableName, resolvedCanonical ? tableId : -1L);
        } finally {
            // Keep row-count invalidation last: it fences loads published before the metadata invalidation.
            rowCountCache.invalidateTable(catalogId, dbId, tableId);
        }
    }

    public void invalidateTableRename(long catalogId, long dbId, String dbName,
            long sourceTableId, String sourceTableName,
            long destinationTableId, String destinationTableName) {
        try {
            invalidateTable(catalogId, dbId, dbName, sourceTableId, sourceTableName);
        } finally {
            // The destination ID may belong to an earlier incarnation, so its row-count barrier must run last.
            invalidateTable(catalogId, dbId, dbName, destinationTableId, destinationTableName);
        }
    }

    public void invalidateTable(ExternalTable table) {
        invalidateTable(table.getCatalog().getId(), table.getDb().getId(), table.getDbName(),
                table.getId(), table.getName(), true);
        if (LOG.isDebugEnabled()) {
            LOG.debug("invalidated table caches for {}.{} in catalog {}", table.getRemoteDbName(),
                    table.getRemoteName(), table.getCatalog().getName());
        }
    }

    public void invalidateDbRowCountCache(long catalogId, long dbId) {
        rowCountCache.invalidateDb(catalogId, dbId);
    }

    /**
     * Drops ALL entries of the Nereids sorted-partition-ranges cache (Cache B). Used by the db/catalog-level
     * invalidations, which have no finer-grained (db/catalog-scoped) eviction key on that cache. Null-safe:
     * during early startup / checkpoint replay {@code Env.getCurrentEnv()} or its cache manager may be unset.
     */
    private void invalidateSortedPartitionsCache() {
        Env env = Env.getCurrentEnv();
        if (env == null) {
            return;
        }
        NereidsSortedPartitionsCacheManager mgr = env.getSortedPartitionsCacheManager();
        if (mgr != null) {
            mgr.invalidateAll();
        }
    }

    /** Evicts only row count for partition changes that do not invalidate table-level FE metadata. */
    public void invalidateTableRowCountCache(ExternalTable table) {
        rowCountCache.invalidateTable(
                table.getCatalog().getId(), table.getDb().getId(), table.getId());
    }

    public void invalidateTableByEngine(long catalogId, String engine, String dbName, String tableName) {
        routeSpecifiedEngine(engine, cache -> safeInvalidate(
                cache, catalogId, "invalidateTableByEngine",
                () -> cache.invalidateTable(catalogId, dbName, tableName)));
    }

    public void invalidatePartitions(long catalogId,
            String dbName, String tableName, List<String> partitions) {
        routeCatalogEngines(catalogId, cache -> safeInvalidate(
                cache, catalogId, "invalidatePartitions",
                () -> cache.invalidatePartitions(catalogId, dbName, tableName, partitions)));
    }

    public List<CatalogMetaCacheStats> getCatalogCacheStats(long catalogId) {
        List<CatalogMetaCacheStats> stats = new ArrayList<>();
        allCacheTypes().forEach(externalMetaCache -> externalMetaCache.stats(catalogId)
                .forEach((entryName, entryStats) -> stats.add(
                        new CatalogMetaCacheStats(externalMetaCache.engine(), entryName, entryStats))));
        for (CatalogMetaCache cache : MetaCacheGovernance.catalogCaches(catalogId)) {
            if (ENGINE_DEFAULT.equals(cache.engine()) || ENGINE_DORIS.equals(cache.engine())) {
                continue;
            }
            for (Map.Entry<String, MetaCache<?, ?>> entry : cache.entries().entrySet()) {
                stats.add(new CatalogMetaCacheStats(
                        cache.engine(), entry.getKey(), MetaCacheEntryStats.from(entry.getValue())));
            }
        }
        stats.sort(Comparator.comparing(CatalogMetaCacheStats::getEngineName)
                .thenComparing(CatalogMetaCacheStats::getEntryName));
        return stats;
    }

    public static final class CatalogMetaCacheStats {
        private final String engineName;
        private final String entryName;
        private final MetaCacheEntryStats entryStats;

        public CatalogMetaCacheStats(String engineName, String entryName, MetaCacheEntryStats entryStats) {
            this.engineName = Objects.requireNonNull(engineName, "engineName");
            this.entryName = Objects.requireNonNull(entryName, "entryName");
            this.entryStats = Objects.requireNonNull(entryStats, "entryStats");
        }

        public String getEngineName() {
            return engineName;
        }

        public String getEntryName() {
            return entryName;
        }

        public MetaCacheEntryStats getEntryStats() {
            return entryStats;
        }
    }

    private void registerBuiltinEngineCaches() {
        registerCacheType(new DefaultExternalMetaCache(ENGINE_DEFAULT, commonRefreshExecutor));
        registerCacheType(new DorisExternalMetaCache(commonRefreshExecutor));
    }

    private void routeCatalogEngines(long catalogId, Consumer<ExternalMetaCache> action) {
        CatalogIf<?> catalog = getCatalog(catalogId);
        if (catalog instanceof RemoteDorisExternalCatalog) {
            action.accept(engine(ENGINE_DORIS));
        } else if (catalog instanceof ExternalCatalog) {
            action.accept(engine(ENGINE_DEFAULT));
        } else if (catalog == null) {
            allCacheTypes().stream().filter(cache -> cache.isCatalogInitialized(catalogId)).forEach(action);
        }
    }

    private void routeSpecifiedEngine(String engine, Consumer<ExternalMetaCache> action) {
        action.accept(this.engine(engine));
    }

    List<String> resolveCatalogEngineNamesForTest(@Nullable CatalogIf<?> catalog, long catalogId) {
        List<String> resolved = new ArrayList<>();
        if (catalog instanceof RemoteDorisExternalCatalog) {
            resolved.add(ENGINE_DORIS);
        } else if (catalog instanceof ExternalCatalog) {
            resolved.add(ENGINE_DEFAULT);
        } else if (catalog == null) {
            allCacheTypes().stream().filter(cache -> cache.isCatalogInitialized(catalogId))
                    .forEach(cache -> resolved.add(cache.engine()));
        }
        return new ArrayList<>(resolved);
    }

    private void safeInvalidate(ExternalMetaCache cache, long catalogId, String operation, Runnable action) {
        if (!cache.isCatalogInitialized(catalogId)) {
            if (LOG.isDebugEnabled()) {
                LOG.debug("skip {} for catalog {} on engine '{}' because cache entry is absent",
                        operation, catalogId, cache.engine());
            }
            return;
        }
        action.run();
    }

    private Map<String, String> findCatalogProperties(CatalogIf<?> catalog) {
        Map<String, String> props = catalog.getProperties() == null
                ? Maps.newHashMap()
                : Maps.newHashMap(catalog.getProperties());
        // Let a plugin/SPI catalog overlay DERIVED meta-cache config (e.g. a connector-provided schema-cache
        // TTL) onto this EPHEMERAL copy used to size the cache. Connector-agnostic (virtual dispatch; the base
        // ExternalCatalog is a no-op) and non-persisting (this copy is throwaway -> no SHOW CREATE leak).
        if (catalog instanceof ExternalCatalog) {
            ((ExternalCatalog) catalog).overlayMetaCacheConfig(props);
        }
        return props;
    }

    private void logMissingCatalogSkip(long catalogId, String operation) {
        if (LOG.isDebugEnabled()) {
            LOG.debug("skip {} for catalog {} because catalog does not exist", operation, catalogId);
        }
    }

    @Nullable
    private CatalogIf<?> getCatalog(long catalogId) {
        if (Env.getCurrentEnv() == null || Env.getCurrentEnv().getCatalogMgr() == null) {
            return null;
        }
        return Env.getCurrentEnv().getCatalogMgr().getCatalog(catalogId);
    }

    @SuppressWarnings("unchecked")
    public Optional<SchemaCacheValue> getSchemaCacheValue(ExternalTable table, SchemaCacheKey key) {
        long catalogId = table.getCatalog().getId();
        String resolvedEngine = table.getCatalog() instanceof RemoteDorisExternalCatalog
                ? ENGINE_DORIS : ENGINE_DEFAULT;
        prepareCatalogByEngine(catalogId, resolvedEngine);
        try {
            return ((ExternalMetaCache) engine(resolvedEngine)).getSchemaValue(catalogId, key);
        } catch (IllegalStateException e) {
            if (getCatalog(catalogId) != null) {
                throw e;
            }
            logMissingCatalogSkip(catalogId, "getSchemaCacheValue");
            return Optional.empty();
        }
    }

    /** The caller resolves connector metadata first; this cache only reuses its FE projection. */
    public PluginDrivenPartitionView getPartitionView(ExternalTable table, PluginDrivenPartitionView.Key key,
            Function<PluginDrivenPartitionView.Key, PluginDrivenPartitionView> loader) {
        long catalogId = table.getCatalog().getId();
        prepareCatalogByEngine(catalogId, ENGINE_DEFAULT);
        return engine(ENGINE_DEFAULT).entry(catalogId, "partition_view",
                PluginDrivenPartitionView.Key.class, PluginDrivenPartitionView.class).get(key, loader);
    }

    public FileSystemCache getFsCache() {
        return fsCache;
    }

    public ExternalRowCountCache getRowCountCache() {
        return rowCountCache;
    }

    public ExecutorService commonRefreshExecutor() {
        return commonRefreshExecutor;
    }

    public static Map<String, String> getCacheStats(CacheStats cacheStats, long estimatedSize) {
        Map<String, String> stats = Maps.newHashMap();
        stats.put("hit_ratio", String.valueOf(cacheStats.hitRate()));
        stats.put("hit_count", String.valueOf(cacheStats.hitCount()));
        stats.put("read_count", String.valueOf(cacheStats.hitCount() + cacheStats.missCount()));
        stats.put("eviction_count", String.valueOf(cacheStats.evictionCount()));
        stats.put("average_load_penalty", String.valueOf(cacheStats.averageLoadPenalty()));
        stats.put("estimated_size", String.valueOf(estimatedSize));
        return stats;
    }

    private void registerCacheType(ExternalMetaCache cache) {
        cacheTypes.put(cache.engine(), cache);
        cache.aliases().forEach(alias -> cacheTypes.put(alias, cache));
    }

    private Collection<ExternalMetaCache> allCacheTypes() {
        return new LinkedHashSet<>(cacheTypes.values());
    }

    void replaceEngineCachesForTest(List<? extends ExternalMetaCache> caches) {
        cacheTypes.clear();
        caches.forEach(this::registerCacheType);
    }

    /**
     * Fallback implementation of {@link ExternalCatalogMetaCache} for engines that do not
     * provide dedicated cache entries.
     *
     * <p>Registered entries:
     * <ul>
     *   <li>{@code schema}: schema-only cache keyed by {@link SchemaCacheKey}</li>
     *   <li>{@code partition_view}: FE partition items and their sorted pruning index</li>
     * </ul>
     *
     * <p>Connector metadata is still loaded by the connector; only source-independent FE projections
     * are stored here, with the same catalog/database/table invalidation as schemas.
     */
    private static class DefaultExternalMetaCache extends ExternalCatalogMetaCache {
        DefaultExternalMetaCache(String engine, ExecutorService refreshExecutor) {
            super(engine, refreshExecutor);
            registerEntry(MetaCacheEntryDef.of(
                    ENTRY_SCHEMA,
                    SchemaCacheKey.class,
                    SchemaCacheValue.class,
                    this::loadSchemaCacheValue,
                    defaultSchemaCacheSpec(),
                    MetaCacheEntryInvalidation.forTableIdentity(
                            key -> key.getNameMapping().getLocalDbName(),
                            key -> key.getNameMapping().getLocalTblName())));
            registerEntry(MetaCacheEntryDef.contextualOnly(
                    "partition_view", PluginDrivenPartitionView.Key.class, PluginDrivenPartitionView.class,
                    defaultEntryCacheSpec(), MetaCacheEntryInvalidation.forTableIdentity(
                            PluginDrivenPartitionView.Key::getDatabase, PluginDrivenPartitionView.Key::getTable))
                    .withSizeEstimator(PluginDrivenPartitionView::estimateSize));
        }

        @Override
        protected Map<String, String> catalogPropertyCompatibilityMap() {
            return singleCompatibilityMap(ExternalCatalog.SCHEMA_CACHE_TTL_SECOND, ENTRY_SCHEMA);
        }

        private SchemaCacheValue loadSchemaCacheValue(SchemaCacheKey key) {
            CatalogIf<?> catalog = Env.getCurrentEnv().getCatalogMgr().getCatalog(key.getNameMapping().getCtlId());
            if (!(catalog instanceof ExternalCatalog)) {
                throw new CacheException("catalog %s is not external when loading schema cache",
                        null, key.getNameMapping().getCtlId());
            }
            ExternalCatalog externalCatalog = (ExternalCatalog) catalog;
            return externalCatalog.getSchema(key).orElseThrow(() -> new CacheException(
                    "failed to load schema cache value for: %s.%s.%s",
                    null, key.getNameMapping().getCtlId(),
                    key.getNameMapping().getLocalDbName(),
                    key.getNameMapping().getLocalTblName()));
        }
    }
}
