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
import org.apache.doris.common.Pair;
import org.apache.doris.common.ThreadPoolManager;
import org.apache.doris.common.util.FairTaskExecutor;
import org.apache.doris.datasource.doris.DorisExternalMetaCache;
import org.apache.doris.datasource.hive.HMSExternalTable;
import org.apache.doris.datasource.hive.HiveExternalMetaCache;
import org.apache.doris.datasource.hudi.HudiExternalMetaCache;
import org.apache.doris.datasource.iceberg.IcebergExternalMetaCache;
import org.apache.doris.datasource.lance.LanceExternalCatalog;
import org.apache.doris.datasource.maxcompute.MaxComputeExternalMetaCache;
import org.apache.doris.datasource.metacache.AbstractExternalMetaCache;
import org.apache.doris.datasource.metacache.ExternalMetaCache;
import org.apache.doris.datasource.metacache.ExternalMetaCacheBudgetManager;
import org.apache.doris.datasource.metacache.ExternalMetaCacheRegistry;
import org.apache.doris.datasource.metacache.ExternalMetaCacheRouteResolver;
import org.apache.doris.datasource.metacache.LegacyMetaCacheFactory;
import org.apache.doris.datasource.metacache.MetaCacheEntryDef;
import org.apache.doris.datasource.metacache.MetaCacheEntryInvalidation;
import org.apache.doris.datasource.metacache.MetaCacheEntryStats;
import org.apache.doris.datasource.paimon.PaimonExternalMetaCache;
import org.apache.doris.fs.FileSystemCache;
import org.apache.doris.nereids.exceptions.NotSupportedException;

import com.github.benmanes.caffeine.cache.stats.CacheStats;
import com.google.common.collect.Maps;
import com.google.common.util.concurrent.Striped;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.locks.Lock;
import java.util.function.Consumer;
import java.util.function.Supplier;
import java.util.stream.Collectors;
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
    private static final String ENGINE_HIVE = "hive";
    private static final String ENGINE_HUDI = "hudi";
    private static final String ENGINE_ICEBERG = "iceberg";
    private static final String ENGINE_PAIMON = "paimon";
    private static final String ENGINE_MAXCOMPUTE = "maxcompute";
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
     * For fileCache, the refresh operation will still use commonRefreshExecutor to trigger refresh.
     * And fileListingExecutor will be used to list file.
     */
    private ExecutorService rowCountRefreshExecutor;
    private ExecutorService commonRefreshExecutor;
    private ExecutorService fileListingExecutor;
    // This executor is used to schedule the getting split tasks
    private ExecutorService scheduleExecutor;
    private final FairTaskExecutor splitTaskExecutor;
    private final FairTaskExecutor metadataTaskExecutor;
    private final ExternalMetaCacheRegistry cacheRegistry;
    private final ExternalMetaCacheRouteResolver routeResolver;
    private final LegacyMetaCacheFactory legacyMetaCacheFactory;
    private final ExternalMetaCacheBudgetManager budgetManager;
    // Catalog property publication and cache-group replacement share this striped lifecycle fence.
    // Initialized lookups retain the lock-free fast path above it.
    private final Striped<Lock> catalogLifecycleLocks = Striped.lock(64);

    // all catalogs could share the same fsCache.
    private FileSystemCache fsCache;
    // all external table row count cache.
    private ExternalRowCountCache rowCountCache;

    public ExternalMetaCacheMgr(boolean isCheckpointCatalog) {
        budgetManager = ExternalMetaCacheBudgetManager.fromConfig();
        rowCountRefreshExecutor = newThreadPool(isCheckpointCatalog,
                Config.max_external_cache_loader_thread_pool_size,
                Config.max_external_cache_loader_thread_pool_size * 1000,
                "RowCountRefreshExecutor", 0, true);

        commonRefreshExecutor = newThreadPool(isCheckpointCatalog,
                Config.max_external_cache_loader_thread_pool_size,
                Config.max_external_cache_loader_thread_pool_size * 10000,
                "CommonRefreshExecutor", 10, true);

        // The queue size should be large enough,
        // because there may be thousands of partitions being queried at the same time.
        fileListingExecutor = newThreadPool(isCheckpointCatalog,
                Config.max_external_cache_loader_thread_pool_size,
                Config.max_external_cache_loader_thread_pool_size * 1000,
                "FileListingExecutor", 10, true);

        scheduleExecutor = newThreadPool(isCheckpointCatalog,
                Config.max_external_cache_loader_thread_pool_size,
                Config.max_external_cache_loader_thread_pool_size * 1000,
                "scheduleExecutor", 10, true);

        String executorNamePrefix = isCheckpointCatalog ? "Checkpoint" : "NotCheckpoint";
        splitTaskExecutor = ThreadPoolManager.newDaemonFairTaskExecutor(Config.external_scan_split_threads,
                executorNamePrefix + "ExternalSplit", true);
        metadataTaskExecutor = ThreadPoolManager.newDaemonFairTaskExecutor(Config.external_scan_metadata_threads,
                executorNamePrefix + "ExternalMetadata", true);

        fsCache = new FileSystemCache();
        rowCountCache = new ExternalRowCountCache(rowCountRefreshExecutor);
        cacheRegistry = new ExternalMetaCacheRegistry();
        routeResolver = new ExternalMetaCacheRouteResolver(cacheRegistry);
        legacyMetaCacheFactory = new LegacyMetaCacheFactory(commonRefreshExecutor);

        initEngineCaches();
    }

    private ExecutorService newThreadPool(boolean isCheckpointCatalog, int numThread, int queueSize,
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

    public FairTaskExecutor getScanTaskExecutor(boolean metadata) {
        return metadata ? metadataTaskExecutor : splitTaskExecutor;
    }

    public ExecutorService getScheduleExecutor() {
        return scheduleExecutor;
    }

    ExternalMetaCache engine(String engine) {
        return cacheRegistry.resolve(engine);
    }

    public HiveExternalMetaCache hive(long catalogId) {
        prepareCatalogByEngine(catalogId, ENGINE_HIVE);
        return (HiveExternalMetaCache) engine(ENGINE_HIVE);
    }

    public HudiExternalMetaCache hudi(long catalogId) {
        prepareCatalogByEngine(catalogId, ENGINE_HUDI);
        return (HudiExternalMetaCache) engine(ENGINE_HUDI);
    }

    public IcebergExternalMetaCache iceberg(long catalogId) {
        prepareCatalogByEngine(catalogId, ENGINE_ICEBERG);
        return (IcebergExternalMetaCache) engine(ENGINE_ICEBERG);
    }

    public PaimonExternalMetaCache paimon(long catalogId) {
        prepareCatalogByEngine(catalogId, ENGINE_PAIMON);
        return (PaimonExternalMetaCache) engine(ENGINE_PAIMON);
    }

    public MaxComputeExternalMetaCache maxCompute(long catalogId) {
        prepareCatalogByEngine(catalogId, ENGINE_MAXCOMPUTE);
        return (MaxComputeExternalMetaCache) engine(ENGINE_MAXCOMPUTE);
    }

    public DorisExternalMetaCache doris(long catalogId) {
        prepareCatalogByEngine(catalogId, ENGINE_DORIS);
        return (DorisExternalMetaCache) engine(ENGINE_DORIS);
    }

    public void prepareCatalog(long catalogId) {
        Lock lifecycleLock = catalogLifecycleLocks.get(catalogId);
        lifecycleLock.lock();
        try {
            Map<String, String> catalogProperties = findCatalogProperties(catalogId);
            if (catalogProperties == null) {
                logMissingCatalogSkip(catalogId, "prepareCatalog");
                return;
            }
            Map<String, String> runtimeProperties = sanitizeCatalogCachePropertiesForRuntime(
                    catalogId, catalogProperties);
            routeCatalogEngines(catalogId, cache -> cache.initCatalog(catalogId, runtimeProperties));
        } finally {
            lifecycleLock.unlock();
        }
    }

    public void prepareCatalogByEngine(long catalogId, String engine) {
        ExternalMetaCache targetCache = this.engine(engine);
        if (targetCache.isCatalogInitialized(catalogId)) {
            return;
        }
        Lock lifecycleLock = catalogLifecycleLocks.get(catalogId);
        lifecycleLock.lock();
        try {
            if (targetCache.isCatalogInitialized(catalogId)) {
                return;
            }
            Map<String, String> catalogProperties = findCatalogProperties(catalogId);
            if (catalogProperties == null) {
                logMissingCatalogSkip(catalogId, "prepareCatalogByEngine");
                return;
            }
            prepareCatalogByEngineLocked(catalogId, targetCache, catalogProperties);
        } finally {
            lifecycleLock.unlock();
        }
    }

    public void prepareCatalogByEngine(long catalogId, String engine, Map<String, String> catalogProperties) {
        ExternalMetaCache targetCache = this.engine(engine);
        Lock lifecycleLock = catalogLifecycleLocks.get(catalogId);
        lifecycleLock.lock();
        try {
            prepareCatalogByEngineLocked(catalogId, targetCache, catalogProperties);
        } finally {
            lifecycleLock.unlock();
        }
    }

    private void prepareCatalogByEngineLocked(
            long catalogId, ExternalMetaCache targetCache, Map<String, String> catalogProperties) {
        Map<String, String> safeCatalogProperties = catalogProperties == null
                ? Maps.newHashMap()
                : Maps.newHashMap(catalogProperties);
        safeCatalogProperties = sanitizeCatalogCachePropertiesForRuntime(catalogId, safeCatalogProperties);
        targetCache.initCatalog(catalogId, safeCatalogProperties);
    }

    public void validateCatalogCacheProperties(Map<String, String> catalogProperties) {
        budgetManager.validateCatalogMaxWeight(catalogProperties);
        validateCatalogCachePropertyNamespaces(catalogProperties);
        cacheRegistry.allCaches().forEach(cache -> cache.validateCatalogProperties(catalogProperties));
    }

    private Map<String, String> sanitizeCatalogCachePropertiesForRuntime(
            long catalogId, Map<String, String> catalogProperties) {
        Map<String, String> sanitized = Maps.newHashMap(catalogProperties);
        try {
            budgetManager.parseCatalogMaxWeight(sanitized);
        } catch (IllegalArgumentException e) {
            sanitized.remove(ExternalMetaCacheBudgetManager.CATALOG_MAX_WEIGHT_PROPERTY);
            LOG.warn("Ignoring invalid persisted external metadata cache property '{}' for catalog {}: {}",
                    ExternalMetaCacheBudgetManager.CATALOG_MAX_WEIGHT_PROPERTY, catalogId, e.getMessage());
        }
        return sanitized;
    }

    private void validateCatalogCachePropertyNamespaces(Map<String, String> catalogProperties) {
        String globalKey = ExternalMetaCacheBudgetManager.CATALOG_MAX_WEIGHT_PROPERTY;
        String prefix = "meta.cache.";
        for (String key : catalogProperties.keySet()) {
            if (key == null || globalKey.equals(key) || !key.startsWith(prefix)) {
                continue;
            }
            String remainder = key.substring(prefix.length());
            int separator = remainder.indexOf('.');
            if (separator <= 0) {
                throw new IllegalArgumentException("Unknown external meta cache property: " + key);
            }
            String configuredEngine = remainder.substring(0, separator);
            ExternalMetaCache resolved = cacheRegistry.resolve(configuredEngine);
            if (!resolved.engine().equals(configuredEngine)) {
                throw new IllegalArgumentException("External meta cache properties must use canonical engine '"
                        + resolved.engine() + "' instead of alias '" + configuredEngine + "': " + key);
            }
        }
    }

    /** Strict DDL validation also rejects a valid engine namespace not routed by the catalog type. */
    public void validateCatalogCacheProperties(CatalogIf<?> catalog, Map<String, String> catalogProperties) {
        validateCatalogCacheProperties(catalogProperties);
        Set<String> routedEngines = routeResolver.resolveCatalogCaches(catalog.getId(), catalog).stream()
                .map(ExternalMetaCache::engine)
                .collect(Collectors.toSet());
        for (String key : catalogProperties.keySet()) {
            if (key == null || ExternalMetaCacheBudgetManager.CATALOG_MAX_WEIGHT_PROPERTY.equals(key)
                    || !key.startsWith("meta.cache.")) {
                continue;
            }
            String remainder = key.substring("meta.cache.".length());
            int separator = remainder.indexOf('.');
            String configuredEngine = separator < 0 ? remainder : remainder.substring(0, separator);
            if (!routedEngines.contains(configuredEngine)) {
                throw new IllegalArgumentException("External meta cache engine '" + configuredEngine
                        + "' is not supported by catalog type " + catalog.getClass().getSimpleName() + ": " + key);
            }
        }
    }

    /**
     * Strict validation of an ALTER: every newly supplied cache key must be valid, while keys
     * already persisted before the update are reduced to what runtime initialization honors
     * (image/replay may carry legacy or obsolete keys that lazy initialization ignores) so an
     * old unknown key cannot lock the catalog out of unrelated updates. The hierarchy is
     * validated over the merged runtime view.
     */
    public void validateCatalogCachePropertyUpdate(
            CatalogIf<?> catalog, Map<String, String> persistedProperties,
            Map<String, String> updatedProperties) {
        validateCatalogCacheProperties(catalog, updatedProperties);
        Map<String, String> effective = runtimeEffectiveCacheProperties(
                catalog, persistedProperties == null ? Collections.emptyMap() : persistedProperties);
        effective.putAll(updatedProperties);
        validateRuntimeCacheProperties(catalog, effective);
    }

    /**
     * Validate persisted properties as runtime will apply them: unknown engine namespaces and
     * options no engine honors are dropped, then the remaining set is validated with the
     * semantics initialization uses.
     */
    public void validateEffectiveCatalogCacheProperties(
            CatalogIf<?> catalog, Map<String, String> catalogProperties) {
        validateRuntimeCacheProperties(catalog, runtimeEffectiveCacheProperties(catalog, catalogProperties));
    }

    private void validateRuntimeCacheProperties(CatalogIf<?> catalog, Map<String, String> effective) {
        budgetManager.parseCatalogMaxWeight(effective);
        for (ExternalMetaCache cache : routeResolver.resolveCatalogCaches(catalog.getId(), catalog)) {
            cache.validateCatalogPropertiesForRuntime(effective);
        }
    }

    private Map<String, String> runtimeEffectiveCacheProperties(
            CatalogIf<?> catalog, Map<String, String> catalogProperties) {
        Map<String, String> effective = sanitizeCatalogCachePropertiesForRuntime(
                catalog.getId(), catalogProperties);
        List<ExternalMetaCache> routedCaches = routeResolver.resolveCatalogCaches(catalog.getId(), catalog);
        Set<String> routedEngines = routedCaches.stream()
                .map(ExternalMetaCache::engine)
                .collect(Collectors.toSet());
        effective.keySet().removeIf(key -> {
            if (key == null || ExternalMetaCacheBudgetManager.CATALOG_MAX_WEIGHT_PROPERTY.equals(key)
                    || !key.startsWith("meta.cache.")) {
                return false;
            }
            String remainder = key.substring("meta.cache.".length());
            int separator = remainder.indexOf('.');
            return separator <= 0 || !routedEngines.contains(remainder.substring(0, separator));
        });
        for (ExternalMetaCache cache : routedCaches) {
            effective = cache.sanitizeCatalogPropertiesForRuntime(effective);
        }
        return effective;
    }

    private void invalidateCatalogCaches(long catalogId, String catalogName, Runnable invalidation) {
        try {
            invalidation.run();
        } finally {
            try {
                if (catalogName != null) {
                    Env.getCurrentEnv().onCatalogChanged(catalogName);
                } else {
                    Env.getCurrentEnv().getSortedPartitionsCacheManager().invalidateAll();
                }
            } finally {
                rowCountCache.invalidateCatalog(catalogId);
            }
        }
    }

    public void invalidateCatalog(long catalogId) {
        CatalogIf<?> owner = getCatalog(catalogId);
        invalidateCatalogCaches(catalogId, owner == null ? null : owner.getName(), () -> {
            rowCountCache.invalidateCatalog(catalogId);
            invalidateLanceTableAccess(catalogId);
            routeCatalogEngines(catalogId, cache -> safeInvalidate(
                    cache, catalogId, "invalidateCatalog",
                    () -> cache.invalidateCatalogEntries(catalogId)));
        });
    }

    public void invalidateCatalogByEngine(long catalogId, String engine) {
        CatalogIf<?> owner = getCatalog(catalogId);
        invalidateCatalogCaches(catalogId, owner == null ? null : owner.getName(), () -> {
            routeSpecifiedEngine(engine, cache -> safeInvalidate(
                    cache, catalogId, "invalidateCatalogByEngine",
                    () -> cache.invalidateCatalogEntries(catalogId)));
        });
    }

    // Mutation coordination needs a nonblocking attempt before it can safely retain the catalog monitor.
    Lock getCatalogLifecycleLock(long catalogId) {
        return catalogLifecycleLocks.get(catalogId);
    }

    /**
     * Run an action under the same per-catalog lifecycle fence that guards lazy initialization
     * and group retirement. The stripe lock is reentrant, so fenced actions may call back into
     * removeCatalog/rollbackCatalogProperties for the same catalog.
     */
    public <T> T withCatalogLifecycleLock(long catalogId, Supplier<T> action) {
        Lock lifecycleLock = catalogLifecycleLocks.get(catalogId);
        lifecycleLock.lock();
        try {
            return action.get();
        } finally {
            lifecycleLock.unlock();
        }
    }

    public void removeCatalog(long catalogId) {
        CatalogIf<?> owner = getCatalog(catalogId);
        removeCatalog(catalogId, owner == null ? null : owner.getName());
    }

    public void removeCatalog(long catalogId, String catalogName) {
        invalidateCatalogCaches(catalogId, catalogName, () -> {
            Lock lifecycleLock = catalogLifecycleLocks.get(catalogId);
            lifecycleLock.lock();
            try {
                routeCatalogEngines(catalogId, cache -> safeInvalidate(
                        cache, catalogId, "removeCatalog",
                        () -> cache.invalidateCatalog(catalogId)));
            } finally {
                lifecycleLock.unlock();
            }
        });
    }

    /**
     * DROP CATALOG (or its replay): the id is never reused. Retires the cache groups like
     * {@link #removeCatalog} and additionally releases engine side state that must survive
     * same-id policy rebuilds; the hook reaches every engine even when its entry group is
     * already retired.
     */
    /**
     * A committed catalog property ALTER (fresh or replayed) resets the catalog's execution
     * context and closes its SDK resources. Cached base generations and their projections are
     * bound to the replaced context: served as-is they would fail the planning fences until expiry,
     * so each engine retires its operational entries (and, when entry identity is part of the
     * retained runtime, its group) and lets the next statement load a coherent generation.
     */
    public void onCatalogOperationalContextChanged(long catalogId) {
        CatalogIf<?> owner = getCatalog(catalogId);
        invalidateCatalogCaches(catalogId, owner == null ? null : owner.getName(), () ->
                routeCatalogEngines(catalogId, cache -> safeInvalidate(
                        cache, catalogId, "onCatalogOperationalContextChanged",
                        () -> cache.invalidateCatalogEntries(catalogId))));
    }

    public void removeCatalogPermanently(long catalogId) {
        Lock lifecycleLock = catalogLifecycleLocks.get(catalogId);
        lifecycleLock.lock();
        try {
            routeCatalogEngines(catalogId, cache -> safeInvalidate(
                    cache, catalogId, "removeCatalogPermanently",
                    () -> cache.invalidateCatalog(catalogId)));
            for (ExternalMetaCache cache : cacheRegistry.allCaches()) {
                try {
                    cache.onCatalogPermanentlyRemoved(catalogId);
                } catch (RuntimeException e) {
                    LOG.warn("Failed to release engine '{}' state for dropped catalog {}",
                            cache.engine(), catalogId, e);
                }
            }
        } finally {
            // DROP never reuses the catalog ID. The earlier row-count fence protects readers;
            // release its generation after permanent engine cleanup, not on rename.
            try {
                rowCountCache.releaseCatalog(catalogId);
            } finally {
                lifecycleLock.unlock();
            }
        }
    }

    /** Restore catalog properties and retire any group initialized from the rejected candidate atomically. */
    public void rollbackCatalogProperties(ExternalCatalog catalog, Map<String, String> oldProperties) {
        long catalogId = catalog.getId();
        CatalogIf<?> owner = getCatalog(catalogId);
        invalidateCatalogCaches(catalogId, owner == null ? null : owner.getName(), () -> {
            Lock lifecycleLock = catalogLifecycleLocks.get(catalogId);
            lifecycleLock.lock();
            try {
                try {
                    catalog.rollBackCatalogProps(oldProperties);
                    catalog.resetToUninitialized(false);
                } finally {
                    // Retire any group initialized from the rejected candidate even when the reset's
                    // own cleanup (JDBC/Trino/Lance close) throws; otherwise an already-initialized
                    // group keeps taking the fast path against the old target.
                    routeCatalogEngines(catalogId, cache -> safeInvalidate(
                            cache, catalogId, "rollbackCatalogProperties",
                            () -> cache.invalidateCatalog(catalogId)));
                }
            } finally {
                lifecycleLock.unlock();
            }
        });
    }

    public void removeCatalogByEngine(long catalogId, String engine) {
        CatalogIf<?> owner = getCatalog(catalogId);
        invalidateCatalogCaches(catalogId, owner == null ? null : owner.getName(), () -> {
            Lock lifecycleLock = catalogLifecycleLocks.get(catalogId);
            lifecycleLock.lock();
            try {
                routeSpecifiedEngine(engine, cache -> safeInvalidate(
                        cache, catalogId, "removeCatalogByEngine",
                        () -> cache.invalidateCatalog(catalogId)));
            } finally {
                lifecycleLock.unlock();
            }
        });
    }

    public void invalidateDb(long catalogId, String dbName) {
        Optional<ExternalDatabase<? extends ExternalTable>> db = getCachedDb(catalogId, dbName);
        if (db.isPresent()) {
            invalidateDb(catalogId, db.get().getId(), db.get().getFullName());
            return;
        }
        Optional<Pair<String, Long>> identity = getDbIdentityForReplay(catalogId, dbName);
        if (identity.isPresent()) {
            invalidateDb(catalogId, identity.get().second, identity.get().first);
        } else {
            invalidateDb(catalogId, dbName, OptionalLong.empty(), true);
        }
    }

    public void invalidateDb(long catalogId, long dbId, String dbName) {
        invalidateDb(catalogId, dbName, OptionalLong.of(dbId), true);
    }

    void invalidateDb(long catalogId, long dbId, String dbName, boolean invalidateRowCountCache) {
        invalidateDb(catalogId, dbName, OptionalLong.of(dbId), invalidateRowCountCache);
    }

    private void invalidateDb(long catalogId, String dbName, OptionalLong dbId, boolean invalidateRowCountCache) {
        CatalogIf<?> owner = getCatalog(catalogId);
        if (invalidateRowCountCache) {
            invalidateDatabaseRowCount(catalogId, dbId);
        }
        try {
            routeCatalogEngines(catalogId, cache -> safeInvalidate(
                    cache, catalogId, "invalidateDb", () -> cache.invalidateDb(catalogId, dbName)));
        } finally {
            try {
                if (owner != null) {
                    Env.getCurrentEnv().onDatabaseChanged(owner.getName(), dbName);
                }
            } finally {
                if (invalidateRowCountCache) {
                    invalidateDatabaseRowCount(catalogId, dbId);
                }
            }
        }
    }

    private void invalidateDatabaseRowCount(long catalogId, OptionalLong dbId) {
        if (dbId.isPresent()) {
            rowCountCache.invalidateDb(catalogId, dbId.getAsLong());
        } else {
            // The database object cache is smaller than the row-count cache. If the object has
            // already been evicted, retire the catalog scope rather than hashing caller spelling.
            rowCountCache.invalidateCatalog(catalogId);
        }
    }

    public void invalidateDb(ExternalDatabase<?> database) {
        long catalogId = database.getCatalog().getId();
        CatalogIf<?> owner = getCatalog(catalogId);
        try {
            invalidateDbMetadataCache(database);
        } finally {
            if (owner != null) {
                Env.getCurrentEnv().onDatabaseChanged(owner.getName(), database.getFullName());
            }
        }
    }

    /** Retire engine entries for a local DB object without reporting a metadata change. */
    void invalidateDbMetadataCache(ExternalDatabase<?> database) {
        long catalogId = database.getCatalog().getId();
        routeCatalogEngines(catalogId, cache -> safeInvalidate(
                cache, catalogId, "invalidateDb", () -> cache.invalidateDb(database)));
    }

    public void invalidateTable(long catalogId, String dbName, String tableName) {
        invalidateTableCaches(catalogId, dbName, tableName, () -> {
            invalidateLanceTableAccess(catalogId);
            routeCatalogEngines(catalogId, cache -> safeInvalidate(
                    cache, catalogId, "invalidateTable",
                    () -> cache.invalidateTable(catalogId, dbName, tableName)));
        });
    }

    public void invalidateTableByEngine(long catalogId, String engine, String dbName, String tableName) {
        invalidateTableCaches(catalogId, dbName, tableName, () -> routeSpecifiedEngine(engine, cache -> safeInvalidate(
                cache, catalogId, "invalidateTableByEngine",
                () -> cache.invalidateTable(catalogId, dbName, tableName))));
    }

    private void invalidateLanceTableAccess(long catalogId) {
        CatalogIf<?> catalog = getCatalog(catalogId);
        if (catalog instanceof LanceExternalCatalog) {
            // Access keys use remote namespace names, whereas refresh can use mapped Doris names.
            // Retire this small catalog-wide cache to also fence concurrent loads and name remaps.
            ((LanceExternalCatalog) catalog).invalidateTableAccessCache();
        }
    }

    public void invalidatePartitions(long catalogId,
            String dbName, String tableName, List<String> partitions) {
        invalidateTableCaches(catalogId, dbName, tableName, () ->
                routeCatalogEngines(catalogId, cache -> safeInvalidate(
                        cache, catalogId, "invalidatePartitions",
                        () -> cache.invalidatePartitions(catalogId, dbName, tableName, partitions))));
    }

    private void invalidateTableCaches(long catalogId, String dbName, String tableName, Runnable invalidation) {
        CatalogIf<?> owner = getCatalog(catalogId);
        Runnable rowCountFence = () -> rowCountCache.invalidateCatalog(catalogId);
        try {
            rowCountFence = resolveTableRowCountFence(catalogId, dbName, getCachedDb(catalogId, dbName), tableName);
            rowCountFence.run();
            invalidation.run();
        } finally {
            try {
                if (owner != null) {
                    Env.getCurrentEnv().onTableChanged(owner.getName(), dbName, tableName);
                }
            } finally {
                rowCountFence.run();
            }
        }
    }

    private Runnable resolveTableRowCountFence(long catalogId, String dbName,
            Optional<ExternalDatabase<? extends ExternalTable>> db, String tableName) {
        if (db.isPresent()) {
            Optional<? extends ExternalTable> table = db.get().getTableForReplay(tableName);
            if (table.isPresent()) {
                long tableCatalogId = table.get().getCatalog().getId();
                long tableDbId = table.get().getDb().getId();
                long tableId = table.get().getId();
                return () -> rowCountCache.invalidateTable(tableCatalogId, tableDbId, tableId);
            }
            long dbId = db.get().getId();
            OptionalLong tableId = db.get().getTableIdForReplay(tableName);
            if (tableId.isPresent()) {
                return () -> rowCountCache.invalidateTable(catalogId, dbId, tableId.getAsLong());
            }
            return () -> rowCountCache.invalidateDb(catalogId, dbId);
        }
        Optional<Pair<String, Long>> identity = getDbIdentityForReplay(catalogId, dbName);
        if (identity.isPresent()) {
            long dbId = identity.get().second;
            return () -> rowCountCache.invalidateDb(catalogId, dbId);
        }
        return () -> rowCountCache.invalidateCatalog(catalogId);
    }

    private Optional<Pair<String, Long>> getDbIdentityForReplay(long catalogId, String dbName) {
        CatalogIf<?> catalog = getCatalog(catalogId);
        return catalog instanceof ExternalCatalog
                ? ((ExternalCatalog) catalog).getDbIdentityForReplay(dbName, 0L) : Optional.empty();
    }

    private Optional<ExternalDatabase<? extends ExternalTable>> getCachedDb(long catalogId, String dbName) {
        CatalogIf<?> catalog = getCatalog(catalogId);
        if (!(catalog instanceof ExternalCatalog)) {
            return Optional.empty();
        }
        return ((ExternalCatalog) catalog).getDbForReplay(dbName);
    }

    public List<CatalogMetaCacheStats> getCatalogCacheStats(long catalogId) {
        List<CatalogMetaCacheStats> stats = new ArrayList<>();
        cacheRegistry.allCaches().forEach(externalMetaCache -> externalMetaCache.stats(catalogId)
                .forEach((entryName, entryStats) -> stats.add(
                        new CatalogMetaCacheStats(externalMetaCache.engine(), entryName, entryStats))));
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

    private void initEngineCaches() {
        registerBuiltinEngineCaches();
        bindCatalogPreparers();
    }

    private void bindCatalogPreparers() {
        for (ExternalMetaCache cache : cacheRegistry.allCaches()) {
            String engine = cache.engine();
            cache.bindCatalogPreparer(catalogId -> tryPrepareCatalogByEngine(catalogId, engine));
        }
    }

    /**
     * Re-prepare a catalog whose group was retired between a caller's preparation and its lookup.
     * Lookups may run inside a cache loader, and retirement holds the lifecycle lock while it
     * closes groups, so this never blocks: when the fence is contended the lookup keeps its
     * pre-existing failure and the next call prepares under the new policy.
     */
    private void tryPrepareCatalogByEngine(long catalogId, String engine) {
        ExternalMetaCache targetCache = this.engine(engine);
        if (targetCache.isCatalogInitialized(catalogId)) {
            return;
        }
        Lock lifecycleLock = catalogLifecycleLocks.get(catalogId);
        if (!lifecycleLock.tryLock()) {
            return;
        }
        try {
            if (targetCache.isCatalogInitialized(catalogId)) {
                return;
            }
            Map<String, String> catalogProperties = findCatalogProperties(catalogId);
            if (catalogProperties == null) {
                logMissingCatalogSkip(catalogId, "tryPrepareCatalogByEngine");
                return;
            }
            prepareCatalogByEngineLocked(catalogId, targetCache, catalogProperties);
        } finally {
            lifecycleLock.unlock();
        }
    }

    private void registerBuiltinEngineCaches() {
        cacheRegistry.register(new DefaultExternalMetaCache(ENGINE_DEFAULT, commonRefreshExecutor, budgetManager));
        cacheRegistry.register(new HiveExternalMetaCache(commonRefreshExecutor, fileListingExecutor, budgetManager));
        cacheRegistry.register(new HudiExternalMetaCache(commonRefreshExecutor, budgetManager));
        cacheRegistry.register(new IcebergExternalMetaCache(commonRefreshExecutor, budgetManager));
        cacheRegistry.register(new PaimonExternalMetaCache(commonRefreshExecutor, budgetManager));
        cacheRegistry.register(new MaxComputeExternalMetaCache(commonRefreshExecutor, budgetManager));
        cacheRegistry.register(new DorisExternalMetaCache(commonRefreshExecutor, budgetManager));
    }

    private void routeCatalogEngines(long catalogId, Consumer<ExternalMetaCache> action) {
        routeResolver.resolveCatalogCaches(catalogId, getCatalog(catalogId)).forEach(action);
    }

    private void routeSpecifiedEngine(String engine, Consumer<ExternalMetaCache> action) {
        action.accept(this.engine(engine));
    }

    List<String> resolveCatalogEngineNamesForTest(@Nullable CatalogIf<?> catalog, long catalogId) {
        List<String> resolved = new ArrayList<>();
        routeResolver.resolveCatalogCaches(catalogId, catalog).forEach(cache -> resolved.add(cache.engine()));
        return new ArrayList<>(resolved);
    }

    private void safeInvalidate(ExternalMetaCache cache, long catalogId, String operation, Runnable action) {
        if (!cache.isCatalogInitialized(catalogId)
                && !cache.supportsInvalidationWithoutCatalogEntries()) {
            if (LOG.isDebugEnabled()) {
                LOG.debug("skip {} for catalog {} on engine '{}' because cache entry is absent",
                        operation, catalogId, cache.engine());
            }
            return;
        }
        action.run();
    }

    @Nullable
    private Map<String, String> findCatalogProperties(long catalogId) {
        CatalogIf<?> catalog = getCatalog(catalogId);
        if (catalog == null) {
            return null;
        }
        if (catalog.getProperties() == null) {
            return Maps.newHashMap();
        }
        return Maps.newHashMap(catalog.getProperties());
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
        String resolvedEngine = table.getMetaCacheEngine();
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

    public FileSystemCache getFsCache() {
        return fsCache;
    }

    public ExternalRowCountCache getRowCountCache() {
        return rowCountCache;
    }

    public boolean invalidatePaimonOnHmsPartitionEvent(HMSExternalTable table) {
        HMSExternalTable.DLAType tableFormat;
        try {
            tableFormat = table.getDlaType();
        } catch (NotSupportedException e) {
            // Keep the existing HMS cache handling for formats Doris cannot read.
            return false;
        }
        if (tableFormat != HMSExternalTable.DLAType.PAIMON) {
            return false;
        }
        // HMS partition notifications carry no Paimon snapshot ID. Retire the table's cached
        // snapshot so the next query opens the committed Paimon snapshot from storage.
        invalidateTableCache(table);
        return true;
    }

    public void invalidateTableCache(ExternalTable dorisTable) {
        long catalogId = dorisTable.getCatalog().getId();
        // Engine eviction can expose a new snapshot before the completion fence below.
        invalidateRowCountCache(dorisTable);
        // Typed table invalidation bypasses the name-based invalidateTable() entry point, so the
        // Lance access-cache retirement that used to happen there has to be repeated here.
        try {
            invalidateLanceTableAccess(catalogId);
            routeCatalogEngines(catalogId, cache -> safeInvalidate(
                    cache, catalogId, "invalidateTable", () -> cache.invalidateTable(dorisTable)));
        } finally {
            try {
                Env.getCurrentEnv().onResolvedExternalTableChanged(dorisTable.getCatalog().getName(),
                        dorisTable.getDb().getFullName(), dorisTable.getName(), dorisTable.getId());
            } finally {
                invalidateRowCountCache(dorisTable);
            }
        }
        if (LOG.isDebugEnabled()) {
            LOG.debug("invalid table cache for {}.{} in catalog {}", dorisTable.getRemoteDbName(),
                    dorisTable.getRemoteName(), dorisTable.getCatalog().getName());
        }
    }

    /**
     * Best-effort invalidation for a metadata event that carries the caller's DB/table spelling.
     * Resolves canonical local identity, then fences engine caches and row counts at the narrowest
     * scope that still covers the event; widens to the canonical database or catalog scope when the
     * cached object has already been evicted, so caller spelling can never miss a canonical key.
     */
    public void invalidateTableByNameOrWider(long catalogId, String dbName, String tableName) {
        // A cold object miss may route through engine invalidation before its final fence.
        invalidateRowCountCache(catalogId, dbName, tableName);
        Optional<ExternalDatabase<? extends ExternalTable>> db = getCachedDb(catalogId, dbName);
        if (!db.isPresent()) {
            Optional<Pair<String, Long>> identity = getDbIdentityForReplay(catalogId, dbName);
            if (identity.isPresent()) {
                invalidateDb(catalogId, identity.get().second, identity.get().first);
            } else {
                invalidateCatalog(catalogId);
            }
            return;
        }
        Optional<? extends ExternalTable> table = db.get().getTableForReplay(tableName);
        if (table.isPresent()) {
            invalidateTableCache(table.get());
        } else {
            invalidateDb(catalogId, db.get().getId(), db.get().getFullName());
        }
    }

    public void invalidateRowCountCache(ExternalTable table) {
        rowCountCache.invalidateTable(table.getCatalog().getId(), table.getDb().getId(), table.getId());
    }

    public void invalidateRowCountCache(long catalogId) {
        rowCountCache.invalidateCatalog(catalogId);
    }

    public void invalidateRowCountCache(long catalogId, long dbId) {
        rowCountCache.invalidateDb(catalogId, dbId);
    }

    public void invalidateRowCountCache(long catalogId, String dbName, String tableName) {
        Optional<ExternalDatabase<? extends ExternalTable>> db = getCachedDb(catalogId, dbName);
        resolveTableRowCountFence(catalogId, dbName, db, tableName).run();
    }

    public LegacyMetaCacheFactory legacyMetaCacheFactory() {
        return legacyMetaCacheFactory;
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

    void replaceEngineCachesForTest(List<? extends ExternalMetaCache> caches) {
        cacheRegistry.resetForTest(caches);
        bindCatalogPreparers();
    }

    void replaceRowCountCacheForTest(ExternalRowCountCache cache) {
        rowCountCache = cache;
    }

    /**
     * Fallback implementation of {@link AbstractExternalMetaCache} for engines that do not
     * provide dedicated cache entries.
     *
     * <p>Registered entries:
     * <ul>
     *   <li>{@code schema}: schema-only cache keyed by {@link SchemaCacheKey}</li>
     * </ul>
     *
     * <p>This class keeps compatibility for generic external engines and routes only schema
     * loading/invalidation. No engine-specific metadata (partitions/files/snapshots) is cached.
     */
    private static class DefaultExternalMetaCache extends AbstractExternalMetaCache {
        DefaultExternalMetaCache(String engine, ExecutorService refreshExecutor,
                ExternalMetaCacheBudgetManager budgetManager) {
            super(engine, refreshExecutor, budgetManager);
            registerEntry(MetaCacheEntryDef.of(
                    ENTRY_SCHEMA,
                    SchemaCacheKey.class,
                    SchemaCacheValue.class,
                    this::loadSchemaCacheValue,
                    defaultSchemaCacheSpec(),
                    MetaCacheEntryInvalidation.forTableIdentity(
                            key -> key.getNameMapping().getLocalDbName(),
                            key -> key.getNameMapping().getLocalTblName())));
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
