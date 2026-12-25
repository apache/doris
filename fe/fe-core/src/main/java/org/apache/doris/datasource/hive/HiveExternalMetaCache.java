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

package org.apache.doris.datasource.hive;

import org.apache.doris.analysis.PartitionValue;
import org.apache.doris.backup.Status.ErrCode;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.ListPartitionItem;
import org.apache.doris.catalog.PartitionItem;
import org.apache.doris.catalog.PartitionKey;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.catalog.Type;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.Config;
import org.apache.doris.common.UserException;
import org.apache.doris.common.security.authentication.AuthenticationConfig;
import org.apache.doris.common.security.authentication.HadoopAuthenticator;
import org.apache.doris.common.util.LocationPath;
import org.apache.doris.common.util.Util;
import org.apache.doris.datasource.CacheException;
import org.apache.doris.datasource.CatalogIf;
import org.apache.doris.datasource.ExternalCatalog;
import org.apache.doris.datasource.ExternalTable;
import org.apache.doris.datasource.NameMapping;
import org.apache.doris.datasource.SchemaCacheKey;
import org.apache.doris.datasource.SchemaCacheValue;
import org.apache.doris.datasource.metacache.AbstractExternalMetaCache;
import org.apache.doris.datasource.metacache.CacheSpec;
import org.apache.doris.datasource.metacache.ExternalMetaCacheBudgetManager;
import org.apache.doris.datasource.metacache.MetaCacheEntry;
import org.apache.doris.datasource.metacache.MetaCacheEntryDef;
import org.apache.doris.datasource.metacache.MetaCacheSizeEstimate;
import org.apache.doris.datasource.metacache.MetaCacheSizeEstimator;
import org.apache.doris.datasource.metacache.MetaCacheWeightUtils;
import org.apache.doris.fs.DirectoryLister;
import org.apache.doris.fs.FileSystemCache;
import org.apache.doris.fs.FileSystemDirectoryLister;
import org.apache.doris.fs.FileSystemIOException;
import org.apache.doris.fs.RemoteIterator;
import org.apache.doris.fs.remote.RemoteFile;
import org.apache.doris.fs.remote.RemoteFileSystem;
import org.apache.doris.nereids.rules.expression.rules.SortedPartitionRanges;
import org.apache.doris.planner.ListPartitionPrunerV2;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.base.Strings;
import com.google.common.collect.BiMap;
import com.google.common.collect.HashBiMap;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Streams;
import lombok.Data;
import lombok.Getter;
import org.apache.hadoop.fs.BlockLocation;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hive.metastore.api.Partition;
import org.apache.hadoop.hive.metastore.api.StorageDescriptor;
import org.apache.hadoop.hive.metastore.utils.FileUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;
import java.util.stream.Collectors;

/**
 * Hive engine implementation of {@link AbstractExternalMetaCache}.
 *
 * <p>This cache consolidates schema metadata and Hive Metastore-derived runtime metadata
 * under one engine so callers can use a unified invalidation path.
 *
 * <p>Registered entries:
 * <ul>
 *   <li>{@code schema}: table schema cache keyed by {@link SchemaCacheKey}</li>
 *   <li>{@code partition_values}: partition value/index structures per table</li>
 *   <li>{@code partition}: single partition metadata keyed by partition values</li>
 *   <li>{@code file}: file listing cache for partition/table locations</li>
 * </ul>
 *
 * <p>Invalidation behavior:
 * <ul>
 *   <li>{@link #invalidateDb(long, String)} and {@link #invalidateTable(long, String, String)}
 *   clear all related entries with table/db granularity.</li>
 *   <li>{@link #invalidatePartitions(long, String, String, List)} supports partition-level
 *   invalidation when specific partition names are provided, and falls back to table-level
 *   invalidation for empty input or unresolved table metadata.</li>
 * </ul>
 */
public class HiveExternalMetaCache extends AbstractExternalMetaCache {
    private static final Logger LOG = LogManager.getLogger(HiveExternalMetaCache.class);
    private static final int PARTITION_EVENT_REPLACE_MAX_RETRIES = 8;

    public static final String ENGINE = "hive";
    public static final String ENTRY_SCHEMA = "schema";
    public static final String ENTRY_PARTITION_VALUES = "partition_values";
    public static final String ENTRY_PARTITION = "partition";
    public static final String ENTRY_FILE = "file";
    public static final String ENTRY_FILE_SUMMARY = "file_summary";

    public static final String HIVE_DEFAULT_PARTITION = "__HIVE_DEFAULT_PARTITION__";
    public static final String ERR_CACHE_INCONSISTENCY = "ERR_CACHE_INCONSISTENCY: ";

    private final ExecutorService fileListingExecutor;
    // Per-catalog counters that let statement-scoped Hive scan reuse observe global file-cache
    // version changes. ADVANCE when the global file cache is invalidated (invalidateCatalog /
    // invalidateDb / invalidateTable / invalidatePartitions) or replaced (loadFileCacheValue),
    // so a later alias in the same statement builds a different statement key and re-lists instead
    // of reusing a stale FileCacheValue. Do NOT advance in paths that only read or refresh
    // metadata without replacing file entries (e.g. schema-only reloads), or the statement cache
    // would be invalidated for no data change. Both maps are pruned on terminal catalog removal
    // (invalidateCatalog), because catalog ids are never reused.
    private final Map<Long, AtomicLong> fileCacheInvalidationGenerations = new ConcurrentHashMap<>();
    private final Map<Long, AtomicLong> fileCacheValueGenerations = new ConcurrentHashMap<>();

    private final EntryHandle<SchemaCacheKey, SchemaCacheValue> schemaEntry;
    private final EntryHandle<PartitionValueCacheKey, HivePartitionValues> partitionValuesEntry;
    private final EntryHandle<PartitionCacheKey, HivePartition> partitionEntry;
    private final EntryHandle<FileCacheKey, FileCacheValue> fileEntry;
    private final EntryHandle<FileCacheKey, Long> fileSummaryEntry;
    private final Map<Long, HiveFileListingCache> fileListingCaches = new ConcurrentHashMap<>();
    private final PartitionCacheCoordinator partitionCacheCoordinator = new PartitionCacheCoordinator();

    public HiveExternalMetaCache(ExecutorService refreshExecutor, ExecutorService fileListingExecutor) {
        this(refreshExecutor, fileListingExecutor, new ExternalMetaCacheBudgetManager(java.util.OptionalLong.empty()));
    }

    public HiveExternalMetaCache(ExecutorService refreshExecutor, ExecutorService fileListingExecutor,
            ExternalMetaCacheBudgetManager budgetManager) {
        super(ENGINE, refreshExecutor, budgetManager);
        this.fileListingExecutor = fileListingExecutor;

        schemaEntry = registerEntry(MetaCacheEntryDef.of(
                ENTRY_SCHEMA,
                SchemaCacheKey.class,
                SchemaCacheValue.class,
                this::loadSchemaCacheValue,
                defaultSchemaCacheSpec()));
        partitionValuesEntry = registerEntry(MetaCacheEntryDef.of(
                ENTRY_PARTITION_VALUES,
                PartitionValueCacheKey.class,
                HivePartitionValues.class,
                this::loadPartitionValuesCacheValue,
                CacheSpec.of(
                        true,
                        Config.external_cache_expire_time_seconds_after_access,
                        Config.max_hive_partition_table_cache_num))
                .withSizeEstimator((key, value) -> value.prepareForCachePublication(key)));
        partitionEntry = registerEntry(MetaCacheEntryDef.of(
                ENTRY_PARTITION,
                PartitionCacheKey.class,
                HivePartition.class,
                this::loadPartitionCacheValue,
                CacheSpec.of(
                        true,
                        Config.external_cache_expire_time_seconds_after_access,
                        Config.max_hive_partition_cache_num)));
        fileEntry = registerEntry(MetaCacheEntryDef.of(
                ENTRY_FILE, FileCacheKey.class, FileCacheValue.class,
                (MetaCacheEntry.OwnerBoundLoader<FileCacheKey, FileCacheValue>) this::loadFileCacheValue,
                CacheSpec.of(true, Config.external_cache_expire_time_seconds_after_access,
                        Config.max_external_file_cache_num))
                .withSizeEstimator((key, value) -> value.getEstimatedCacheBytes() > 0
                        ? MetaCacheSizeEstimate.complete(value.getEstimatedCacheBytes())
                        : MetaCacheSizeEstimate.incomplete("unprepared_file_listing")));
        fileSummaryEntry = registerEntry(MetaCacheEntryDef.contextualOnly(
                ENTRY_FILE_SUMMARY, FileCacheKey.class, Long.class,
                CacheSpec.of(true, Config.external_cache_expire_time_seconds_after_access,
                        Config.max_external_file_cache_num))
                .withSizeEstimator((key, value) -> MetaCacheSizeEstimate.complete(
                        HiveFileListingSizeEstimator.baseBytes(key) + 24L)));
    }

    @Override
    public void initCatalog(long catalogId, Map<String, String> properties) {
        Map<String, String> policy = new HashMap<>(properties);
        // The scalar survives list abandonment, but follows the list's TTL/disable policy.
        String filePrefix = CacheSpec.metaCacheKeyPrefix(ENGINE) + ENTRY_FILE + ".";
        String summaryPrefix = CacheSpec.metaCacheKeyPrefix(ENGINE) + ENTRY_FILE_SUMMARY + ".";
        for (String option : java.util.Arrays.asList("enable", "ttl-second", "capacity")) {
            if (properties.containsKey(filePrefix + option)) {
                policy.put(summaryPrefix + option, properties.get(filePrefix + option));
            }
        }
        String legacyTtl = properties.get(HMSExternalCatalog.FILE_META_CACHE_TTL_SECOND);
        if (legacyTtl != null && !properties.containsKey(filePrefix + "ttl-second")) {
            policy.put(summaryPrefix + "ttl-second", legacyTtl);
        }
        super.initCatalog(catalogId, policy);
    }

    @Override
    public Collection<String> aliases() {
        return Collections.singleton("hms");
    }

    @Override
    public synchronized void invalidateCatalog(long catalogId) {
        super.invalidateCatalog(catalogId);
        fileListingCaches.remove(catalogId);
        advanceFileCacheInvalidationGeneration(catalogId);
        // A cache-policy ALTER rebuilds the catalog's cache group under the SAME catalog id, so
        // the generation counters must stay monotonic: statement-scoped file-task keys embed
        // these numbers, and restarting them at zero would let a statement planned before the
        // rebuild reuse stale file tasks afterwards. Permanent drops release the counters
        // through onCatalogPermanentlyRemoved.
    }

    @Override
    public synchronized void close() {
        super.close();
        fileListingCaches.clear();
    }

    @Override
    public void onCatalogPermanentlyRemoved(long catalogId) {
        // The id is never reused; without this, create/use/drop churn would accumulate counter
        // map nodes for the FE lifetime. In-flight scans cannot recreate the records because
        // the counter helpers only allocate while the catalog's entry group exists.
        fileCacheInvalidationGenerations.remove(catalogId);
        fileCacheValueGenerations.remove(catalogId);
        fileListingCaches.remove(catalogId);
    }

    @Override
    public void invalidateCatalogEntries(long catalogId) {
        super.invalidateCatalogEntries(catalogId);
        advanceFileCacheInvalidationGeneration(catalogId);
    }

    @Override
    public void invalidateDb(long catalogId, String dbName) {
        // Invalidation must never re-prepare a retired catalog group; absent means nothing to do.
        invalidateIfInitialized(schemaEntry, catalogId, key -> matchDb(key.getNameMapping(), dbName));
        invalidateIfInitialized(partitionValuesEntry, catalogId, key -> matchDb(key.getNameMapping(), dbName));
        invalidateIfInitialized(partitionEntry, catalogId, key -> matchDb(key.getNameMapping(), dbName));
        MetaCacheEntry<FileCacheKey, FileCacheValue> files = fileEntry.getIfInitialized(catalogId);
        if (files != null) {
            files.invalidateAll();
        }
        MetaCacheEntry<FileCacheKey, Long> summaries = fileSummaryEntry.getIfInitialized(catalogId);
        if (summaries != null) {
            summaries.invalidateAll();
        }
        advanceFileCacheInvalidationGeneration(catalogId);
    }

    private <K, V> void invalidateIfInitialized(
            EntryHandle<K, V> handle, long catalogId, java.util.function.Predicate<K> predicate) {
        MetaCacheEntry<K, V> entry = handle.getIfInitialized(catalogId);
        if (entry != null) {
            entry.invalidateIf(predicate);
        }
    }

    @Override
    public void invalidateTable(long catalogId, String dbName, String tableName) {
        // See invalidateDb: absent groups must not be re-prepared by an HMS event thread.
        invalidateIfInitialized(schemaEntry, catalogId, key -> matchTable(key.getNameMapping(), dbName, tableName));
        invalidateIfInitialized(partitionValuesEntry, catalogId,
                key -> matchTable(key.getNameMapping(), dbName, tableName));
        invalidateIfInitialized(partitionEntry, catalogId,
                key -> matchTable(key.getNameMapping(), dbName, tableName));
        long tableId = Util.genIdByName(dbName, tableName);
        invalidateIfInitialized(fileEntry, catalogId, key -> key.isSameTable(tableId));
        invalidateIfInitialized(fileSummaryEntry, catalogId, key -> key.isSameTable(tableId));
        advanceFileCacheInvalidationGeneration(catalogId);
    }

    public long getFileCacheInvalidationGeneration(long catalogId) {
        AtomicLong generation = fileCacheInvalidationGenerations.get(catalogId);
        return generation == null ? 0L : generation.get();
    }

    private void advanceFileCacheInvalidationGeneration(long catalogId) {
        AtomicLong generation = fileCacheInvalidationGenerations.get(catalogId);
        if (generation == null) {
            if (fileEntry.getIfInitialized(catalogId) == null) {
                // Never allocate for a catalog whose entry group is gone (permanently dropped):
                // there is nothing cached whose staleness a new counter could fence.
                return;
            }
            generation = fileCacheInvalidationGenerations.computeIfAbsent(
                    catalogId, ignored -> new AtomicLong());
            if (fileEntry.getIfInitialized(catalogId) == null) {
                // A permanent drop raced the creation; the id is never reused, so drop the record.
                fileCacheInvalidationGenerations.remove(catalogId, generation);
                return;
            }
        }
        generation.incrementAndGet();
    }

    @Override
    public void invalidatePartitions(long catalogId, String dbName, String tableName, List<String> partitions) {
        if (partitions == null || partitions.isEmpty()) {
            invalidateTable(catalogId, dbName, tableName);
            return;
        }

        CatalogIf<?> catalog = Env.getCurrentEnv().getCatalogMgr().getCatalog(catalogId);
        if (!(catalog instanceof HMSExternalCatalog)) {
            return;
        }

        HMSExternalCatalog hmsCatalog = (HMSExternalCatalog) catalog;
        // Fetch once: the db can be dropped between checks on the HMS event thread.
        org.apache.doris.datasource.ExternalDatabase<?> db = hmsCatalog.getDbNullable(dbName);
        Object tableCandidate = db == null ? null : db.getTableNullable(tableName);
        if (!(tableCandidate instanceof HMSExternalTable)) {
            invalidateTable(catalogId, dbName, tableName);
            return;
        }
        HMSExternalTable hmsTable = (HMSExternalTable) tableCandidate;

        for (String partition : partitions) {
            invalidatePartitionCache(hmsTable, partition);
        }
    }

    @Override
    protected Map<String, String> catalogPropertyCompatibilityMap() {
        Map<String, String> compatibilityMap = Maps.newHashMap();
        compatibilityMap.put(ExternalCatalog.SCHEMA_CACHE_TTL_SECOND, metaCacheTtlKey(ENTRY_SCHEMA));
        compatibilityMap.put(HMSExternalCatalog.PARTITION_CACHE_TTL_SECOND, metaCacheTtlKey(ENTRY_PARTITION_VALUES));
        compatibilityMap.put(HMSExternalCatalog.FILE_META_CACHE_TTL_SECOND, metaCacheTtlKey(ENTRY_FILE));
        return compatibilityMap;
    }

    private MetaCacheEntry<SchemaCacheKey, SchemaCacheValue> schemaEntryIfInitialized(long catalogId) {
        return schemaEntry.getIfInitialized(catalogId);
    }

    private MetaCacheEntry<PartitionValueCacheKey, HivePartitionValues> partitionValuesEntryIfInitialized(
            long catalogId) {
        return partitionValuesEntry.getIfInitialized(catalogId);
    }

    private MetaCacheEntry<PartitionCacheKey, HivePartition> partitionEntryIfInitialized(long catalogId) {
        return partitionEntry.getIfInitialized(catalogId);
    }

    private MetaCacheEntry<FileCacheKey, FileCacheValue> fileEntryIfInitialized(long catalogId) {
        return fileEntry.getIfInitialized(catalogId);
    }

    private SchemaCacheValue loadSchemaCacheValue(SchemaCacheKey key) {
        CatalogIf<?> catalog = Env.getCurrentEnv().getCatalogMgr().getCatalog(key.getNameMapping().getCtlId());
        if (!(catalog instanceof ExternalCatalog)) {
            throw new CacheException("catalog %s is not external when loading hive schema cache",
                    null, key.getNameMapping().getCtlId());
        }
        ExternalCatalog externalCatalog = (ExternalCatalog) catalog;
        return externalCatalog.getSchema(key).orElseThrow(() -> new CacheException(
                "failed to load hive schema cache value for: %s.%s.%s",
                null, key.getNameMapping().getCtlId(),
                key.getNameMapping().getLocalDbName(),
                key.getNameMapping().getLocalTblName()));
    }

    private HivePartitionValues loadPartitionValuesCacheValue(PartitionValueCacheKey key) {
        return loadPartitionValues(key);
    }

    private HivePartition loadPartitionCacheValue(PartitionCacheKey key) {
        return loadPartition(key);
    }

    private FileCacheValue loadFileCacheValue(MetaCacheEntry<FileCacheKey, FileCacheValue> owner, FileCacheKey key) {
        if (owner.isClosed()) {
            return null;
        }
        HiveFileListingCache listing = fileListingCache(key.catalogId);
        if (!listing.owns(owner)) {
            // A retired entry's background refresh must never acquire leases from its replacement.
            return null;
        }
        try {
            return listing.refresh(key,
                    () -> openDirectory(key, new FileSystemDirectoryLister(), null, () -> false));
        } catch (FileSystemIOException e) {
            throw new CacheException("failed to refresh Hive files for %s", e, key);
        }
    }

    private void stampFileCacheGeneration(FileCacheKey key, FileCacheValue value) {
        AtomicLong generation = fileCacheValueGenerations.get(key.catalogId);
        if (generation == null && fileEntry.getIfInitialized(key.catalogId) != null) {
            generation = fileCacheValueGenerations.computeIfAbsent(
                    key.catalogId, ignored -> new AtomicLong());
            if (fileEntry.getIfInitialized(key.catalogId) == null) {
                // A permanent drop raced the creation; the id is never reused.
                fileCacheValueGenerations.remove(key.catalogId, generation);
                generation = null;
            }
        }
        // A stale in-flight load after a permanent drop must not recreate the counter record.
        value.setCacheGeneration(generation == null ? 0L : generation.incrementAndGet());
    }

    private HiveFileListingCache fileListingCache(long catalogId) {
        while (true) {
            MetaCacheEntry<FileCacheKey, FileCacheValue> entry = fileEntry.get(catalogId);
            HiveFileListingCache cached = fileListingCaches.get(catalogId);
            if (cached != null && cached.owns(entry)) {
                return cached;
            }
            MetaCacheEntry<FileCacheKey, Long> summaries = fileSummaryEntry.getIfInitialized(catalogId);
            // Both leases must belong to the same physical catalog group. ALTER can retire the group
            // between the two lookups; retry preparation outside every registry/map monitor.
            if (summaries == null || fileEntry.getIfInitialized(catalogId) != entry) {
                continue;
            }
            Map<String, String> properties = hmsCatalog(catalogId).getProperties();
            long entryLimit = Long.parseLong(properties.getOrDefault(
                    HMSExternalCatalog.FILE_LISTING_CACHE_ENTRY_MAX_BYTES, "8388608"));
            long pendingLimit = Long.parseLong(properties.getOrDefault(
                    HMSExternalCatalog.FILE_LISTING_CACHE_PENDING_MAX_BYTES, "67108864"));
            HiveFileListingCache cache = fileListingCaches.compute(catalogId, (id, current) -> {
                if (entry.isClosed() || (current != null && current.owns(entry))) {
                    return current;
                }
                return new HiveFileListingCache(entry, summaries, entryLimit, pendingLimit);
            });
            if (cache == null) {
                continue;
            }
            return cache;
        }
    }

    private FileCacheKey fileKey(HivePartition partition) {
        NameMapping mapping = partition.getNameMapping();
        long id = Util.genIdByName(mapping.getLocalDbName(), mapping.getLocalTblName());
        return partition.isDummyPartition()
                ? FileCacheKey.createDummyCacheKey(mapping.getCtlId(), id, partition.getPath(),
                        partition.getInputFormat())
                : new FileCacheKey(mapping.getCtlId(), id, partition.getPath(), partition.getInputFormat(),
                        partition.getPartitionValues());
    }

    public HiveFileIterator openFiles(HivePartition partition, boolean withCache, DirectoryLister lister,
            TableIf table, BooleanSupplier cancelled) throws FileSystemIOException {
        FileCacheKey key = fileKey(partition);
        if (!withCache) {
            return openDirectory(key, lister, table, cancelled);
        }
        return fileListingCache(key.catalogId).open(key,
                () -> openDirectory(key, lister, table, cancelled), cancelled);
    }

    /** No directory I/O: ordinary planning must not enumerate cold directories to estimate rows. */
    public long getCachedFileSize(List<HivePartition> partitions) {
        long total = 0;
        for (HivePartition partition : partitions) {
            FileCacheKey key = fileKey(partition);
            MetaCacheEntry<FileCacheKey, Long> entry = fileSummaryEntry.getIfInitialized(key.catalogId);
            Long size = entry == null ? null : entry.peekIfPresent(key);
            if (size == null) {
                return -1;
            }
            total = MetaCacheWeightUtils.saturatedAdd(total, size);
        }
        return total;
    }

    private HiveFileIterator openDirectory(FileCacheKey key, DirectoryLister lister, TableIf table,
            BooleanSupplier cancelled) throws FileSystemIOException {
        HMSExternalCatalog catalog = hmsCatalog(key.catalogId);
        FileCacheValue metadata = new FileCacheValue();
        List<String> values = new ArrayList<>(key.getPartitionValues());
        values.replaceAll(value -> HIVE_DEFAULT_PARTITION.equals(value) ? null : value);
        metadata.setPartitionValues(values);
        stampFileCacheGeneration(key, metadata);
        return new HiveFileIterator() {
            private RemoteIterator<RemoteFile> iterator;
            private LocationPath path;
            private HiveFileStatus next;
            private boolean closed;
            private boolean observedFile;

            @Override
            public FileCacheValue metadata() {
                return metadata;
            }

            @Override
            public boolean hasNext() throws FileSystemIOException {
                if (closed) {
                    return false;
                }
                if (cancelled.getAsBoolean()) {
                    throw new CancellationException("Hive file listing cancelled");
                }
                if (next != null) {
                    return true;
                }
                ClassLoader previous = Thread.currentThread().getContextClassLoader();
                try {
                    Thread.currentThread().setContextClassLoader(ClassLoader.getSystemClassLoader());
                    if (iterator == null) {
                        path = LocationPath.of(key.getLocation(),
                                catalog.getCatalogProperty().getStoragePropertiesMap());
                        FileSystemCache.FileSystemCacheKey fsKey = new FileSystemCache.FileSystemCacheKey(
                                path.getFsIdentifier(), path.getStorageProperties());
                        RemoteFileSystem fs = Env.getCurrentEnv().getExtMetaCacheMgr().getFsCache()
                                .getRemoteFileSystem(fsKey);
                        metadata.setSplittable(HiveUtil.isSplittable(
                                fs, key.inputFormat, path.getNormalizedLocation()));
                        iterator = lister.listFilesUncached(fs, Boolean.parseBoolean(catalog.getProperties()
                                .getOrDefault("hive.recursive_directories", "true")), table,
                                path.getNormalizedLocation(), cancelled);
                    }
                    while (iterator.hasNext()) {
                        if (cancelled.getAsBoolean()) {
                            throw new CancellationException("Hive file listing cancelled");
                        }
                        RemoteFile file = iterator.next();
                        observedFile = true;
                        if (!FileCacheValue.isFileVisible(file.getPath())) {
                            continue;
                        }
                        next = new HiveFileStatus();
                        next.setPath(LocationPath.of(file.getPath().toString(), path.getStorageProperties()));
                        next.setBlockLocations(file.getBlockLocations());
                        next.setLength(file.getSize());
                        next.setBlockSize(file.getBlockSize());
                        next.setModificationTime(file.getModificationTime());
                        return true;
                    }
                    return false;
                } catch (FileSystemIOException e) {
                    // A missing location can be ignored only before any remote file was observed.
                    if (!observedFile && e.getErrorCode().orElse(null) == ErrCode.NOT_FOUND) {
                        if (Boolean.parseBoolean(catalog.getProperties()
                                .getOrDefault("hive.ignore_absent_partitions", "true"))) {
                            return false;
                        }
                        // Split planning reports the deepest cause. Keep the filesystem details as suppressed.
                        FileSystemIOException missing = new FileSystemIOException(ErrCode.NOT_FOUND,
                                "Partition location does not exist: " + path.getNormalizedLocation());
                        missing.addSuppressed(e);
                        throw missing;
                    }
                    throw e;
                } catch (UserException e) {
                    throw new FileSystemIOException("Failed to list Hive location " + key.getLocation(), e);
                } finally {
                    Thread.currentThread().setContextClassLoader(previous);
                }
            }

            @Override
            public HiveFileStatus next() throws FileSystemIOException {
                if (!hasNext()) {
                    throw new java.util.NoSuchElementException();
                }
                HiveFileStatus file = next;
                next = null;
                return file;
            }

            @Override
            public void close() throws FileSystemIOException {
                if (closed) {
                    return;
                }
                closed = true;
                next = null;
                if (iterator != null) {
                    RemoteIterator<RemoteFile> opened = iterator;
                    iterator = null;
                    opened.close();
                }
            }
        };
    }

    private FileCacheValue materializeFiles(FileCacheKey key, DirectoryLister lister, TableIf table,
            BooleanSupplier cancelled) {
        if (cancelled.getAsBoolean()) {
            throw new CancellationException("Hive file listing cancelled");
        }
        FileCacheValue hit = fileEntry.get(key.catalogId).getIfPresent(key);
        if (hit != null) {
            return hit;
        }
        HiveFileIterator opened = fileListingCache(key.catalogId).open(key,
                () -> openDirectory(key, lister, table, cancelled), cancelled);
        try (HiveFileIterator iterator = opened) {
            FileCacheValue result = new FileCacheValue();
            while (iterator.hasNext()) {
                result.getFiles().add(iterator.next());
            }
            result.setSplittable(iterator.metadata().isSplittable());
            result.setPartitionValues(iterator.metadata().getPartitionValues());
            result.setCacheGeneration(iterator.metadata().getCacheGeneration());
            return result;
        } catch (FileSystemIOException e) {
            throw new CacheException("failed to list Hive location %s", e, key);
        }
    }

    private HMSExternalCatalog hmsCatalog(long catalogId) {
        CatalogIf<?> catalog = Env.getCurrentEnv().getCatalogMgr().getCatalog(catalogId);
        if (!(catalog instanceof HMSExternalCatalog)) {
            throw new CacheException("catalog %s is not hms when loading hive metastore cache", null, catalogId);
        }
        return (HMSExternalCatalog) catalog;
    }

    private HivePartitionValues loadPartitionValues(PartitionValueCacheKey key) {
        NameMapping nameMapping = key.nameMapping;
        HMSExternalCatalog catalog = hmsCatalog(nameMapping.getCtlId());
        List<String> partitionNames = catalog.getClient()
                .listPartitionNames(nameMapping.getRemoteDbName(), nameMapping.getRemoteTblName());
        if (LOG.isDebugEnabled()) {
            LOG.debug("load #{} partitions for {} in catalog {}", partitionNames.size(), key, catalog.getName());
        }

        Map<Long, PartitionItem> idToPartitionItem = Maps.newHashMapWithExpectedSize(partitionNames.size());
        BiMap<String, Long> partitionNameToIdMap = HashBiMap.create(partitionNames.size());
        long partitionNamePayloadBytes = 0L;
        String localDbName = nameMapping.getLocalDbName();
        String localTblName = nameMapping.getLocalTblName();
        for (String partitionName : partitionNames) {
            partitionNamePayloadBytes = MetaCacheWeightUtils.saturatedAdd(
                    partitionNamePayloadBytes,
                    MetaCacheWeightUtils.estimatedStringPayloadBytes(partitionName));
            long partitionId = Util.genIdByName(catalog.getName(), localDbName, localTblName, partitionName);
            ListPartitionItem listPartitionItem = toListPartitionItem(partitionName, key.types, catalog.getName());
            idToPartitionItem.put(partitionId, listPartitionItem);
            partitionNameToIdMap.put(partitionName, partitionId);
        }

        Map<Long, List<String>> partitionValuesMap = ListPartitionPrunerV2.getPartitionValuesMap(idToPartitionItem);
        HivePartitionValues partitionValues =
                new HivePartitionValues(idToPartitionItem, partitionNameToIdMap, partitionValuesMap,
                        partitionNamePayloadBytes, key.types == null ? 0 : key.types.size());
        preparePartitionValuesForPublication(partitionValues);
        return partitionValues;
    }

    private void preparePartitionValuesForPublication(HivePartitionValues partitionValues) {
        partitionValues.rebuildSortedPartitionRangesForPublication();
    }

    private ListPartitionItem toListPartitionItem(String partitionName, List<Type> types, String catalogName) {
        List<String> partitionValues = HiveUtil.toPartitionValues(partitionName);
        Preconditions.checkState(types != null,
                ERR_CACHE_INCONSISTENCY + "partition types is null for partition " + partitionName);
        Preconditions.checkState(partitionValues.size() == types.size(),
                ERR_CACHE_INCONSISTENCY + partitionName + " vs. " + types);

        List<PartitionValue> values = Lists.newArrayListWithExpectedSize(types.size());
        for (String partitionValue : partitionValues) {
            values.add(new PartitionValue(partitionValue, HIVE_DEFAULT_PARTITION.equals(partitionValue)));
        }
        try {
            PartitionKey partitionKey = PartitionKey.createListPartitionKeyWithTypes(values, types, true);
            return new ListPartitionItem(Lists.newArrayList(partitionKey));
        } catch (AnalysisException e) {
            throw new CacheException("failed to convert hive partition %s to list partition in catalog %s",
                    e, partitionName, catalogName);
        }
    }

    private HivePartition loadPartition(PartitionCacheKey key) {
        NameMapping nameMapping = key.nameMapping;
        HMSExternalCatalog catalog = hmsCatalog(nameMapping.getCtlId());
        Partition partition = catalog.getClient()
                .getPartition(nameMapping.getRemoteDbName(), nameMapping.getRemoteTblName(), key.values);
        StorageDescriptor sd = partition.getSd();
        if (LOG.isDebugEnabled()) {
            LOG.debug("load partition format: {}, location: {} for {} in catalog {}",
                    sd.getInputFormat(), sd.getLocation(), key, catalog.getName());
        }
        return new HivePartition(nameMapping, false, sd.getInputFormat(), sd.getLocation(), key.values,
                partition.getParameters());
    }

    private Map<PartitionCacheKey, HivePartition> loadPartitions(Iterable<? extends PartitionCacheKey> keys) {
        return loadPartitions(keys, null);
    }

    private Map<PartitionCacheKey, HivePartition> loadPartitions(
            Iterable<? extends PartitionCacheKey> keys, Runnable checkCancelled) {
        Map<PartitionCacheKey, HivePartition> result = new HashMap<>();
        if (keys == null) {
            return result;
        }

        List<PartitionCacheKey> keyList = Streams.stream(keys).collect(Collectors.toList());
        if (keyList.isEmpty()) {
            return result;
        }

        PartitionCacheKey oneKey = keyList.get(0);
        NameMapping nameMapping = oneKey.nameMapping;
        HMSExternalCatalog catalog = hmsCatalog(nameMapping.getCtlId());

        String localDbName = nameMapping.getLocalDbName();
        String localTblName = nameMapping.getLocalTblName();
        List<Column> partitionColumns = ((HMSExternalTable) catalog.getDbNullable(localDbName)
                .getTableNullable(localTblName)).getPartitionColumns();

        List<String> partitionNames = keyList.stream().map(key -> {
            StringBuilder sb = new StringBuilder();
            Preconditions.checkState(key.getValues().size() == partitionColumns.size());
            for (int i = 0; i < partitionColumns.size(); i++) {
                sb.append(FileUtils.escapePathName(partitionColumns.get(i).getName()));
                sb.append("=");
                sb.append(FileUtils.escapePathName(key.getValues().get(i)));
                sb.append("/");
            }
            sb.delete(sb.length() - 1, sb.length());
            return sb.toString();
        }).collect(Collectors.toList());

        // Lenient existence semantics: a partition dropped remotely since the name list was captured is
        // simply absent from the result (the historical getPartitionsByNames behavior); the client batches
        // and validates the physical RPCs internally.
        HMSCachedClient client = catalog.getClient();
        List<Partition> partitions = checkCancelled == null
                ? client.getExistingPartitions(nameMapping.getRemoteDbName(), nameMapping.getRemoteTblName(),
                        partitionNames)
                : client.getExistingPartitions(nameMapping.getRemoteDbName(), nameMapping.getRemoteTblName(),
                        partitionNames, checkCancelled);
        for (Partition partition : partitions) {
            StorageDescriptor sd = partition.getSd();
            result.put(new PartitionCacheKey(nameMapping, partition.getValues()),
                    new HivePartition(nameMapping, false,
                            sd.getInputFormat(), sd.getLocation(), partition.getValues(),
                            partition.getParameters()));
        }
        return result;
    }

    private FileCacheValue getFileCache(HMSExternalCatalog catalog,
            LocationPath path,
            String inputFormat,
            List<String> partitionValues,
            DirectoryLister directoryLister,
            TableIf table, Runnable checkCancelled) throws UserException {
        FileCacheValue result = new FileCacheValue();

        FileSystemCache.FileSystemCacheKey fileSystemCacheKey = new FileSystemCache.FileSystemCacheKey(
                path.getFsIdentifier(), path.getStorageProperties());
        RemoteFileSystem fs = Env.getCurrentEnv().getExtMetaCacheMgr().getFsCache()
                .getRemoteFileSystem(fileSystemCacheKey);
        result.setSplittable(HiveUtil.isSplittable(fs, inputFormat, path.getNormalizedLocation()));

        boolean isRecursiveDirectories = Boolean.valueOf(
                catalog.getProperties().getOrDefault("hive.recursive_directories", "true"));
        try {
            RemoteIterator<RemoteFile> iterator = checkCancelled == null
                    ? directoryLister.listFiles(fs, isRecursiveDirectories, table, path.getNormalizedLocation())
                    : directoryLister.listFiles(fs, isRecursiveDirectories, table, path.getNormalizedLocation(),
                            checkCancelled);
            while (true) {
                if (checkCancelled != null) {
                    checkCancelled.run();
                }
                if (!iterator.hasNext()) {
                    break;
                }
                RemoteFile remoteFile = iterator.next();
                String srcPath = remoteFile.getPath().toString();
                LocationPath locationPath = LocationPath.of(srcPath, path.getStorageProperties());
                result.addFile(remoteFile, locationPath);
            }
        } catch (FileSystemIOException e) {
            if (e.getErrorCode().isPresent() && e.getErrorCode().get().equals(ErrCode.NOT_FOUND)) {
                LOG.warn("File {} not exist.", path.getNormalizedLocation());
                if (!Boolean.valueOf(catalog.getProperties()
                        .getOrDefault("hive.ignore_absent_partitions", "true"))) {
                    throw new UserException("Partition location does not exist: " + path.getNormalizedLocation());
                }
            } else {
                throw new RuntimeException(e);
            }
        }

        result.setPartitionValues(Lists.newArrayList(partitionValues));
        return result;
    }

    private FileCacheValue loadFiles(FileCacheKey key, DirectoryLister directoryLister, TableIf table) {
        return loadFiles(key, directoryLister, table, null);
    }

    private FileCacheValue loadFiles(FileCacheKey key, DirectoryLister directoryLister, TableIf table,
            Runnable checkCancelled) {
        ClassLoader classLoader = Thread.currentThread().getContextClassLoader();
        HMSExternalCatalog catalog = hmsCatalog(key.catalogId);
        try {
            Thread.currentThread().setContextClassLoader(ClassLoader.getSystemClassLoader());
            LocationPath finalLocation = LocationPath.of(
                    key.getLocation(), catalog.getCatalogProperty().getStoragePropertiesMap());
            try {
                FileCacheValue result = getFileCache(catalog, finalLocation, key.inputFormat,
                        key.getPartitionValues(), directoryLister, table, checkCancelled);
                // Replace default hive partition with null to distinguish it from a literal "\N".
                for (int i = 0; i < result.getValuesSize(); i++) {
                    if (HIVE_DEFAULT_PARTITION.equals(result.getPartitionValues().get(i))) {
                        result.getPartitionValues().set(i, null);
                    }
                }

                if (LOG.isDebugEnabled()) {
                    LOG.debug("load #{} splits for {} in catalog {}",
                            result.getFiles().size(), key, catalog.getName());
                }
                return result;
            } catch (Exception e) {
                throw new CacheException("failed to get input splits for %s in catalog %s",
                        e, key, catalog.getName());
            }
        } finally {
            Thread.currentThread().setContextClassLoader(classLoader);
        }
    }

    public HivePartitionValues getPartitionValues(ExternalTable dorisTable, List<Type> types) {
        PartitionValueCacheKey key = new PartitionValueCacheKey(dorisTable.getOrBuildNameMapping(), types);
        return getPartitionValues(key);
    }

    @VisibleForTesting
    public HivePartitionValues getPartitionValues(PartitionValueCacheKey key) {
        return partitionValuesEntry.get(key.nameMapping.getCtlId()).get(key);
    }

    /** Cheap scheduling hint only: do not list directories or initialize a cache on a miss. */
    public long getCachedFileCount(List<HivePartition> partitions) {
        if (partitions.isEmpty()) {
            return 0;
        }
        HivePartition first = partitions.get(0);
        long catalogId = first.getNameMapping().getCtlId();
        MetaCacheEntry<FileCacheKey, FileCacheValue> entry = fileEntryIfInitialized(catalogId);
        if (entry == null) {
            return -1;
        }
        long fileId = Util.genIdByName(first.getNameMapping().getLocalDbName(),
                first.getNameMapping().getLocalTblName());
        long count = 0;
        for (HivePartition partition : partitions) {
            FileCacheKey key = partition.isDummyPartition()
                    ? FileCacheKey.createDummyCacheKey(catalogId, fileId,
                            partition.getPath(), partition.getInputFormat())
                    : new FileCacheKey(catalogId, fileId, partition.getPath(),
                            partition.getInputFormat(), partition.getPartitionValues());
            FileCacheValue value = entry.peekIfPresent(key);
            if (value == null) {
                return -1;
            }
            if (value.getFiles() != null) {
                count += value.getFiles().size();
            }
        }
        return count;
    }

    public List<FileCacheValue> getFilesByPartitions(List<HivePartition> partitions,
            boolean withCache,
            boolean concurrent,
            DirectoryLister directoryLister,
            TableIf table) {
        return getFilesByPartitions(partitions, withCache, concurrent, directoryLister, table, null);
    }

    public List<FileCacheValue> getFilesByPartitions(List<HivePartition> partitions,
            boolean withCache, boolean concurrent, DirectoryLister directoryLister, TableIf table,
            Runnable checkCancelled) {
        long start = System.currentTimeMillis();
        if (partitions.isEmpty()) {
            return Lists.newArrayList();
        }

        HivePartition firstPartition = partitions.get(0);
        long catalogId = firstPartition.getNameMapping().getCtlId();
        long fileId = Util.genIdByName(firstPartition.getNameMapping().getLocalDbName(),
                firstPartition.getNameMapping().getLocalTblName());
        List<FileCacheKey> keys = partitions.stream().map(p -> p.isDummyPartition()
                ? FileCacheKey.createDummyCacheKey(catalogId, fileId, p.getPath(), p.getInputFormat())
                : new FileCacheKey(catalogId, fileId, p.getPath(), p.getInputFormat(), p.getPartitionValues()))
                .collect(Collectors.toList());

        List<FileCacheValue> fileLists;
        try {
            if (withCache) {
                // The streaming cache isolates each miss and publishes only complete, bounded listings.
                BooleanSupplier cancelled = checkCancelled == null ? () -> false : () -> {
                    checkCancelled.run();
                    return false;
                };
                fileLists = keys.stream().map(key -> materializeFiles(key, directoryLister, table, cancelled))
                        .collect(Collectors.toList());
            } else if (checkCancelled != null) {
                fileLists = new ArrayList<>(keys.size());
                for (FileCacheKey key : keys) {
                    checkCancelled.run();
                    fileLists.add(loadFiles(key, directoryLister, table, checkCancelled));
                }
            } else if (concurrent) {
                List<Future<FileCacheValue>> futures = keys.stream().map(
                                key -> fileListingExecutor.submit(() -> loadFiles(key, directoryLister, table)))
                        .collect(Collectors.toList());
                fileLists = Lists.newArrayListWithExpectedSize(keys.size());
                for (Future<FileCacheValue> future : futures) {
                    fileLists.add(future.get());
                }
            } else {
                fileLists = keys.stream()
                        .map(key -> loadFiles(key, directoryLister, table))
                        .collect(Collectors.toList());
            }
        } catch (ExecutionException e) {
            throw new CacheException("failed to get files from partitions in catalog %s",
                    e, hmsCatalog(catalogId).getName());
        } catch (InterruptedException e) {
            throw new CacheException("failed to get files from partitions in catalog %s with interrupted exception",
                    e, hmsCatalog(catalogId).getName());
        }

        if (LOG.isDebugEnabled()) {
            LOG.debug("get #{} files from #{} partitions in catalog {} cost: {} ms",
                    fileLists.stream().mapToInt(l -> l.getFiles() == null ? 0 : l.getFiles().size()).sum(),
                    partitions.size(), hmsCatalog(catalogId).getName(), (System.currentTimeMillis() - start));
        }
        return fileLists;
    }

    public HivePartition getHivePartition(ExternalTable dorisTable, List<String> partitionValues) {
        NameMapping nameMapping = dorisTable.getOrBuildNameMapping();
        return partitionEntry.get(nameMapping.getCtlId()).get(new PartitionCacheKey(nameMapping, partitionValues));
    }

    public List<HivePartition> getAllPartitionsWithCache(ExternalTable dorisTable,
            List<List<String>> partitionValuesList) {
        return getAllPartitions(dorisTable, partitionValuesList, true);
    }

    public List<HivePartition> getAllPartitionsWithoutCache(ExternalTable dorisTable,
            List<List<String>> partitionValuesList) {
        return getAllPartitions(dorisTable, partitionValuesList, false);
    }

    /** Cache-only scan probe. A miss must not perform remote I/O on the split producer. */
    public Optional<List<HivePartition>> getCachedPartitions(NameMapping nameMapping,
            List<List<String>> partitionValuesList) {
        MetaCacheEntry<PartitionCacheKey, HivePartition> entry = partitionEntry.get(nameMapping.getCtlId());
        List<HivePartition> partitions = new ArrayList<>(partitionValuesList.size());
        for (List<String> values : partitionValuesList) {
            HivePartition partition = entry.getIfPresent(new PartitionCacheKey(nameMapping, values));
            if (partition == null) {
                return Optional.empty();
            }
            partitions.add(partition);
        }
        return Optional.of(partitions);
    }

    /** Load one bounded scan batch, allowing partitions dropped after pruning to be absent. */
    public List<HivePartition> getExistingPartitionsWithCache(NameMapping nameMapping,
            List<List<String>> partitionValuesList) {
        return getAllPartitions(nameMapping, partitionValuesList, true, true, null);
    }

    public List<HivePartition> getExistingPartitionsWithCache(NameMapping nameMapping,
            List<List<String>> partitionValuesList, Runnable checkCancelled) {
        return getAllPartitions(nameMapping, partitionValuesList, true, true, checkCancelled);
    }

    private List<HivePartition> getAllPartitions(ExternalTable dorisTable,
            List<List<String>> partitionValuesList,
            boolean withCache) {
        return getAllPartitions(dorisTable.getOrBuildNameMapping(), partitionValuesList, withCache, false, null);
    }

    private List<HivePartition> getAllPartitions(NameMapping nameMapping,
            List<List<String>> partitionValuesList, boolean withCache, boolean ignoreMissing, Runnable checkCancelled) {
        long start = System.currentTimeMillis();
        long catalogId = nameMapping.getCtlId();
        List<PartitionCacheKey> keys = partitionValuesList.stream()
                .map(p -> new PartitionCacheKey(nameMapping, p))
                .collect(Collectors.toList());

        List<HivePartition> partitions;
        if (withCache) {
            MetaCacheEntry<PartitionCacheKey, HivePartition> partitionEntry = this.partitionEntry.get(catalogId);
            // Serve hits from the cache and aggregate every miss into ONE bulk load (batched inside the
            // client) instead of one single-partition RPC per missed key.
            Map<PartitionCacheKey, HivePartition> resolved = new HashMap<>();
            List<PartitionCacheKey> misses = new ArrayList<>();
            for (PartitionCacheKey key : keys) {
                HivePartition hit = partitionEntry.getIfPresent(key);
                if (hit != null) {
                    resolved.put(key, hit);
                } else {
                    misses.add(key);
                }
            }
            if (!misses.isEmpty()) {
                Map<PartitionCacheKey, HivePartition> loaded = loadPartitions(misses, checkCancelled);
                if (checkCancelled != null) {
                    checkCancelled.run();
                }
                loaded.forEach(partitionEntry::put);
                resolved.putAll(loaded);
            }
            partitions = new ArrayList<>(keys.size());
            for (PartitionCacheKey key : keys) {
                HivePartition partition = resolved.get(key);
                // A key the bulk load did not return (partition dropped remotely) falls back to the
                // per-key loader, preserving the original single-load not-found error for that partition.
                if (partition != null) {
                    partitions.add(partition);
                } else if (!ignoreMissing) {
                    partitions.add(partitionEntry.get(key));
                }
            }
        } else {
            partitions = new ArrayList<>(loadPartitions(keys).values());
        }

        if (LOG.isDebugEnabled()) {
            LOG.debug("get #{} partitions in catalog {} cost: {} ms", partitions.size(),
                    hmsCatalog(catalogId).getName(), (System.currentTimeMillis() - start));
        }
        return partitions;
    }

    public void invalidateTableCache(NameMapping nameMapping) {
        long catalogId = nameMapping.getCtlId();

        MetaCacheEntry<PartitionValueCacheKey, HivePartitionValues> partitionValuesEntry =
                partitionValuesEntryIfInitialized(catalogId);
        if (partitionValuesEntry != null) {
            partitionValuesEntry.invalidateKey(new PartitionValueCacheKey(nameMapping, null));
        }

        MetaCacheEntry<PartitionCacheKey, HivePartition> partitionEntry = partitionEntryIfInitialized(catalogId);
        if (partitionEntry != null) {
            partitionEntry.invalidateIf(k -> k.isSameTable(
                    nameMapping.getLocalDbName(), nameMapping.getLocalTblName()));
        }

        MetaCacheEntry<FileCacheKey, FileCacheValue> fileEntry = fileEntryIfInitialized(catalogId);
        if (fileEntry != null) {
            long tableId = Util.genIdByName(nameMapping.getLocalDbName(), nameMapping.getLocalTblName());
            fileEntry.invalidateIf(k -> k.isSameTable(tableId));
            invalidateIfInitialized(fileSummaryEntry, catalogId, k -> k.isSameTable(tableId));
            advanceFileCacheInvalidationGeneration(catalogId);
        }
    }

    public void invalidatePartitionCache(ExternalTable dorisTable, String partitionName) {
        invalidatePartitionCache(dorisTable.getOrBuildNameMapping(), partitionName);
    }

    public void invalidatePartitionCache(NameMapping nameMapping, String partitionName) {
        partitionCacheCoordinator.invalidatePartitionCache(nameMapping, partitionName);
    }

    /**
     * Selectively refreshes cache for affected partitions based on update information from BE.
     */
    public void refreshAffectedPartitions(HMSExternalTable table,
            List<org.apache.doris.thrift.THivePartitionUpdate> partitionUpdates,
            List<String> modifiedPartNames,
            List<String> newPartNames) {
        partitionCacheCoordinator.refreshAffectedPartitions(table, partitionUpdates, modifiedPartNames, newPartNames);
    }

    public void refreshAffectedPartitionsCache(HMSExternalTable table,
            List<String> modifiedPartNames,
            List<String> newPartNames) {
        partitionCacheCoordinator.refreshAffectedPartitionsCache(table, modifiedPartNames, newPartNames);
    }

    public void addPartitionsCache(NameMapping nameMapping,
            List<String> partitionNames,
            List<Type> partitionColumnTypes) {
        partitionCacheCoordinator.addPartitionsCache(nameMapping, partitionNames, partitionColumnTypes);
    }

    public void dropPartitionsCache(ExternalTable dorisTable,
            List<String> partitionNames,
            boolean invalidPartitionCache) {
        partitionCacheCoordinator.dropPartitionsCache(dorisTable, partitionNames, invalidPartitionCache);
    }

    private final class PartitionCacheCoordinator {
        private void invalidatePartitionCache(NameMapping nameMapping, String partitionName) {
            long catalogId = nameMapping.getCtlId();

            MetaCacheEntry<PartitionCacheKey, HivePartition> partitionEntry = partitionEntryIfInitialized(catalogId);
            MetaCacheEntry<FileCacheKey, FileCacheValue> fileEntry = fileEntryIfInitialized(catalogId);
            if (partitionEntry == null || fileEntry == null) {
                return;
            }

            long tableId = Util.genIdByName(nameMapping.getLocalDbName(), nameMapping.getLocalTblName());
            // Derive the partition values directly from the partition name (the partition-values cache is
            // populated the same way, via HiveUtil.toPartitionValues) instead of reading them from that
            // cache, so file cache invalidation still runs when the table's partition-values cache entry has
            // been evicted while its file listings are still cached.
            List<String> values = HiveUtil.toPartitionValues(partitionName);
            invalidateIfInitialized(fileSummaryEntry, catalogId,
                    k -> k.isSameTable(tableId) && Objects.equals(k.getPartitionValues(), values));

            PartitionCacheKey partKey = new PartitionCacheKey(nameMapping, values);
            HivePartition partition = partitionEntry.peekIfPresent(partKey);
            if (partition == null) {
                // Partition metadata cache miss: the exact FileCacheKey cannot be rebuilt here because it
                // needs the partition path and input format carried by HivePartition. Invalidate this
                // table's cached file listings for the partition by (table id + partition values). Scoping
                // by table id is intentional: matching partition values alone would also drop other tables'
                // listings that merely share the same partition value names (e.g. dt=...) at a different
                // location, forcing needless re-listing. The exact-key path below (taken when the partition
                // is cached) already clears a listing regardless of which table id populated it.
                fileEntry.invalidateIf(k -> k.isSameTable(tableId) && Objects.equals(k.getPartitionValues(), values));
                advanceFileCacheInvalidationGeneration(catalogId);
                partitionEntry.invalidateKey(partKey);
                return;
            }

            fileEntry.invalidateKey(new FileCacheKey(nameMapping.getCtlId(), tableId, partition.getPath(),
                    null, partition.getPartitionValues()));
            advanceFileCacheInvalidationGeneration(catalogId);
            partitionEntry.invalidateKey(partKey);
        }

        private void refreshAffectedPartitions(HMSExternalTable table,
                List<org.apache.doris.thrift.THivePartitionUpdate> partitionUpdates,
                List<String> modifiedPartNames,
                List<String> newPartNames) {
            if (partitionUpdates == null || partitionUpdates.isEmpty()) {
                return;
            }

            for (org.apache.doris.thrift.THivePartitionUpdate update : partitionUpdates) {
                String partitionName = update.getName();
                if (Strings.isNullOrEmpty(partitionName)) {
                    continue;
                }

                switch (update.getUpdateMode()) {
                    case APPEND:
                    case OVERWRITE:
                        modifiedPartNames.add(partitionName);
                        break;
                    case NEW:
                        newPartNames.add(partitionName);
                        break;
                    default:
                        LOG.warn("Unknown update mode {} for partition {}",
                                update.getUpdateMode(), partitionName);
                        break;
                }
            }

            refreshAffectedPartitionsCache(table, modifiedPartNames, newPartNames);
        }

        private void refreshAffectedPartitionsCache(HMSExternalTable table,
                List<String> modifiedPartNames,
                List<String> newPartNames) {
            for (String partitionName : modifiedPartNames) {
                invalidatePartitionCache(table.getOrBuildNameMapping(), partitionName);
            }

            List<String> mergedPartNames = Lists.newArrayList(modifiedPartNames);
            mergedPartNames.addAll(newPartNames);
            if (!mergedPartNames.isEmpty()) {
                addPartitionsCache(table.getOrBuildNameMapping(), mergedPartNames,
                        table.getPartitionColumnTypes(Optional.empty()));
            }

            LOG.info("Refreshed cache for table {}: {} modified partitions, {} new partitions",
                    table.getName(), modifiedPartNames.size(), newPartNames.size());
        }

        private void addPartitionsCache(NameMapping nameMapping,
                List<String> partitionNames,
                List<Type> partitionColumnTypes) {
            long catalogId = nameMapping.getCtlId();
            MetaCacheEntry<PartitionValueCacheKey, HivePartitionValues> partitionValuesEntry =
                    partitionValuesEntryIfInitialized(catalogId);
            if (partitionValuesEntry == null) {
                return;
            }

            PartitionValueCacheKey key = new PartitionValueCacheKey(nameMapping, partitionColumnTypes);
            HMSExternalCatalog catalog = hmsCatalog(catalogId);
            String localDbName = nameMapping.getLocalDbName();
            String localTblName = nameMapping.getLocalTblName();
            for (int attempt = 0; attempt < PARTITION_EVENT_REPLACE_MAX_RETRIES; attempt++) {
                HivePartitionValues current = partitionValuesEntry.peekIfPresent(key);
                if (current == null) {
                    // Fence a concurrent miss load that may have read HMS before this event.
                    partitionValuesEntry.invalidateKey(key);
                    return;
                }

                HivePartitionValues copy = current.mutableCopy();
                Map<Long, PartitionItem> allItems = copy.getIdToPartitionItem();
                Map<String, Long> allNames = copy.getPartitionNameToIdMap();
                Map<Long, PartitionItem> addedItems = new HashMap<>();
                for (String partitionName : partitionNames) {
                    if (allNames.containsKey(partitionName)) {
                        if (attempt == 0) {
                            LOG.info("addPartitionsCache partitionName:[{}] has exist in table:[{}]",
                                    partitionName, localTblName);
                        }
                        continue;
                    }
                    long partitionId = Util.genIdByName(
                            catalog.getName(), localDbName, localTblName, partitionName);
                    ListPartitionItem item = toListPartitionItem(partitionName, key.types, catalog.getName());
                    allItems.put(partitionId, item);
                    addedItems.put(partitionId, item);
                    allNames.put(partitionName, partitionId);
                    copy.addPartitionNamePayload(partitionName);
                }
                if (addedItems.isEmpty()) {
                    // Even a replay/no-op event must fence a refresh that started before the event.
                    // Otherwise that refresh could replace this already-correct graph with stale HMS data.
                    if (partitionValuesEntry.fenceInFlightLoadIfSame(key, current)) {
                        return;
                    }
                    continue;
                }
                copy.getPartitionValuesMap().putAll(
                        ListPartitionPrunerV2.getPartitionValuesMap(addedItems));
                preparePartitionValuesForPublication(copy);

                MetaCacheEntry.ReplaceResult result = partitionValuesEntry.tryReplace(key, current, copy);
                if (result == MetaCacheEntry.ReplaceResult.REPLACED
                        || result == MetaCacheEntry.ReplaceResult.DISABLED) {
                    return;
                }
                if (result == MetaCacheEntry.ReplaceResult.REJECTED
                        && partitionValuesEntry.invalidateKeyIfSame(key, current)) {
                    LOG.warn("Invalidated stale partition-values cache after add event was rejected: {}", key);
                    return;
                }
            }
            // Repeated conflicts mean we cannot prove the cached graph contains this event. Force
            // the next reader to rebuild it from HMS rather than retaining a possibly stale value.
            partitionValuesEntry.invalidateKey(key);
            LOG.warn("Invalidated partition-values cache after repeated add-event conflicts: {}", key);
        }

        private void dropPartitionsCache(ExternalTable dorisTable,
                List<String> partitionNames,
                boolean invalidPartitionCache) {
            NameMapping nameMapping = dorisTable.getOrBuildNameMapping();
            long catalogId = nameMapping.getCtlId();

            MetaCacheEntry<PartitionValueCacheKey, HivePartitionValues> partitionValuesEntry =
                    partitionValuesEntryIfInitialized(catalogId);
            if (partitionValuesEntry == null) {
                return;
            }

            PartitionValueCacheKey key = new PartitionValueCacheKey(nameMapping, null);
            if (invalidPartitionCache) {
                for (String partitionName : partitionNames) {
                    invalidatePartitionCache(nameMapping, partitionName);
                }
            }

            for (int attempt = 0; attempt < PARTITION_EVENT_REPLACE_MAX_RETRIES; attempt++) {
                HivePartitionValues current = partitionValuesEntry.peekIfPresent(key);
                if (current == null) {
                    // Fence a concurrent miss load that may have read HMS before this event.
                    partitionValuesEntry.invalidateKey(key);
                    return;
                }
                HivePartitionValues copy = current.mutableCopy();
                Map<String, Long> allNames = copy.getPartitionNameToIdMap();
                Map<Long, PartitionItem> allItems = copy.getIdToPartitionItem();
                Map<Long, List<String>> allValues = copy.getPartitionValuesMap();
                boolean changed = false;
                for (String partitionName : partitionNames) {
                    Long partitionId = allNames.remove(partitionName);
                    if (partitionId == null) {
                        LOG.info("dropPartitionsCache partitionName:[{}] not exist in table:[{}]",
                                partitionName, nameMapping.getFullLocalName());
                        continue;
                    }
                    allItems.remove(partitionId);
                    allValues.remove(partitionId);
                    copy.removePartitionNamePayload(partitionName);
                    changed = true;
                }
                if (!changed) {
                    // See the add-event no-op path: event ordering still has to win over an older refresh.
                    if (partitionValuesEntry.fenceInFlightLoadIfSame(key, current)) {
                        return;
                    }
                    continue;
                }
                preparePartitionValuesForPublication(copy);
                MetaCacheEntry.ReplaceResult result = partitionValuesEntry.tryReplace(key, current, copy);
                if (result == MetaCacheEntry.ReplaceResult.REPLACED
                        || result == MetaCacheEntry.ReplaceResult.DISABLED) {
                    return;
                }
                if (result == MetaCacheEntry.ReplaceResult.REJECTED
                        && partitionValuesEntry.invalidateKeyIfSame(key, current)) {
                    LOG.warn("Invalidated stale partition-values cache after drop event was rejected: {}", key);
                    return;
                }
            }
            partitionValuesEntry.invalidateKey(key);
            LOG.warn("Invalidated partition-values cache after repeated drop-event conflicts: {}", key);
        }
    }

    @VisibleForTesting
    public void putPartitionValuesCacheForTest(PartitionValueCacheKey key, HivePartitionValues values) {
        preparePartitionValuesForPublication(values);
        partitionValuesEntry.get(key.getNameMapping().getCtlId()).put(key, values);
    }

    public List<FileCacheValue> getFilesByTransaction(List<HivePartition> partitions,
            Map<String, String> txnValidIds,
            boolean isFullAcid,
            String bindBrokerName) {
        List<FileCacheValue> fileCacheValues = Lists.newArrayList();
        try {
            if (partitions.isEmpty()) {
                return fileCacheValues;
            }
            for (HivePartition partition : partitions) {
                HMSExternalCatalog catalog = hmsCatalog(partition.getNameMapping().getCtlId());
                LocationPath locationPath = LocationPath.of(partition.getPath(),
                        catalog.getCatalogProperty().getStoragePropertiesMap());
                RemoteFileSystem fileSystem = Env.getCurrentEnv().getExtMetaCacheMgr().getFsCache()
                        .getRemoteFileSystem(new FileSystemCache.FileSystemCacheKey(
                                locationPath.getNormalizedLocation(),
                                locationPath.getStorageProperties()));
                AuthenticationConfig authenticationConfig = AuthenticationConfig
                        .getKerberosConfig(locationPath.getStorageProperties().getBackendConfigProperties());
                HadoopAuthenticator hadoopAuthenticator =
                        HadoopAuthenticator.getHadoopAuthenticator(authenticationConfig);

                fileCacheValues.add(
                        hadoopAuthenticator.doAs(() -> AcidUtil.getAcidState(
                                fileSystem,
                                partition,
                                txnValidIds,
                                catalog.getCatalogProperty().getStoragePropertiesMap(),
                                isFullAcid)));
            }
        } catch (Exception e) {
            throw new CacheException("Failed to get input splits %s", e, txnValidIds.toString());
        }
        return fileCacheValues;
    }

    /**
     * The key of hive partition values cache.
     */
    @Getter
    public static class PartitionValueCacheKey {
        private final NameMapping nameMapping;
        // Not part of cache identity.
        private final List<Type> types;

        public PartitionValueCacheKey(NameMapping nameMapping, List<Type> types) {
            this.nameMapping = nameMapping;
            this.types = types == null ? null : ImmutableList.copyOf(types);
        }

        int retainedTypeCount() {
            return types == null ? 0 : types.size();
        }

        @Override
        public boolean equals(Object obj) {
            if (this == obj) {
                return true;
            }
            if (!(obj instanceof PartitionValueCacheKey)) {
                return false;
            }
            return nameMapping.equals(((PartitionValueCacheKey) obj).nameMapping);
        }

        @Override
        public int hashCode() {
            return nameMapping.hashCode();
        }

        @Override
        public String toString() {
            return "PartitionValueCacheKey{" + "dbName='" + nameMapping.getLocalDbName() + '\''
                    + ", tblName='" + nameMapping.getLocalTblName() + '\'' + '}';
        }
    }

    @Data
    public static class PartitionCacheKey {
        private NameMapping nameMapping;
        private List<String> values;

        public PartitionCacheKey(NameMapping nameMapping, List<String> values) {
            this.nameMapping = nameMapping;
            this.values = values;
        }

        @Override
        public boolean equals(Object obj) {
            if (this == obj) {
                return true;
            }
            if (!(obj instanceof PartitionCacheKey)) {
                return false;
            }
            return nameMapping.equals(((PartitionCacheKey) obj).nameMapping)
                    && Objects.equals(values, ((PartitionCacheKey) obj).values);
        }

        boolean isSameTable(String dbName, String tblName) {
            return this.nameMapping.getLocalDbName().equals(dbName)
                    && this.nameMapping.getLocalTblName().equals(tblName);
        }

        @Override
        public int hashCode() {
            return Objects.hash(nameMapping, values);
        }

        @Override
        public String toString() {
            return "PartitionCacheKey{" + "dbName='" + nameMapping.getLocalDbName() + '\''
                    + ", tblName='" + nameMapping.getLocalTblName() + '\'' + ", values=" + values + '}';
        }
    }

    @Data
    public static class FileCacheKey {
        private long dummyKey = 0;
        private long catalogId;
        private String location;
        // Not part of cache identity.
        private String inputFormat;
        // The values of partitions.
        protected List<String> partitionValues;
        // Keep cache identity aligned with table-scoped invalidation.
        private long id;

        public FileCacheKey(long catalogId, long id, String location, String inputFormat,
                List<String> partitionValues) {
            this.catalogId = catalogId;
            this.location = location;
            this.inputFormat = inputFormat;
            this.partitionValues = partitionValues == null ? Lists.newArrayList() : partitionValues;
            this.id = id;
        }

        public static FileCacheKey createDummyCacheKey(long catalogId, long id, String location,
                String inputFormat) {
            FileCacheKey fileCacheKey = new FileCacheKey(catalogId, id, location, inputFormat, null);
            fileCacheKey.dummyKey = Objects.hash(catalogId, id);
            return fileCacheKey;
        }

        @Override
        public boolean equals(Object obj) {
            if (this == obj) {
                return true;
            }
            if (!(obj instanceof FileCacheKey)) {
                return false;
            }
            if (dummyKey != 0) {
                return dummyKey == ((FileCacheKey) obj).dummyKey;
            }
            return catalogId == ((FileCacheKey) obj).catalogId
                    && id == ((FileCacheKey) obj).id
                    && location.equals(((FileCacheKey) obj).location)
                    && Objects.equals(partitionValues, ((FileCacheKey) obj).partitionValues);
        }

        boolean isSameTable(long id) {
            return this.id == id;
        }

        @Override
        public int hashCode() {
            if (dummyKey != 0) {
                return Objects.hash(dummyKey);
            }
            return Objects.hash(catalogId, id, location, partitionValues);
        }

        @Override
        public String toString() {
            return "FileCacheKey{" + "catalogId=" + catalogId + ", location='" + location + '\''
                    + ", inputFormat='" + inputFormat + '\'' + '}';
        }
    }

    @Data
    public static class FileCacheValue {
        private final List<HiveFileStatus> files;
        private long estimatedCacheBytes;

        // Monotonic per-catalog load counter stamped by loadFileCacheValue. Statement scan-reuse
        // keys include this value so an automatic refresh, TTL expiry reload, or capacity-eviction
        // reload of the global entry produces a different key and cannot be reused by an earlier
        // alias in the same statement.
        private long cacheGeneration;
        private boolean isSplittable;
        protected List<String> partitionValues;
        private AcidInfo acidInfo;

        public FileCacheValue() {
            this(Lists.newArrayList());
        }

        FileCacheValue(List<HiveFileStatus> files) {
            this.files = files;
        }

        public void addFile(RemoteFile file, LocationPath locationPath) {
            if (isFileVisible(file.getPath())) {
                HiveFileStatus status = new HiveFileStatus();
                status.setBlockLocations(file.getBlockLocations());
                status.setPath(locationPath);
                status.length = file.getSize();
                status.blockSize = file.getBlockSize();
                status.modificationTime = file.getModificationTime();
                files.add(status);
            }
        }

        public int getValuesSize() {
            return partitionValues == null ? 0 : partitionValues.size();
        }

        @VisibleForTesting
        public static boolean isFileVisible(Path path) {
            if (path == null) {
                return false;
            }
            String pathStr = path.toUri().toString();
            if (containsHiddenPath(pathStr)) {
                return false;
            }
            return true;
        }

        private static boolean containsHiddenPath(String path) {
            if (path.startsWith(".") || path.startsWith("_")) {
                return true;
            }
            for (int i = 0; i < path.length() - 1; i++) {
                if (path.charAt(i) == '/' && (path.charAt(i + 1) == '.' || path.charAt(i + 1) == '_')) {
                    return true;
                }
            }
            return false;
        }
    }

    @Data
    public static class HiveFileStatus {
        BlockLocation[] blockLocations;
        LocationPath path;
        long length;
        long blockSize;
        long modificationTime;
        boolean splittable;
        List<String> partitionValues;
        AcidInfo acidInfo;
    }

    @Getter
    public static class HivePartitionValues {
        private BiMap<String, Long> partitionNameToIdMap;
        private Map<Long, PartitionItem> idToPartitionItem;
        private Map<Long, List<String>> partitionValuesMap;

        // Sorted partition ranges for binary search filtering.
        private SortedPartitionRanges<String> sortedPartitionRanges;
        // Prepared once after construction/update; the cache weigher only reads this value.
        private transient volatile MetaCacheSizeEstimate sizeEstimate;
        // Maintained while the metadata is already being loaded or updated. Admission only reads it.
        private long partitionNamePayloadBytes;
        private int partitionColumnCount;
        private transient boolean sortedPartitionRangesPrepared;

        public HivePartitionValues() {
        }

        public HivePartitionValues(Map<Long, PartitionItem> idToPartitionItem,
                BiMap<String, Long> partitionNameToIdMap,
                Map<Long, List<String>> partitionValuesMap) {
            this(idToPartitionItem, partitionNameToIdMap, partitionValuesMap,
                    countPartitionNamePayloadBytes(partitionNameToIdMap),
                    inferPartitionColumnCount(partitionValuesMap));
        }

        HivePartitionValues(Map<Long, PartitionItem> idToPartitionItem,
                BiMap<String, Long> partitionNameToIdMap,
                Map<Long, List<String>> partitionValuesMap,
                long partitionNamePayloadBytes,
                int partitionColumnCount) {
            this.idToPartitionItem = idToPartitionItem;
            this.partitionNameToIdMap = partitionNameToIdMap;
            this.partitionValuesMap = partitionValuesMap;
            this.partitionNamePayloadBytes = partitionNamePayloadBytes;
            this.partitionColumnCount = partitionColumnCount;
        }

        HivePartitionValues mutableCopy() {
            HivePartitionValues copy = new HivePartitionValues();
            copy.partitionNameToIdMap = partitionNameToIdMap == null ? null : HashBiMap.create(partitionNameToIdMap);
            copy.idToPartitionItem = idToPartitionItem == null ? null : Maps.newHashMap(idToPartitionItem);
            copy.partitionValuesMap = partitionValuesMap == null ? null : Maps.newHashMap(partitionValuesMap);
            copy.partitionNamePayloadBytes = partitionNamePayloadBytes;
            copy.partitionColumnCount = partitionColumnCount;
            return copy;
        }

        /** Compatibility hook for tests and benchmarks; publication uses copy-on-write updates. */
        void sealForPublication() {
            if (!sortedPartitionRangesPrepared) {
                rebuildSortedPartitionRangesForPublication();
            }
        }

        void rebuildSortedPartitionRangesForPublication() {
            sortedPartitionRanges = buildSortedPartitionRanges();
            sortedPartitionRangesPrepared = true;
        }

        MetaCacheSizeEstimate prepareForCachePublication(PartitionValueCacheKey key) {
            if (sizeEstimate == null) {
                sizeEstimate = MetaCacheSizeEstimator.estimateSafely(
                        "hive_partition_values_preparation_failed", () -> {
                            prepareSizeEstimate(key);
                            return getSizeEstimate();
                        });
            }
            return sizeEstimate;
        }

        public MetaCacheSizeEstimate getSizeEstimate() {
            MetaCacheSizeEstimate result = sizeEstimate;
            return result == null ? MetaCacheSizeEstimate.incomplete("estimate_not_prepared") : result;
        }

        void prepareSizeEstimate(PartitionValueCacheKey key) {
            sizeEstimate = HiveCacheSizeEstimator.estimatePartitionValuesEntry(key, this);
        }

        long getPartitionNamePayloadBytes() {
            return partitionNamePayloadBytes;
        }

        int getPartitionColumnCount() {
            return partitionColumnCount;
        }

        private void addPartitionNamePayload(String partitionName) {
            partitionNamePayloadBytes = MetaCacheWeightUtils.saturatedAdd(
                    partitionNamePayloadBytes,
                    MetaCacheWeightUtils.estimatedStringPayloadBytes(partitionName));
        }

        private void removePartitionNamePayload(String partitionName) {
            partitionNamePayloadBytes = Math.max(0L, partitionNamePayloadBytes
                    - MetaCacheWeightUtils.estimatedStringPayloadBytes(partitionName));
        }

        private static long countPartitionNamePayloadBytes(BiMap<String, Long> names) {
            long payloadBytes = 0L;
            if (names != null) {
                for (String name : names.keySet()) {
                    payloadBytes = MetaCacheWeightUtils.saturatedAdd(
                            payloadBytes, MetaCacheWeightUtils.estimatedStringPayloadBytes(name));
                }
            }
            return payloadBytes;
        }

        private static int inferPartitionColumnCount(Map<Long, List<String>> values) {
            if (values == null || values.isEmpty()) {
                return 0;
            }
            List<String> first = values.values().iterator().next();
            return first == null ? 0 : first.size();
        }

        public Optional<SortedPartitionRanges<String>> getSortedPartitionRanges() {
            return Optional.ofNullable(sortedPartitionRanges);
        }

        private SortedPartitionRanges<String> buildSortedPartitionRanges() {
            if (partitionNameToIdMap == null || partitionNameToIdMap.isEmpty()
                    || idToPartitionItem == null || idToPartitionItem.isEmpty()) {
                return null;
            }

            BiMap<Long, String> idToName = partitionNameToIdMap.inverse();
            Map<String, PartitionItem> nameToPartitionItem = Maps.newHashMapWithExpectedSize(idToPartitionItem.size());
            for (Map.Entry<Long, PartitionItem> entry : idToPartitionItem.entrySet()) {
                String partitionName = idToName.get(entry.getKey());
                if (partitionName != null) {
                    nameToPartitionItem.put(partitionName, entry.getValue());
                }
            }

            return SortedPartitionRanges.build(nameToPartitionItem);
        }
    }
}
