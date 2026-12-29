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

package org.apache.doris.common.cache;

import org.apache.doris.catalog.DatabaseIf;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.PartitionItem;
import org.apache.doris.catalog.SupportBinarySearchFilteringPartitions;
import org.apache.doris.common.Config;
import org.apache.doris.common.ConfigBase.DefaultConfHandler;
import org.apache.doris.common.Pair;
import org.apache.doris.datasource.CatalogIf;
import org.apache.doris.nereids.rules.expression.rules.SortedPartitionRanges;
import org.apache.doris.nereids.trees.plans.algebra.CatalogRelation;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.SessionVariable;
import org.apache.doris.rpc.RpcException;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.RemovalCause;
import com.google.common.annotations.VisibleForTesting;
import lombok.AllArgsConstructor;
import lombok.Data;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.lang.reflect.Field;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * This cache is used to sort the table partitions by range, so we can do binary search to skip
 * filter the huge numbers of partitions, for example, the table partition column is `dt date`
 * and one date for one partition, range from '2017-01-01' to '2025-01-01', for partition predicate
 * `where dt = '2024-12-24'`, we can fast jump to '2024-12-24' within few partition range comparison,
 * and the QPS can be improved
 */
public class NereidsSortedPartitionsCacheManager {
    private static final Logger LOG = LogManager.getLogger(NereidsSortedPartitionsCacheManager.class);
    private static final int KEY_LOCK_STRIPES = 64;
    private volatile Cache<TableIdentifier, PartitionCacheContext> partitionCaches;
    // Per-table secondary index so invalidateTable(tableId) is O(1) without scanning all cached tables.
    private final ConcurrentHashMap<Long, Set<TableIdentifier>> tableIdToKeys = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<TableIdentifier, Long> keyToTableId = new ConcurrentHashMap<>();
    // Striped reentrant locks serialize each key's primary put with its removal cleanup
    // (lock order: keyLock -> tableIdToKeys).
    private final Object[] keyLocks = createKeyLocks();

    public NereidsSortedPartitionsCacheManager() {
        partitionCaches = buildCaches(
                Config.cache_partition_meta_table_manage_num,
                Config.expire_cache_partition_meta_table_in_fe_second
        );
    }

    private static Object[] createKeyLocks() {
        Object[] locks = new Object[KEY_LOCK_STRIPES];
        for (int i = 0; i < locks.length; i++) {
            locks[i] = new Object();
        }
        return locks;
    }

    private Object lockFor(TableIdentifier key) {
        return keyLocks[key.hashCode() & (KEY_LOCK_STRIPES - 1)];
    }

    public void invalidateAll() {
        this.partitionCaches.invalidateAll();
        reconcileIndexes();
    }

    public void invalidateTable(String catalog, String db, String table) {
        TableIdentifier key = new TableIdentifier(catalog, db, table);
        partitionCaches.invalidate(key);
    }

    /** Remove the cached entry under {@code (catalog, db, table)} only if it still belongs to {@code tableId}. */
    public void invalidateTable(String catalog, String db, String table, long tableId) {
        TableIdentifier key = new TableIdentifier(catalog, db, table);
        partitionCaches.asMap().computeIfPresent(key, (k, v) -> v.tableId == tableId ? null : v);
    }

    /** Match the stable ID as well, including entries under a table's previous name. */
    public void invalidateTable(long tableId) {
        Set<TableIdentifier> keys = tableIdToKeys.remove(tableId);
        if (keys == null) {
            return;
        }
        for (TableIdentifier key : keys) {
            synchronized (lockFor(key)) {
                PartitionCacheContext current = partitionCaches.getIfPresent(key);
                if (current != null && current.tableId == tableId) {
                    partitionCaches.invalidate(key);
                    keyToTableId.remove(key, tableId);
                    removeKeyFromTableIndex(key, tableId);
                } else if (current == null) {
                    keyToTableId.remove(key, tableId);
                    removeKeyFromTableIndex(key, tableId);
                }
            }
        }
    }

    /** Single-pass ID-based eviction for a batch of modified tables. */
    public void invalidateTables(Set<Long> tableIds) {
        if (tableIds == null || tableIds.isEmpty()) {
            return;
        }
        partitionCaches.asMap().entrySet().removeIf(entry -> tableIds.contains(entry.getValue().tableId));
    }

    @VisibleForTesting
    public boolean containsTable(String catalog, String db, String table) {
        return partitionCaches.getIfPresent(new TableIdentifier(catalog, db, table)) != null;
    }

    public void invalidateDatabase(String catalog, String db) {
        partitionCaches.asMap().keySet().removeIf(key -> key.catalog.equals(catalog) && key.db.equals(db));
    }

    public void invalidateCatalog(String catalog) {
        partitionCaches.asMap().keySet().removeIf(key -> key.catalog.equals(catalog));
    }

    public Optional<SortedPartitionRanges<?>> get(
            SupportBinarySearchFilteringPartitions table, CatalogRelation scan) {
        ConnectContext connectContext = ConnectContext.get();
        if (connectContext != null && !connectContext.getSessionVariable().enableBinarySearchFilteringPartitions) {
            return Optional.empty();
        }

        SessionVariable sessionVariable = connectContext.getSessionVariable();
        DatabaseIf<?> database = table.getDatabase();
        if (database == null) {
            return Optional.empty();
        }
        CatalogIf<?> catalog = database.getCatalog();
        if (catalog == null) {
            return Optional.empty();
        }
        TableIdentifier key = new TableIdentifier(
                catalog.getName(), database.getFullName(), table.getName());
        PartitionCacheContext partitionCacheContext = partitionCaches.getIfPresent(key);

        try {
            if (partitionCacheContext == null) {
                return Optional.ofNullable(loadCache(key, table, scan, sessionVariable));
            }
            if (table.getId() != partitionCacheContext.tableId
                    || !Objects.equals(table.getPartitionMetaVersion(scan),
                    partitionCacheContext.partitionMetaVersion)) {
                partitionCaches.invalidate(key);
                return Optional.ofNullable(loadCache(key, table, scan, sessionVariable));
            }
        } catch (Throwable t) {
            LOG.warn("Failed to load cache for table {}, key {}.", table.getName(), key, t);
            partitionCaches.invalidate(key);
            return Optional.empty();
        }
        return Optional.of(partitionCacheContext.sortedPartitionRanges);
    }

    @VisibleForTesting
    public Cache<TableIdentifier, PartitionCacheContext> getPartitionCaches() {
        return partitionCaches;
    }

    private SortedPartitionRanges<?> loadCache(
            TableIdentifier key, SupportBinarySearchFilteringPartitions table, CatalogRelation scan,
            SessionVariable sessionVariable)
            throws RpcException {
        long now = System.currentTimeMillis();
        long partitionMetaLoadTime = table.getPartitionMetaLoadTimeMillis(scan);

        long cacheSortedPartitionIntervalSecond = sessionVariable.cacheSortedPartitionIntervalSecond;

        // if insert too frequently, we will skip sort partitions
        if (cacheSortedPartitionIntervalSecond >= 0
                && (now <= partitionMetaLoadTime
                    || (now - partitionMetaLoadTime) <= (cacheSortedPartitionIntervalSecond * 1000))) {
            return null;
        }

        Object version;
        Map<?, PartitionItem> unsortedMap;
        if (table instanceof OlapTable) {
            Pair<Object, Map<Long, PartitionItem>> snapshot =
                    ((OlapTable) table).getOriginPartitionsWithVersion(scan);
            version = snapshot.first;
            unsortedMap = snapshot.second;
        } else {
            version = table.getPartitionMetaVersion(scan);
            unsortedMap = table.getOriginPartitions(scan);
        }
        SortedPartitionRanges<?> sortedPartitionRanges = SortedPartitionRanges.build(unsortedMap);
        if (sortedPartitionRanges == null) {
            return null;
        }
        if (table instanceof OlapTable && !Objects.equals(version, table.getPartitionMetaVersion(scan))) {
            // Discard stale ranges so callers (such as DELETE without table read lock) fall back
            // to pruning against the current partition map instead of seeing retired partition IDs.
            return null;
        }
        PartitionCacheContext context = new PartitionCacheContext(
                table.getId(), version, sortedPartitionRanges);
        putCacheEntry(key, context);
        return sortedPartitionRanges;
    }

    private void putCacheEntry(TableIdentifier key, PartitionCacheContext context) {
        synchronized (lockFor(key)) {
            // Put primary entry BEFORE indexing so any invalidateTable(tableId) that observes key
            // in tableIdToKeys is guaranteed to see this put entry.
            partitionCaches.put(key, context);
            indexKeyLocked(key, context.tableId);
            // Guard against immediate eviction/invalidation (e.g. maximumSize=0 or concurrent drop).
            if (partitionCaches.getIfPresent(key) == null) {
                cleanupKeyLocked(key, context.tableId);
            }
        }
    }

    private void indexKeyLocked(TableIdentifier key, long tableId) {
        Long previousTableId = keyToTableId.put(key, tableId);
        tableIdToKeys.compute(tableId, (id, keys) -> {
            Set<TableIdentifier> target = keys != null ? keys : ConcurrentHashMap.newKeySet();
            target.add(key);
            return target;
        });
        if (previousTableId != null && previousTableId != tableId) {
            removeKeyFromTableIndex(key, previousTableId);
        }
    }

    private void onEntryRemoved(TableIdentifier key, PartitionCacheContext removedValue) {
        Long removedTableId = removedValue != null ? Long.valueOf(removedValue.tableId) : null;
        synchronized (lockFor(key)) {
            PartitionCacheContext current = partitionCaches.getIfPresent(key);
            if (current != null) {
                if (removedTableId != null && removedTableId.longValue() != current.tableId) {
                    removeKeyFromTableIndex(key, removedTableId);
                }
                return;
            }
            cleanupKeyLocked(key, removedTableId);
        }
    }

    private void cleanupKeyLocked(TableIdentifier key, Long removedTableId) {
        Long mappedTableId = keyToTableId.remove(key);
        if (mappedTableId != null) {
            removeKeyFromTableIndex(key, mappedTableId);
        }
        if (removedTableId != null && !removedTableId.equals(mappedTableId)) {
            removeKeyFromTableIndex(key, removedTableId);
        }
    }

    private void removeKeyFromTableIndex(TableIdentifier key, long tableId) {
        tableIdToKeys.computeIfPresent(tableId, (id, keys) -> {
            keys.remove(key);
            return keys.isEmpty() ? null : keys;
        });
    }

    private void reconcileIndexes() {
        for (TableIdentifier key : new ArrayList<>(keyToTableId.keySet())) {
            if (partitionCaches.getIfPresent(key) == null) {
                onEntryRemoved(key, null);
            }
        }
        for (Map.Entry<TableIdentifier, PartitionCacheContext> entry : partitionCaches.asMap().entrySet()) {
            TableIdentifier key = entry.getKey();
            PartitionCacheContext value = entry.getValue();
            if (value == null) {
                continue;
            }
            synchronized (lockFor(key)) {
                PartitionCacheContext current = partitionCaches.getIfPresent(key);
                if (current == null) {
                    cleanupKeyLocked(key, value.tableId);
                    continue;
                }
                indexKeyLocked(key, current.tableId);
            }
        }
    }

    /** Return how many keys are currently tracked in the secondary index for unit tests. */
    @VisibleForTesting
    public int trackedKeyCountForTest() {
        return keyToTableId.size();
    }

    private Cache<TableIdentifier, PartitionCacheContext> buildCaches(
            int sortedPartitionTableManageNum, int expireSortedPartitionTableInFeSecond) {
        Caffeine<TableIdentifier, PartitionCacheContext> cacheBuilder = Caffeine.newBuilder()
                // auto evict cache when jvm memory too low
                .softValues()
                .removalListener((TableIdentifier key, PartitionCacheContext value, RemovalCause cause) -> {
                    if (key != null && cause != RemovalCause.REPLACED) {
                        onEntryRemoved(key, value);
                    }
                });
        if (sortedPartitionTableManageNum > 0) {
            cacheBuilder = cacheBuilder.maximumSize(sortedPartitionTableManageNum);
        }
        if (expireSortedPartitionTableInFeSecond > 0) {
            cacheBuilder = cacheBuilder.expireAfterAccess(Duration.ofSeconds(expireSortedPartitionTableInFeSecond));
        }

        return cacheBuilder.build();
    }

    public static synchronized void updateConfig() {
        Env currentEnv = Env.getCurrentEnv();
        if (currentEnv == null) {
            return;
        }
        NereidsSortedPartitionsCacheManager cacheManager = currentEnv.getSortedPartitionsCacheManager();
        if (cacheManager == null) {
            return;
        }

        Cache<TableIdentifier, PartitionCacheContext> oldCaches = cacheManager.partitionCaches;
        Cache<TableIdentifier, PartitionCacheContext> caches = cacheManager.buildCaches(
                Config.cache_partition_meta_table_manage_num,
                Config.expire_cache_partition_meta_table_in_fe_second
        );
        Map<TableIdentifier, PartitionCacheContext> copied = new HashMap<>(oldCaches.asMap());
        caches.putAll(copied);
        cacheManager.partitionCaches = caches;
        // Drop any copied entry that was invalidated or replaced in oldCaches during the copy window.
        for (Map.Entry<TableIdentifier, PartitionCacheContext> entry : copied.entrySet()) {
            if (oldCaches.getIfPresent(entry.getKey()) != entry.getValue()) {
                caches.asMap().remove(entry.getKey(), entry.getValue());
            }
        }
        caches.cleanUp();
        cacheManager.reconcileIndexes();
    }

    @Data
    @AllArgsConstructor
    private static class TableIdentifier {
        public final String catalog;
        public final String db;
        public final String table;
    }

    private static class PartitionCacheContext {
        private final long tableId;
        private final Object partitionMetaVersion;
        private final SortedPartitionRanges sortedPartitionRanges;

        public PartitionCacheContext(
                long tableId, Object partitionMetaVersion, SortedPartitionRanges sortedPartitionRanges) {
            this.tableId = tableId;
            this.partitionMetaVersion
                    = Objects.requireNonNull(partitionMetaVersion, "partitionMetaVersion cannot be null");
            this.sortedPartitionRanges = sortedPartitionRanges;
        }

        @Override
        public String toString() {
            return "PartitionCacheContext(tableId="
                    + tableId + ", tableVersion=" + partitionMetaVersion
                    + ", partitionNum=" + sortedPartitionRanges.sortedPartitions.size() + ")";
        }
    }

    // NOTE: used in Config.cache_partition_meta_table_manage_num.callbackClassString and
    //       Config.expire_cache_partition_meta_table_in_fe_second.callbackClassString,
    //       don't remove it!
    public static class UpdateConfig extends DefaultConfHandler {
        @Override
        public void handle(Field field, String confVal) throws Exception {
            super.handle(field, confVal);
            NereidsSortedPartitionsCacheManager.updateConfig();
        }
    }
}
