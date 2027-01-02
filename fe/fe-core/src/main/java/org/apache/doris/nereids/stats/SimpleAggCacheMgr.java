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

package org.apache.doris.nereids.stats;

import org.apache.doris.analysis.UserIdentity;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.PartitionInfo;
import org.apache.doris.catalog.PartitionItem;
import org.apache.doris.catalog.PartitionKey;
import org.apache.doris.catalog.PartitionType;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.catalog.Type;
import org.apache.doris.cloud.qe.ComputeGroupException;
import org.apache.doris.common.Config;
import org.apache.doris.common.FeConstants;
import org.apache.doris.common.ThreadPoolManager;
import org.apache.doris.qe.AutoCloseConnectContext;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.SessionVariable;
import org.apache.doris.qe.StmtExecutor;
import org.apache.doris.statistics.repository.ResultRow;
import org.apache.doris.statistics.util.StatisticsUtil;

import com.github.benmanes.caffeine.cache.AsyncCacheLoader;
import com.github.benmanes.caffeine.cache.AsyncLoadingCache;
import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.Range;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.checkerframework.checker.nullness.qual.NonNull;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;
import java.util.stream.Collectors;

/**
 * Async cache that stores exact MIN/MAX/COUNT values for OlapTable,
 * used by {@code RewriteSimpleAggToConstantRule} to replace simple
 * aggregations with constant values.
 *
 * <p>MIN/MAX values are obtained by executing
 * {@code SELECT min(col), max(col) FROM table}, and COUNT values by
 * {@code SELECT count(*) FROM table}, both as internal SQL queries
 * inside FE. If the column is the partition key of a single-column RANGE partitioned table,
 * only the first and last partitions are queried when both of them hold non-NULL values.
 * Results are cached with a version stamp derived from
 * {@code OlapTable.getVisibleVersionTime()}.
 * When a caller provides a versionTime newer than the cached versionTime,
 * the stale entry is evicted and a background reload is triggered.
 *
 * <p>Cache validation uses a two-level check driven by {@code versionTime}:
 * <ol>
 *   <li>If times differ: the table has definitely changed — evict immediately,
 *       without calling {@code getVisibleVersion()} (which may involve an RPC in cloud mode).</li>
 *   <li>If times match: call {@code getVisibleVersion()} once to compare versions,
 *       guarding against the rare case of two writes completing within the same millisecond.</li>
 * </ol>
 *
 * <p>Only numeric and date/datetime columns are cached for MIN/MAX;
 * aggregated columns are skipped.
 */
public class SimpleAggCacheMgr {

    // ======================== Public inner types ========================

    /**
     * Holds exact min and max values for a column as strings.
     */
    public static class ColumnMinMax {
        private final String minValue;
        private final String maxValue;

        public ColumnMinMax(String minValue, String maxValue) {
            this.minValue = minValue;
            this.maxValue = maxValue;
        }

        public String minValue() {
            return minValue;
        }

        public String maxValue() {
            return maxValue;
        }
    }

    /**
     * Cache key identifying a column by its table ID and column name.
     */
    public static final class ColumnMinMaxKey {
        private final long tableId;
        private final String columnName;

        public ColumnMinMaxKey(long tableId, String columnName) {
            this.tableId = tableId;
            this.columnName = columnName;
        }

        public long getTableId() {
            return tableId;
        }

        public String getColumnName() {
            return columnName;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (!(o instanceof ColumnMinMaxKey)) {
                return false;
            }
            ColumnMinMaxKey that = (ColumnMinMaxKey) o;
            return tableId == that.tableId && columnName.equalsIgnoreCase(that.columnName);
        }

        @Override
        public int hashCode() {
            return Objects.hash(tableId, columnName.toLowerCase());
        }

        @Override
        public String toString() {
            return "ColumnMinMaxKey{tableId=" + tableId + ", column=" + columnName + "}";
        }
    }

    /**
     * The first and last partitions of a range partitioned table, ordered by their range.
     */
    @VisibleForTesting
    static final class OuterPartitions {
        private final List<Long> ids;
        private final List<String> names;
        // exclusive upper bound of the first partition
        private final String firstUpperBound;
        // inclusive lower bound of the last partition
        private final String lastLowerBound;

        OuterPartitions(List<Long> ids, List<String> names, String firstUpperBound, String lastLowerBound) {
            this.ids = ids;
            this.names = names;
            this.firstUpperBound = firstUpperBound;
            this.lastLowerBound = lastLowerBound;
        }

        List<String> names() {
            return names;
        }

        String firstUpperBound() {
            return firstUpperBound;
        }

        String lastLowerBound() {
            return lastLowerBound;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (!(o instanceof OuterPartitions)) {
                return false;
            }
            OuterPartitions that = (OuterPartitions) o;
            return ids.equals(that.ids) && names.equals(that.names)
                    && firstUpperBound.equals(that.firstUpperBound)
                    && lastLowerBound.equals(that.lastLowerBound);
        }

        @Override
        public int hashCode() {
            return Objects.hash(ids, names, firstUpperBound, lastLowerBound);
        }
    }

    private static class CacheValue {
        private final ColumnMinMax minMax;
        private final long version;
        private final long versionTime;
        // Strong reference keeps the weak-value revision cell alive in tableRevisions while cached.
        private final AtomicLong revisionCell;
        private final long revision;

        CacheValue(ColumnMinMax minMax, long version, long versionTime,
                AtomicLong revisionCell, long revision) {
            this.minMax = minMax;
            this.version = version;
            this.versionTime = versionTime;
            this.revisionCell = revisionCell;
            this.revision = revision;
        }

        ColumnMinMax minMax() {
            return minMax;
        }

        long version() {
            return version;
        }

        long versionTime() {
            return versionTime;
        }

        boolean isStale() {
            return revisionCell.get() != revision;
        }
    }

    /**
     * Cached row count with version stamp.
     */
    private static class RowCountValue {
        private final long rowCount;
        private final long version;
        private final long versionTime;
        private final AtomicLong revisionCell;
        private final long revision;

        RowCountValue(long rowCount, long version, long versionTime,
                AtomicLong revisionCell, long revision) {
            this.rowCount = rowCount;
            this.version = version;
            this.versionTime = versionTime;
            this.revisionCell = revisionCell;
            this.revision = revision;
        }

        long rowCount() {
            return rowCount;
        }

        long version() {
            return version;
        }

        long versionTime() {
            return versionTime;
        }

        boolean isStale() {
            return revisionCell.get() != revision;
        }
    }

    private static final Logger LOG = LogManager.getLogger(SimpleAggCacheMgr.class);

    private static volatile SimpleAggCacheMgr INSTANCE;
    private static volatile SimpleAggCacheMgr TEST_INSTANCE;

    private final AsyncLoadingCache<ColumnMinMaxKey, Optional<CacheValue>> cache;
    private final AsyncLoadingCache<Long, Optional<RowCountValue>> rowCountCache;
    // Per-table freshness fence for O(1) lock-scoped invalidation (e.g. Cloud restore replay
    // where table visibleVersion is pushed asynchronously). Weak values are automatically reclaimed
    // once no cached entry or in-flight loader references the cell.
    private final Cache<Long, AtomicLong> tableRevisions = Caffeine.newBuilder().weakValues().build();

    /**
     * Protected no-arg constructor for test subclassing.
     * Subclasses override {@link #getStats}, {@link #getRowCount}, etc.
     */
    protected SimpleAggCacheMgr() {
        this.cache = null;
        this.rowCountCache = null;
    }

    private SimpleAggCacheMgr(ExecutorService executor) {
        this.cache = Caffeine.newBuilder()
                .maximumSize(Config.stats_cache_size)
                .executor(executor)
                .buildAsync(new CacheLoader(this));
        this.rowCountCache = Caffeine.newBuilder()
                .maximumSize(Config.stats_cache_size)
                .executor(executor)
                .buildAsync(new RowCountLoader(this));
    }

    @VisibleForTesting
    public static SimpleAggCacheMgr createForTest(ExecutorService executor) {
        return new SimpleAggCacheMgr(executor);
    }

    private AtomicLong getOrCreateRevisionCell(long tableId) {
        return tableRevisions.get(tableId, id -> new AtomicLong());
    }

    @VisibleForTesting
    public void putStatsForTest(ColumnMinMaxKey key, ColumnMinMax minMax, long version, long versionTime) {
        AtomicLong cell = getOrCreateRevisionCell(key.getTableId());
        cache.put(key, CompletableFuture.completedFuture(
                Optional.of(new CacheValue(minMax, version, versionTime, cell, cell.get()))));
    }

    @VisibleForTesting
    public void putRowCountForTest(long tableId, long rowCount, long version, long versionTime) {
        AtomicLong cell = getOrCreateRevisionCell(tableId);
        rowCountCache.put(tableId, CompletableFuture.completedFuture(
                Optional.of(new RowCountValue(rowCount, version, versionTime, cell, cell.get()))));
    }

    @VisibleForTesting
    public boolean hasCachedStatsForTest(ColumnMinMaxKey key) {
        return cache != null && cache.asMap().containsKey(key);
    }

    @VisibleForTesting
    public boolean hasCachedRowCountForTest(long tableId) {
        return rowCountCache != null && rowCountCache.asMap().containsKey(tableId);
    }

    private static SimpleAggCacheMgr getInstance() {
        if (INSTANCE == null) {
            synchronized (SimpleAggCacheMgr.class) {
                if (INSTANCE == null) {
                    ExecutorService executor = ThreadPoolManager.newDaemonCacheThreadPool(
                            4, "simple-agg-cache-pool", true);
                    INSTANCE = new SimpleAggCacheMgr(executor);
                }
            }
        }
        return INSTANCE;
    }

    /**
     * Returns the singleton instance backed by async-loading cache,
     * or the test override if one has been set.
     */
    public static SimpleAggCacheMgr internalInstance() {
        SimpleAggCacheMgr test = TEST_INSTANCE;
        if (test != null) {
            return test;
        }
        return getInstance();
    }

    /**
     * Override used only in unit tests to inject a mock implementation.
     */
    @VisibleForTesting
    public static void setTestInstance(SimpleAggCacheMgr instance) {
        TEST_INSTANCE = instance;
    }

    /**
     * Reset the test override so that subsequent calls go back to the real cache.
     */
    @VisibleForTesting
    public static void clearTestInstance() {
        TEST_INSTANCE = null;
    }

    /**
     * Get the cached min/max for a column.
     *
     * <p>Cache validation uses a two-level check driven by {@code versionTime}:
     * <ol>
     *   <li>If {@code cachedVersionTime != callerVersionTime}: times differ, the table has
     *       definitely been modified — evict immediately. {@code versionSupplier} is
     *       <em>never</em> called, saving a potentially expensive RPC in cloud mode.</li>
     *   <li>If {@code cachedVersionTime == callerVersionTime}: times match, but two writes
     *       in the same millisecond could produce the same time with different versions.
     *       {@code versionSupplier} is called exactly once to confirm {@code version} equality.</li>
     * </ol>
     *
     * @param key               cache key (tableId + columnName)
     * @param callerVersionTime the caller's current {@code table.getVisibleVersionTime()} (cheap, always local)
     * @param versionSupplier   lazy supplier for {@code table.getVisibleVersion()}; called only when
     *                          {@code versionTime} values are equal. Returns -1 on RPC failure,
     *                          in which case the method returns empty conservatively.
     */
    public Optional<ColumnMinMax> getStats(ColumnMinMaxKey key, long callerVersionTime,
            LongSupplier versionSupplier) {
        CompletableFuture<Optional<CacheValue>> future = cache.get(key);
        if (future.isDone()) {
            try {
                Optional<CacheValue> cacheValue = future.get();
                if (cacheValue.isPresent()) {
                    CacheValue value = cacheValue.get();
                    if (!value.isStale() && value.versionTime() == callerVersionTime) {
                        // Times match — verify version to guard against two writes in the same ms.
                        // versionSupplier may be an RPC in cloud mode; it is only invoked here.
                        long callerVersion = versionSupplier.getAsLong();
                        if (callerVersion < 0) {
                            // RPC failed: cannot verify version — return empty conservatively.
                            // Do not invalidate: keep the existing entry so it can be reused once the RPC recovers.
                            return Optional.empty();
                        }
                        if (value.version() == callerVersion && !value.isStale()) {
                            return Optional.of(value.minMax());
                        }
                        // Same time but different version: two writes in the same ms — stale.
                    }
                    // Times differ or table revision advanced → definitely stale; skip the version RPC entirely.
                }
                // Either empty (load failed) or stale — evict only this future so a concurrent fresh load survives.
                cache.asMap().remove(key, future);
            } catch (Exception e) {
                LOG.warn("Failed to get MinMax for column: {}, versionTime: {}", key, callerVersionTime, e);
                cache.asMap().remove(key, future);
            }
        }
        return Optional.empty();
    }

    /**
     * Evict the cached stats for a column, if present. Used when we know the data has changed
     */
    public void removeStats(ColumnMinMaxKey key) {
        cache.synchronous().invalidate(key);
    }

    /**
     * O(1) freshness fence safe to run under {@code olapTable.writeLock()}: advances the table's
     * aggregate revision so cached MIN/MAX and COUNT entries (and in-flight loads) are rejected
     * immediately even when the Cloud visible version has not been pushed yet, and evicts the
     * table's row-count entry in O(1).
     */
    public void invalidateTableRevision(long tableId) {
        AtomicLong cell = tableRevisions.getIfPresent(tableId);
        if (cell != null) {
            cell.incrementAndGet();
        }
        if (rowCountCache != null) {
            rowCountCache.synchronous().invalidate(tableId);
        }
    }

    /**
     * Evict all cached simple aggregate values for a table.
     */
    public void invalidateTable(long tableId) {
        invalidateTableRevision(tableId);
        if (cache != null) {
            cache.synchronous().asMap().keySet().removeIf(key -> key.getTableId() == tableId);
        }
    }

    /** Single-pass eviction for a batch of modified tables. */
    public void invalidateTables(Set<Long> tableIds) {
        if (tableIds == null || tableIds.isEmpty()) {
            return;
        }
        for (Long tableId : tableIds) {
            invalidateTableRevision(tableId);
        }
        sweepTables(tableIds);
    }

    /**
     * Single-pass cleanup of stale simple-aggregate entries for tables whose revisions were already
     * advanced under lock via {@link #invalidateTableRevision(long)}. Fresh entries loaded after
     * the revision bump are preserved.
     */
    public void sweepTables(Set<Long> tableIds) {
        if (tableIds == null || tableIds.isEmpty()) {
            return;
        }
        if (rowCountCache != null) {
            for (Long tableId : tableIds) {
                CompletableFuture<Optional<RowCountValue>> future = rowCountCache.asMap().get(tableId);
                if (future != null && isStaleRowCountFuture(future)) {
                    rowCountCache.asMap().remove(tableId, future);
                }
            }
        }
        if (cache != null) {
            for (Map.Entry<ColumnMinMaxKey, CompletableFuture<Optional<CacheValue>>> entry
                    : cache.asMap().entrySet()) {
                if (tableIds.contains(entry.getKey().getTableId()) && isStaleMinMaxFuture(entry.getValue())) {
                    cache.asMap().remove(entry.getKey(), entry.getValue());
                }
            }
        }
    }

    private static boolean isStaleMinMaxFuture(CompletableFuture<Optional<CacheValue>> future) {
        if (!future.isDone()) {
            return false;
        }
        if (future.isCompletedExceptionally()) {
            return true;
        }
        Optional<CacheValue> value = future.getNow(Optional.empty());
        return !value.isPresent() || value.get().isStale();
    }

    private static boolean isStaleRowCountFuture(CompletableFuture<Optional<RowCountValue>> future) {
        if (!future.isDone()) {
            return false;
        }
        if (future.isCompletedExceptionally()) {
            return true;
        }
        Optional<RowCountValue> value = future.getNow(Optional.empty());
        return !value.isPresent() || value.get().isStale();
    }

    /**
     * Get the cached row count for a table.
     *
     * <p>Cache validation uses a two-level check driven by {@code versionTime}:
     * <ol>
     *   <li>If {@code cachedVersionTime != callerVersionTime}: times differ, the table has
     *       definitely been modified — evict immediately. {@code versionSupplier} is
     *       <em>never</em> called, saving a potentially expensive RPC in cloud mode.</li>
     *   <li>If {@code cachedVersionTime == callerVersionTime}: times match, but two writes
     *       in the same millisecond could produce the same time with different versions.
     *       {@code versionSupplier} is called exactly once to confirm {@code version} equality.</li>
     * </ol>
     *
     * @param tableId           the table id
     * @param callerVersionTime the caller's current {@code table.getVisibleVersionTime()} (cheap, always local)
     * @param versionSupplier   lazy supplier for {@code table.getVisibleVersion()}; called only when
     *                          {@code versionTime} values are equal. Returns -1 on RPC failure,
     *                          in which case the method returns empty conservatively.
     */
    public OptionalLong getRowCount(long tableId, long callerVersionTime, LongSupplier versionSupplier) {
        CompletableFuture<Optional<RowCountValue>> future = rowCountCache.get(tableId);
        if (future.isDone()) {
            try {
                Optional<RowCountValue> cached = future.get();
                if (cached.isPresent()) {
                    RowCountValue value = cached.get();
                    if (!value.isStale() && value.versionTime() == callerVersionTime) {
                        // Times match — verify version to guard against two writes in the same ms.
                        long callerVersion = versionSupplier.getAsLong();
                        if (callerVersion < 0) {
                            // RPC failed: cannot verify version — return empty conservatively.
                            // Do not invalidate: keep the existing entry so it can be reused once the RPC recovers.
                            return OptionalLong.empty();
                        }
                        if (value.version() == callerVersion && !value.isStale()) {
                            return OptionalLong.of(value.rowCount());
                        }
                        // Same time but different version: two writes in the same ms — stale.
                    }
                    // Times differ or table revision advanced → definitely stale; skip the version RPC entirely.
                }
                // Either empty (load failed) or stale — evict only this future so a concurrent fresh load survives.
                rowCountCache.asMap().remove(tableId, future);
            } catch (Exception e) {
                LOG.warn("Failed to get row count for table: {}, versionTime: {}", tableId, callerVersionTime, e);
                rowCountCache.asMap().remove(tableId, future);
            }
        }
        return OptionalLong.empty();
    }

    /**
     * Generate the internal SQL for fetching exact min/max values.
     */
    @VisibleForTesting
    public static String genMinMaxSql(List<String> qualifiers, String columnName) {
        // qualifiers: [catalogName, dbName, tableName]
        String quotedCol = "`" + StatisticsUtil.escapeColumnName(columnName) + "`";
        String fullTable = "`" + qualifiers.get(0) + "`.`"
                + qualifiers.get(1) + "`.`"
                + qualifiers.get(2) + "`";
        return "SELECT min(" + quotedCol + "), max(" + quotedCol + ") FROM " + fullTable;
    }

    /**
     * Returns the first and last partitions if MIN/MAX of the column can be answered from them alone.
     * That requires single-column RANGE partitioning on this column, an integer or date/datetime type,
     * and at least three partitions.
     */
    @VisibleForTesting
    static Optional<OuterPartitions> findOuterPartitions(OlapTable table, Column column) {
        Type type = column.getType();
        boolean isDate = type.isDate() || type.isDateV2() || type.isDatetime() || type.isDatetimeV2();
        if (!type.isFixedPointType() && !isDate) {
            return Optional.empty();
        }
        table.readLock();
        try {
            PartitionInfo partitionInfo = table.getPartitionInfo();
            if (partitionInfo.getType() != PartitionType.RANGE) {
                return Optional.empty();
            }
            List<Column> partitionColumns = partitionInfo.getPartitionColumns();
            if (partitionColumns.size() != 1
                    || !partitionColumns.get(0).getName().equalsIgnoreCase(column.getName())) {
                return Optional.empty();
            }
            // Temporary partitions are not visible to queries.
            Map<Long, PartitionItem> items = partitionInfo.getIdToItem(false);
            if (items.size() < 3) {
                return Optional.empty();
            }
            Map.Entry<Long, PartitionItem> first = null;
            Map.Entry<Long, PartitionItem> last = null;
            for (Map.Entry<Long, PartitionItem> entry : items.entrySet()) {
                if (first == null || lowerBound(entry.getValue()).compareTo(lowerBound(first.getValue())) < 0) {
                    first = entry;
                }
                if (last == null || lowerBound(entry.getValue()).compareTo(lowerBound(last.getValue())) > 0) {
                    last = entry;
                }
            }
            Range<PartitionKey> firstRange = first.getValue().getItems();
            return Optional.of(new OuterPartitions(
                    ImmutableList.of(first.getKey(), last.getKey()),
                    ImmutableList.of(table.getPartition(first.getKey().longValue()).getName(),
                            table.getPartition(last.getKey().longValue()).getName()),
                    firstRange.upperEndpoint().getKeys().get(0).getStringValue(),
                    lowerBound(last.getValue()).getKeys().get(0).getStringValue()));
        } finally {
            table.readUnlock();
        }
    }

    private static PartitionKey lowerBound(PartitionItem item) {
        Range<PartitionKey> range = item.getItems();
        return range.lowerEndpoint();
    }

    /**
     * Generate the internal SQL which reads min/max from the first and last partitions only.
     * The HAVING clause returns no row unless the min lies in the first partition and the max lies
     * in the last one, which means both of them hold visible non-NULL values.
     */
    @VisibleForTesting
    static String genOuterPartitionsMinMaxSql(List<String> qualifiers, Column column, OuterPartitions outer) {
        String quotedCol = "`" + StatisticsUtil.escapeColumnName(column.getName()) + "`";
        String partitions = outer.names().stream()
                .map(name -> "`" + StatisticsUtil.escapeColumnName(name) + "`")
                .collect(Collectors.joining(", "));
        // Date literals must be quoted. Integers stay bare so they are compared as integers.
        String quote = column.getType().isFixedPointType() ? "" : "'";
        return genMinMaxSql(qualifiers, column.getName())
                + " PARTITION (" + partitions + ")"
                + " HAVING min(" + quotedCol + ") < " + quote + outer.firstUpperBound() + quote
                + " AND max(" + quotedCol + ") >= " + quote + outer.lastLowerBound() + quote;
    }

    /**
     * Generate the internal SQL for fetching exact row count.
     */
    @VisibleForTesting
    public static String genCountSql(List<String> qualifiers) {
        String fullTable = "`" + qualifiers.get(0) + "`.`"
                + qualifiers.get(1) + "`.`"
                + qualifiers.get(2) + "`";
        return "SELECT count(*) FROM " + fullTable;
    }

    /**
     * Builds the session that the internal SQL of this cache runs on.
     *
     * <p>Deliberately not {@code StatisticsUtil.buildConnectContext()}: that one is shaped for
     * statistics collection, which only needs an approximate MIN/MAX and therefore turns on
     * {@code force_pushdown_zonemap_minmax}. With that on, the BE answers a pushed-down MIN/MAX from
     * the segment zone maps even when a delete predicate removed rows, and a zone map still covers
     * what that predicate filters out. The cache would then store a deleted row's bound as the exact
     * value and hand it to {@code RewriteSimpleAggToConstantRule}.
     *
     * <p>So this builder starts from a default {@link SessionVariable} and sets only what the query
     * itself needs. Nothing here may trade accuracy for speed.
     */
    private static AutoCloseConnectContext buildConnectContext() {
        ConnectContext connectContext = new ConnectContext();
        connectContext.getState().setInternal(true);
        connectContext.setEnv(Env.getCurrentEnv());
        connectContext.setCurrentUserIdentity(UserIdentity.ADMIN);
        connectContext.setStartTime();
        // The internal SQL names its table fully qualified; this only gives the context a database.
        connectContext.setDatabase(FeConstants.INTERNAL_DB_NAME);
        SessionVariable sessionVariable = connectContext.getSessionVariable();
        // A load is one aggregate over one table, so a single pipeline task is enough.
        sessionVariable.parallelPipelineTaskNum = 1;
        // Disable our own rule to prevent infinite recursion:
        // this internal SQL goes through Nereids and would otherwise trigger
        // RewriteSimpleAggToConstantRule again.
        sessionVariable.setDisableNereidsRules("REWRITE_SIMPLE_AGG_TO_CONSTANT");
        // Statistics collection turns this on to accept approximate bounds. This cache promises
        // exact ones, so a delete predicate has to keep MIN/MAX off the zone maps. COUNT keeps the
        // BE's delete-predicate guard whether the switch is on or off.
        sessionVariable.forcePushDownZonemapMinMax = false;
        // The cache exists to answer from the table's current visible version. A result cache keyed
        // on a session-variable signature must neither answer this query nor be filled by it.
        sessionVariable.enableSqlCache = false;
        sessionVariable.enableQueryCache = false;
        // Read the base table: a materialized view answers from its own snapshot.
        sessionVariable.enableMaterializedViewRewrite = false;
        // A background scan of a whole column must not evict the pages user queries are reading, and
        // this query's result outlives a user query by far once it is cached in FE, so it reads
        // storage directly instead of through a block cache. disableFileCache only takes effect in
        // cloud mode; elsewhere the block file cache is off regardless.
        sessionVariable.enablePageCache = false;
        sessionVariable.disableFileCache = true;
        if (Config.isCloudMode()) {
            try {
                connectContext.getCloudCluster();
            } catch (ComputeGroupException e) {
                // Best effort, the way statistics collection treats it: the planner resolves the
                // compute group again if this fails, and a load that cannot run costs the rewrite
                // rather than correctness.
                LOG.warn("failed to resolve the compute group of an internal min/max query", e);
            }
        }
        return new AutoCloseConnectContext(connectContext);
    }

    /**
     * Async cache loader that issues internal SQL queries to compute exact min/max.
     */
    protected static final class CacheLoader
            implements AsyncCacheLoader<ColumnMinMaxKey, Optional<CacheValue>> {
        private final SimpleAggCacheMgr owner;

        CacheLoader(SimpleAggCacheMgr owner) {
            this.owner = owner;
        }

        @Override
        public @NonNull CompletableFuture<Optional<CacheValue>> asyncLoad(
                @NonNull ColumnMinMaxKey key, @NonNull Executor executor) {
            return CompletableFuture.supplyAsync(() -> {
                try {
                    return doLoad(key);
                } catch (Exception e) {
                    LOG.warn("Failed to load MinMax for column: {}", key, e);
                    return Optional.empty();
                }
            }, executor);
        }

        private Optional<CacheValue> doLoad(ColumnMinMaxKey key) throws Exception {
            AtomicLong revisionCell = owner.getOrCreateRevisionCell(key.getTableId());
            long revisionBefore = revisionCell.get();

            // Look up the table by its ID
            TableIf tableIf = Env.getCurrentInternalCatalog().getTableByTableId(key.getTableId());
            if (!(tableIf instanceof OlapTable)) {
                return Optional.empty();
            }
            OlapTable olapTable = (OlapTable) tableIf;

            // Validate column exists and is eligible
            Column column = olapTable.getColumn(key.getColumnName());
            if (column == null) {
                return Optional.empty();
            }
            if (!column.getType().isNumericType() && !column.getType().isDateType()) {
                return Optional.empty();
            }
            if (column.isAggregated()) {
                return Optional.empty();
            }

            // Capture version and versionTime before the query.
            // Both are needed: versionTime (cheap) catches writes that cross a millisecond boundary;
            // version (may be RPC in cloud mode) is the ground truth for same-millisecond writes.
            long versionBefore = olapTable.getVisibleVersion();
            long versionTimeBefore = olapTable.getVisibleVersionTime();

            // Build and execute internal SQL
            List<String> qualifiers = olapTable.getFullQualifiers();

            // Try the first and last partitions before scanning the whole table.
            Optional<OuterPartitions> outer = findOuterPartitions(olapTable, column);
            List<ResultRow> rows = null;
            if (outer.isPresent()) {
                try {
                    rows = executeQuery(genOuterPartitionsMinMaxSql(qualifiers, column, outer.get()));
                } catch (Exception e) {
                    // For example, a partition was dropped after it was chosen.
                    LOG.warn("Failed to probe outer partitions for column: {}", key, e);
                }
            }
            boolean fromOuterPartitions = rows != null && !rows.isEmpty();
            if (!fromOuterPartitions) {
                rows = executeQuery(genMinMaxSql(qualifiers, column.getName()));
            }
            if (rows == null || rows.isEmpty()) {
                return Optional.empty();
            }
            ResultRow row = rows.get(0);
            String minVal = row.get(0);
            String maxVal = row.get(1);
            if (minVal == null || maxVal == null) {
                return Optional.empty();
            }
            // Fast check: if versionTime changed, a write definitely occurred during the query.
            long versionTimeAfter = olapTable.getVisibleVersionTime();
            if (versionTimeAfter != versionTimeBefore) {
                return Optional.empty();
            }
            // Definitive check: compare version before and after the query.
            // A same-millisecond write would not be caught by versionTime alone but shows up here.
            long versionAfter = olapTable.getVisibleVersion();
            if (versionAfter != versionBefore) {
                return Optional.empty();
            }
            if (revisionCell.get() != revisionBefore) {
                return Optional.empty();
            }
            // The first or last partition must not have changed while it was being queried.
            if (fromOuterPartitions && !outer.equals(findOuterPartitions(olapTable, column))) {
                return Optional.empty();
            }
            return Optional.of(new CacheValue(
                    new ColumnMinMax(minVal, maxVal), versionAfter, versionTimeBefore, revisionCell, revisionBefore));
        }

        private List<ResultRow> executeQuery(String sql) throws Exception {
            try (AutoCloseConnectContext r = buildConnectContext()) {
                StmtExecutor stmtExecutor = new StmtExecutor(r.connectContext, sql);
                return stmtExecutor.executeInternalQuery();
            }
        }
    }

    /**
     * Async cache loader that issues {@code SELECT count(*) FROM table}
     * to compute exact row counts.
     */
    protected static final class RowCountLoader
            implements AsyncCacheLoader<Long, Optional<RowCountValue>> {
        private final SimpleAggCacheMgr owner;

        RowCountLoader(SimpleAggCacheMgr owner) {
            this.owner = owner;
        }

        @Override
        public @NonNull CompletableFuture<Optional<RowCountValue>> asyncLoad(
                @NonNull Long tableId, @NonNull Executor executor) {
            return CompletableFuture.supplyAsync(() -> {
                try {
                    return doLoad(tableId);
                } catch (Exception e) {
                    LOG.warn("Failed to load row count for table: {}", tableId, e);
                    return Optional.empty();
                }
            }, executor);
        }

        private Optional<RowCountValue> doLoad(Long tableId) throws Exception {
            AtomicLong revisionCell = owner.getOrCreateRevisionCell(tableId);
            long revisionBefore = revisionCell.get();

            TableIf tableIf = Env.getCurrentInternalCatalog().getTableByTableId(tableId);
            if (!(tableIf instanceof OlapTable)) {
                return Optional.empty();
            }
            OlapTable olapTable = (OlapTable) tableIf;

            // Capture version and versionTime before the query.
            long versionBefore = olapTable.getVisibleVersion();
            long versionTimeBefore = olapTable.getVisibleVersionTime();

            List<String> qualifiers = olapTable.getFullQualifiers();
            String sql = genCountSql(qualifiers);

            List<ResultRow> rows;
            try (AutoCloseConnectContext r = buildConnectContext()) {
                StmtExecutor stmtExecutor = new StmtExecutor(r.connectContext, sql);
                rows = stmtExecutor.executeInternalQuery();
            }
            if (rows == null || rows.isEmpty()) {
                return Optional.empty();
            }
            String countStr = rows.get(0).get(0);
            if (countStr == null) {
                return Optional.empty();
            }
            long count = Long.parseLong(countStr);
            // Fast check: if versionTime changed, a write definitely occurred during the query.
            long versionTimeAfter = olapTable.getVisibleVersionTime();
            if (versionTimeAfter != versionTimeBefore) {
                return Optional.empty();
            }
            // Definitive check: compare version before and after the query.
            // A same-millisecond write would not be caught by versionTime alone but shows up here.
            long versionAfter = olapTable.getVisibleVersion();
            if (versionAfter != versionBefore) {
                return Optional.empty();
            }
            if (revisionCell.get() != revisionBefore) {
                return Optional.empty();
            }
            return Optional.of(new RowCountValue(count, versionAfter, versionTimeBefore, revisionCell, revisionBefore));
        }
    }
}
