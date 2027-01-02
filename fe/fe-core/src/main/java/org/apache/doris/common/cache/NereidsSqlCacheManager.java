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

import org.apache.doris.analysis.UserIdentity;
import org.apache.doris.authorization.DataMaskSpec;
import org.apache.doris.authorization.RowFilterSpec;
import org.apache.doris.catalog.DatabaseIf;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.MTMV;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Partition;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.catalog.TableIf.TableType;
import org.apache.doris.catalog.View;
import org.apache.doris.common.Config;
import org.apache.doris.common.ConfigBase.DefaultConfHandler;
import org.apache.doris.common.Pair;
import org.apache.doris.common.Status;
import org.apache.doris.common.util.DebugUtil;
import org.apache.doris.connector.spi.mvcc.ConnectorSqlCacheVersion;
import org.apache.doris.datasource.CatalogIf;
import org.apache.doris.datasource.CatalogMgr;
import org.apache.doris.datasource.mvcc.MvccReadSelector;
import org.apache.doris.datasource.mvcc.MvccSnapshot;
import org.apache.doris.mtmv.MTMVRelatedTableIf;
import org.apache.doris.nereids.CascadesContext;
import org.apache.doris.nereids.SqlCacheContext;
import org.apache.doris.nereids.SqlCacheContext.CacheKeyType;
import org.apache.doris.nereids.SqlCacheContext.FullColumnName;
import org.apache.doris.nereids.SqlCacheContext.FullTableName;
import org.apache.doris.nereids.SqlCacheContext.ScanTable;
import org.apache.doris.nereids.SqlCacheContext.TableReference;
import org.apache.doris.nereids.SqlCacheContext.TableVersion;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.analyzer.UnboundVariable;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.properties.PhysicalProperties;
import org.apache.doris.nereids.rules.analysis.ExpressionAnalyzer;
import org.apache.doris.nereids.rules.analysis.UserAuthentication;
import org.apache.doris.nereids.rules.expression.ExpressionRewriteContext;
import org.apache.doris.nereids.rules.expression.rules.FoldConstantRuleOnFE;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.Variable;
import org.apache.doris.nereids.trees.expressions.functions.ExpressionTrait;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.RelationId;
import org.apache.doris.nereids.trees.plans.logical.LogicalEmptyRelation;
import org.apache.doris.nereids.trees.plans.logical.LogicalSqlCache;
import org.apache.doris.nereids.util.Utils;
import org.apache.doris.proto.InternalService;
import org.apache.doris.proto.Types.PUniqueId;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.ResultSet;
import org.apache.doris.qe.SessionVariable;
import org.apache.doris.qe.StmtExecutor;
import org.apache.doris.qe.cache.CacheAnalyzer;
import org.apache.doris.qe.cache.SqlCache;
import org.apache.doris.qe.cache.SqlCacheVersionProvider;
import org.apache.doris.rpc.RpcException;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.Policy;
import com.github.benmanes.caffeine.cache.RemovalCause;
import com.github.benmanes.caffeine.cache.stats.CacheStats;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.Lists;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.lang.reflect.Field;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.stream.Stream;

/**
 * NereidsSqlCacheManager
 */
public class NereidsSqlCacheManager {
    private static final Logger LOG = LogManager.getLogger(NereidsSqlCacheManager.class);
    private static final int KEY_LOCK_STRIPES = 64;
    // key: <ctl.db>:<user>:<sql>
    // value: SqlCacheContext
    private volatile Cache<String, SqlCacheContext> sqlCaches;
    private final Cache<String, SqlCacheContext> indexedSqlCachesView = new IndexedSqlCacheView();
    private final SqlCacheMetadataVersions metadataVersions = new SqlCacheMetadataVersions();
    // Inverted indexes from tableId / table-or-view name -> cached SQL keys so invalidateAboutTable()
    // touches only queries referencing the changed table rather than scanning all cached queries.
    private final ConcurrentHashMap<Long, Set<String>> tableIdToSqlKeys = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<FullTableName, Set<String>> nameToSqlKeys = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, EntryDependencies> keyDependencies = new ConcurrentHashMap<>();
    // Striped reentrant locks serialize each key's primary put with its removal cleanup
    // (lock order: keyLock -> tableIdToSqlKeys / nameToSqlKeys).
    private final Object[] keyLocks = createKeyLocks();

    public NereidsSqlCacheManager() {
        sqlCaches = buildSqlCaches(
                Config.sql_cache_manage_num,
                Config.expire_sql_cache_in_fe_second
        );
    }

    private static Object[] createKeyLocks() {
        Object[] locks = new Object[KEY_LOCK_STRIPES];
        for (int i = 0; i < locks.length; i++) {
            locks[i] = new Object();
        }
        return locks;
    }

    private Object lockFor(String key) {
        return keyLocks[key.hashCode() & (KEY_LOCK_STRIPES - 1)];
    }

    public SqlCacheMetadataVersions.Snapshot newMetadataSnapshot() {
        return metadataVersions.snapshot();
    }

    @VisibleForTesting
    public Cache<String, SqlCacheContext> getSqlCaches() {
        return indexedSqlCachesView;
    }

    /** Return how many SQL cache keys are currently tracked in the reverse index for unit tests. */
    @VisibleForTesting
    public int trackedKeyCountForTest() {
        return keyDependencies.size();
    }

    public void invalidateAboutTable(TableIf tableIf) {
        FullTableName invalidateTableName = null;
        DatabaseIf database = tableIf.getDatabase();
        if (database != null) {
            CatalogIf catalog = database.getCatalog();
            if (catalog != null) {
                invalidateTableName = new FullTableName(
                        database.getCatalog().getName(), database.getFullName(), tableIf.getName()
                );
            }
        }

        invalidateAboutTable(tableIf.getId(), invalidateTableName);
    }

    /** Also accepts the identity of a table that has already been dropped or renamed. */
    public void invalidateAboutTable(long tableId, FullTableName invalidateTableName) {
        metadataVersions.invalidateTable(tableId, invalidateTableName);
        invalidateIndexedTableKeys(tableId, invalidateTableName);
    }

    private void invalidateIndexedTableKeys(long tableId, FullTableName invalidateTableName) {
        Set<String> candidateKeys = new LinkedHashSet<>();
        if (tableId != -1L) {
            Set<String> keys = tableIdToSqlKeys.remove(tableId);
            if (keys != null) {
                candidateKeys.addAll(keys);
            }
        }
        if (invalidateTableName != null) {
            Set<String> keys = nameToSqlKeys.remove(invalidateTableName);
            if (keys != null) {
                candidateKeys.addAll(keys);
            }
        }
        for (String key : candidateKeys) {
            SqlCacheContext current = sqlCaches.getIfPresent(key);
            if (current != null && (matchesTable(current, tableId, invalidateTableName)
                    || !current.metadataVersionsMatch())) {
                sqlCaches.asMap().remove(key, current);
            }
        }
    }

    /** Advance only the O(1) database metadata revision cell without sweeping cached entries. */
    public void invalidateMetadataVersionsAboutDatabase(String catalog, String db) {
        metadataVersions.invalidateNamespace(catalog, db);
    }

    /** Evict obsolete cached entries referencing {@code tableId} or {@code oldName} without advancing revisions. */
    public void sweepEntriesAboutTable(long tableId, FullTableName oldName) {
        invalidateEntries(context -> matchesTable(context, tableId, oldName) && !context.metadataVersionsMatch());
    }

    /** Single-pass eviction of obsolete cached entries for a batch of tables/views whose revisions were advanced. */
    public void sweepEntriesAboutTables(Set<Long> tableIds, Set<FullTableName> tableNames) {
        if ((tableIds == null || tableIds.isEmpty()) && (tableNames == null || tableNames.isEmpty())) {
            return;
        }
        invalidateEntries(context -> (context.getUsedTables().entrySet().stream()
                .anyMatch(entry -> (tableIds != null && tableIds.contains(entry.getValue().id))
                        || (tableNames != null && tableNames.contains(entry.getKey().tableName)))
                || (tableNames != null && context.getUsedViews().keySet().stream().anyMatch(tableNames::contains)))
                && !context.metadataVersionsMatch());
    }

    /** Evict obsolete cached entries referencing {@code (catalog, db)} without advancing metadata revisions again. */
    public void sweepEntriesAboutDatabase(String catalog, String db) {
        invalidateEntries(context -> matchesNamespace(context, catalog, db) && !context.metadataVersionsMatch());
    }

    /** Single-pass eviction of obsolete cached entries for multiple databases in one catalog. */
    public void sweepEntriesAboutDatabases(String catalog, Set<String> dbs) {
        if (dbs == null || dbs.isEmpty()) {
            return;
        }
        invalidateEntries(context -> Stream.concat(
                        context.getUsedTables().keySet().stream().map(reference -> reference.tableName),
                        context.getUsedViews().keySet().stream())
                .anyMatch(name -> name.catalog.equals(catalog) && dbs.contains(name.db))
                && !context.metadataVersionsMatch());
    }

    /**
     * Invalidate warmed entries and existing revision cells for a table without bumping the
     * FE-wide {@code changes} counter. Callers must only use this when a per-table data version
     * already fences late-binding queries on the affected table.
     */
    public void invalidateAboutTableWithoutGlobalFence(long tableId, FullTableName invalidateTableName) {
        metadataVersions.invalidateExistingTable(tableId, invalidateTableName);
        invalidateEntries(context -> context.getUsedTables().entrySet().stream()
                .anyMatch(entry -> entry.getValue().id == tableId
                        || entry.getKey().tableName.equals(invalidateTableName))
                || context.getUsedViews().containsKey(invalidateTableName));
    }

    /** O(1) metadata-revision update safe to run under table write locks before batched eviction. */
    public void invalidateMetadataVersionsAboutTable(long tableId, FullTableName invalidateTableName) {
        metadataVersions.invalidateTable(tableId, invalidateTableName);
    }

    /** Single-pass eager eviction for a batch of tables whose revisions were already advanced. */
    public void evictEntriesAboutTables(Set<Long> tableIds, Set<FullTableName> tableNames) {
        if ((tableIds == null || tableIds.isEmpty()) && (tableNames == null || tableNames.isEmpty())) {
            return;
        }
        invalidateEntries(context -> (context.getUsedTables().entrySet().stream()
                .anyMatch(entry -> (tableIds != null && tableIds.contains(entry.getValue().id))
                        || (tableNames != null && tableNames.contains(entry.getKey().tableName)))
                || (tableNames != null && context.getUsedViews().keySet().stream().anyMatch(tableNames::contains)))
                && !context.metadataVersionsMatch());
    }

    public void invalidateAll() {
        metadataVersions.invalidateAll();
        sqlCaches.invalidateAll();
        reconcileIndexes();
    }

    public void invalidateAboutDatabase(String catalog, String db) {
        invalidateAboutNamespace(catalog, db);
    }

    public void invalidateAboutCatalog(String catalog) {
        invalidateAboutNamespace(catalog, null);
    }

    private void invalidateAboutNamespace(String catalog, String db) {
        metadataVersions.invalidateNamespace(catalog, db);
        invalidateEntries(context -> matchesNamespace(context, catalog, db));
    }

    private static boolean matchesTable(SqlCacheContext context, long tableId, FullTableName tableName) {
        return context.getUsedTables().entrySet().stream()
                .anyMatch(entry -> (tableId != -1L && entry.getValue().id == tableId)
                        || (tableName != null && entry.getKey().tableName.equals(tableName)))
                || (tableName != null && context.getUsedViews().containsKey(tableName));
    }

    private static boolean matchesNamespace(SqlCacheContext context, String catalog, String db) {
        return Stream.concat(
                context.getUsedTables().keySet().stream().map(reference -> reference.tableName),
                context.getUsedViews().keySet().stream())
                .anyMatch(name -> name.catalog.equals(catalog) && (db == null || name.db.equals(db)));
    }

    private void invalidateEntries(Predicate<SqlCacheContext> affected) {
        for (Entry<String, SqlCacheContext> entry : sqlCaches.asMap().entrySet()) {
            SqlCacheContext context = entry.getValue();
            if (affected.test(context)) {
                // Conditional remove avoids deleting a newer valid entry inserted under the same SQL key.
                sqlCaches.asMap().remove(entry.getKey(), context);
            }
        }
    }

    public static synchronized void updateConfig() {
        Env currentEnv = Env.getCurrentEnv();
        if (currentEnv == null) {
            return;
        }
        NereidsSqlCacheManager sqlCacheManager = currentEnv.getSqlCacheManager();
        if (sqlCacheManager == null) {
            return;
        }

        Cache<String, SqlCacheContext> oldSqlCaches = sqlCacheManager.sqlCaches;
        Cache<String, SqlCacheContext> newSqlCaches = sqlCacheManager.buildSqlCaches(
                Config.sql_cache_manage_num,
                Config.expire_sql_cache_in_fe_second
        );
        Map<String, SqlCacheContext> copied = new HashMap<>(oldSqlCaches.asMap());
        newSqlCaches.putAll(copied);
        sqlCacheManager.sqlCaches = newSqlCaches;
        // Drop any copied entry that was invalidated or replaced in oldSqlCaches during the copy window.
        for (Entry<String, SqlCacheContext> entry : copied.entrySet()) {
            if (oldSqlCaches.getIfPresent(entry.getKey()) != entry.getValue()) {
                newSqlCaches.asMap().remove(entry.getKey(), entry.getValue());
            }
        }
        newSqlCaches.cleanUp();
        sqlCacheManager.reconcileIndexes();
    }

    private Cache<String, SqlCacheContext> buildSqlCaches(int sqlCacheNum, long expireAfterAccessSeconds) {
        Caffeine<String, SqlCacheContext> cacheBuilder = Caffeine.newBuilder()
                // auto evict cache when jvm memory too low
                .softValues()
                .removalListener((String key, SqlCacheContext value, RemovalCause cause) -> {
                    if (key != null && cause != RemovalCause.REPLACED) {
                        onSqlCacheRemoved(key, value);
                    }
                });
        if (sqlCacheNum > 0) {
            cacheBuilder.maximumSize(sqlCacheNum);
        }
        if (expireAfterAccessSeconds > 0) {
            cacheBuilder = cacheBuilder.expireAfterAccess(Duration.ofSeconds(expireAfterAccessSeconds));
        }

        return cacheBuilder.build();
    }

    private void putSqlCache(String key, SqlCacheContext context) {
        EntryDependencies deps = EntryDependencies.of(context);
        synchronized (lockFor(key)) {
            // Put primary entry BEFORE indexing so any invalidateAboutTable that observes key in the
            // reverse index is guaranteed to invalidate this put entry, while holding lockFor(key)
            // serializes index publication with any concurrent removal callback.
            sqlCaches.put(key, context);
            indexKeyLocked(key, deps);
            // Guard against immediate eviction/invalidation before returning.
            if (sqlCaches.getIfPresent(key) == null) {
                cleanupKeyLocked(key, null);
            }
        }
    }

    private void indexKeyLocked(String key, EntryDependencies deps) {
        EntryDependencies previous = keyDependencies.put(key, deps);
        for (Long tableId : deps.tableIds) {
            tableIdToSqlKeys.compute(tableId, (id, keys) -> {
                Set<String> target = keys != null ? keys : ConcurrentHashMap.newKeySet();
                target.add(key);
                return target;
            });
        }
        for (FullTableName name : deps.names) {
            nameToSqlKeys.compute(name, (n, keys) -> {
                Set<String> target = keys != null ? keys : ConcurrentHashMap.newKeySet();
                target.add(key);
                return target;
            });
        }
        if (previous != null) {
            for (Long oldId : previous.tableIds) {
                if (!deps.tableIds.contains(oldId)) {
                    removeKeyFromTableIdIndex(key, oldId);
                }
            }
            for (FullTableName oldName : previous.names) {
                if (!deps.names.contains(oldName)) {
                    removeKeyFromNameIndex(key, oldName);
                }
            }
        }
    }

    private void onSqlCacheRemoved(String key, SqlCacheContext removedValue) {
        synchronized (lockFor(key)) {
            if (sqlCaches.getIfPresent(key) != null) {
                return;
            }
            cleanupKeyLocked(key, removedValue);
        }
    }

    private void cleanupKeyLocked(String key, SqlCacheContext removedValue) {
        EntryDependencies deps = keyDependencies.remove(key);
        if (deps == null && removedValue != null) {
            deps = EntryDependencies.of(removedValue);
        }
        if (deps != null) {
            for (Long tableId : deps.tableIds) {
                removeKeyFromTableIdIndex(key, tableId);
            }
            for (FullTableName name : deps.names) {
                removeKeyFromNameIndex(key, name);
            }
        }
    }

    private void reconcileIndexes() {
        for (String key : new ArrayList<>(keyDependencies.keySet())) {
            if (sqlCaches.getIfPresent(key) == null) {
                onSqlCacheRemoved(key, null);
            }
        }
        for (Entry<String, SqlCacheContext> entry : sqlCaches.asMap().entrySet()) {
            String key = entry.getKey();
            SqlCacheContext value = entry.getValue();
            if (value == null) {
                continue;
            }
            synchronized (lockFor(key)) {
                SqlCacheContext current = sqlCaches.getIfPresent(key);
                if (current == null) {
                    cleanupKeyLocked(key, value);
                    continue;
                }
                if (!current.metadataVersionsMatch()) {
                    sqlCaches.asMap().remove(key, current);
                    if (sqlCaches.getIfPresent(key) == null) {
                        cleanupKeyLocked(key, current);
                    }
                    continue;
                }
                indexKeyLocked(key, EntryDependencies.of(current));
            }
        }
    }

    private void removeKeyFromTableIdIndex(String key, long tableId) {
        tableIdToSqlKeys.computeIfPresent(tableId, (id, keys) -> {
            keys.remove(key);
            return keys.isEmpty() ? null : keys;
        });
    }

    private void removeKeyFromNameIndex(String key, FullTableName name) {
        nameToSqlKeys.computeIfPresent(name, (n, keys) -> {
            keys.remove(key);
            return keys.isEmpty() ? null : keys;
        });
    }

    /**
     * tryAddFeCache
     */
    public void tryAddFeSqlCache(ConnectContext connectContext, String sql) {
        switch (connectContext.getCommand()) {
            case COM_STMT_EXECUTE:
            case COM_STMT_PREPARE:
                return;
            default: { }
        }

        Optional<SqlCacheContext> sqlCacheContextOpt = connectContext.getStatementContext().getSqlCacheContext();
        if (!sqlCacheContextOpt.isPresent()) {
            return;
        }
        SqlCacheContext sqlCacheContext = sqlCacheContextOpt.get();
        if (!sqlCacheContext.supportSqlCache()) {
            return;
        }
        SessionVariable sessionVariable = connectContext.getSessionVariable();
        sqlCacheContext.setQueryId(connectContext.queryId());
        String key = sqlCacheContext.getCacheKeyType() == CacheKeyType.SQL
                ? generateCacheKey(connectContext, normalizeSql(sql))
                : generateCacheKey(connectContext,
                        DebugUtil.printId(sqlCacheContext.getOrComputeCacheKeyMd5(sessionVariable)));
        if (sqlCaches.getIfPresent(key) == null && sqlCacheContext.getOrComputeCacheKeyMd5(sessionVariable) != null
                && sqlCacheContext.getResultSetInFe().isPresent()) {
            sqlCacheContext.setAffectQueryResultVariables(sessionVariable);
            publishIfDependenciesValid(connectContext, key, sqlCacheContext);
        }
    }

    /**
     * tryAddBeCache
     */
    public void tryAddBeCache(ConnectContext connectContext, String sql, CacheAnalyzer analyzer) {
        switch (connectContext.getCommand()) {
            case COM_STMT_EXECUTE:
            case COM_STMT_PREPARE:
                return;
            default: { }
        }
        Optional<SqlCacheContext> sqlCacheContextOpt = connectContext.getStatementContext().getSqlCacheContext();
        if (!sqlCacheContextOpt.isPresent()) {
            return;
        }
        if (!(analyzer.getCache() instanceof SqlCache)) {
            return;
        }
        SqlCacheContext sqlCacheContext = sqlCacheContextOpt.get();
        if (!sqlCacheContext.supportSqlCache()) {
            return;
        }
        SessionVariable sessionVariable = connectContext.getSessionVariable();
        sqlCacheContext.setQueryId(connectContext.queryId());
        String key = sqlCacheContext.getCacheKeyType() == CacheKeyType.SQL
                ? generateCacheKey(connectContext, normalizeSql(sql))
                : generateCacheKey(connectContext,
                        DebugUtil.printId(sqlCacheContext.getOrComputeCacheKeyMd5(sessionVariable))
                );
        if (sqlCaches.getIfPresent(key) == null && sqlCacheContext.getOrComputeCacheKeyMd5(sessionVariable) != null) {
            SqlCache cache = (SqlCache) analyzer.getCache();
            sqlCacheContext.setSumOfPartitionNum(cache.getSumOfPartitionNum());
            sqlCacheContext.setLatestPartitionId(cache.getLatestId());
            sqlCacheContext.setLatestPartitionVersion(cache.getLatestVersion());
            sqlCacheContext.setLatestPartitionTime(cache.getLatestTime());
            sqlCacheContext.setCacheProxy(cache.getProxy());
            sqlCacheContext.setAffectQueryResultVariables(sessionVariable);

            for (Pair<ScanTable, TableIf> scanTable : analyzer.getScanTables()) {
                sqlCacheContext.addScanTable(scanTable.first, scanTable.second);
            }
            // add scan tables maybe find some mtmv which can not support because grace_period > 0,
            // we will not add sql cache
            if (!sqlCacheContext.supportSqlCache()) {
                return;
            }

            publishIfDependenciesValid(connectContext, key, sqlCacheContext);
        }
    }

    /**
     * tryParseSql
     */
    public Optional<LogicalSqlCache> tryParseSql(ConnectContext connectContext, String sql) {
        switch (connectContext.getCommand()) {
            case COM_STMT_EXECUTE:
            case COM_STMT_PREPARE:
                return Optional.empty();
            default: { }
        }
        String key = generateCacheKey(connectContext, normalizeSql(sql.trim()));
        SqlCacheContext sqlCacheContext = sqlCaches.getIfPresent(key);
        if (sqlCacheContext == null) {
            return Optional.empty();
        }

        try {
            StmtExecutor.syncJournalIfNeeded(connectContext);
        } catch (Throwable t) {
            LOG.warn("syncJournalIfNeeded failed", t);
            return invalidateCache(key);
        }

        // LOG.info("Total size: " + GraphLayout.parseInstance(sqlCacheContext).totalSize());
        UserIdentity currentUserIdentity = connectContext.getCurrentUserIdentity();
        List<Variable> currentVariables = resolveUserVariables(sqlCacheContext);
        SessionVariable sessionVariable = connectContext.getSessionVariable();
        if (usedVariablesChanged(currentVariables, sqlCacheContext, sessionVariable)) {
            String md5 = DebugUtil.printId(
                    sqlCacheContext.doComputeCacheKeyMd5(Utils.fastToImmutableSet(currentVariables), sessionVariable));
            String md5CacheKey = generateCacheKey(connectContext, md5);
            SqlCacheContext sqlCacheContextWithVariable = sqlCaches.getIfPresent(md5CacheKey);

            // already exist cache in the fe, but the variable is different to this query,
            // we should create another cache context in fe, use another cache key
            connectContext.getStatementContext()
                    .getSqlCacheContext().ifPresent(ctx -> ctx.setCacheKeyType(CacheKeyType.MD5));

            if (sqlCacheContextWithVariable != null) {
                return tryParseSql(
                        connectContext, md5CacheKey, sqlCacheContextWithVariable, currentUserIdentity, true
                );
            } else {
                return Optional.empty();
            }
        } else {
            return tryParseSql(connectContext, key, sqlCacheContext, currentUserIdentity, false);
        }
    }

    private String generateCacheKey(ConnectContext connectContext, String sqlOrMd5) {
        CatalogIf<?> currentCatalog = connectContext.getCurrentCatalog();
        String currentCatalogName = currentCatalog != null ? currentCatalog.getName() : "";
        String currentDatabase = connectContext.getDatabase();
        String currentDatabaseName = currentDatabase != null ? currentDatabase : "";
        return currentCatalogName + "." + currentDatabaseName + ":" + connectContext.getCurrentUserIdentity().toString()
                + ":" + sqlOrMd5;
    }

    private String normalizeSql(String sql) {
        return NereidsParser.removeCommentAndTrimBlank(sql);
    }

    private Optional<LogicalSqlCache> tryParseSql(
            ConnectContext connectContext, String key, SqlCacheContext sqlCacheContext,
            UserIdentity currentUserIdentity, boolean checkUserVariable) {
        try {
            Env env = connectContext.getEnv();

            if (!tryLockTables(connectContext, env, sqlCacheContext)) {
                return invalidateCache(key);
            }

            // check table and view and their columns authority
            if (privilegeChanged(connectContext, env, sqlCacheContext)) {
                return invalidateCache(key);
            }
            IsChanged dependencies = dependenciesChanged(env, sqlCacheContext, connectContext.getStatementContext());
            if (dependencies.changed) {
                return dependencies.invalidCache ? invalidateCache(key) : Optional.empty();
            }

            LogicalEmptyRelation whateverPlan = new LogicalEmptyRelation(new RelationId(0), ImmutableList.of());
            if (nondeterministicFunctionChanged(whateverPlan, connectContext, sqlCacheContext)) {
                return invalidateCache(key);
            }

            // table structure and data not changed, now check policy
            if (rowPoliciesChanged(currentUserIdentity, env, sqlCacheContext)) {
                return invalidateCache(key);
            }
            if (dataMaskPoliciesChanged(currentUserIdentity, env, sqlCacheContext)) {
                return invalidateCache(key);
            }
            Optional<ResultSet> resultSetInFe = sqlCacheContext.getResultSetInFe();

            List<Variable> currentVariables = ImmutableList.of();
            if (checkUserVariable) {
                currentVariables = resolveUserVariables(sqlCacheContext);
            }
            SessionVariable sessionVariable = connectContext.getSessionVariable();
            boolean usedVariablesChanged
                    = checkUserVariable && usedVariablesChanged(currentVariables, sqlCacheContext, sessionVariable);
            if (resultSetInFe.isPresent() && !usedVariablesChanged) {
                String cachedPlan = sqlCacheContext.getPhysicalPlan();
                LogicalSqlCache logicalSqlCache = new LogicalSqlCache(
                        sqlCacheContext.getQueryId(), sqlCacheContext.getColLabels(), sqlCacheContext.getFieldInfos(),
                        sqlCacheContext.getResultExprs(), resultSetInFe, ImmutableList.of(),
                        "none", cachedPlan
                );
                return Optional.of(logicalSqlCache);
            }

            Status status = new Status();

            PUniqueId cacheKeyMd5;
            if (usedVariablesChanged) {
                invalidateCache(key);
                cacheKeyMd5 = sqlCacheContext.doComputeCacheKeyMd5(
                        Utils.fastToImmutableSet(currentVariables), sessionVariable
                );
            } else {
                cacheKeyMd5 = sqlCacheContext.getOrComputeCacheKeyMd5(sessionVariable);
            }

            InternalService.PFetchCacheResult cacheData =
                    SqlCache.getCacheData(sqlCacheContext.getCacheProxy(),
                            cacheKeyMd5, sqlCacheContext.getLatestPartitionId(),
                            sqlCacheContext.getLatestPartitionVersion(), sqlCacheContext.getLatestPartitionTime(),
                            sqlCacheContext.getSumOfPartitionNum(), status);

            if (status.ok() && cacheData != null && cacheData.getStatus() == InternalService.PCacheStatus.CACHE_OK) {
                List<InternalService.PCacheValue> cacheValues = cacheData.getValuesList();
                String cachedPlan = sqlCacheContext.getPhysicalPlan();
                String backendAddress = SqlCache.findCacheBe(cacheKeyMd5).getAddress();
                LogicalSqlCache logicalSqlCache = new LogicalSqlCache(
                        sqlCacheContext.getQueryId(), sqlCacheContext.getColLabels(), sqlCacheContext.getFieldInfos(),
                        sqlCacheContext.getResultExprs(), Optional.empty(),
                        cacheValues, backendAddress, cachedPlan
                );
                return Optional.of(logicalSqlCache);
            }
            return Optional.empty();
        } catch (Throwable t) {
            return invalidateCache(key);
        }
    }

    private void publishIfDependenciesValid(ConnectContext context, String key, SqlCacheContext candidate) {
        // Release temporary pre-resolution watches (such as unselected candidate MTMVs) before
        // validating and retaining this context in sqlCaches.
        candidate.clearWatchedMetadataVersions();
        // Connector sessions also capture the current statement's scope, which can retain old table handles.
        StatementContext executing = context.getStatementContext();
        try (StatementContext validation = new StatementContext(context, null)) {
            context.setStatementContext(validation);
            boolean changed;
            try {
                changed = dependenciesChanged(context.getEnv(), candidate, validation).changed;
            } finally {
                // This operation has no scan-finish callback, including when Arrow Flight defers query cleanup.
                validation.closeConnectorStatementScope();
            }
            if (!changed) {
                putSqlCache(key, candidate);
                // Close the race with concurrent invalidateAboutTable: if metadataVersions moved
                // while indexing or putting, evict immediately instead of waiting for next lookup.
                if (!candidate.metadataVersionsMatch()) {
                    sqlCaches.asMap().remove(key, candidate);
                }
            }
        } catch (Throwable t) {
            LOG.warn("Skip publishing SQL cache for query {} because dependency validation failed",
                    candidate.getQueryId(), t);
        } finally {
            context.setStatementContext(executing);
        }
    }

    // DML publishes table/partition versions; validate them here on admission and lookup instead of scanning
    // cached queries while transaction publication or replay holds table write locks. Metadata journals also
    // advance the independent revision fence because their mutations need not change data versions.
    private IsChanged dependenciesChanged(Env env, SqlCacheContext context, StatementContext statement) {
        if (!context.metadataVersionsMatch()) {
            return IsChanged.CHANGED_AND_INVALIDATE_CACHE;
        }
        IsChanged tables = tablesOrDataChanged(env, context, statement);
        if (tables.changed) {
            return tables;
        }
        IsChanged views = viewsChanged(env, context);
        if (views.changed) {
            return views;
        }
        if (externalCatalogChanged(env, context) || !context.metadataVersionsMatch()) {
            return IsChanged.CHANGED_AND_INVALIDATE_CACHE;
        }
        return IsChanged.NOT_CHANGED;
    }

    private IsChanged tablesOrDataChanged(Env env, SqlCacheContext sqlCacheContext, StatementContext statement) {
        if (!sqlCacheContext.supportSqlCache()) {
            return IsChanged.CHANGED_AND_INVALIDATE_CACHE;
        }

        // the query maybe scan empty partition of the table, we should check these table version too,
        // but the table not exists in sqlCacheContext.getScanTables(), so we need check here.
        // check table type and version
        for (Entry<TableReference, TableVersion> scanTable : sqlCacheContext.getUsedTables().entrySet()) {
            TableVersion tableVersion = scanTable.getValue();
            if (tableVersion.type != TableType.OLAP && tableVersion.type != TableType.MATERIALIZED_VIEW
                    && tableVersion.type != TableType.PLUGIN_EXTERNAL_TABLE) {
                return IsChanged.CHANGED_AND_INVALIDATE_CACHE;
            }
            TableIf tableIf = findTableIf(env, scanTable.getKey().tableName);
            if (tableIf == null) {
                return IsChanged.CHANGED_AND_INVALIDATE_CACHE;
            }
            if (tableIf.isTemporary()) {
                return IsChanged.CHANGED_BUT_NOT_INVALIDATE_CACHE;
            }
            if (tableVersion.id != tableIf.getId()) { // should after isTemporary condition
                return IsChanged.CHANGED_AND_INVALIDATE_CACHE;
            }
            if (tableIf instanceof OlapTable) {
                OlapTable olapTable = (OlapTable) tableIf;
                if (olapSchemaChanged(olapTable, tableVersion)) {
                    return IsChanged.CHANGED_AND_INVALIDATE_CACHE;
                }
                try {
                    long currentTableVersion = olapTable.getVisibleVersion();
                    boolean versionMatches = currentTableVersion == tableVersion.version;
                    if (tableVersion.olapVersion != null && tableVersion.olapVersion.isUsable()) {
                        versionMatches = tableVersion.olapVersion.matches(olapTable, currentTableVersion);
                    }
                    if (!versionMatches) {
                        return IsChanged.CHANGED_AND_INVALIDATE_CACHE;
                    }
                } catch (RpcException e) {
                    LOG.warn("table {}, in cloud getVisibleVersion exception", olapTable.getName(), e);
                    return IsChanged.CHANGED_AND_INVALIDATE_CACHE;
                }
                if (tableIf instanceof MTMV) {
                    // mtmv maybe access old data when grace_period > 0, we should disable cache at this case
                    long gracePeriod = ((MTMV) tableIf).getGracePeriod();
                    if (gracePeriod > 0) {
                        return IsChanged.CHANGED_AND_INVALIDATE_CACHE;
                    }
                }
            } else if (tableVersion.sqlCacheVersion != null) {
                MvccReadSelector selector = scanTable.getKey().selector;
                Optional<MvccSnapshot> pin = Optional.empty();
                if (!selector.isLatest()) {
                    // Reuse the analyzer's resolver: snapshot existence, timestamp semantics, ref kind,
                    // branch/tag movement and schema selection all remain owned by the existing MVCC path.
                    statement.loadSnapshots(tableIf, selector.getTableSnapshot(), selector.getScanParams());
                    pin = statement.getSnapshot(tableIf, selector.getTableSnapshot(), selector.getScanParams());
                }
                Optional<ConnectorSqlCacheVersion> current = ((SqlCacheVersionProvider) tableIf)
                        .getSqlCacheVersion(pin);
                if (!current.isPresent() || !tableVersion.sqlCacheVersion.getVersion()
                        .equals(current.get().getVersion())) {
                    return IsChanged.CHANGED_AND_INVALIDATE_CACHE;
                }
            } else if (tableIf instanceof MTMVRelatedTableIf) {
                // External MVCC table (flipped hive/iceberg/paimon/hudi): compare the stored data-version
                // token against the live one. OlapTable/MTMV are matched by the OlapTable arm above.
                if (tableVersion.version != ((MTMVRelatedTableIf) tableIf).getNewestUpdateVersionOrTime()) {
                    return IsChanged.CHANGED_AND_INVALIDATE_CACHE;
                }
            } else {
                return IsChanged.CHANGED_AND_INVALIDATE_CACHE;
            }
        }

        // check partition whether exists
        for (ScanTable scanTable : sqlCacheContext.getScanTables()) {
            FullTableName fullTableName = scanTable.fullTableName;
            TableIf tableIf = findTableIf(env, fullTableName);
            if (tableIf instanceof OlapTable) {
                OlapTable olapTable = (OlapTable) tableIf;
                for (Long scanPartitionId : scanTable.getScanPartitions()) {
                    Partition partition = olapTable.getPartition(scanPartitionId);
                    // partition == null: is this partition truncated?
                    if (partition == null) {
                        return IsChanged.CHANGED_AND_INVALIDATE_CACHE;
                    }
                }
            } else if (!(tableIf instanceof MTMVRelatedTableIf)) {
                // External MVCC tables skip per-partition existence tracking (an Olap-only concern);
                // their freshness is fully covered by the token compare in the used-tables loop above.
                return IsChanged.CHANGED_AND_INVALIDATE_CACHE;
            }
        }
        return IsChanged.NOT_CHANGED;
    }

    private boolean olapSchemaChanged(OlapTable table, TableVersion version) {
        if (!table.tryReadLock(1, TimeUnit.MINUTES)) {
            return true;
        }
        try {
            return table.hasRowTtl()
                    || (version.sqlCacheTopologyVersion >= 0
                        && version.sqlCacheTopologyVersion != table.getSqlCacheTopologyVersion())
                    || (version.schemaVersion >= 0
                        && (version.baseIndexId != table.getBaseIndexId()
                            || version.schemaVersion != table.getBaseSchemaVersion()));
        } finally {
            table.readUnlock();
        }
    }

    private IsChanged viewsChanged(Env env, SqlCacheContext sqlCacheContext) {
        for (Entry<FullTableName, String> cacheView : sqlCacheContext.getUsedViews().entrySet()) {
            TableIf currentView = findTableIf(env, cacheView.getKey());
            if (currentView == null) {
                return IsChanged.CHANGED_AND_INVALIDATE_CACHE;
            } else if (currentView.isTemporary()) {
                return IsChanged.CHANGED_BUT_NOT_INVALIDATE_CACHE;
            }

            String cacheValueDdlSql = cacheView.getValue();
            if (currentView instanceof View) {
                if (!((View) currentView).getInlineViewDef().equals(cacheValueDdlSql)) {
                    return IsChanged.CHANGED_AND_INVALIDATE_CACHE;
                }
            } else {
                return IsChanged.CHANGED_AND_INVALIDATE_CACHE;
            }
        }
        return IsChanged.NOT_CHANGED;
    }

    private boolean rowPoliciesChanged(UserIdentity currentUserIdentity, Env env, SqlCacheContext sqlCacheContext) {
        for (Entry<FullTableName, List<RowFilterSpec>> kv : sqlCacheContext.getRowPolicies().entrySet()) {
            FullTableName qualifiedTable = kv.getKey();
            List<RowFilterSpec> cachedPolicies = kv.getValue();

            List<RowFilterSpec> rowPolicies = env.getAccessManager().evalRowFilterPolicies(
                    currentUserIdentity, qualifiedTable.catalog, qualifiedTable.db, qualifiedTable.table);
            if (!CollectionUtils.isEqualCollection(cachedPolicies, rowPolicies)) {
                return true;
            }
        }
        return false;
    }

    private boolean dataMaskPoliciesChanged(
            UserIdentity currentUserIdentity, Env env, SqlCacheContext sqlCacheContext) {
        // Grouped by table so the source is asked once per table, not once per cached column - the same
        // reason the planner asks that way. A hit has to re-check every column it planned with, so this runs
        // on the cheapest path there is.
        // Read once: the accessor is synchronized and copies the whole table, so asking twice pays for both
        // on a path whose whole point is being cheap.
        Map<FullColumnName, Optional<DataMaskSpec>> cached = sqlCacheContext.getDataMaskPolicies();
        Map<FullTableName, Set<String>> columnsByTable = new LinkedHashMap<>();
        for (FullColumnName qualifiedColumn : cached.keySet()) {
            columnsByTable.computeIfAbsent(
                    new FullTableName(qualifiedColumn.catalog, qualifiedColumn.db, qualifiedColumn.table),
                    table -> new LinkedHashSet<>()).add(qualifiedColumn.column);
        }
        for (Entry<FullTableName, Set<String>> kv : columnsByTable.entrySet()) {
            FullTableName table = kv.getKey();
            Map<String, DataMaskSpec> masks = env.getAccessManager().evalDataMaskPolicies(
                    currentUserIdentity, table.catalog, table.db, table.table, kv.getValue());
            for (String column : kv.getValue()) {
                Optional<DataMaskSpec> now = Optional.ofNullable(masks.get(column.toLowerCase(Locale.ROOT)));
                FullColumnName qualifiedColumn =
                        new FullColumnName(table.catalog, table.db, table.table, column);
                if (!Objects.equals(cached.get(qualifiedColumn), now)) {
                    return true;
                }
            }
        }
        return false;
    }

    /**
     * Execute table locking operations in ascending order of table IDs.
     *
     * @return true if obtain all tables lock.
     */
    private boolean tryLockTables(ConnectContext connectContext, Env env, SqlCacheContext sqlCacheContext) {
        StatementContext currentStatementContext = connectContext.getStatementContext();
        for (TableReference reference : sqlCacheContext.getUsedTables().keySet()) {
            FullTableName fullTableName = reference.tableName;
            TableIf tableIf = findTableIf(env, fullTableName);
            if (tableIf == null) {
                return false;
            }
            currentStatementContext.getTables().put(fullTableName.toList(), tableIf);
        }
        for (FullTableName fullTableName : sqlCacheContext.getUsedViews().keySet()) {
            TableIf tableIf = findTableIf(env, fullTableName);
            if (tableIf == null) {
                return false;
            }
            currentStatementContext.getTables().put(fullTableName.toList(), tableIf);
        }
        currentStatementContext.lock();
        return true;
    }

    private boolean privilegeChanged(ConnectContext connectContext, Env env, SqlCacheContext sqlCacheContext) {
        for (Entry<FullTableName, Set<String>> kv : sqlCacheContext.getCheckPrivilegeTablesOrViews().entrySet()) {
            Set<String> usedColumns = kv.getValue();
            TableIf tableIf = findTableIf(env, kv.getKey());
            if (tableIf == null) {
                return true;
            }
            try {
                UserAuthentication.checkPermission(tableIf, connectContext, usedColumns);
            } catch (Throwable t) {
                return true;
            }
        }
        return false;
    }

    private List<Variable> resolveUserVariables(SqlCacheContext sqlCacheContext) {
        List<Variable> cachedUsedVariables = sqlCacheContext.getUsedVariables();
        List<Variable> currentVariables = Lists.newArrayListWithCapacity(cachedUsedVariables.size());
        for (Variable cachedVariable : cachedUsedVariables) {
            Variable currentVariable = ExpressionAnalyzer.resolveUnboundVariable(
                    new UnboundVariable(cachedVariable.getName(), cachedVariable.getType()));
            currentVariables.add(currentVariable);
        }
        return currentVariables;
    }

    private boolean usedVariablesChanged(
            List<Variable> currentVariables, SqlCacheContext sqlCacheContext, SessionVariable sessionVariable) {
        List<Variable> cachedUsedVariables = sqlCacheContext.getUsedVariables();
        for (int i = 0; i < cachedUsedVariables.size(); i++) {
            Variable currentVariable = currentVariables.get(i);
            Variable cachedVariable = cachedUsedVariables.get(i);
            if (!Objects.equals(currentVariable, cachedVariable)
                    || cachedVariable.getRealExpression().anyMatch(
                        expr -> !((ExpressionTrait) expr).isDeterministic())) {
                return true;
            }
        }
        String cachedAffectQueryResultVariables = sqlCacheContext.getAffectQueryResultVariables();
        String currentAffectQueryResultVariables = SqlCacheContext.computeAffectQueryResultVariables(sessionVariable);
        return !StringUtils.equals(cachedAffectQueryResultVariables, currentAffectQueryResultVariables);
    }

    private boolean nondeterministicFunctionChanged(
            Plan plan, ConnectContext connectContext, SqlCacheContext sqlCacheContext) {
        if (sqlCacheContext.containsCannotProcessExpression()) {
            return true;
        }

        List<Pair<Expression, Expression>> nondeterministicFunctions
                = sqlCacheContext.getFoldFullNondeterministicPairs();
        if (nondeterministicFunctions.isEmpty()) {
            return false;
        }

        CascadesContext tempCascadeContext = CascadesContext.initContext(
                connectContext.getStatementContext(), plan, PhysicalProperties.ANY);
        ExpressionRewriteContext rewriteContext = new ExpressionRewriteContext(tempCascadeContext);
        for (Pair<Expression, Expression> foldPair : nondeterministicFunctions) {
            Expression nondeterministic = foldPair.first;
            Expression deterministic = foldPair.second;
            Expression fold = nondeterministic.accept(FoldConstantRuleOnFE.VISITOR_INSTANCE, rewriteContext);
            if (!Objects.equals(deterministic, fold)) {
                return true;
            }
        }
        return false;
    }

    private boolean externalCatalogChanged(Env env, SqlCacheContext sqlCacheContext) {
        Map<String, String> externalCatalogConfigs = sqlCacheContext.getExternalCatalogConfigs();
        CatalogMgr catalogMgr = env.getCatalogMgr();
        for (Entry<String, String> kv : externalCatalogConfigs.entrySet()) {
            CatalogIf catalog = catalogMgr.getCatalog(kv.getKey());
            if (catalog == null) {
                return true;
            }
            String catalogConfigs = SqlCacheContext.getCatalogConfigs(catalog);
            if (!StringUtils.equals(catalogConfigs, kv.getValue())) {
                return true;
            }
        }
        return false;
    }

    private Optional<LogicalSqlCache> invalidateCache(String key) {
        sqlCaches.invalidate(key);
        return Optional.empty();
    }

    private TableIf findTableIf(Env env, FullTableName fullTableName) {
        CatalogIf<DatabaseIf<TableIf>> catalog = env.getCatalogMgr().getCatalog(fullTableName.catalog);
        if (catalog == null) {
            return null;
        }
        Optional<DatabaseIf<TableIf>> db = catalog.getDb(fullTableName.db);
        if (!db.isPresent()) {
            return null;
        }
        return db.get().getTable(fullTableName.table).orElse(null);
    }

    // NOTE: used in Config.sql_cache_manage_num.callbackClassString and
    //       Config.cache_last_version_interval_second.callbackClassString,
    //       don't remove it!
    public static class UpdateConfig extends DefaultConfHandler {
        @Override
        public void handle(Field field, String confVal) throws Exception {
            super.handle(field, confVal);
            NereidsSqlCacheManager.updateConfig();
        }
    }

    public long getSqlCacheNum() {
        return sqlCaches.estimatedSize();
    }

    private static class IsChanged {
        public static final IsChanged NOT_CHANGED = new IsChanged(false, false);
        public static final IsChanged CHANGED_AND_INVALIDATE_CACHE = new IsChanged(true, true);
        public static final IsChanged CHANGED_BUT_NOT_INVALIDATE_CACHE = new IsChanged(true, false);

        public final boolean changed;
        public final boolean invalidCache;

        private IsChanged(boolean changed, boolean invalidCache) {
            this.changed = changed;
            this.invalidCache = invalidCache;
        }
    }

    private static final class EntryDependencies {
        private final Set<Long> tableIds;
        private final Set<FullTableName> names;

        private EntryDependencies(Set<Long> tableIds, Set<FullTableName> names) {
            this.tableIds = tableIds;
            this.names = names;
        }

        private static EntryDependencies of(SqlCacheContext context) {
            Set<Long> ids = new LinkedHashSet<>();
            Set<FullTableName> tableNames = new LinkedHashSet<>();
            Map<TableReference, TableVersion> usedTables = context.getUsedTables();
            if (usedTables != null) {
                for (Entry<TableReference, TableVersion> entry : usedTables.entrySet()) {
                    if (entry.getValue() != null && entry.getValue().id != -1L) {
                        ids.add(entry.getValue().id);
                    }
                    if (entry.getKey() != null && entry.getKey().tableName != null) {
                        tableNames.add(entry.getKey().tableName);
                    }
                }
            }
            Map<FullTableName, String> usedViews = context.getUsedViews();
            if (usedViews != null) {
                for (FullTableName viewName : usedViews.keySet()) {
                    if (viewName != null) {
                        tableNames.add(viewName);
                    }
                }
            }
            return new EntryDependencies(ids, tableNames);
        }
    }

    private final class IndexedSqlCacheView implements Cache<String, SqlCacheContext> {
        @Override
        public SqlCacheContext getIfPresent(String key) {
            return sqlCaches.getIfPresent(key);
        }

        @Override
        public SqlCacheContext get(String key, Function<? super String, ? extends SqlCacheContext> mappingFunction) {
            SqlCacheContext value = sqlCaches.get(key, mappingFunction);
            if (value != null) {
                putSqlCache(key, value);
            }
            return value;
        }

        @Override
        public Map<String, SqlCacheContext> getAllPresent(Iterable<? extends String> keys) {
            return sqlCaches.getAllPresent(keys);
        }

        @Override
        public Map<String, SqlCacheContext> getAll(
                Iterable<? extends String> keys,
                Function<? super Set<? extends String>,
                        ? extends Map<? extends String, ? extends SqlCacheContext>> mappingFunction) {
            Map<String, SqlCacheContext> result = sqlCaches.getAll(keys, mappingFunction);
            for (Entry<String, SqlCacheContext> entry : result.entrySet()) {
                if (entry.getValue() != null) {
                    putSqlCache(entry.getKey(), entry.getValue());
                }
            }
            return result;
        }

        @Override
        public void put(String key, SqlCacheContext value) {
            putSqlCache(key, value);
        }

        @Override
        public void putAll(Map<? extends String, ? extends SqlCacheContext> map) {
            for (Entry<? extends String, ? extends SqlCacheContext> entry : map.entrySet()) {
                putSqlCache(entry.getKey(), entry.getValue());
            }
        }

        @Override
        public void invalidate(String key) {
            sqlCaches.invalidate(key);
        }

        @Override
        public void invalidateAll(Iterable<? extends String> keys) {
            sqlCaches.invalidateAll(keys);
        }

        @Override
        public void invalidateAll() {
            NereidsSqlCacheManager.this.invalidateAll();
        }

        @Override
        public long estimatedSize() {
            return sqlCaches.estimatedSize();
        }

        @Override
        public CacheStats stats() {
            return sqlCaches.stats();
        }

        @Override
        public ConcurrentMap<String, SqlCacheContext> asMap() {
            return sqlCaches.asMap();
        }

        @Override
        public void cleanUp() {
            sqlCaches.cleanUp();
        }

        @Override
        public Policy<String, SqlCacheContext> policy() {
            return sqlCaches.policy();
        }
    }
}
