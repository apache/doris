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

package org.apache.doris.qe;

import org.apache.doris.analysis.PartitionValue;
import org.apache.doris.analysis.UserIdentity;
import org.apache.doris.catalog.ColocateTableIndex;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.Index;
import org.apache.doris.catalog.ListPartitionItem;
import org.apache.doris.catalog.MTMV;
import org.apache.doris.catalog.MaterializedIndex;
import org.apache.doris.catalog.MaterializedIndex.IndexState;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.OlapTableWrapper;
import org.apache.doris.catalog.Partition;
import org.apache.doris.catalog.PartitionItem;
import org.apache.doris.catalog.PartitionKey;
import org.apache.doris.catalog.PrimitiveType;
import org.apache.doris.catalog.RowTtlConfig;
import org.apache.doris.catalog.View;
import org.apache.doris.catalog.info.IndexType;
import org.apache.doris.catalog.info.TableNameInfo;
import org.apache.doris.catalog.stream.OlapTableStream;
import org.apache.doris.catalog.stream.OlapTableStreamWrapper;
import org.apache.doris.common.Config;
import org.apache.doris.common.Pair;
import org.apache.doris.common.cache.NereidsSortedPartitionsCacheManager;
import org.apache.doris.common.cache.NereidsSqlCacheManager;
import org.apache.doris.common.io.Writable;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.datasource.doris.FeServiceClient;
import org.apache.doris.datasource.doris.RemoteDorisExternalCatalog;
import org.apache.doris.datasource.doris.RemoteDorisExternalDatabase;
import org.apache.doris.datasource.doris.RemoteDorisExternalTable;
import org.apache.doris.datasource.doris.RemoteOlapTable;
import org.apache.doris.job.common.TaskStatus;
import org.apache.doris.job.extensions.mtmv.MTMVTask;
import org.apache.doris.journal.JournalEntity;
import org.apache.doris.mtmv.MTMVAlterOpType;
import org.apache.doris.mtmv.MTMVCache;
import org.apache.doris.mtmv.MTMVRefreshEnum.MTMVState;
import org.apache.doris.mtmv.MTMVRefreshPartitionSnapshot;
import org.apache.doris.mtmv.MTMVRefreshSnapshot;
import org.apache.doris.mtmv.MTMVRelation;
import org.apache.doris.mtmv.MTMVRelationManager;
import org.apache.doris.mtmv.MTMVService;
import org.apache.doris.mtmv.ivm.IvmRefreshMethod;
import org.apache.doris.nereids.NereidsPlanner;
import org.apache.doris.nereids.OlapTableSqlCacheVersion;
import org.apache.doris.nereids.SqlCacheContext;
import org.apache.doris.nereids.SqlCacheContext.FullTableName;
import org.apache.doris.nereids.SqlCacheContext.ScanTable;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.rules.expression.rules.SortedPartitionRanges;
import org.apache.doris.nereids.stats.SimpleAggCacheMgr;
import org.apache.doris.persist.AlterMTMV;
import org.apache.doris.persist.AlterViewInfo;
import org.apache.doris.persist.CreateTableInfo;
import org.apache.doris.persist.DropPartitionInfo;
import org.apache.doris.persist.EditLog;
import org.apache.doris.persist.ModifyCommentOperationLog;
import org.apache.doris.persist.ModifyTablePropertyOperationLog;
import org.apache.doris.persist.OperationType;
import org.apache.doris.persist.PartitionPersistInfo;
import org.apache.doris.persist.ReplaceTableOperationLog;
import org.apache.doris.persist.SetPartitionVersionOperationLog;
import org.apache.doris.persist.TableAddOrDropInvertedIndicesInfo;
import org.apache.doris.persist.TableInfo;
import org.apache.doris.persist.TablePropertyInfo;
import org.apache.doris.persist.TableRenameColumnInfo;
import org.apache.doris.persist.gson.GsonUtils;
import org.apache.doris.qe.cache.CacheAnalyzer;
import org.apache.doris.qe.cache.SqlCache;
import org.apache.doris.thrift.TUniqueId;
import org.apache.doris.transaction.PartitionCommitInfo;
import org.apache.doris.transaction.TableCommitInfo;
import org.apache.doris.transaction.TransactionState;
import org.apache.doris.transaction.TransactionStatus;
import org.apache.doris.utframe.TestWithFeService;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Range;
import com.google.gson.JsonObject;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.Mockito;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

class TableCacheInvalidationTest extends TestWithFeService {
    private final RecordingSimpleAggCache aggregates = new RecordingSimpleAggCache();
    private int sqlCapacity;
    private int partitionCapacity;
    private Database database;
    private OlapTable target;
    private OlapTable control;

    @Override
    protected void runBeforeAll() throws Exception {
        createDatabase("cache_replay");
    }

    @BeforeEach
    void prepareTables() throws Exception {
        sqlCapacity = Config.sql_cache_manage_num;
        partitionCapacity = Config.cache_partition_meta_table_manage_num;
        Config.sql_cache_manage_num = 100;
        Config.cache_partition_meta_table_manage_num = 100;
        NereidsSqlCacheManager.updateConfig();
        NereidsSortedPartitionsCacheManager.updateConfig();
        connectContext.setDatabase("cache_replay");
        connectContext.getSessionVariable().setEnableSqlCache(true);
        connectContext.getSessionVariable().cacheSortedPartitionIntervalSecond = -1;
        dropTable("cache_replay.target", false);
        dropTable("cache_replay.control", false);
        dropTable("cache_replay.renamed", false);
        dropTable("cache_replay.plain", false);
        for (String name : ImmutableList.of("target", "control")) {
            createTable("CREATE TABLE cache_replay." + name + " (id INT, v INT) DUPLICATE KEY(id) "
                    + "PARTITION BY RANGE(id) (PARTITION p1 VALUES LESS THAN (10), "
                    + "PARTITION p2 VALUES LESS THAN (20)) DISTRIBUTED BY HASH(id) BUCKETS 1 "
                    + "PROPERTIES ('replication_num'='1')");
        }
        createTable("CREATE TABLE cache_replay.plain (id INT, v INT) DUPLICATE KEY(id) "
                + "DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES ('replication_num'='1')");
        database = Env.getCurrentInternalCatalog().getDbOrMetaException("cache_replay");
        target = (OlapTable) database.getTableOrMetaException("target");
        control = (OlapTable) database.getTableOrMetaException("control");
        Env.getCurrentEnv().getSqlCacheManager().invalidateAll();
        Env.getCurrentEnv().getSortedPartitionsCacheManager().invalidateAll();
        aggregates.invalidated.clear();
        aggregates.onInvalidate = () -> { };
        SimpleAggCacheMgr.setTestInstance(aggregates);
    }

    @AfterEach
    void restoreAggregateCache() {
        SimpleAggCacheMgr.clearTestInstance();
        Config.sql_cache_manage_num = sqlCapacity;
        Config.cache_partition_meta_table_manage_num = partitionCapacity;
        NereidsSqlCacheManager.updateConfig();
        NereidsSortedPartitionsCacheManager.updateConfig();
    }

    @Test
    void replayLegacyCreateTableInvalidatesAllTableCaches() throws Exception {
        warmBothTables();
        JsonObject legacy = GsonUtils.GSON.toJsonTree(
                new CreateTableInfo(database.getFullName(), database.getId(), target)).getAsJsonObject();
        for (String field : ImmutableList.of("ctl", "tbl", "dbId")) {
            legacy.remove(field);
        }
        CreateTableInfo info = GsonUtils.GSON.fromJson(legacy, CreateTableInfo.class);
        Assertions.assertNull(info.getCtlName());
        Assertions.assertNull(info.getTblName());
        Assertions.assertEquals(-1L, info.getDbId());
        database.unregisterTable(target.getId());

        replay(OperationType.OP_CREATE_TABLE, info);

        Assertions.assertEquals(target.getId(), database.getTableOrMetaException("target").getId());
        Assertions.assertNotSame(target, database.getTableNullable("target"));
        assertTargetInvalidated();
    }

    @Test
    void replayRenameColumnInvalidatesSqlAndAggWhilePreservingSortedPartitions() throws Exception {
        warmBothTables();
        long dataVersion = target.getVisibleVersion();
        TableRenameColumnInfo info = new TableRenameColumnInfo(database.getId(), target.getId(), "v", "new_v",
                ImmutableMap.of(target.getBaseIndexId(), target.getBaseSchemaVersion() + 1));
        replay(OperationType.OP_RENAME_COLUMN, info);
        Assertions.assertNull(target.getColumn("v"));
        Assertions.assertNotNull(target.getColumn("new_v"));
        Assertions.assertEquals(dataVersion, target.getVisibleVersion());
        NereidsSqlCacheManager manager = Env.getCurrentEnv().getSqlCacheManager();
        Assertions.assertNull(manager.getSqlCaches().getIfPresent("target"));
        Assertions.assertNotNull(manager.getSqlCaches().getIfPresent("control"));
        Assertions.assertEquals(2, Env.getCurrentEnv().getSortedPartitionsCacheManager()
                .getPartitionCaches().estimatedSize(),
                "renaming a column does not change partition ranges and must preserve sorted partitions cache");
        Assertions.assertTrue(aggregates.invalidated.contains(target.getId()));
        Assertions.assertFalse(aggregates.invalidated.contains(control.getId()));
    }

    @Test
    void replayRenameTableRemovesSortedEntryUnderOldNameAndPreservesSimpleAgg() throws Exception {
        warmBothTables();
        replay(OperationType.OP_RENAME_TABLE,
                TableInfo.createForTableRename(database.getId(), target.getId(), "target", "renamed"));
        Assertions.assertEquals("renamed", target.getName());
        NereidsSqlCacheManager manager = Env.getCurrentEnv().getSqlCacheManager();
        Assertions.assertNull(manager.getSqlCaches().getIfPresent("target"));
        Assertions.assertNotNull(manager.getSqlCaches().getIfPresent("control"));
        Assertions.assertEquals(1, Env.getCurrentEnv().getSortedPartitionsCacheManager()
                .getPartitionCaches().estimatedSize());
        Assertions.assertTrue(aggregates.invalidated.isEmpty(),
                "SimpleAggCache keys by tableId and must survive table rename");
        getSQLPlanOrErrorMsg("SELECT id FROM cache_replay.renamed WHERE id=1");
        Assertions.assertEquals(2, Env.getCurrentEnv().getSortedPartitionsCacheManager()
                .getPartitionCaches().estimatedSize());
    }

    @Test
    void masterRenameTableInvalidatesOldNameAndPreservesSimpleAgg() throws Exception {
        warmBothTables();
        SqlCacheContext inFlight = prepareCachedQuery("SELECT id FROM target", target);
        executeNereidsSql("ALTER TABLE cache_replay.target RENAME renamed");
        Assertions.assertEquals("renamed", target.getName());
        NereidsSqlCacheManager manager = Env.getCurrentEnv().getSqlCacheManager();
        Assertions.assertNull(manager.getSqlCaches().getIfPresent("target"));
        Assertions.assertNotNull(manager.getSqlCaches().getIfPresent("control"));
        Assertions.assertFalse(inFlight.metadataVersionsMatch(),
                "in-flight query bound to old table name must be rejected on master rename");
        Assertions.assertEquals(1, Env.getCurrentEnv().getSortedPartitionsCacheManager()
                .getPartitionCaches().estimatedSize());
        Assertions.assertTrue(aggregates.invalidated.isEmpty(),
                "SimpleAggCache keys by tableId and must survive master table rename");
    }

    @ParameterizedTest
    @CsvSource({"false", "true"})
    void replayReplaceTableInvalidatesBothIdentities(boolean swap) throws Exception {
        warmBothTables();
        List<Long> identitiesAtNotification = new ArrayList<>();
        aggregates.onInvalidate = () -> identitiesAtNotification.add(database.getTableNullable("target").getId());
        replay(OperationType.OP_REPLACE_TABLE, new ReplaceTableOperationLog(database.getId(),
                target.getId(), "target", control.getId(), "control", swap, false));
        Assertions.assertSame(control, database.getTableNullable("target"));
        Assertions.assertFalse(identitiesAtNotification.isEmpty());
        Assertions.assertTrue(identitiesAtNotification.stream().allMatch(id -> id == control.getId()));
        if (swap) {
            Assertions.assertSame(target, database.getTableNullable("control"));
        } else {
            Assertions.assertNull(database.getTableNullable("control"));
        }
        Assertions.assertEquals(0, Env.getCurrentEnv().getSqlCacheManager().getSqlCaches().estimatedSize());
        Assertions.assertEquals(0, Env.getCurrentEnv().getSortedPartitionsCacheManager()
                .getPartitionCaches().estimatedSize());
        Assertions.assertTrue(aggregates.invalidated.containsAll(ImmutableList.of(target.getId(), control.getId())));
    }

    @Test
    void replayViewDefinitionInvalidatesQueriesUsingTheView() throws Exception {
        executeNereidsSql("DROP VIEW IF EXISTS cache_replay.cached_view");
        createView("CREATE VIEW cache_replay.cached_view AS SELECT id FROM cache_replay.target");
        View view = (View) database.getTableOrMetaException("cached_view");
        warmSqlWithView("view", target, view);
        warmSql("control", control);
        replay(OperationType.OP_MODIFY_VIEW_DEF, new AlterViewInfo(database.getId(), view.getId(),
                "SELECT v FROM cache_replay.target", view.getFullSchema(), ImmutableMap.of(), ""));
        Assertions.assertNull(Env.getCurrentEnv().getSqlCacheManager().getSqlCaches().getIfPresent("view"));
        Assertions.assertNotNull(Env.getCurrentEnv().getSqlCacheManager().getSqlCaches().getIfPresent("control"));
    }

    @Test
    void visibleReplayDoesNotScanCachesAndValidatesDependenciesOnLookup() throws Exception {
        NereidsSqlCacheManager manager = Env.getCurrentEnv().getSqlCacheManager();
        String first = "SELECT id FROM target PARTITION(p1)";
        String second = "SELECT id FROM target PARTITION(p2)";
        String whole = "SELECT id FROM target";
        String other = "SELECT id FROM control PARTITION(p1)";
        prepareCachedQuery(first, target);
        publishCachedQuery(false, first);
        prepareCachedQuery(second, target, "p2");
        publishCachedQuery(false, second);
        prepareCachedQuery(whole, target, null);
        publishCachedQuery(false, whole);
        prepareCachedQuery(other, control);
        publishCachedQuery(false, other);
        Assertions.assertEquals(4, manager.getSqlCaches().estimatedSize());
        manager.getSqlCaches().asMap().replaceAll((key, cached) -> Mockito.spy(cached));
        List<SqlCacheContext> cachedContexts = new ArrayList<>(manager.getSqlCaches().asMap().values());

        TransactionState transaction = committedTransaction(target, "p2");
        transaction.setTransactionStatus(TransactionStatus.VISIBLE);
        replay(OperationType.OP_UPSERT_TRANSACTION_STATE, transaction);

        for (SqlCacheContext cached : cachedContexts) {
            Mockito.verify(cached, Mockito.never()).getUsedTables();
        }
        Assertions.assertEquals(4, manager.getSqlCaches().estimatedSize(),
                "VISIBLE must publish versions without walking or evicting cached queries under table write locks");
        assertCacheHit(first, true);
        assertCacheHit(second, false);
        assertCacheHit(whole, false);
        assertCacheHit(other, true);
        Assertions.assertEquals(2, manager.getSqlCaches().estimatedSize());
        Assertions.assertTrue(aggregates.invalidated.isEmpty());
    }

    @ParameterizedTest
    @CsvSource({"false", "true"})
    void transactionReplayChecksDataWhenVisibleButNotWhenCommitted(boolean partitioned) throws Exception {
        OlapTable table = partitioned ? target : (OlapTable) database.getTableOrMetaException("plain");
        String partitionName = partitioned ? "p1" : table.getName();
        String query = "SELECT id FROM " + table.getName();
        prepareCachedQuery(query, table);
        publishCachedQuery(false, query);
        long oldVersion = table.getVisibleVersion();
        TransactionState transaction = committedTransaction(table, partitionName);
        replay(OperationType.OP_UPSERT_TRANSACTION_STATE, transaction);
        Assertions.assertEquals(oldVersion, table.getVisibleVersion());
        assertCacheHit(query, true);

        transaction.setTransactionStatus(TransactionStatus.VISIBLE);
        replay(OperationType.OP_UPSERT_TRANSACTION_STATE, transaction);
        Assertions.assertEquals(oldVersion + 1, table.getVisibleVersion());
        Assertions.assertEquals(1, Env.getCurrentEnv().getSqlCacheManager().getSqlCaches().estimatedSize());
        assertCacheHit(query, false);
        Assertions.assertEquals(0, Env.getCurrentEnv().getSqlCacheManager().getSqlCaches().estimatedSize());
        Assertions.assertTrue(aggregates.invalidated.isEmpty());
    }

    private TransactionState committedTransaction(OlapTable table, String partitionName) throws Exception {
        long now = System.currentTimeMillis();
        TransactionState transaction = new TransactionState(database.getId(), ImmutableList.of(table.getId()),
                Env.getCurrentEnv().getNextId(), "cache_replay_visible", null,
                TransactionState.LoadJobSourceType.FRONTEND,
                new TransactionState.TxnCoordinator(TransactionState.TxnSourceType.FE, 0, "127.0.0.1", now),
                -1, 10000);
        TableCommitInfo commit = new TableCommitInfo(table.getId());
        commit.setVersion(table.getVisibleVersion() + 1);
        commit.setVersionTime(now);
        Partition partition = table.getPartition(partitionName);
        commit.addPartitionCommitInfo(new PartitionCommitInfo(partition.getId(), "",
                partition.getVisibleVersion() + 1, now, false));
        transaction.putIdToTableCommitInfo(table.getId(), commit);
        transaction.setCommitTime(now);
        transaction.setFinishTime(now);
        transaction.setTransactionStatus(TransactionStatus.COMMITTED);
        return transaction;
    }

    private void assertCacheHit(String query, boolean expected) {
        try (StatementContext lookup = new StatementContext(connectContext, new OriginStatement(query, 0))) {
            connectContext.setStatementContext(lookup);
            Assertions.assertEquals(expected,
                    Env.getCurrentEnv().getSqlCacheManager().tryParseSql(connectContext, query).isPresent(), query);
        }
    }

    @Test
    void nonPartitionedCacheChecksSchemaAndChangesBackendKey() throws Exception {
        OlapTable table = (OlapTable) database.getTableOrMetaException("plain");
        String query = "SELECT * FROM plain";
        SqlCacheContext cached = prepareCachedQuery(query, table);
        Env env = Env.getCurrentEnv();
        env.getSqlCacheManager().tryAddFeSqlCache(connectContext, query);
        String oldKey = cached.getUsedTables().values().iterator().next().getCacheKey();
        try (StatementContext lookup = new StatementContext(connectContext, new OriginStatement(query, 0))) {
            connectContext.setStatementContext(lookup);
            Assertions.assertTrue(env.getSqlCacheManager().tryParseSql(connectContext, query).isPresent());
        }
        // Model a plan published after the eager invalidation has already run.
        table.getIndexMetaByIndexId(table.getBaseIndexId()).setSchemaVersion(table.getBaseSchemaVersion() + 1);
        SqlCacheContext current = new SqlCacheContext(UserIdentity.ROOT);
        current.addUsedTable(table);
        Assertions.assertNotEquals(oldKey, current.getUsedTables().values().iterator().next().getCacheKey());
        try (StatementContext lookup = new StatementContext(connectContext, new OriginStatement(query, 0))) {
            connectContext.setStatementContext(lookup);
            Assertions.assertFalse(env.getSqlCacheManager().tryParseSql(connectContext, query).isPresent());
        }
        Assertions.assertEquals(0, env.getSqlCacheManager().getSqlCaches().estimatedSize());
    }

    @ParameterizedTest
    @CsvSource({"false,false", "false,true", "true,false", "true,true"})
    void metadataReplayRejectsInFlightPublication(boolean rename, boolean backend) throws Exception {
        target.getPartition("p1").updateVisibleVersionAndTime(3L, 123456L);
        String query = "SELECT id FROM target PARTITION(p1)";
        SqlCacheContext cached = prepareCachedQuery(query, target);
        StatementContext statement = connectContext.getStatementContext();
        SqlCacheContext unrelated = prepareCachedQuery("SELECT id FROM control", control);
        connectContext.setStatementContext(statement);
        NereidsSqlCacheManager manager = Env.getCurrentEnv().getSqlCacheManager();
        long tableVersion = target.getVisibleVersion();
        long topologyVersion = target.getPartitionTopologyVersion();
        int schemaVersion = target.getBaseSchemaVersion();

        replayPartitionMetadataChange(rename);

        Assertions.assertEquals(tableVersion, target.getVisibleVersion());
        Assertions.assertEquals(topologyVersion, target.getPartitionTopologyVersion());
        Assertions.assertEquals(schemaVersion, target.getBaseSchemaVersion());
        publishCachedQuery(backend, query);
        Assertions.assertEquals(0, manager.getSqlCaches().estimatedSize(),
                "an executing query must not republish its old metadata dependencies");
        Assertions.assertTrue(cached.supportSqlCache());
        Assertions.assertFalse(cached.metadataVersionsMatch());
        Assertions.assertTrue(unrelated.metadataVersionsMatch());
    }

    @ParameterizedTest
    @CsvSource({"false", "true"})
    void metadataReplayRejectsContextPutAfterEviction(boolean rename) throws Exception {
        target.getPartition("p1").updateVisibleVersionAndTime(3L, 123456L);
        String query = "SELECT id FROM target PARTITION(p1)";
        SqlCacheContext cached = prepareCachedQuery(query, target);
        NereidsSqlCacheManager manager = Env.getCurrentEnv().getSqlCacheManager();
        manager.tryAddFeSqlCache(connectContext, query);
        String key = manager.getSqlCaches().asMap().keySet().iterator().next();

        replayPartitionMetadataChange(rename);
        Assertions.assertEquals(0, manager.getSqlCaches().estimatedSize());
        // Model invalidation between the publisher's final check and its put.
        manager.getSqlCaches().put(key, cached);

        try (StatementContext lookup = new StatementContext(connectContext, new OriginStatement(query, 0))) {
            connectContext.setStatementContext(lookup);
            Assertions.assertFalse(manager.tryParseSql(connectContext, query).isPresent(),
                    "a late put must not make an invalidated context usable again");
        }
        Assertions.assertEquals(0, manager.getSqlCaches().estimatedSize());
    }

    @ParameterizedTest
    @CsvSource({"false", "true"})
    void publicationValidatesDataWithoutAnInvalidationNotification(boolean backend) throws Exception {
        target.getPartition("p1").updateVisibleVersionAndTime(3L, 123456L);
        String query = "SELECT id FROM target PARTITION(p1)";
        SqlCacheContext cached = prepareCachedQuery(query, target);
        target.getPartition("p1").updateVisibleVersionAndTime(4L, 123457L);
        target.updateVisibleVersionAndTime(target.getVisibleVersion() + 1, 123457L);
        Assertions.assertTrue(cached.metadataVersionsMatch());
        NereidsSqlCacheManager manager = Env.getCurrentEnv().getSqlCacheManager();
        publishCachedQuery(backend, query);
        Assertions.assertEquals(0, manager.getSqlCaches().estimatedSize());
    }

    @ParameterizedTest
    @CsvSource({"false,false", "false,true", "true,false", "true,true"})
    void publicationPreservesUnchangedPartitionDependencies(boolean backend, boolean writeOtherPartition)
            throws Exception {
        String query = "SELECT id FROM target PARTITION(p1)";
        SqlCacheContext cached = prepareCachedQuery(query, target);
        if (writeOtherPartition) {
            target.writeLock();
            try {
                Partition p2 = target.getPartition("p2");
                p2.updateVisibleVersionAndTime(p2.getVisibleVersion() + 1, 123457L);
                target.updateVisibleVersionAndTime(target.getVisibleVersion() + 1, 123457L);
            } finally {
                target.writeUnlock();
            }
        }
        publishCachedQuery(backend, query);
        Assertions.assertTrue(cached.metadataVersionsMatch());
        Assertions.assertEquals(1, Env.getCurrentEnv().getSqlCacheManager().getSqlCaches().estimatedSize());
    }

    private void publishCachedQuery(boolean backend, String query) {
        NereidsSqlCacheManager manager = Env.getCurrentEnv().getSqlCacheManager();
        if (backend) {
            CacheAnalyzer analyzer = Mockito.mock(CacheAnalyzer.class);
            Mockito.when(analyzer.getCache()).thenReturn(Mockito.mock(SqlCache.class));
            Mockito.when(analyzer.getScanTables()).thenReturn(ImmutableList.of());
            manager.tryAddBeCache(connectContext, query, analyzer);
        } else {
            manager.tryAddFeSqlCache(connectContext, query);
        }
    }

    private void replayPartitionMetadataChange(boolean rename) throws Exception {
        Partition partition = target.getPartition("p1");
        if (rename) {
            replay(OperationType.OP_RENAME_PARTITION, TableInfo.createForPartitionRename(
                    database.getId(), target.getId(), partition.getId(), "p1", "renamed_partition"));
        } else {
            replay(OperationType.OP_SET_PARTITION_VERSION, new SetPartitionVersionOperationLog(
                    database.getFullName(), target.getName(), partition.getId(), 2L));
        }
    }

    @ParameterizedTest
    @CsvSource({"database", "catalog", "all"})
    void namespaceInvalidationReachesExecutingQueries(String scope) {
        SqlCacheContext cached = prepareCachedQuery("SELECT id FROM target", target);
        StatementContext statement = connectContext.getStatementContext();
        // A constant statement has no table dependencies.
        StatementContext constantStatement = new StatementContext(connectContext, new OriginStatement("SELECT 1", 0));
        SqlCacheContext constant = constantStatement.getSqlCacheContext().get();
        connectContext.setStatementContext(statement);
        NereidsSqlCacheManager manager = Env.getCurrentEnv().getSqlCacheManager();
        // Replacing the result-cache container must preserve dependency revisions.
        NereidsSqlCacheManager.updateConfig();
        switch (scope) {
            case "database":
                Env.getCurrentEnv().onDatabaseChanged(InternalCatalog.INTERNAL_CATALOG_NAME, "cache_replay");
                break;
            case "catalog":
                Env.getCurrentEnv().onCatalogChanged(InternalCatalog.INTERNAL_CATALOG_NAME);
                break;
            case "all":
                manager.invalidateAll();
                break;
            default:
                throw new AssertionError(scope);
        }
        manager.tryAddFeSqlCache(connectContext, "SELECT id FROM target");
        Assertions.assertEquals(0, manager.getSqlCaches().estimatedSize());
        Assertions.assertFalse(cached.metadataVersionsMatch());
        Assertions.assertEquals(!scope.equals("all"), constant.metadataVersionsMatch());
    }

    private SqlCacheContext prepareCachedQuery(String query, OlapTable table) {
        return prepareCachedQuery(query, table, "p1");
    }

    private SqlCacheContext prepareCachedQuery(String query, OlapTable table, String partitionName) {
        StatementContext statement = new StatementContext(connectContext, new OriginStatement(query, 0));
        connectContext.setStatementContext(statement);
        SqlCacheContext cached = statement.getSqlCacheContext().get();
        cached.addUsedTable(table);
        if (table.isPartitionedTable() && partitionName != null) {
            Partition partition = table.getPartition(partitionName);
            cached.addOlapScan(table, ImmutableMap.of(partition.getId(), partition.getCachedVisibleVersion()));
            ScanTable scan = new ScanTable(new FullTableName(
                    InternalCatalog.INTERNAL_CATALOG_NAME, database.getFullName(), table.getName()));
            scan.addScanPartition(partition.getId());
            cached.addScanTable(scan, table);
        }
        cached.setPhysicalPlan("cached plan");
        cached.setColLabels(ImmutableList.of("id", "v"));
        cached.setFieldInfos(ImmutableList.of());
        cached.setResultExprs(ImmutableList.of());
        cached.setQueryId(new TUniqueId(1, 1));
        cached.setResultSetInFe(new CommonResultSet(
                new CommonResultSet.CommonResultSetMetaData(ImmutableList.of()), ImmutableList.of()));
        connectContext.setQueryId(new TUniqueId(1, 1));
        return cached;
    }

    @Test
    void databaseInvalidationPreservesOtherNamespaces() {
        NereidsSqlCacheManager manager = Env.getCurrentEnv().getSqlCacheManager();
        warmSql("target", target);
        SqlCacheContext other = new SqlCacheContext(UserIdentity.ROOT);
        manager.getSqlCaches().put("constant", other);
        Env.getCurrentEnv().onDatabaseChanged(InternalCatalog.INTERNAL_CATALOG_NAME, "cache_replay");
        Assertions.assertNull(manager.getSqlCaches().getIfPresent("target"));
        Assertions.assertNotNull(manager.getSqlCaches().getIfPresent("constant"));
    }

    @Test
    void masterAlterViewDefInvalidatesSqlCacheAndCommentPreservesCaches() throws Exception {
        executeNereidsSql("DROP MATERIALIZED VIEW IF EXISTS cache_replay.master_view_mv");
        executeNereidsSql("DROP VIEW IF EXISTS cache_replay.master_view");
        createView("CREATE VIEW cache_replay.master_view AS SELECT id FROM cache_replay.target");
        createMvByNereids("CREATE MATERIALIZED VIEW cache_replay.master_view_mv "
                + "BUILD DEFERRED REFRESH COMPLETE ON MANUAL "
                + "DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES ('replication_num'='1') "
                + "AS SELECT id FROM cache_replay.master_view");
        View view = (View) database.getTableOrMetaException("master_view");
        MTMV dependentMv = (MTMV) database.getTableOrMetaException("master_view_mv");
        MTMVState initialState = dependentMv.getStatus().getState();
        Assertions.assertNotEquals(MTMVState.SCHEMA_CHANGE, initialState);
        warmBothTables();
        SqlCacheContext viewContext = warmSqlWithView("master_view_query", target, view);

        executeNereidsSql("ALTER VIEW cache_replay.master_view MODIFY COMMENT 'doc only'");
        Assertions.assertNotNull(Env.getCurrentEnv().getSqlCacheManager().getSqlCaches()
                .getIfPresent("master_view_query"), "comment-only ALTER VIEW must preserve SQL cache");
        Assertions.assertEquals(initialState, dependentMv.getStatus().getState(),
                "comment-only ALTER VIEW must keep dependent MTMV state unchanged");
        Assertions.assertEquals(2, Env.getCurrentEnv().getSortedPartitionsCacheManager()
                .getPartitionCaches().estimatedSize());
        Assertions.assertTrue(aggregates.invalidated.isEmpty());

        replay(OperationType.OP_MODIFY_VIEW_DEF, new AlterViewInfo(database.getId(), view.getId(),
                "", ImmutableList.of(), ImmutableMap.of(), "replayed doc only"));
        Assertions.assertEquals(initialState, dependentMv.getStatus().getState(),
                "replayed comment-only ALTER VIEW must keep dependent MTMV state unchanged");

        executeNereidsSql("ALTER VIEW cache_replay.master_view AS SELECT v FROM cache_replay.target");
        Assertions.assertNull(Env.getCurrentEnv().getSqlCacheManager().getSqlCaches()
                .getIfPresent("master_view_query"), "master ALTER VIEW definition must invalidate SQL cache");
        Assertions.assertFalse(viewContext.metadataVersionsMatch());
        Assertions.assertEquals(MTMVState.SCHEMA_CHANGE, dependentMv.getStatus().getState(),
                "ALTER VIEW definition change must mark dependent MTMV SCHEMA_CHANGE");
        Assertions.assertNotNull(Env.getCurrentEnv().getSqlCacheManager().getSqlCaches().getIfPresent("control"));
        Assertions.assertEquals(2, Env.getCurrentEnv().getSortedPartitionsCacheManager()
                .getPartitionCaches().estimatedSize());
        Assertions.assertTrue(aggregates.invalidated.isEmpty());
    }

    @Test
    void masterAddAndDropConstraintInvalidatesSqlCache() throws Exception {
        warmBothTables();
        executeNereidsSql("ALTER TABLE cache_replay.target ADD CONSTRAINT pk_id PRIMARY KEY (id)");
        NereidsSqlCacheManager manager = Env.getCurrentEnv().getSqlCacheManager();
        Assertions.assertNull(manager.getSqlCaches().getIfPresent("target"),
                "master ADD CONSTRAINT must invalidate SQL cache");
        Assertions.assertNotNull(manager.getSqlCaches().getIfPresent("control"));
        Assertions.assertEquals(2, Env.getCurrentEnv().getSortedPartitionsCacheManager()
                .getPartitionCaches().estimatedSize(), "constraint change must preserve sorted partitions cache");
        Assertions.assertTrue(aggregates.invalidated.isEmpty(),
                "constraint change must preserve simple aggregate cache");

        warmSql("target", target);
        executeNereidsSql("ALTER TABLE cache_replay.control ADD CONSTRAINT fk_id FOREIGN KEY (id) "
                + "REFERENCES cache_replay.target(id)");
        Assertions.assertNull(manager.getSqlCaches().getIfPresent("control"),
                "master ADD FK must invalidate child table SQL cache");
        Assertions.assertNull(manager.getSqlCaches().getIfPresent("target"),
                "master ADD FK must invalidate referenced PK table SQL cache");

        warmSql("target", target);
        warmSql("control", control);
        executeNereidsSql("ALTER TABLE cache_replay.target DROP CONSTRAINT pk_id");
        Assertions.assertNull(manager.getSqlCaches().getIfPresent("target"),
                "master DROP PK must invalidate table SQL cache");
        Assertions.assertNull(manager.getSqlCaches().getIfPresent("control"),
                "master cascade DROP PK must invalidate referencing FK table SQL cache");
        Assertions.assertEquals(2, Env.getCurrentEnv().getSortedPartitionsCacheManager()
                .getPartitionCaches().estimatedSize());
        Assertions.assertTrue(aggregates.invalidated.isEmpty());
    }

    @Test
    void masterDatabaseDdlInvalidatesDatabaseCaches() throws Exception {
        executeNereidsSql("DROP DATABASE IF EXISTS cache_db_ops FORCE");
        executeNereidsSql("DROP DATABASE IF EXISTS cache_db_ops_renamed FORCE");
        createDatabase("cache_db_ops");
        createTable("CREATE TABLE cache_db_ops.t1 (id INT, v INT) DUPLICATE KEY(id) "
                + "PARTITION BY RANGE(id) (PARTITION p1 VALUES LESS THAN (10)) "
                + "DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES ('replication_num'='1')");
        Database opsDb = Env.getCurrentInternalCatalog().getDbOrMetaException("cache_db_ops");
        OlapTable t1 = (OlapTable) opsDb.getTableOrMetaException("t1");
        getSQLPlanOrErrorMsg("SELECT id FROM cache_db_ops.t1 WHERE id=1");
        getSQLPlanOrErrorMsg("SELECT id FROM cache_replay.control WHERE id=1");
        warmSql("ops_t1", t1);
        warmSql("control", control);
        Assertions.assertEquals(2, Env.getCurrentEnv().getSortedPartitionsCacheManager()
                .getPartitionCaches().estimatedSize());

        executeNereidsSql("ALTER DATABASE cache_db_ops RENAME cache_db_ops_renamed");
        NereidsSqlCacheManager manager = Env.getCurrentEnv().getSqlCacheManager();
        Assertions.assertNull(manager.getSqlCaches().getIfPresent("ops_t1"),
                "master RENAME DATABASE must invalidate database SQL cache");
        Assertions.assertNotNull(manager.getSqlCaches().getIfPresent("control"));
        Assertions.assertEquals(1, Env.getCurrentEnv().getSortedPartitionsCacheManager()
                .getPartitionCaches().estimatedSize(),
                "master RENAME DATABASE must invalidate database sorted partitions cache");

        getSQLPlanOrErrorMsg("SELECT id FROM cache_db_ops_renamed.t1 WHERE id=1");
        warmSql("ops_t1_renamed", t1);
        executeNereidsSql("DROP DATABASE cache_db_ops_renamed");
        Assertions.assertNull(manager.getSqlCaches().getIfPresent("ops_t1_renamed"),
                "master DROP DATABASE must invalidate database SQL cache");
        Assertions.assertNotNull(manager.getSqlCaches().getIfPresent("control"));
        Assertions.assertEquals(1, Env.getCurrentEnv().getSortedPartitionsCacheManager()
                .getPartitionCaches().estimatedSize(),
                "master DROP DATABASE must invalidate database sorted partitions cache");
    }

    @Test
    void masterRecoverPartitionAndTableInvalidateAllCaches() throws Exception {
        executeNereidsSql("ALTER TABLE cache_replay.target DROP PARTITION p2");
        warmBothTables();
        aggregates.invalidated.clear();

        executeNereidsSql("RECOVER PARTITION p2 FROM cache_replay.target");
        assertTargetInvalidated();

        executeNereidsSql("DROP TABLE cache_replay.target");
        SqlCacheContext staleName = warmSql("target", target);
        aggregates.invalidated.clear();
        executeNereidsSql("RECOVER TABLE cache_replay.target");
        Assertions.assertNull(Env.getCurrentEnv().getSqlCacheManager().getSqlCaches().getIfPresent("target"),
                "master RECOVER TABLE must invalidate SQL cache");
        Assertions.assertFalse(staleName.metadataVersionsMatch());
        Assertions.assertTrue(aggregates.invalidated.contains(target.getId()));
    }

    @Test
    void replayScopedInvalidationPreservesUnaffectedCaches() throws Exception {
        executeNereidsSql("DROP VIEW IF EXISTS cache_replay.replay_comment_view");
        createView("CREATE VIEW cache_replay.replay_comment_view AS SELECT id FROM cache_replay.target");
        View view = (View) database.getTableOrMetaException("replay_comment_view");
        warmBothTables();
        warmSqlWithView("view_comment_only", target, view);

        // Pure operational metadata and comment-only view replays must preserve all caches.
        replay(OperationType.OP_MODIFY_TABLE_COLOCATE, new TablePropertyInfo(database.getId(), target.getId(),
                new ColocateTableIndex.GroupId(database.getId(), 1L), ImmutableMap.of()));
        replay(OperationType.OP_MODIFY_VIEW_DEF, new AlterViewInfo(database.getId(), view.getId(),
                "", ImmutableList.of(), ImmutableMap.of(), "comment only"));
        NereidsSqlCacheManager manager = Env.getCurrentEnv().getSqlCacheManager();
        Assertions.assertNotNull(manager.getSqlCaches().getIfPresent("target"));
        Assertions.assertNotNull(manager.getSqlCaches().getIfPresent("view_comment_only"));
        Assertions.assertEquals(2, Env.getCurrentEnv().getSortedPartitionsCacheManager()
                .getPartitionCaches().estimatedSize());
        Assertions.assertTrue(aggregates.invalidated.isEmpty());

        // Partition rename invalidates SQL cache while preserving sorted partitions and simple aggregates.
        Partition p1 = target.getPartition("p1");
        replay(OperationType.OP_RENAME_PARTITION, TableInfo.createForPartitionRename(
                database.getId(), target.getId(), p1.getId(), "p1", "p1_renamed"));
        Assertions.assertNull(manager.getSqlCaches().getIfPresent("target"));
        Assertions.assertNotNull(manager.getSqlCaches().getIfPresent("control"));
        Assertions.assertEquals(2, Env.getCurrentEnv().getSortedPartitionsCacheManager()
                .getPartitionCaches().estimatedSize());
        Assertions.assertTrue(aggregates.invalidated.isEmpty());

        // Admin partition version change invalidates SQL and simple aggregates while preserving sorted partitions.
        warmSql("target", target);
        replay(OperationType.OP_SET_PARTITION_VERSION, new SetPartitionVersionOperationLog(
                database.getFullName(), target.getName(), p1.getId(), 5L));
        Assertions.assertNull(manager.getSqlCaches().getIfPresent("target"));
        Assertions.assertTrue(aggregates.invalidated.contains(target.getId()));
        Assertions.assertEquals(2, Env.getCurrentEnv().getSortedPartitionsCacheManager()
                .getPartitionCaches().estimatedSize());
    }

    @Test
    void commentAndOperationalPropertiesPreserveAllCaches() throws Exception {
        warmBothTables();
        executeNereidsSql("ALTER TABLE cache_replay.target MODIFY COMMENT 'table doc'");
        executeNereidsSql("ALTER TABLE cache_replay.target MODIFY COLUMN v COMMENT 'col doc'");
        executeNereidsSql("ALTER TABLE cache_replay.target SET ('disable_auto_compaction'='true')");
        executeNereidsSql("ALTER TABLE cache_replay.target MODIFY DISTRIBUTION DISTRIBUTED BY HASH(id) BUCKETS 2");
        replay(OperationType.OP_MODIFY_COMMENT,
                ModifyCommentOperationLog.forTable(database.getId(), target.getId(), "replayed doc"));
        replay(OperationType.OP_MODIFY_TABLE_PROPERTIES, new ModifyTablePropertyOperationLog(
                database.getId(), target.getId(), target.getName(),
                ImmutableMap.of("disable_auto_compaction", "false")));

        NereidsSqlCacheManager manager = Env.getCurrentEnv().getSqlCacheManager();
        Assertions.assertNotNull(manager.getSqlCaches().getIfPresent("target"),
                "comment and operational properties must preserve SQL cache");
        Assertions.assertEquals(2, Env.getCurrentEnv().getSortedPartitionsCacheManager()
                .getPartitionCaches().estimatedSize(),
                "comment and operational properties must preserve sorted partitions cache");
        Assertions.assertTrue(aggregates.invalidated.isEmpty(),
                "comment and operational properties must preserve simple aggregate cache");

        replay(OperationType.OP_MODIFY_TABLE_PROPERTIES, new ModifyTablePropertyOperationLog(
                database.getId(), target.getId(), target.getName(),
                ImmutableMap.of(RowTtlConfig.TTL_PROPERTY, "1 DAY")));
        Assertions.assertNull(manager.getSqlCaches().getIfPresent("target"),
                "TTL property change must invalidate SQL cache");
        Assertions.assertTrue(aggregates.invalidated.contains(target.getId()),
                "TTL property change must invalidate simple aggregate cache");
        Assertions.assertEquals(2, Env.getCurrentEnv().getSortedPartitionsCacheManager()
                .getPartitionCaches().estimatedSize(),
                "TTL property change must preserve sorted partitions cache");
    }

    @Test
    void emptyAddPartitionPreservesSqlCacheUntilDataChanges() throws Exception {
        String query = "SELECT id FROM target WHERE id >= 5";
        prepareCachedQuery(query, target, "p1");
        publishCachedQuery(false, query);
        getSQLPlanOrErrorMsg("SELECT id FROM cache_replay.target WHERE id=1");
        getSQLPlanOrErrorMsg("SELECT id FROM cache_replay.control WHERE id=1");
        Assertions.assertEquals(2, Env.getCurrentEnv().getSortedPartitionsCacheManager()
                .getPartitionCaches().estimatedSize());
        assertCacheHit(query, true);

        // Adding a temporary partition must not evict any cache.
        executeNereidsSql("ALTER TABLE cache_replay.target ADD TEMPORARY PARTITION tp3 VALUES LESS THAN (30)");
        assertCacheHit(query, true);
        Assertions.assertEquals(2, Env.getCurrentEnv().getSortedPartitionsCacheManager()
                .getPartitionCaches().estimatedSize());
        Assertions.assertTrue(aggregates.invalidated.isEmpty());

        // Adding a formal empty partition must invalidate sorted partitions cache so new ranges are visible,
        // while preserving SQL cache and simple aggregate cache until data actually changes.
        executeNereidsSql("ALTER TABLE cache_replay.target ADD PARTITION p3 VALUES LESS THAN (30)");
        Assertions.assertEquals(1, Env.getCurrentEnv().getSortedPartitionsCacheManager()
                .getPartitionCaches().estimatedSize(),
                "formal ADD PARTITION must invalidate sorted partitions cache on master");
        assertCacheHit(query, true);
        Assertions.assertTrue(aggregates.invalidated.isEmpty(),
                "empty ADD PARTITION must preserve simple aggregate cache");

        // Once data is written into the newly added partition, table version advances and the changed
        // partition topology version must invalidate the cached query so rows in p3 are never missed.
        TransactionState transaction = committedTransaction(target, "p3");
        transaction.setTransactionStatus(TransactionStatus.VISIBLE);
        replay(OperationType.OP_UPSERT_TRANSACTION_STATE, transaction);
        assertCacheHit(query, false);
    }

    @Test
    void visibleDmlPreservesSortedPartitionsCache() throws Exception {
        getSQLPlanOrErrorMsg("SELECT id FROM cache_replay.target WHERE id=1");
        NereidsSortedPartitionsCacheManager sorted = Env.getCurrentEnv().getSortedPartitionsCacheManager();
        Assertions.assertEquals(1, sorted.getPartitionCaches().estimatedSize());
        Object beforeEntry = sorted.getPartitionCaches().asMap().values().iterator().next();

        TransactionState transaction = committedTransaction(target, "p2");
        transaction.setTransactionStatus(TransactionStatus.VISIBLE);
        replay(OperationType.OP_UPSERT_TRANSACTION_STATE, transaction);

        getSQLPlanOrErrorMsg("SELECT id FROM cache_replay.target WHERE id=1");
        Assertions.assertEquals(1, sorted.getPartitionCaches().estimatedSize());
        Object afterEntry = sorted.getPartitionCaches().asMap().values().iterator().next();
        Assertions.assertSame(beforeEntry, afterEntry,
                "DML visible version updates must reuse sorted partitions cache without rebuilding");
    }

    @Test
    void dropTemporaryPartitionInvalidatesSqlCacheOnly() throws Exception {
        executeNereidsSql("ALTER TABLE cache_replay.target ADD TEMPORARY PARTITION tp_drop VALUES LESS THAN (30)");
        warmBothTables();
        aggregates.invalidated.clear();

        executeNereidsSql("ALTER TABLE cache_replay.target DROP TEMPORARY PARTITION tp_drop");
        NereidsSqlCacheManager manager = Env.getCurrentEnv().getSqlCacheManager();
        Assertions.assertNull(manager.getSqlCaches().getIfPresent("target"),
                "master DROP TEMPORARY PARTITION must invalidate SQL cache");
        Assertions.assertNotNull(manager.getSqlCaches().getIfPresent("control"));
        Assertions.assertEquals(2, Env.getCurrentEnv().getSortedPartitionsCacheManager()
                .getPartitionCaches().estimatedSize(),
                "DROP TEMPORARY PARTITION must preserve sorted partitions cache");
        Assertions.assertTrue(aggregates.invalidated.isEmpty(),
                "DROP TEMPORARY PARTITION must preserve simple aggregate cache");

        executeNereidsSql("ALTER TABLE cache_replay.target ADD TEMPORARY PARTITION tp_replay VALUES LESS THAN (40)");
        Partition tpReplay = target.getPartition("tp_replay", true);
        warmSql("target", target);
        replay(OperationType.OP_DROP_PARTITION, new DropPartitionInfo(
                database.getId(), target.getId(), tpReplay.getId(), "tp_replay",
                true, true, -1L, 0L, target.getVisibleVersionTime()));
        Assertions.assertNull(manager.getSqlCaches().getIfPresent("target"),
                "replay DROP TEMPORARY PARTITION must invalidate SQL cache");
        Assertions.assertEquals(2, Env.getCurrentEnv().getSortedPartitionsCacheManager()
                .getPartitionCaches().estimatedSize());
        Assertions.assertTrue(aggregates.invalidated.isEmpty());
    }

    @Test
    void cloudAddPartitionReplayInvalidatesSqlAndAggregateCaches() throws Exception {
        warmBothTables();
        OlapTableSqlCacheVersion cachedVersion = new OlapTableSqlCacheVersion(target, target.getVisibleVersion());
        long p1Id = target.getPartition("p1").getId();
        cachedVersion.addScan(target, ImmutableMap.of(p1Id, target.getPartition(p1Id).getVisibleVersion()));
        Assertions.assertTrue(cachedVersion.isUsable());

        Partition p3 = new Partition(999001L, "p3_cloud",
                new MaterializedIndex(target.getBaseIndexId(), IndexState.NORMAL),
                target.getDefaultDistributionInfo());
        Range<PartitionKey> range = Range.closedOpen(
                PartitionKey.createPartitionKey(ImmutableList.of(new PartitionValue("20")),
                        target.getPartitionInfo().getPartitionColumns()),
                PartitionKey.createPartitionKey(ImmutableList.of(new PartitionValue("30")),
                        target.getPartitionInfo().getPartitionColumns()));
        PartitionPersistInfo addInfo = new PartitionPersistInfo(
                database.getId(), target.getId(), p3, range, ListPartitionItem.DUMMY_ITEM,
                target.getPartitionInfo().getDataProperty(p1Id),
                target.getPartitionInfo().getReplicaAllocation(p1Id),
                false, false, true);

        String originalCloudId = Config.cloud_unique_id;
        Config.cloud_unique_id = "test_cloud_unique_id";
        try {
            replay(OperationType.OP_ADD_PARTITION, addInfo);
        } finally {
            Config.cloud_unique_id = originalCloudId;
        }
        assertTargetInvalidated();
        Assertions.assertFalse(cachedVersion.matches(target, target.getVisibleVersion()),
                "cloud OP_ADD_PARTITION replay must reject cached SQL versions even at unchanged table version");
    }

    @Test
    void cloudLiveAddPartitionInvalidatesSqlAndAggregateCaches() throws Exception {
        warmBothTables();
        OlapTableSqlCacheVersion cachedVersion = new OlapTableSqlCacheVersion(target, target.getVisibleVersion());
        long p1Id = target.getPartition("p1").getId();
        cachedVersion.addScan(target, ImmutableMap.of(p1Id, target.getPartition(p1Id).getVisibleVersion()));
        Assertions.assertTrue(cachedVersion.isUsable());
        AtomicBoolean writeLockHeldDuringInvalidation = new AtomicBoolean(true);
        aggregates.onInvalidate = () -> writeLockHeldDuringInvalidation.set(target.isWriteLockHeldByCurrentThread());

        String originalCloudId = Config.cloud_unique_id;
        Config.cloud_unique_id = "test_cloud_unique_id";
        try {
            executeNereidsSql("ALTER TABLE cache_replay.target ADD PARTITION p3_cloud_live VALUES LESS THAN (30)");
        } finally {
            Config.cloud_unique_id = originalCloudId;
        }
        assertTargetInvalidated();
        Assertions.assertFalse(writeLockHeldDuringInvalidation.get(),
                "ADD PARTITION must release table write lock before evicting derived caches");
        Assertions.assertFalse(cachedVersion.matches(target, target.getVisibleVersion()),
                "cloud leader live ADD PARTITION must reject cached SQL versions even at unchanged table version");
    }

    @Test
    void wholeTableSqlCacheFencedImmediatelyByTopologyVersionWithoutEviction() throws Exception {
        String query = "SELECT count(*) FROM target";
        SqlCacheContext context = prepareCachedQuery(query, target, "p1");
        context.useOlapTableVersion(target);
        publishCachedQuery(false, query);
        assertCacheHit(query, true);

        // Native empty add keeps sqlCacheTopologyVersion unchanged, preserving whole-table SQL cache.
        Partition nativeEmpty = new Partition(999101L, "p_native_empty",
                new MaterializedIndex(target.getBaseIndexId(), IndexState.NORMAL),
                target.getDefaultDistributionInfo());
        target.addEmptyPartition(nativeEmpty);
        assertCacheHit(query, true);

        // Cloud/destructive addPartition bumps sqlCacheTopologyVersion under the lock, fencing
        // whole-table SQL cache immediately even before onTableChanged runs.
        Partition cloudAdded = new Partition(999102L, "p_cloud_added",
                new MaterializedIndex(target.getBaseIndexId(), IndexState.NORMAL),
                target.getDefaultDistributionInfo());
        target.addPartition(cloudAdded);
        assertCacheHit(query, false);
    }

    @Test
    void perTableSecondaryIndexesTargetInvalidationsAndCleanUp() throws Exception {
        // 1. SimpleAggCacheMgr: per-table generation fence rejects invalidated columns without full-cache scans,
        // including replacement loads across light-schema-change DROP/ADD column at unchanged data version.
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            SimpleAggCacheMgr aggMgr = SimpleAggCacheMgr.createForTest(executor);
            SimpleAggCacheMgr.ColumnMinMaxKey t1c1 = new SimpleAggCacheMgr.ColumnMinMaxKey(101L, "c1");
            SimpleAggCacheMgr.ColumnMinMaxKey t1c2 = new SimpleAggCacheMgr.ColumnMinMaxKey(101L, "c2");
            SimpleAggCacheMgr.ColumnMinMaxKey t2c1 = new SimpleAggCacheMgr.ColumnMinMaxKey(202L, "c1");
            SimpleAggCacheMgr.ColumnMinMax oldVal = new SimpleAggCacheMgr.ColumnMinMax("100", "200");
            SimpleAggCacheMgr.ColumnMinMax newVal = new SimpleAggCacheMgr.ColumnMinMax("0", "0");
            aggMgr.putMinMaxForTest(t1c1, oldVal, 1L, 100L);
            aggMgr.putMinMaxForTest(t1c2, oldVal, 1L, 100L);
            aggMgr.putMinMaxForTest(t2c1, oldVal, 1L, 100L);

            // Invalidating an unrelated table must leave resident entries usable.
            aggMgr.invalidateTable(999L);
            Assertions.assertEquals("100", aggMgr.getStats(t1c1, 100L, () -> 1L).orElseThrow().minValue());
            Assertions.assertEquals("100", aggMgr.getStats(t2c1, 100L, () -> 1L).orElseThrow().minValue());

            // Invalidating table 101 must immediately reject and evict all of table 101's columns
            // even at unchanged (version=1, versionTime=100), while preserving table 202.
            aggMgr.invalidateTable(101L);
            Assertions.assertFalse(aggMgr.getStats(t1c1, 100L, () -> 1L).isPresent());
            Assertions.assertFalse(aggMgr.hasMinMaxForTest(t1c1));
            Assertions.assertFalse(aggMgr.getStats(t1c2, 100L, () -> 1L).isPresent());
            Assertions.assertFalse(aggMgr.hasMinMaxForTest(t1c2));
            Assertions.assertEquals("100", aggMgr.getStats(t2c1, 100L, () -> 1L).orElseThrow().minValue());

            // Replacement entry for table 101 must remain fenced on subsequent DDL invalidation.
            aggMgr.putMinMaxForTest(t1c1, newVal, 1L, 100L);
            Assertions.assertEquals("0", aggMgr.getStats(t1c1, 100L, () -> 1L).orElseThrow().minValue());
            aggMgr.invalidateTable(101L);
            Assertions.assertFalse(aggMgr.getStats(t1c1, 100L, () -> 1L).isPresent());
            Assertions.assertEquals("100", aggMgr.getStats(t2c1, 100L, () -> 1L).orElseThrow().minValue());

            aggMgr.invalidateTable(202L);
            Assertions.assertFalse(aggMgr.getStats(t2c1, 100L, () -> 1L).isPresent());
        } finally {
            executor.shutdownNow();
        }

        // 2. NereidsSqlCacheManager: inverted index evicts single-table and multi-table JOIN queries accurately,
        // and shrinking sql_cache_manage_num reconciles the secondary indexes.
        NereidsSqlCacheManager sql = Env.getCurrentEnv().getSqlCacheManager();
        warmSql("only_target", target);
        warmSql("only_control", control);
        SqlCacheContext joinCtx = new SqlCacheContext(UserIdentity.ROOT, sql.newMetadataSnapshot());
        joinCtx.addUsedTable(target);
        joinCtx.addUsedTable(control);
        sql.getSqlCaches().put("join_tc", joinCtx);

        sql.invalidateAboutTable(999999L, new FullTableName(
                InternalCatalog.INTERNAL_CATALOG_NAME, "cache_replay", "nonexistent"));
        Assertions.assertNotNull(sql.getSqlCaches().getIfPresent("only_target"));
        Assertions.assertNotNull(sql.getSqlCaches().getIfPresent("only_control"));
        Assertions.assertNotNull(sql.getSqlCaches().getIfPresent("join_tc"));

        sql.invalidateAboutTable(target);
        Assertions.assertNull(sql.getSqlCaches().getIfPresent("only_target"));
        Assertions.assertNull(sql.getSqlCaches().getIfPresent("join_tc"));
        Assertions.assertNotNull(sql.getSqlCaches().getIfPresent("only_control"));

        sql.invalidateAboutTable(control);
        Assertions.assertNull(sql.getSqlCaches().getIfPresent("only_control"));

        warmSql("resize_1", target);
        warmSql("resize_2", control);
        warmSql("resize_3", target);
        Config.sql_cache_manage_num = 1;
        try {
            NereidsSqlCacheManager.updateConfig();
            Assertions.assertEquals(1, sql.getSqlCaches().asMap().size());
            Assertions.assertEquals(1, sql.trackedKeyCountForTest(),
                    "shrinking sql_cache_manage_num must reconcile reverse indexes");
        } finally {
            Config.sql_cache_manage_num = 100;
            NereidsSqlCacheManager.updateConfig();
        }
        sql.invalidateAll();
        Assertions.assertEquals(0, sql.trackedKeyCountForTest());

        // 3. NereidsSortedPartitionsCacheManager: per-table ID index evicts only target even after rename,
        // reconciles on shrink, and tolerates null soft-value collection after ID removal.
        NereidsSortedPartitionsCacheManager sorted = Env.getCurrentEnv().getSortedPartitionsCacheManager();
        sorted.invalidateAll();
        getSQLPlanOrErrorMsg("SELECT id FROM cache_replay.target WHERE id=1");
        getSQLPlanOrErrorMsg("SELECT id FROM cache_replay.control WHERE id=1");
        Assertions.assertEquals(2, sorted.getPartitionCaches().estimatedSize());
        sorted.invalidateTable(999999L);
        Assertions.assertEquals(2, sorted.getPartitionCaches().estimatedSize());
        sorted.invalidateTable(target.getId());
        Assertions.assertEquals(1, sorted.getPartitionCaches().estimatedSize());
        // Recreating a table with the same name and a new ID must detach the old ID so a delayed
        // invalidation of the old ID never evicts the recreated table's sorted partitions cache.
        long oldTargetId = target.getId();
        getSQLPlanOrErrorMsg("SELECT id FROM cache_replay.target WHERE id=1");
        OlapTable recreated = Mockito.spy(target);
        Mockito.doReturn(oldTargetId + 10000L).when(recreated).getId();
        Assertions.assertTrue(sorted.get(recreated, null).isPresent());
        sorted.invalidateTable(oldTargetId);
        Assertions.assertEquals(2, sorted.getPartitionCaches().estimatedSize(),
                "invalidating retired tableId must not evict a recreated table sharing the same name");

        // Shrinking cache_partition_meta_table_manage_num must reconcile secondary indexes.
        Config.cache_partition_meta_table_manage_num = 1;
        try {
            NereidsSortedPartitionsCacheManager.updateConfig();
            Assertions.assertEquals(1, sorted.getPartitionCaches().asMap().size());
            Assertions.assertEquals(1, sorted.trackedKeyCountForTest(),
                    "shrinking cache_partition_meta_table_manage_num must reconcile secondary indexes");
        } finally {
            Config.cache_partition_meta_table_manage_num = 100;
            NereidsSortedPartitionsCacheManager.updateConfig();
        }

        // Simulate soft-value collection (null value) after table-ID invalidation already cleared keyToTableId.
        sorted.invalidateTable(recreated.getId());
        sorted.invalidateTable(control.getId());
        Assertions.assertEquals(0, sorted.getPartitionCaches().asMap().size());
        Assertions.assertEquals(0, sorted.trackedKeyCountForTest());
        Class<?> tableIdClass = Class.forName(
                "org.apache.doris.common.cache.NereidsSortedPartitionsCacheManager$TableIdentifier");
        java.lang.reflect.Constructor<?> tableIdCtor = tableIdClass.getDeclaredConstructor(
                String.class, String.class, String.class);
        tableIdCtor.setAccessible(true);
        Object missingKey = tableIdCtor.newInstance(
                InternalCatalog.INTERNAL_CATALOG_NAME, "cache_replay", "target");
        Class<?> ctxClass = Class.forName(
                "org.apache.doris.common.cache.NereidsSortedPartitionsCacheManager$PartitionCacheContext");
        java.lang.reflect.Method onEntryRemoved = NereidsSortedPartitionsCacheManager.class
                .getDeclaredMethod("onEntryRemoved", tableIdClass, ctxClass);
        onEntryRemoved.setAccessible(true);
        Assertions.assertDoesNotThrow(() -> onEntryRemoved.invoke(sorted, missingKey, null));
    }

    @Test
    void sortedPartitionsLoadRejectsStaleSnapshotAfterConcurrentPartitionAdd() throws Exception {
        OlapTable spyTable = Mockito.spy(target);
        AtomicBoolean injected = new AtomicBoolean(false);
        Mockito.doAnswer(invocation -> {
            Pair<Object, Map<Long, PartitionItem>> snapshot = Pair.of(
                    target.getPartitionTopologyVersion(),
                    new HashMap<>(target.getPartitionInfo().getIdToItem(false)));
            if (injected.compareAndSet(false, true)) {
                executeNereidsSql("ALTER TABLE cache_replay.target ADD PARTITION p3 VALUES LESS THAN (30)");
            }
            return snapshot;
        }).when(spyTable).getOriginPartitionsWithVersion(Mockito.any());

        NereidsSortedPartitionsCacheManager sorted = Env.getCurrentEnv().getSortedPartitionsCacheManager();
        sorted.invalidateAll();
        connectContext.setThreadLocalInfo();
        Optional<SortedPartitionRanges<?>> first = sorted.get(spyTable, null);
        Assertions.assertFalse(first.isPresent(),
                "stale partition snapshot built across concurrent ADD PARTITION must be discarded");
        Assertions.assertEquals(0, sorted.getPartitionCaches().estimatedSize(),
                "stale partition snapshot built across concurrent ADD PARTITION must not be cached");

        Optional<SortedPartitionRanges<?>> second = sorted.get(spyTable, null);
        Assertions.assertTrue(second.isPresent());
        Assertions.assertEquals(1, sorted.getPartitionCaches().estimatedSize());
    }

    @Test
    void onMtmvTaskResultAddedPreservesSelfRewriteCache() {
        NereidsSqlCacheManager sql = Mockito.mock(NereidsSqlCacheManager.class);
        MTMVService mtmvService = Mockito.mock(MTMVService.class);
        MTMVRelationManager relations = Mockito.mock(MTMVRelationManager.class);
        Env env = Mockito.mock(Env.class, Mockito.CALLS_REAL_METHODS);
        Mockito.when(env.getSqlCacheManager()).thenReturn(sql);
        Mockito.when(env.getMtmvService()).thenReturn(mtmvService);
        Mockito.when(mtmvService.getRelationManager()).thenReturn(relations);

        MTMV mtmv = Mockito.mock(MTMV.class);
        Mockito.when(mtmv.getId()).thenReturn(12345L);
        Mockito.when(mtmv.getName()).thenReturn("mv1");
        Mockito.when(mtmv.getDatabase()).thenReturn(database);

        env.onMtmvTaskResultAdded(mtmv);
        Mockito.verify(sql).invalidateAboutTable(Mockito.eq(12345L), Mockito.any(FullTableName.class));
        Mockito.verify(relations).invalidateRewriteCaches(
                InternalCatalog.INTERNAL_CATALOG_NAME, "cache_replay", "mv1", false);
        Mockito.verify(relations, Mockito.never()).invalidateRewriteCaches(
                InternalCatalog.INTERNAL_CATALOG_NAME, "cache_replay", "mv1");
    }

    @Test
    void simpleAggBoundExpectedTableUsesExecutedNereidsPlannerStatementContext() {
        ConnectContext internalCtx = new ConnectContext();
        internalCtx.getState().setInternal(true);
        internalCtx.setEnv(Env.getCurrentEnv());
        internalCtx.setCurrentUserIdentity(UserIdentity.ADMIN);
        internalCtx.setStartTime();
        internalCtx.setDatabase("cache_replay");
        internalCtx.getSessionVariable().setDisableNereidsRules("REWRITE_SIMPLE_AGG_TO_CONSTANT");
        internalCtx.getSessionVariable().enableSqlCache = false;
        internalCtx.getSessionVariable().enableQueryCache = false;
        internalCtx.getSessionVariable().enableMaterializedViewRewrite = false;
        try (AutoCloseConnectContext r = new AutoCloseConnectContext(internalCtx)) {
            StmtExecutor executor = new StmtExecutor(
                    r.connectContext, "SELECT count(*) FROM `internal`.`cache_replay`.`target`");
            executor.executeInternalQuery();
            Assertions.assertInstanceOf(NereidsPlanner.class, executor.planner());
            Assertions.assertTrue(r.connectContext.getStatementContext().getTables().isEmpty(),
                    "NereidsParser replaces ConnectContext.statementContext with an empty parser context");
            Assertions.assertTrue(SimpleAggCacheMgr.boundExpectedTable(executor.planner(), target.getId()),
                    "boundExpectedTable must inspect the executed NereidsPlanner StatementContext");
            Assertions.assertFalse(SimpleAggCacheMgr.boundExpectedTable(executor.planner(), control.getId()));
            Assertions.assertFalse(SimpleAggCacheMgr.boundExpectedTable(null, target.getId()));
        }
    }

    @Test
    void remoteOlapTableSortedPartitionsCacheTracksRemotePartitionsAndTableId() throws Exception {
        RemoteDorisExternalCatalog remoteCatalog = Mockito.mock(RemoteDorisExternalCatalog.class);
        RemoteDorisExternalDatabase remoteDb = Mockito.mock(RemoteDorisExternalDatabase.class);
        Mockito.when(remoteCatalog.getId()).thenReturn(88001L);
        Mockito.when(remoteCatalog.getName()).thenReturn("remote_doris_ctl");
        Mockito.when(remoteDb.getFullName()).thenReturn("cache_replay");
        Mockito.when(remoteDb.getCatalog()).thenReturn(remoteCatalog);

        long localExternalId = 990001L;
        RemoteOlapTable remote1 = RemoteOlapTable.fromOlapTable(target);
        remote1.setCatalog(remoteCatalog);
        remote1.setDatabase(remoteDb);
        remote1.setId(localExternalId);

        NereidsSortedPartitionsCacheManager sorted = Env.getCurrentEnv().getSortedPartitionsCacheManager();
        sorted.invalidateAll();
        int originalInterval = connectContext.getSessionVariable().cacheSortedPartitionIntervalSecond;
        connectContext.getSessionVariable().cacheSortedPartitionIntervalSecond = 60;
        connectContext.setThreadLocalInfo();
        try {
            Optional<SortedPartitionRanges<?>> first = sorted.get(remote1, null);
            Assertions.assertTrue(first.isPresent(),
                    "RemoteOlapTable must warm sorted partitions even under a positive interval");

            // A fresh RemoteOlapTable snapshot with unchanged remote partitions must hit the cached ranges.
            RemoteOlapTable remoteSamePartitions = RemoteOlapTable.fromOlapTable(target);
            remoteSamePartitions.setCatalog(remoteCatalog);
            remoteSamePartitions.setDatabase(remoteDb);
            remoteSamePartitions.setId(localExternalId);
            Optional<SortedPartitionRanges<?>> second = sorted.get(remoteSamePartitions, null);
            Assertions.assertTrue(second.isPresent());
            Assertions.assertSame(first.get(), second.get(),
                    "RemoteOlapTable DML-only refresh must reuse cached sorted partitions");

            // Adding a remote partition must invalidate and rebuild the cached ranges.
            executeNereidsSql("ALTER TABLE cache_replay.target ADD PARTITION p3 VALUES LESS THAN (30)");
            RemoteOlapTable remoteAfterAdd = RemoteOlapTable.fromOlapTable(target);
            remoteAfterAdd.setCatalog(remoteCatalog);
            remoteAfterAdd.setDatabase(remoteDb);
            remoteAfterAdd.setId(localExternalId);
            Optional<SortedPartitionRanges<?>> third = sorted.get(remoteAfterAdd, null);
            Assertions.assertTrue(third.isPresent());
            Assertions.assertNotSame(first.get(), third.get(),
                    "RemoteOlapTable partition addition must invalidate stale sorted partitions");

            // A remote table drop+recreate changes remoteTableId even when local external table ID stays the same.
            RemoteOlapTable remoteRecreated = RemoteOlapTable.fromOlapTable(control);
            remoteRecreated.setName(target.getName());
            remoteRecreated.setCatalog(remoteCatalog);
            remoteRecreated.setDatabase(remoteDb);
            remoteRecreated.setId(localExternalId);
            Optional<SortedPartitionRanges<?>> fourth = sorted.get(remoteRecreated, null);
            Assertions.assertTrue(fourth.isPresent());
            Assertions.assertNotSame(third.get(), fourth.get(),
                    "RemoteOlapTable remote table recreation must invalidate stale sorted partitions");
        } finally {
            connectContext.getSessionVariable().cacheSortedPartitionIntervalSecond = originalInterval;
        }
    }

    @Test
    void tableSampleQueriesAreExcludedFromSqlCache() throws Exception {
        boolean originalEnableSqlCache = connectContext.getSessionVariable().enableSqlCache;
        connectContext.getSessionVariable().enableSqlCache = true;
        connectContext.setThreadLocalInfo();
        try {
            NereidsPlanner normalPlanner = (NereidsPlanner) getSQLPlanner(
                    "SELECT SUM(v) FROM cache_replay.target");
            Assertions.assertTrue(normalPlanner.getStatementContext().getSqlCacheContext()
                    .map(SqlCacheContext::supportSqlCache).orElse(false),
                    "ordinary OLAP query should remain eligible for SQL cache");

            NereidsPlanner sampledPlanner = (NereidsPlanner) getSQLPlanner(
                    "SELECT SUM(v) FROM cache_replay.target TABLESAMPLE(1 ROWS) REPEATABLE 3");
            Assertions.assertFalse(sampledPlanner.getStatementContext().getSqlCacheContext()
                    .map(SqlCacheContext::supportSqlCache).orElse(false),
                    "TABLESAMPLE queries must be excluded from SQL cache");
        } finally {
            connectContext.getSessionVariable().enableSqlCache = originalEnableSqlCache;
        }
    }

    @Test
    void remoteDorisExternalTableReusesTopologyGenerationForSortedPartitionsCache() throws Exception {
        RemoteDorisExternalCatalog remoteCatalog = Mockito.mock(RemoteDorisExternalCatalog.class);
        RemoteDorisExternalDatabase remoteDb = Mockito.mock(RemoteDorisExternalDatabase.class);
        FeServiceClient client = Mockito.mock(FeServiceClient.class);
        Mockito.when(remoteCatalog.getId()).thenReturn(88002L);
        Mockito.when(remoteCatalog.getName()).thenReturn("remote_doris_gen_ctl");
        Mockito.when(remoteCatalog.getFeServiceClient()).thenReturn(client);
        Mockito.doReturn(remoteDb).when(remoteCatalog).getDbOrAnalysisException("cache_replay");
        Mockito.when(remoteDb.getId()).thenReturn(88003L);
        Mockito.when(remoteDb.getFullName()).thenReturn("cache_replay");
        Mockito.when(remoteDb.getRemoteName()).thenReturn("cache_replay");
        Mockito.when(remoteDb.getCatalog()).thenReturn(remoteCatalog);

        AtomicReference<OlapTable> remoteSource = new AtomicReference<>(target);
        Mockito.when(client.getOlapTable(Mockito.eq("cache_replay"), Mockito.eq("target"),
                Mockito.anyLong(), Mockito.anyList(), Mockito.anyList())).thenAnswer(invocation -> {
                    RemoteOlapTable snapshot = Mockito.spy(RemoteOlapTable.fromOlapTable(remoteSource.get()));
                    Mockito.doReturn("target").when(snapshot).getName();
                    Mockito.doNothing().when(snapshot).invalidateBackendsIfNeed();
                    return snapshot;
                });

        long localExternalId = 990002L;
        RemoteDorisExternalTable externalTable = new RemoteDorisExternalTable(
                localExternalId, "target", "target", remoteCatalog, remoteDb);

        NereidsSortedPartitionsCacheManager sorted = Env.getCurrentEnv().getSortedPartitionsCacheManager();
        sorted.invalidateAll();
        int originalInterval = connectContext.getSessionVariable().cacheSortedPartitionIntervalSecond;
        connectContext.getSessionVariable().cacheSortedPartitionIntervalSecond = 60;
        connectContext.setThreadLocalInfo();
        try {
            OlapTable snap1 = externalTable.getOlapTable();
            Object gen1 = snap1.getPartitionMetaVersion(null);
            Assertions.assertInstanceOf(Long.class, gen1,
                    "RemoteDorisExternalTable refresh must stamp an O(1) Long topology generation");
            Optional<SortedPartitionRanges<?>> first = sorted.get(snap1, null);
            Assertions.assertTrue(first.isPresent());

            // Unchanged remote partitions reuse the same O(1) generation and hit the sorted cache.
            OlapTable snap2 = externalTable.getOlapTable();
            Assertions.assertEquals(gen1, snap2.getPartitionMetaVersion(null));
            Optional<SortedPartitionRanges<?>> second = sorted.get(snap2, null);
            Assertions.assertTrue(second.isPresent());
            Assertions.assertSame(first.get(), second.get());

            // Remote partition addition allocates a new generation and rebuilds cached ranges.
            executeNereidsSql("ALTER TABLE cache_replay.target ADD PARTITION p3 VALUES LESS THAN (30)");
            OlapTable snap3 = externalTable.getOlapTable();
            Object gen3 = snap3.getPartitionMetaVersion(null);
            Assertions.assertNotEquals(gen1, gen3);
            Optional<SortedPartitionRanges<?>> third = sorted.get(snap3, null);
            Assertions.assertTrue(third.isPresent());
            Assertions.assertNotSame(first.get(), third.get());

            // Remote table drop+recreate (different remote table ID) allocates a new generation.
            remoteSource.set(control);
            OlapTable snap4 = externalTable.getOlapTable();
            Object gen4 = snap4.getPartitionMetaVersion(null);
            Assertions.assertNotEquals(gen3, gen4);
            Optional<SortedPartitionRanges<?>> fourth = sorted.get(snap4, null);
            Assertions.assertTrue(fourth.isPresent());
            Assertions.assertNotSame(third.get(), fourth.get());

            // Recreating RemoteDorisExternalTable allocates a globally unique generation that never collides.
            RemoteDorisExternalTable recreatedExternal = new RemoteDorisExternalTable(
                    localExternalId, "target", "target", remoteCatalog, remoteDb);
            OlapTable snap5 = recreatedExternal.getOlapTable();
            Assertions.assertNotEquals(gen4, snap5.getPartitionMetaVersion(null));
        } finally {
            connectContext.getSessionVariable().cacheSortedPartitionIntervalSecond = originalInterval;
        }
    }

    @Test
    void olapTableWrappersDelegatePartitionMetaVersionAndLoadTime() throws Exception {
        executeNereidsSql("ALTER TABLE cache_replay.target ADD PARTITION p3 VALUES LESS THAN (30)");
        NereidsSortedPartitionsCacheManager sorted = Env.getCurrentEnv().getSortedPartitionsCacheManager();
        sorted.invalidateAll();
        connectContext.setThreadLocalInfo();

        Optional<SortedPartitionRanges<?>> baseRanges = sorted.get(target, null);
        Assertions.assertTrue(baseRanges.isPresent());
        Assertions.assertTrue(target.getPartitionTopologyVersion() > 0L);

        OlapTableWrapper wrapper = new OlapTableWrapper(target, Collections.emptyMap());
        Assertions.assertEquals(target.getPartitionTopologyVersion(), wrapper.getPartitionTopologyVersion());
        Assertions.assertEquals(target.getSqlCacheTopologyVersion(), wrapper.getSqlCacheTopologyVersion());
        Assertions.assertEquals(target.getPartitionMetaVersion(null), wrapper.getPartitionMetaVersion(null));
        Assertions.assertEquals(target.getPartitionMetaLoadTimeMillis(null), wrapper.getPartitionMetaLoadTimeMillis(null));
        Optional<SortedPartitionRanges<?>> wrapperRanges = sorted.get(wrapper, null);
        Assertions.assertTrue(wrapperRanges.isPresent());
        Assertions.assertSame(baseRanges.get(), wrapperRanges.get(),
                "OlapTableWrapper must reuse originTable's sorted partitions cache entry");

        OlapTableStream stream = new OlapTableStream(998877L, "target_stream", target);
        OlapTableStreamWrapper streamWrapper = new OlapTableStreamWrapper(
                stream, target, target.getPartitionIds());
        Assertions.assertEquals(target.getPartitionMetaVersion(null), streamWrapper.getPartitionMetaVersion(null));
        Assertions.assertEquals(target.getPartitionMetaLoadTimeMillis(null),
                streamWrapper.getPartitionMetaLoadTimeMillis(null));
        Optional<SortedPartitionRanges<?>> streamRanges = sorted.get(streamWrapper, null);
        Assertions.assertTrue(streamRanges.isPresent());
        executeNereidsSql("ALTER TABLE cache_replay.target ADD PARTITION p4 VALUES LESS THAN (40)");
        Optional<SortedPartitionRanges<?>> streamRangesAfterAdd = sorted.get(streamWrapper, null);
        Assertions.assertTrue(streamRangesAfterAdd.isPresent());
        Assertions.assertNotSame(streamRanges.get(), streamRangesAfterAdd.get(),
                "OlapTableStreamWrapper must invalidate sorted partitions when baseTable topology changes");
    }

    @Test
    void alterMtmvAddTaskNoOpRefreshPreservesSqlCacheOnMasterAndReplay() throws Exception {
        createMvByNereids("CREATE MATERIALIZED VIEW cache_replay.task_cache_mv "
                + "BUILD DEFERRED REFRESH COMPLETE ON MANUAL "
                + "DISTRIBUTED BY RANDOM BUCKETS 1 "
                + "PROPERTIES ('replication_num' = '1') "
                + "AS SELECT id, v FROM cache_replay.target");
        MTMV mv = (MTMV) database.getTableOrMetaException("task_cache_mv");
        Assertions.assertEquals(MTMVState.INIT, mv.getStatus().getState());
        NereidsSqlCacheManager sql = Env.getCurrentEnv().getSqlCacheManager();

        // 1. State transition INIT -> NORMAL must invalidate SQL cache even for a NOT_REFRESH task.
        warmSql("mv", mv);
        AlterMTMV initToNormal = buildMtmvTaskAlter(mv, TaskStatus.SUCCESS, MTMVTask.MTMVTaskRefreshMode.NOT_REFRESH);
        Env.getCurrentEnv().getAlterInstance().processAlterMTMV(initToNormal, false);
        Assertions.assertEquals(MTMVState.NORMAL, mv.getStatus().getState());
        Assertions.assertNull(sql.getSqlCaches().getIfPresent("mv"),
                "INIT -> NORMAL state transition must invalidate SQL cache");

        // 2. No-op AUTO refresh (NORMAL -> NORMAL, NOT_REFRESH) must preserve SQL cache on Master and Follower.
        warmSql("mv", mv);
        AlterMTMV noOp = buildMtmvTaskAlter(mv, TaskStatus.SUCCESS, MTMVTask.MTMVTaskRefreshMode.NOT_REFRESH);
        Env.getCurrentEnv().getAlterInstance().processAlterMTMV(noOp, false);
        Assertions.assertNotNull(sql.getSqlCaches().getIfPresent("mv"),
                "master no-op NOT_REFRESH ADD_TASK must preserve SQL cache");
        replay(OperationType.OP_ALTER_MTMV, noOp);
        Assertions.assertNotNull(sql.getSqlCaches().getIfPresent("mv"),
                "replay no-op NOT_REFRESH ADD_TASK must preserve SQL cache");

        // 2b. No-op IVM refresh (refreshMode == null, ivmRefreshMethod == NONE) must preserve SQL cache.
        AlterMTMV ivmNoOp = buildMtmvTaskAlter(mv, TaskStatus.SUCCESS, null, IvmRefreshMethod.NONE);
        Env.getCurrentEnv().getAlterInstance().processAlterMTMV(ivmNoOp, false);
        Assertions.assertNotNull(sql.getSqlCaches().getIfPresent("mv"),
                "master no-op IVM ADD_TASK must preserve SQL cache");
        replay(OperationType.OP_ALTER_MTMV, ivmNoOp);
        Assertions.assertNotNull(sql.getSqlCaches().getIfPresent("mv"),
                "replay no-op IVM ADD_TASK must preserve SQL cache");

        // 3. Failed refresh with unchanged state must preserve SQL cache on Master and Follower.
        AlterMTMV failed = buildMtmvTaskAlter(mv, TaskStatus.FAILED, MTMVTask.MTMVTaskRefreshMode.COMPLETE);
        Env.getCurrentEnv().getAlterInstance().processAlterMTMV(failed, false);
        Assertions.assertNotNull(sql.getSqlCaches().getIfPresent("mv"),
                "master failed ADD_TASK with unchanged state must preserve SQL cache");
        replay(OperationType.OP_ALTER_MTMV, failed);
        Assertions.assertNotNull(sql.getSqlCaches().getIfPresent("mv"),
                "replay failed ADD_TASK with unchanged state must preserve SQL cache");

        // 4. Successful COMPLETE refresh must invalidate SQL cache on both Master and Follower.
        AlterMTMV complete = buildMtmvTaskAlter(mv, TaskStatus.SUCCESS, MTMVTask.MTMVTaskRefreshMode.COMPLETE);
        Env.getCurrentEnv().getAlterInstance().processAlterMTMV(complete, false);
        Assertions.assertNull(sql.getSqlCaches().getIfPresent("mv"),
                "master COMPLETE ADD_TASK must invalidate SQL cache");
        warmSql("mv", mv);
        replay(OperationType.OP_ALTER_MTMV, complete);
        Assertions.assertNull(sql.getSqlCaches().getIfPresent("mv"),
                "replay COMPLETE ADD_TASK must invalidate SQL cache");

        // 4b. Successful IVM incremental refresh (ivmRefreshMethod == INCREMENTAL) must invalidate SQL cache.
        warmSql("mv", mv);
        AlterMTMV ivmIncr = buildMtmvTaskAlter(mv, TaskStatus.SUCCESS, null, IvmRefreshMethod.INCREMENTAL);
        Env.getCurrentEnv().getAlterInstance().processAlterMTMV(ivmIncr, false);
        Assertions.assertNull(sql.getSqlCaches().getIfPresent("mv"),
                "master IVM INCREMENTAL ADD_TASK must invalidate SQL cache");
        warmSql("mv", mv);
        replay(OperationType.OP_ALTER_MTMV, ivmIncr);
        Assertions.assertNull(sql.getSqlCaches().getIfPresent("mv"),
                "replay IVM INCREMENTAL ADD_TASK must invalidate SQL cache");
    }

    @Test
    void failedMtmvTaskChangingSnapshotCoverageInvalidatesOwnRewriteCache() throws Exception {
        // Ensure target is non-empty so PRUNE_EMPTY_PARTITION does not collapse the MV filter into EmptyRelation.
        target.getPartition("p1").updateVisibleVersionAndTime(2L, System.currentTimeMillis());
        createMvByNereids("CREATE MATERIALIZED VIEW cache_replay.coverage_mv "
                + "BUILD DEFERRED REFRESH COMPLETE ON MANUAL "
                + "DISTRIBUTED BY RANDOM BUCKETS 1 "
                + "PROPERTIES ('replication_num' = '1') "
                + "AS SELECT id, v FROM cache_replay.target WHERE v = 1");
        MTMV mv = (MTMV) database.getTableOrMetaException("coverage_mv");
        String partitionName = mv.getPartitionNames().iterator().next();
        NereidsSqlCacheManager sql = Env.getCurrentEnv().getSqlCacheManager();

        // Transition INIT -> NORMAL without populating refreshSnapshot so full coverage is false.
        AlterMTMV initToNormal = buildMtmvTaskAlter(mv, TaskStatus.SUCCESS, MTMVTask.MTMVTaskRefreshMode.NOT_REFRESH);
        Env.getCurrentEnv().getAlterInstance().processAlterMTMV(initToNormal, false);
        Assertions.assertEquals(MTMVState.NORMAL, mv.getStatus().getState());

        // Caching while coverage is incomplete strips output predicates.
        MTMVCache stripped = mv.getOrGenerateCache(connectContext);
        Assertions.assertTrue(stripped.getOutputPredicates().isEmpty(),
                "cache built without full snapshot coverage must strip output predicates");

        // Failed task that leaves coverage incomplete preserves both SQL cache and own rewrite cache.
        warmSql("coverage_mv", mv);
        AlterMTMV failedNoChange = buildMtmvTaskAlter(mv, TaskStatus.FAILED, null, IvmRefreshMethod.INCREMENTAL);
        Env.getCurrentEnv().getAlterInstance().processAlterMTMV(failedNoChange, false);
        Assertions.assertNotNull(sql.getSqlCaches().getIfPresent("coverage_mv"),
                "failed ADD_TASK without state change must preserve SQL cache");
        Assertions.assertSame(stripped, mv.getOrGenerateCache(connectContext),
                "failed ADD_TASK without coverage change must preserve own rewrite cache on master");
        replay(OperationType.OP_ALTER_MTMV, failedNoChange);
        Assertions.assertNotNull(sql.getSqlCaches().getIfPresent("coverage_mv"));
        Assertions.assertSame(stripped, mv.getOrGenerateCache(connectContext),
                "failed ADD_TASK without coverage change must preserve own rewrite cache on replay");

        // Failed task on master that completes snapshot coverage must invalidate own rewrite cache
        // so output predicates are restored, while still preserving SQL cache.
        AlterMTMV failedCompletesCoverage = buildMtmvTaskAlter(
                mv, TaskStatus.FAILED, null, IvmRefreshMethod.INCREMENTAL);
        failedCompletesCoverage.setPartitionSnapshots(
                ImmutableMap.of(partitionName, new MTMVRefreshPartitionSnapshot()));
        Env.getCurrentEnv().getAlterInstance().processAlterMTMV(failedCompletesCoverage, false);
        Assertions.assertNotNull(sql.getSqlCaches().getIfPresent("coverage_mv"),
                "failed ADD_TASK completing coverage must still preserve SQL cache");
        MTMVCache restoredMaster = mv.getOrGenerateCache(connectContext);
        Assertions.assertNotSame(stripped, restoredMaster,
                "failed ADD_TASK completing coverage must invalidate own rewrite cache on master");
        Assertions.assertFalse(restoredMaster.getOutputPredicates().isEmpty(),
                "rebuilt rewrite cache after coverage completion must restore output predicates on master");

        // Same scenario on follower replay: cache stripped plan while coverage is incomplete,
        // then replay the failed task that merges the missing partition snapshot.
        mv.setRefreshSnapshot(new MTMVRefreshSnapshot());
        mv.invalidateRewriteCache();
        MTMVCache strippedForReplay = mv.getOrGenerateCache(connectContext);
        Assertions.assertTrue(strippedForReplay.getOutputPredicates().isEmpty());
        warmSql("coverage_mv", mv);
        replay(OperationType.OP_ALTER_MTMV, failedCompletesCoverage);
        Assertions.assertNotNull(sql.getSqlCaches().getIfPresent("coverage_mv"),
                "replayed failed ADD_TASK completing coverage must still preserve SQL cache");
        MTMVCache restoredReplay = mv.getOrGenerateCache(connectContext);
        Assertions.assertNotSame(strippedForReplay, restoredReplay,
                "replayed failed ADD_TASK completing coverage must invalidate own rewrite cache");
        Assertions.assertFalse(restoredReplay.getOutputPredicates().isEmpty(),
                "rebuilt rewrite cache after replayed coverage completion must restore output predicates");
    }

    @Test
    void combinedLightColumnAndIndexAlterInvalidatesSimpleAggOnMasterAndReplay() throws Exception {
        executeNereidsSql("DROP TABLE IF EXISTS cache_replay.light_combo FORCE");
        createTable("CREATE TABLE cache_replay.light_combo (id INT, v INT, s VARCHAR(32), u VARCHAR(32), w VARCHAR(32)) "
                + "DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1 "
                + "PROPERTIES ('replication_num' = '1', 'light_schema_change' = 'true')");
        OlapTable combo = (OlapTable) database.getTableOrMetaException("light_combo");
        NereidsSqlCacheManager sql = Env.getCurrentEnv().getSqlCacheManager();

        // 1. Index-only light ALTER preserves simple aggregate cache on Master.
        warmSql("combo", combo);
        aggregates.invalidated.clear();
        executeNereidsSql("ALTER TABLE cache_replay.light_combo ADD INDEX idx_s (s) USING INVERTED");
        Assertions.assertNull(sql.getSqlCaches().getIfPresent("combo"),
                "index-only light ALTER must invalidate SQL cache");
        Assertions.assertFalse(aggregates.invalidated.contains(combo.getId()),
                "index-only light ALTER must preserve simple aggregate cache");

        // 2. Combined light DROP COLUMN + ADD INDEX invalidates simple aggregate cache on Master.
        warmSql("combo", combo);
        aggregates.invalidated.clear();
        executeNereidsSql("ALTER TABLE cache_replay.light_combo DROP COLUMN v, ADD INDEX idx_u (u) USING INVERTED");
        Assertions.assertNull(sql.getSqlCaches().getIfPresent("combo"),
                "combined light column+index ALTER must invalidate SQL cache");
        Assertions.assertTrue(aggregates.invalidated.contains(combo.getId()),
                "combined light column+index ALTER must invalidate simple aggregate cache");

        // 3. Replay of index-only OP_MODIFY_TABLE_ADD_OR_DROP_INVERTED_INDICES preserves simple aggregate cache.
        warmSql("combo", combo);
        aggregates.invalidated.clear();
        Map<Long, LinkedList<Column>> unchangedSchema = new HashMap<>();
        unchangedSchema.put(combo.getBaseIndexId(), new LinkedList<>(combo.getFullSchema()));
        Index idxW = new Index(Env.getCurrentEnv().getNextId(), "idx_w",
                ImmutableList.of("w"), IndexType.INVERTED, Collections.emptyMap(), "");
        List<Index> indexesAfterW = new ArrayList<>(combo.getIndexes());
        indexesAfterW.add(idxW);
        TableAddOrDropInvertedIndicesInfo indexOnlyReplay = new TableAddOrDropInvertedIndicesInfo(
                "", database.getId(), combo.getId(), unchangedSchema, indexesAfterW,
                ImmutableList.of(idxW), false, Env.getCurrentEnv().getNextId());
        replay(OperationType.OP_MODIFY_TABLE_ADD_OR_DROP_INVERTED_INDICES, indexOnlyReplay);
        Assertions.assertNull(sql.getSqlCaches().getIfPresent("combo"),
                "replay index-only light ALTER must invalidate SQL cache");
        Assertions.assertFalse(aggregates.invalidated.contains(combo.getId()),
                "replay index-only light ALTER must preserve simple aggregate cache");

        // 4. Replay of combined column re-add + index change invalidates simple aggregate cache.
        warmSql("combo", combo);
        aggregates.invalidated.clear();
        LinkedList<Column> schemaWithReaddedV = new LinkedList<>(combo.getFullSchema());
        Column readdedV = new Column("v", PrimitiveType.INT);
        readdedV.setUniqueId(combo.getIndexMetaByIndexId(combo.getBaseIndexId()).getMaxColUniqueId() + 1);
        schemaWithReaddedV.add(readdedV);
        Map<Long, LinkedList<Column>> changedSchema = new HashMap<>();
        changedSchema.put(combo.getBaseIndexId(), schemaWithReaddedV);
        Index idxV = new Index(Env.getCurrentEnv().getNextId(), "idx_v",
                ImmutableList.of("v"), IndexType.INVERTED, Collections.emptyMap(), "");
        List<Index> indexesAfterV = new ArrayList<>(combo.getIndexes());
        indexesAfterV.add(idxV);
        TableAddOrDropInvertedIndicesInfo combinedReplay = new TableAddOrDropInvertedIndicesInfo(
                "", database.getId(), combo.getId(), changedSchema, indexesAfterV,
                ImmutableList.of(idxV), false, Env.getCurrentEnv().getNextId());
        replay(OperationType.OP_MODIFY_TABLE_ADD_OR_DROP_INVERTED_INDICES, combinedReplay);
        Assertions.assertNull(sql.getSqlCaches().getIfPresent("combo"),
                "replay combined light column+index ALTER must invalidate SQL cache");
        Assertions.assertTrue(aggregates.invalidated.contains(combo.getId()),
                "replay combined light column+index ALTER must invalidate simple aggregate cache");
    }

    private AlterMTMV buildMtmvTaskAlter(MTMV mv, TaskStatus status, MTMVTask.MTMVTaskRefreshMode refreshMode) {
        return buildMtmvTaskAlter(mv, status, refreshMode, null);
    }

    private AlterMTMV buildMtmvTaskAlter(MTMV mv, TaskStatus status,
            MTMVTask.MTMVTaskRefreshMode refreshMode, IvmRefreshMethod ivmRefreshMethod) {
        MTMVRelation relation = mv.getRelation();
        MTMVTask task = new MTMVTask(mv, relation, null);
        task.setStatus(status);
        task.setRefreshMode(refreshMode);
        task.setIvmRefreshMethod(ivmRefreshMethod);
        task.setStartTimeMs(1000L);
        task.setFinishTimeMs(2000L);
        AlterMTMV alter = new AlterMTMV(
                new TableNameInfo(mv.getQualifiedDbName(), mv.getName()), MTMVAlterOpType.ADD_TASK);
        alter.setTask(task);
        alter.setRelation(relation);
        alter.setPartitionSnapshots(Collections.emptyMap());
        return alter;
    }

    @Test
    void invalidationFailuresAreIsolatedPerCache() {
        NereidsSqlCacheManager sql = Mockito.mock(NereidsSqlCacheManager.class);
        NereidsSortedPartitionsCacheManager sorted = Mockito.mock(NereidsSortedPartitionsCacheManager.class);
        MTMVService mtmv = Mockito.mock(MTMVService.class);
        MTMVRelationManager relations = Mockito.mock(MTMVRelationManager.class);
        Env env = Mockito.mock(Env.class, Mockito.CALLS_REAL_METHODS);
        Mockito.when(env.getMtmvService()).thenReturn(mtmv);
        Mockito.when(mtmv.getRelationManager()).thenReturn(relations);
        Mockito.when(env.getSqlCacheManager()).thenReturn(sql);
        Mockito.when(env.getSortedPartitionsCacheManager()).thenReturn(sorted);
        Mockito.doThrow(new IllegalStateException("SQL invalidation failed"))
                .when(sql).invalidateAboutTable(Mockito.eq(target.getId()), Mockito.any(FullTableName.class));
        Mockito.doThrow(new IllegalStateException("partition invalidation failed"))
                .when(sorted).invalidateTable(target.getId());
        Mockito.doThrow(new AssertionError("MV invalidation failed")).when(relations)
                .invalidateRewriteCaches(InternalCatalog.INTERNAL_CATALOG_NAME, "cache_replay", "target");
        Assertions.assertDoesNotThrow(() -> env.onTableChanged(target));
        Mockito.verify(sorted).invalidateTable(target.getId());
        Mockito.verify(relations).invalidateRewriteCaches(
                InternalCatalog.INTERNAL_CATALOG_NAME, "cache_replay", "target");
        Assertions.assertTrue(aggregates.invalidated.contains(target.getId()));
    }

    private SqlCacheContext warmSql(String key, OlapTable table) {
        SqlCacheContext context = new SqlCacheContext(UserIdentity.ROOT,
                Env.getCurrentEnv().getSqlCacheManager().newMetadataSnapshot());
        context.addUsedTable(table);
        Env.getCurrentEnv().getSqlCacheManager().getSqlCaches().put(key, context);
        return context;
    }

    private SqlCacheContext warmSqlWithView(String key, OlapTable table, View view) {
        SqlCacheContext context = new SqlCacheContext(UserIdentity.ROOT,
                Env.getCurrentEnv().getSqlCacheManager().newMetadataSnapshot());
        context.addUsedTable(table);
        context.addUsedView(view, view.getInlineViewDef());
        Env.getCurrentEnv().getSqlCacheManager().getSqlCaches().put(key, context);
        return context;
    }

    private void warmBothTables() throws Exception {
        getSQLPlanOrErrorMsg("SELECT id FROM cache_replay.target WHERE id=1");
        getSQLPlanOrErrorMsg("SELECT id FROM cache_replay.control WHERE id=1");
        warmSql("target", target);
        warmSql("control", control);
        Assertions.assertEquals(2, Env.getCurrentEnv().getSortedPartitionsCacheManager()
                .getPartitionCaches().estimatedSize());
    }

    private void assertTargetInvalidated() {
        NereidsSqlCacheManager manager = Env.getCurrentEnv().getSqlCacheManager();
        Assertions.assertNull(manager.getSqlCaches().getIfPresent("target"));
        Assertions.assertNotNull(manager.getSqlCaches().getIfPresent("control"));
        Assertions.assertEquals(1, Env.getCurrentEnv().getSortedPartitionsCacheManager()
                .getPartitionCaches().estimatedSize());
        Assertions.assertTrue(aggregates.invalidated.contains(target.getId()));
        Assertions.assertFalse(aggregates.invalidated.contains(control.getId()));
    }

    private void replay(short operation, Writable payload) throws Exception {
        JournalEntity written = new JournalEntity();
        written.setOpCode(operation);
        written.setData(payload);
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        written.write(new DataOutputStream(bytes));
        JournalEntity read = new JournalEntity();
        read.readFields(new DataInputStream(new ByteArrayInputStream(bytes.toByteArray())));
        EditLog.loadJournal(Env.getCurrentEnv(), 1L, read);
    }

    private static class RecordingSimpleAggCache extends SimpleAggCacheMgr {
        private final Set<Long> invalidated = new HashSet<>();
        private Runnable onInvalidate = () -> { };

        @Override
        public void invalidateTable(long tableId) {
            invalidated.add(tableId);
            onInvalidate.run();
        }
    }
}
