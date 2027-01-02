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
import org.apache.doris.backup.BackupJobInfo;
import org.apache.doris.backup.BackupJobInfo.BackupOlapTableInfo;
import org.apache.doris.backup.BackupJobInfo.BackupViewInfo;
import org.apache.doris.backup.RestoreJob;
import org.apache.doris.backup.RestoreJob.RestoreJobState;
import org.apache.doris.backup.Status;
import org.apache.doris.catalog.CloudTabletStatMgr;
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
import org.apache.doris.catalog.ReplicaAllocation;
import org.apache.doris.catalog.RowTtlConfig;
import org.apache.doris.catalog.Table;
import org.apache.doris.catalog.View;
import org.apache.doris.catalog.info.IndexType;
import org.apache.doris.catalog.info.TableNameInfo;
import org.apache.doris.catalog.stream.OlapTableStream;
import org.apache.doris.catalog.stream.OlapTableStreamWrapper;
import org.apache.doris.cloud.backup.CloudRestoreJob;
import org.apache.doris.cloud.catalog.CloudEnv;
import org.apache.doris.cloud.catalog.CloudFEVersionSynchronizer;
import org.apache.doris.cloud.catalog.CloudPartition;
import org.apache.doris.common.Config;
import org.apache.doris.common.Pair;
import org.apache.doris.common.cache.NereidsSortedPartitionsCacheManager;
import org.apache.doris.common.cache.NereidsSqlCacheManager;
import org.apache.doris.common.io.Writable;
import org.apache.doris.datasource.CatalogMgr;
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
import org.apache.doris.mtmv.MTMVStatus;
import org.apache.doris.mtmv.ivm.IvmRefreshMethod;
import org.apache.doris.mysql.MysqlCommand;
import org.apache.doris.nereids.NereidsPlanner;
import org.apache.doris.nereids.OlapTableSqlCacheVersion;
import org.apache.doris.nereids.SqlCacheContext;
import org.apache.doris.nereids.SqlCacheContext.FullTableName;
import org.apache.doris.nereids.SqlCacheContext.ScanTable;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.StatementContext.TableFrom;
import org.apache.doris.nereids.rules.expression.rules.SortedPartitionRanges;
import org.apache.doris.nereids.stats.SimpleAggCacheMgr;
import org.apache.doris.nereids.stats.SimpleAggCacheMgr.ColumnMinMax;
import org.apache.doris.nereids.stats.SimpleAggCacheMgr.ColumnMinMaxKey;
import org.apache.doris.persist.AlterMTMV;
import org.apache.doris.persist.AlterViewInfo;
import org.apache.doris.persist.CreateTableInfo;
import org.apache.doris.persist.DropPartitionInfo;
import org.apache.doris.persist.EditLog;
import org.apache.doris.persist.ModifyCommentOperationLog;
import org.apache.doris.persist.ModifyTablePropertyOperationLog;
import org.apache.doris.persist.OperationType;
import org.apache.doris.persist.PartitionPersistInfo;
import org.apache.doris.persist.RecoverInfo;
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
import org.mockito.MockedStatic;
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
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.LongConsumer;

class TableCacheInvalidationTest extends TestWithFeService {
    private final RecordingSimpleAggCache aggregates = new RecordingSimpleAggCache();
    private int sqlCapacity;
    private int partitionCapacity;
    private String cloudUniqueId;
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
        cloudUniqueId = Config.cloud_unique_id;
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
        dropTable("cache_replay.staging_target", false);
        executeNereidsSql("DROP VIEW IF EXISTS cache_replay.cached_view");
        executeNereidsSql("DROP VIEW IF EXISTS cache_replay.staging_view");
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
        aggregates.onInvalidateId = id -> { };
        SimpleAggCacheMgr.setTestInstance(aggregates);
    }

    @AfterEach
    void restoreAggregateCache() {
        SimpleAggCacheMgr.clearTestInstance();
        Config.cloud_unique_id = cloudUniqueId;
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

            // Invalidating table 101 must immediately reject all of table 101's columns even at unchanged
            // (version=1, versionTime=100) and schedule replacement loads when retiring stale futures,
            // while preserving table 202.
            aggMgr.invalidateTable(101L);
            Assertions.assertFalse(aggMgr.getStats(t1c1, 100L, () -> 1L).isPresent());
            Assertions.assertTrue(aggMgr.hasMinMaxForTest(t1c1));
            Assertions.assertFalse(aggMgr.getStats(t1c2, 100L, () -> 1L).isPresent());
            Assertions.assertTrue(aggMgr.hasMinMaxForTest(t1c2));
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

    @ParameterizedTest
    @CsvSource({"false", "true"})
    void recoverPartitionInvalidatesOnlyTargetTable(boolean cloudMode) throws Exception {
        MTMV mvTarget = createAndWarmMtmv("mv_recover_target", "SELECT id FROM cache_replay.target");
        MTMV mvControl = createAndWarmMtmv("mv_recover_control", "SELECT id FROM cache_replay.control");
        long mvTargetSchemaVersionBefore = mvTarget.getSchemaChangeVersion();
        long mvControlSchemaVersionBefore = mvControl.getSchemaChangeVersion();

        long partitionId = target.getPartition("p1").getId();
        executeNereidsSql("ALTER TABLE cache_replay.target DROP PARTITION p1");
        Assertions.assertNull(target.getPartition("p1"));
        Assertions.assertTrue(Env.getCurrentRecycleBin().isRecyclePartition(
                database.getId(), target.getId(), partitionId));
        // Re-warm MTMVs after DROP PARTITION to model an MTMV refreshed while p1 was absent.
        warmMtmvCacheAndSnapshot(mvTarget);
        warmMtmvCacheAndSnapshot(mvControl);
        mvTargetSchemaVersionBefore = mvTarget.getSchemaChangeVersion();
        mvControlSchemaVersionBefore = mvControl.getSchemaChangeVersion();

        InFlightContexts inFlight = warmTablesAndConstantCaches();
        NereidsSqlCacheManager manager = Env.getCurrentEnv().getSqlCacheManager();
        // Capture a late-binding statement on an unrelated table BEFORE recovery; it first binds
        // `control` AFTER recovery to verify shared-nothing leader recovery does not bump global changes.
        SqlCacheContext lateBoundControl = new SqlCacheContext(UserIdentity.ROOT, manager.newMetadataSnapshot());
        StatementContext inFlightTargetStatement = new StatementContext(
                connectContext, new OriginStatement("SELECT id FROM target WHERE id=15", 0));
        connectContext.setStatementContext(inFlightTargetStatement);
        SqlCacheContext publishableTarget = prepareCachedQuery("SELECT id FROM target WHERE id=15", target, "p2");
        StatementContext targetStatement = connectContext.getStatementContext();
        SqlCacheContext publishableControl = prepareCachedQuery("SELECT id FROM control WHERE id=15", control, "p1");
        StatementContext controlStatement = connectContext.getStatementContext();
        long versionBefore = target.getVisibleVersion();

        runWithCloudMode(cloudMode, () -> Env.getCurrentEnv().recoverPartition(
                "cache_replay", "target", "p1", "", -1L));

        Assertions.assertNotNull(target.getPartition("p1"));
        Assertions.assertEquals(cloudMode ? versionBefore : versionBefore + 1, target.getVisibleVersion());
        assertOnlyTargetInvalidated(inFlight);
        assertOnlyTargetMtmvInvalidated(mvTarget, mvControl, cloudMode,
                mvTargetSchemaVersionBefore, mvControlSchemaVersionBefore);

        if (!cloudMode) {
            lateBoundControl.addUsedTable(control);
            Assertions.assertTrue(lateBoundControl.metadataVersionsMatch(),
                    "shared-nothing leader recoverPartition must keep late-bound unrelated queries publishable");
        }

        long cachedAfterRecover = manager.getSqlCaches().estimatedSize();
        connectContext.setStatementContext(targetStatement);
        publishCachedQuery(false, "SELECT id FROM target WHERE id=15");
        Assertions.assertFalse(publishableTarget.metadataVersionsMatch());
        Assertions.assertEquals(cachedAfterRecover, manager.getSqlCaches().estimatedSize(),
                "in-flight query on recovered table must be rejected from publishing");

        connectContext.setStatementContext(controlStatement);
        publishCachedQuery(false, "SELECT id FROM control WHERE id=15");
        Assertions.assertTrue(publishableControl.metadataVersionsMatch());
        Assertions.assertEquals(cachedAfterRecover + 1, manager.getSqlCaches().estimatedSize(),
                "in-flight query on unrelated table must still publish after recoverPartition");
    }

    @ParameterizedTest
    @CsvSource({"false", "true"})
    void replayRecoverPartitionInvalidatesOnlyTargetTable(boolean cloudMode) throws Exception {
        MTMV mvTarget = createAndWarmMtmv("mv_replay_recover_target", "SELECT id FROM cache_replay.target");
        MTMV mvControl = createAndWarmMtmv("mv_replay_recover_control", "SELECT id FROM cache_replay.control");

        long partitionId = target.getPartition("p1").getId();
        executeNereidsSql("ALTER TABLE cache_replay.target DROP PARTITION p1");
        Assertions.assertNull(target.getPartition("p1"));
        warmMtmvCacheAndSnapshot(mvTarget);
        warmMtmvCacheAndSnapshot(mvControl);
        long mvTargetSchemaVersionBefore = mvTarget.getSchemaChangeVersion();
        long mvControlSchemaVersionBefore = mvControl.getSchemaChangeVersion();

        InFlightContexts inFlight = warmTablesAndConstantCaches();
        long versionBefore = target.getVisibleVersion();

        RecoverInfo recoverInfo = new RecoverInfo(database.getId(), target.getId(), partitionId, "",
                target.getName(), "", "p1", "");
        runWithCloudMode(cloudMode, () -> replay(OperationType.OP_RECOVER_PARTITION, recoverInfo));

        Assertions.assertNotNull(target.getPartition("p1"));
        Assertions.assertEquals(cloudMode ? versionBefore : versionBefore + 1, target.getVisibleVersion());
        assertOnlyTargetInvalidated(inFlight);
        assertOnlyTargetMtmvInvalidated(mvTarget, mvControl, cloudMode,
                mvTargetSchemaVersionBefore, mvControlSchemaVersionBefore);
    }

    @Test
    void cloudRestoreCompletionAndFinishedReplayInvalidateOnlyRestoredTables() throws Exception {
        MTMV mvTarget = createAndWarmMtmv("mv_cloud_restore_target", "SELECT id FROM cache_replay.target");
        MTMV mvControl = createAndWarmMtmv("mv_cloud_restore_control", "SELECT id FROM cache_replay.control");

        // 1. Supported non-atomic Cloud FINISHED journal replay through BackupHandler -> CloudRestoreJob.replayRun().
        warmMtmvCacheAndSnapshot(mvTarget);
        warmMtmvCacheAndSnapshot(mvControl);
        InFlightContexts replayInFlight = warmTablesAndConstantCaches();
        long versionBeforeReplay = target.getVisibleVersion();

        BackupJobInfo jobInfo = new BackupJobInfo();
        jobInfo.backupOlapTableObjects.put("target", new BackupOlapTableInfo());
        TestableCloudRestoreJob pendingJob = new TestableCloudRestoreJob(
                "cloud_restore_replay", database, jobInfo, Env.getCurrentEnv(), RestoreJobState.PENDING);
        TestableCloudRestoreJob finishedJob = new TestableCloudRestoreJob(
                "cloud_restore_replay", database, jobInfo, Env.getCurrentEnv(), RestoreJobState.FINISHED);

        runWithCloudMode(true, () -> {
            Env.getCurrentEnv().getBackupHandler().replayAddJob(pendingJob);
            Env.getCurrentEnv().getBackupHandler().replayAddJob(finishedJob);
        });

        Assertions.assertEquals(versionBeforeReplay, target.getVisibleVersion());
        assertOnlyTargetInvalidated(replayInFlight);
        Assertions.assertNull(Env.getCurrentEnv().getMtmvCacheManager().getIfPresent(mvTarget.getId(), true),
                "Cloud restore FINISHED replay must evict dependent MTMV rewrite cache");
        Assertions.assertNotNull(Env.getCurrentEnv().getMtmvCacheManager().getIfPresent(mvControl.getId(), true),
                "Cloud restore FINISHED replay must preserve unrelated MTMV rewrite cache");

        // 2. Supported non-atomic Cloud completion through CloudRestoreJob.allTabletCommitted(false).
        warmMtmvCacheAndSnapshot(mvTarget);
        warmMtmvCacheAndSnapshot(mvControl);
        InFlightContexts completionInFlight = warmTablesAndConstantCaches();

        Partition origP1 = target.getPartition("p1");
        Partition origP2 = target.getPartition("p2");
        CloudPartition cloudP1 = new CloudPartition(origP1.getId(), origP1.getName(), origP1.getBaseIndex(),
                origP1.getDistributionInfo(), database.getId(), target.getId());
        cloudP1.setCachedVisibleVersion(origP1.getVisibleVersion(), origP1.getVisibleVersionTime());
        CloudPartition cloudP2 = new CloudPartition(origP2.getId(), origP2.getName(), origP2.getBaseIndex(),
                origP2.getDistributionInfo(), database.getId(), target.getId());
        cloudP2.setCachedVisibleVersion(origP2.getVisibleVersion(), origP2.getVisibleVersionTime());

        CloudFEVersionSynchronizer syncMock = Mockito.mock(CloudFEVersionSynchronizer.class);
        CloudEnv cloudEnv = Mockito.mock(CloudEnv.class, Mockito.CALLS_REAL_METHODS);
        Mockito.doReturn(Env.getCurrentEnv().getInternalCatalog()).when(cloudEnv).getInternalCatalog();
        Mockito.doReturn(Env.getCurrentEnv().getSqlCacheManager()).when(cloudEnv).getSqlCacheManager();
        Mockito.doReturn(Env.getCurrentEnv().getSortedPartitionsCacheManager())
                .when(cloudEnv).getSortedPartitionsCacheManager();
        Mockito.doReturn(Env.getCurrentEnv().getMtmvService()).when(cloudEnv).getMtmvService();
        Mockito.doReturn(Mockito.mock(EditLog.class)).when(cloudEnv).getEditLog();
        Mockito.doReturn(syncMock).when(cloudEnv).getCloudFEVersionSynchronizer();

        TestableCloudRestoreJob completionJob = new TestableCloudRestoreJob(
                "cloud_restore_commit", database, jobInfo, cloudEnv, RestoreJobState.COMMITTING);

        target.addPartition(cloudP1);
        target.addPartition(cloudP2);
        try (MockedStatic<CloudTabletStatMgr> statMgrStatic = Mockito.mockStatic(CloudTabletStatMgr.class)) {
            CloudTabletStatMgr statMgrMock = Mockito.mock(CloudTabletStatMgr.class);
            statMgrStatic.when(CloudTabletStatMgr::getInstance).thenReturn(statMgrMock);
            runWithCloudMode(true, () -> {
                Status st = completionJob.invokeAllTabletCommitted(false);
                Assertions.assertTrue(st.ok(), () -> "cloud restore completion failed: " + st);
            });
            Mockito.verify(statMgrMock).addActiveTablets(Mockito.anyList());
        } finally {
            target.addPartition(origP1);
            target.addPartition(origP2);
        }

        Mockito.verify(syncMock).pushVersionAsync(Mockito.eq(database.getId()), Mockito.anyList(), Mockito.anyMap());
        assertOnlyTargetInvalidated(completionInFlight);
        Assertions.assertNull(Env.getCurrentEnv().getMtmvCacheManager().getIfPresent(mvTarget.getId(), true),
                "Cloud restore completion must evict dependent MTMV rewrite cache");
        Assertions.assertNotNull(Env.getCurrentEnv().getMtmvCacheManager().getIfPresent(mvControl.getId(), true),
                "Cloud restore completion must preserve unrelated MTMV rewrite cache");
    }

    @Test
    void restoreBatchesEagerCacheEvictionAcrossMultipleTables() throws Exception {
        executeNereidsSql("DROP TABLE IF EXISTS cache_replay.target2 FORCE");
        createTable("CREATE TABLE cache_replay.target2 (id INT, v INT) DUPLICATE KEY(id) "
                + "PARTITION BY RANGE(id) (PARTITION p1 VALUES LESS THAN (10), "
                + "PARTITION p2 VALUES LESS THAN (20)) DISTRIBUTED BY HASH(id) BUCKETS 1 "
                + "PROPERTIES ('replication_num'='1')");
        OlapTable target2 = (OlapTable) database.getTableOrMetaException("target2");

        NereidsSqlCacheManager sqlSpy = Mockito.spy(Env.getCurrentEnv().getSqlCacheManager());
        NereidsSortedPartitionsCacheManager sortedSpy = Mockito.spy(
                Env.getCurrentEnv().getSortedPartitionsCacheManager());
        Env envSpy = Mockito.mock(Env.class, Mockito.CALLS_REAL_METHODS);
        Mockito.doReturn(Env.getCurrentEnv().getInternalCatalog()).when(envSpy).getInternalCatalog();
        Mockito.doReturn(sqlSpy).when(envSpy).getSqlCacheManager();
        Mockito.doReturn(sortedSpy).when(envSpy).getSortedPartitionsCacheManager();
        Mockito.doReturn(Env.getCurrentEnv().getMtmvService()).when(envSpy).getMtmvService();

        InFlightContexts inFlight = warmTablesAndConstantCaches();
        getSQLPlanOrErrorMsg("SELECT id FROM cache_replay.target2 WHERE id=15");
        warmSql("target2", target2);
        Assertions.assertTrue(Env.getCurrentEnv().getSortedPartitionsCacheManager()
                .containsTable(InternalCatalog.INTERNAL_CATALOG_NAME, "cache_replay", "target2"));

        BackupJobInfo jobInfo = new BackupJobInfo();
        jobInfo.backupOlapTableObjects.put("target", new BackupOlapTableInfo());
        jobInfo.backupOlapTableObjects.put("target2", new BackupOlapTableInfo());
        TestableRestoreJob restoreJob = new TestableRestoreJob(database, jobInfo, false, envSpy);

        runWithCloudMode(true, () -> restoreJob.invokeUpdateOlapTablesVersion(database, true));

        // Eager full-cache eviction runs ONCE for the entire restored batch, not once per table.
        Mockito.verify(sqlSpy, Mockito.times(1)).evictEntriesAboutTables(Mockito.anySet(), Mockito.anySet());
        Mockito.verify(sortedSpy, Mockito.times(1)).invalidateTables(Mockito.anySet());
        assertOnlyTargetInvalidated(inFlight);
        Assertions.assertNull(Env.getCurrentEnv().getSqlCacheManager().getSqlCaches().getIfPresent("target2"));
        Assertions.assertFalse(Env.getCurrentEnv().getSortedPartitionsCacheManager()
                .containsTable(InternalCatalog.INTERNAL_CATALOG_NAME, "cache_replay", "target2"));
        Assertions.assertTrue(aggregates.invalidated.contains(target2.getId()));
    }

    @Test
    void nonAtomicViewRestoreRegisterAndCancelInvalidatesSqlCache() throws Exception {
        executeNereidsSql("DROP VIEW IF EXISTS cache_replay.restored_view");
        createView("CREATE VIEW cache_replay.restored_view AS SELECT id FROM cache_replay.target");
        View restoredView = (View) database.getTableOrMetaException("restored_view");
        database.unregisterTable("restored_view");

        NereidsSqlCacheManager manager = Env.getCurrentEnv().getSqlCacheManager();
        BackupJobInfo jobInfo = new BackupJobInfo();
        BackupViewInfo viewInfo = new BackupViewInfo();
        viewInfo.name = "restored_view";
        jobInfo.newBackupObjects.views.add(viewInfo);

        // 1. Replay non-atomic registration (DOWNLOAD state) registers the view and advances revisions.
        SqlCacheContext preRegisterInFlight = new SqlCacheContext(UserIdentity.ROOT, manager.newMetadataSnapshot());
        preRegisterInFlight.addUsedView(restoredView, restoredView.getInlineViewDef());
        TestableRestoreJob pendingJob = new TestableRestoreJob(
                "view_restore_cancel", database, jobInfo, false, Env.getCurrentEnv(), RestoreJobState.PENDING);
        TestableRestoreJob downloadJob = new TestableRestoreJob(
                "view_restore_cancel", database, jobInfo, false, Env.getCurrentEnv(), RestoreJobState.DOWNLOAD);
        downloadJob.addRestoredTable(restoredView);

        runWithCloudMode(true, () -> {
            Env.getCurrentEnv().getBackupHandler().replayAddJob(pendingJob);
            Env.getCurrentEnv().getBackupHandler().replayAddJob(downloadJob);
        });
        Assertions.assertNotNull(database.getTableNullable("restored_view"));
        Assertions.assertFalse(preRegisterInFlight.metadataVersionsMatch(),
                "non-atomic view registration must advance view metadata revisions");

        // 2. Warm SQL cache against the view registered by the in-progress restore, then cancel it.
        SqlCacheContext cachedView = warmSql("canceled_view_sql", control);
        cachedView.addUsedView(restoredView, restoredView.getInlineViewDef());
        SqlCacheContext inFlightView = new SqlCacheContext(UserIdentity.ROOT, manager.newMetadataSnapshot());
        inFlightView.addUsedView(restoredView, restoredView.getInlineViewDef());

        TestableRestoreJob cancelledJob = new TestableRestoreJob(
                "view_restore_cancel", database, jobInfo, false, Env.getCurrentEnv(), RestoreJobState.CANCELLED);
        runWithCloudMode(true, () -> Env.getCurrentEnv().getBackupHandler().replayAddJob(cancelledJob));

        Assertions.assertNull(database.getTableNullable("restored_view"));
        Assertions.assertNull(manager.getSqlCaches().getIfPresent("canceled_view_sql"),
                "canceling a non-atomic view restore must evict cached SQL entries referencing that view");
        Assertions.assertFalse(inFlightView.metadataVersionsMatch(),
                "canceling a non-atomic view restore must advance view revisions so a later restore "
                        + "with identical SQL text cannot reuse the stale cache entry");
    }

    @ParameterizedTest
    @CsvSource({"false", "true"})
    void atomicRestoreInvalidatesReplacedTableAndViewWhilePreservingUnrelatedMtmv(boolean isReplay)
            throws Exception {
        executeNereidsSql("DROP VIEW IF EXISTS cache_replay.cached_view");
        executeNereidsSql("DROP TABLE IF EXISTS cache_replay.staging_target FORCE");
        executeNereidsSql("DROP VIEW IF EXISTS cache_replay.staging_view");
        createView("CREATE VIEW cache_replay.cached_view AS SELECT id FROM cache_replay.control");
        View originView = (View) database.getTableOrMetaException("cached_view");
        long originTargetId = target.getId();

        MTMV mvView = createAndWarmMtmv("mv_atomic_view", "SELECT id FROM cache_replay.cached_view");
        MTMV mvControl = createAndWarmMtmv("mv_atomic_control", "SELECT id FROM cache_replay.control");

        createTable("CREATE TABLE cache_replay.staging_target (id INT, v INT) DUPLICATE KEY(id) "
                + "PARTITION BY RANGE(id) (PARTITION p1 VALUES LESS THAN (10), "
                + "PARTITION p2 VALUES LESS THAN (20)) DISTRIBUTED BY HASH(id) BUCKETS 1 "
                + "PROPERTIES ('replication_num'='1')");
        createView("CREATE VIEW cache_replay.staging_view AS SELECT v FROM cache_replay.control");
        OlapTable stagingTarget = (OlapTable) database.getTableOrMetaException("staging_target");
        View stagingView = (View) database.getTableOrMetaException("staging_view");
        long stagingTargetId = stagingTarget.getId();
        long stagingViewId = stagingView.getId();

        String atomicTargetAlias = RestoreJob.tableAliasWithAtomicRestore("target");
        String atomicViewAlias = RestoreJob.tableAliasWithAtomicRestore("cached_view");
        database.unregisterTable("staging_target");
        stagingTarget.checkAndSetName(atomicTargetAlias, false);
        database.registerTable(stagingTarget);
        database.unregisterTable("staging_view");
        stagingView.setName(atomicViewAlias);
        database.registerTable(stagingView);

        warmMtmvCacheAndSnapshot(mvView);
        warmMtmvCacheAndSnapshot(mvControl);
        InFlightContexts inFlight = warmTablesAndConstantCaches();
        NereidsSqlCacheManager manager = Env.getCurrentEnv().getSqlCacheManager();
        SqlCacheContext cachedView = warmSql("view", control);
        cachedView.addUsedView(originView, originView.getInlineViewDef());
        SqlCacheContext inFlightView = new SqlCacheContext(UserIdentity.ROOT, manager.newMetadataSnapshot());
        inFlightView.addUsedView(originView, originView.getInlineViewDef());

        BackupJobInfo jobInfo = new BackupJobInfo();
        jobInfo.backupOlapTableObjects.put("target", new BackupOlapTableInfo());
        BackupViewInfo viewInfo = new BackupViewInfo();
        viewInfo.name = "cached_view";
        jobInfo.newBackupObjects.views.add(viewInfo);
        Env envForJob = isReplay ? Env.getCurrentEnv() : mockEnvWithNoOpEditLog();
        TestableRestoreJob restoreJob = new TestableRestoreJob(database, jobInfo, true, envForJob);

        try {
            Status status = restoreJob.invokeAllTabletCommitted(isReplay);
            Assertions.assertTrue(status.ok(), () -> "atomic restore failed: " + status);
        } finally {
            database.unregisterTable(atomicTargetAlias);
            database.unregisterTable(atomicViewAlias);
        }

        Assertions.assertEquals(stagingTargetId, database.getTableOrMetaException("target").getId());
        Assertions.assertEquals(stagingViewId, database.getTableOrMetaException("cached_view").getId());
        assertOnlyTargetInvalidated(inFlight);
        Assertions.assertTrue(aggregates.invalidated.containsAll(ImmutableList.of(originTargetId, stagingTargetId)));
        Assertions.assertNull(manager.getSqlCaches().getIfPresent("view"),
                "atomic restore must evict cached queries referencing a replaced view");
        Assertions.assertFalse(inFlightView.metadataVersionsMatch(),
                "atomic restore must reject in-flight queries referencing a replaced view");
        Assertions.assertEquals(MTMVState.NORMAL, mvView.getStatus().getState(),
                "atomic view restore must not prematurely mutate dependent MTMV status");
        Assertions.assertFalse(mvView.getRefreshSnapshot().getPartitionSnapshots().isEmpty(),
                "atomic view restore must preserve dependent MTMV refresh snapshot");
        Assertions.assertNotNull(Env.getCurrentEnv().getMtmvCacheManager().getIfPresent(mvView.getId(), true),
                "atomic view restore must not evict dependent MTMV rewrite cache without changing MTMV state");
        Assertions.assertEquals(MTMVState.NORMAL, mvControl.getStatus().getState(),
                "atomic view restore must preserve unrelated MTMV state");
        Assertions.assertFalse(mvControl.getRefreshSnapshot().getPartitionSnapshots().isEmpty(),
                "atomic view restore must preserve unrelated MTMV refresh snapshot");
        Assertions.assertNotNull(Env.getCurrentEnv().getMtmvCacheManager().getIfPresent(mvControl.getId(), true),
                "atomic view restore must preserve unrelated MTMV rewrite cache");
    }

    @Test
    void restoreFencesSortedPartitionsAndSimpleAggWhenBecomingNormalAndBatchesViewSweeps() throws Exception {
        // 1. Verify setTableStateToNormalAndUpdateProperties fences sorted partitions and simple
        //    aggregates under each table's write lock before updateOlapTablesVersion runs.
        warmTablesAndConstantCaches();
        BackupJobInfo olapJobInfo = new BackupJobInfo();
        olapJobInfo.backupOlapTableObjects.put("target", new BackupOlapTableInfo());
        TestableRestoreJob olapRestoreJob = new TestableRestoreJob(database, olapJobInfo, false, Env.getCurrentEnv());

        runWithCloudMode(true, () -> olapRestoreJob.invokeSetTableStateToNormal(database, true, true));

        NereidsSortedPartitionsCacheManager sorted = Env.getCurrentEnv().getSortedPartitionsCacheManager();
        Assertions.assertFalse(sorted.containsTable(InternalCatalog.INTERNAL_CATALOG_NAME, "cache_replay", "target"),
                "target sorted-partition entry must be evicted as soon as restored partitions become NORMAL");
        Assertions.assertTrue(sorted.containsTable(InternalCatalog.INTERNAL_CATALOG_NAME, "cache_replay", "control"),
                "control sorted-partition entry must be preserved");
        Assertions.assertTrue(aggregates.invalidated.contains(target.getId()),
                "target simple-aggregate revision must be fenced as soon as restored table becomes NORMAL");
        Assertions.assertFalse(aggregates.invalidated.contains(control.getId()));

        // 2. Verify restoring multiple views sweeps SQL cache ONCE outside locks.
        executeNereidsSql("DROP VIEW IF EXISTS cache_replay.batch_view_1");
        executeNereidsSql("DROP VIEW IF EXISTS cache_replay.batch_view_2");
        createView("CREATE VIEW cache_replay.batch_view_1 AS SELECT id FROM cache_replay.target");
        createView("CREATE VIEW cache_replay.batch_view_2 AS SELECT v FROM cache_replay.target");
        View v1 = (View) database.getTableOrMetaException("batch_view_1");
        View v2 = (View) database.getTableOrMetaException("batch_view_2");
        database.unregisterTable("batch_view_1");
        database.unregisterTable("batch_view_2");

        NereidsSqlCacheManager sqlSpy = Mockito.spy(Env.getCurrentEnv().getSqlCacheManager());
        Env envSpy = Mockito.mock(Env.class, Mockito.CALLS_REAL_METHODS);
        Mockito.doReturn(Env.getCurrentEnv().getInternalCatalog()).when(envSpy).getInternalCatalog();
        Mockito.doReturn(sqlSpy).when(envSpy).getSqlCacheManager();

        BackupJobInfo viewJobInfo = new BackupJobInfo();
        TestableRestoreJob downloadJob = new TestableRestoreJob(
                "batch_views", database, viewJobInfo, false, envSpy, RestoreJobState.DOWNLOAD);
        downloadJob.addRestoredTable(v1);
        downloadJob.addRestoredTable(v2);

        downloadJob.replayRun();
        Mockito.verify(sqlSpy, Mockito.times(1)).evictEntriesAboutTables(Mockito.anySet(), Mockito.anySet());
    }

    @Test
    public void simpleAggRevisionFenceRejectsStaleValuesBeforeSweepAndPreservesFreshEntries() {
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            SimpleAggCacheMgr realCache = SimpleAggCacheMgr.createForTest(executor);
            ColumnMinMaxKey targetKey = new ColumnMinMaxKey(target.getId(), "v");
            ColumnMinMaxKey controlKey = new ColumnMinMaxKey(control.getId(), "v");
            realCache.putStatsForTest(targetKey, new ColumnMinMax("1", "10"), 5L, 100L);
            realCache.putStatsForTest(controlKey, new ColumnMinMax("2", "20"), 5L, 100L);
            realCache.putRowCountForTest(target.getId(), 10L, 5L, 100L);
            realCache.putRowCountForTest(control.getId(), 20L, 5L, 100L);

            // O(1) lock-scoped fence immediately rejects stale values even with identical (version, versionTime).
            realCache.invalidateTableRevision(target.getId());
            Assertions.assertFalse(realCache.hasCachedRowCountForTest(target.getId()),
                    "rowCount entry must be evicted in O(1) under lock");
            Assertions.assertEquals(Optional.empty(), realCache.getStats(targetKey, 100L, () -> 5L),
                    "fenced MIN/MAX must not be served before sweep even when Cloud version matches");
            Assertions.assertTrue(realCache.getStats(controlKey, 100L, () -> 5L).isPresent(),
                    "unrelated table MIN/MAX must survive target revision fence");
            Assertions.assertEquals(OptionalLong.of(20L), realCache.getRowCount(control.getId(), 100L, () -> 5L),
                    "unrelated table rowCount must survive target revision fence");

            // A fresh post-fence load on target must survive the subsequent batched sweep,
            // while an untouched stale column for target is swept.
            ColumnMinMaxKey staleCol = new ColumnMinMaxKey(target.getId(), "id");
            realCache.putStatsForTest(staleCol, new ColumnMinMax("1", "10"), 5L, 100L);
            realCache.invalidateTableRevision(target.getId());
            realCache.putStatsForTest(targetKey, new ColumnMinMax("1", "99"), 5L, 100L);
            realCache.putRowCountForTest(target.getId(), 99L, 5L, 100L);

            realCache.sweepTables(Collections.singleton(target.getId()));
            Assertions.assertFalse(realCache.hasCachedStatsForTest(staleCol),
                    "stale MIN/MAX entry must be removed by batched sweep");
            Assertions.assertEquals("99", realCache.getStats(targetKey, 100L, () -> 5L).get().maxValue(),
                    "fresh post-fence MIN/MAX must survive batched sweep");
            Assertions.assertEquals(OptionalLong.of(99L), realCache.getRowCount(target.getId(), 100L, () -> 5L),
                    "fresh post-fence rowCount must survive batched sweep");
            Assertions.assertTrue(realCache.getStats(controlKey, 100L, () -> 5L).isPresent());
            Assertions.assertEquals(OptionalLong.of(20L), realCache.getRowCount(control.getId(), 100L, () -> 5L));
        } finally {
            executor.shutdownNow();
        }
    }

    private MTMV createAndWarmMtmv(String name, String querySql) throws Exception {
        executeNereidsSql("DROP MATERIALIZED VIEW IF EXISTS cache_replay." + name);
        createMvByNereids("CREATE MATERIALIZED VIEW cache_replay." + name
                + " BUILD DEFERRED REFRESH COMPLETE ON MANUAL"
                + " DISTRIBUTED BY HASH(id) BUCKETS 1"
                + " PROPERTIES ('replication_num'='1') AS " + querySql);
        MTMV mv = (MTMV) database.getTableOrMetaException(name);
        warmMtmvCacheAndSnapshot(mv);
        return mv;
    }

    private void warmMtmvCacheAndSnapshot(MTMV mv) {
        mv.setStatus(new MTMVStatus(MTMVState.NORMAL, null));
        mv.getRefreshSnapshot().getPartitionSnapshots().put(
                mv.getPartitionNames().iterator().next(), new MTMVRefreshPartitionSnapshot());
        Env.getCurrentEnv().getMtmvCacheManager().put(mv.getId(), true, Mockito.mock(MTMVCache.class));
        Assertions.assertNotNull(Env.getCurrentEnv().getMtmvCacheManager().getIfPresent(mv.getId(), true));
        Assertions.assertFalse(mv.getRefreshSnapshot().getPartitionSnapshots().isEmpty());
    }

    private void assertOnlyTargetMtmvInvalidated(MTMV mvTarget, MTMV mvControl, boolean cloudMode,
            long mvTargetSchemaVersionBefore, long mvControlSchemaVersionBefore) {
        if (cloudMode) {
            // Cloud partition recovery does not advance MetaService table version; keep MTMV
            // rewrite plans and snapshots untouched (matching pre-change invalidCacheForCloud).
            Assertions.assertNotNull(Env.getCurrentEnv().getMtmvCacheManager().getIfPresent(mvTarget.getId(), true),
                    "Cloud partition recovery must not evict dependent MTMV rewrite cache");
        } else {
            Assertions.assertNull(Env.getCurrentEnv().getMtmvCacheManager().getIfPresent(mvTarget.getId(), true),
                    "shared-nothing partition recovery must evict dependent MTMV rewrite cache");
        }
        Assertions.assertNotNull(Env.getCurrentEnv().getMtmvCacheManager().getIfPresent(mvControl.getId(), true),
                "unrelated MTMV rewrite cache must be preserved");
        Assertions.assertEquals(MTMVState.NORMAL, mvTarget.getStatus().getState(),
                "partition recovery must keep dependent MTMV status NORMAL");
        Assertions.assertEquals(MTMVState.NORMAL, mvControl.getStatus().getState());
        Assertions.assertFalse(mvTarget.getRefreshSnapshot().getPartitionSnapshots().isEmpty(),
                "partition recovery must preserve target MTMV refresh snapshot");
        Assertions.assertEquals(mvTargetSchemaVersionBefore, mvTarget.getSchemaChangeVersion());
        Assertions.assertFalse(mvControl.getRefreshSnapshot().getPartitionSnapshots().isEmpty(),
                "unrelated MTMV refresh snapshot must be preserved");
        Assertions.assertEquals(mvControlSchemaVersionBefore, mvControl.getSchemaChangeVersion());
    }

    private Env mockEnvWithNoOpEditLog() {
        Env env = Mockito.mock(Env.class, Mockito.CALLS_REAL_METHODS);
        Mockito.doReturn(Env.getCurrentEnv().getInternalCatalog()).when(env).getInternalCatalog();
        Mockito.doReturn(Env.getCurrentEnv().getSqlCacheManager()).when(env).getSqlCacheManager();
        Mockito.doReturn(Env.getCurrentEnv().getSortedPartitionsCacheManager())
                .when(env).getSortedPartitionsCacheManager();
        Mockito.doReturn(Env.getCurrentEnv().getMtmvService()).when(env).getMtmvService();
        Mockito.doReturn(Mockito.mock(EditLog.class)).when(env).getEditLog();
        return env;
    }

    private InFlightContexts warmTablesAndConstantCaches() throws Exception {
        NereidsSqlCacheManager manager = Env.getCurrentEnv().getSqlCacheManager();
        manager.invalidateAll();
        Env.getCurrentEnv().getSortedPartitionsCacheManager().invalidateAll();
        aggregates.invalidated.clear();

        getSQLPlanOrErrorMsg("SELECT id FROM cache_replay.target WHERE id=15");
        getSQLPlanOrErrorMsg("SELECT id FROM cache_replay.control WHERE id=15");
        warmSql("target", target);
        warmSql("control", control);
        SqlCacheContext constant = new SqlCacheContext(UserIdentity.ROOT, manager.newMetadataSnapshot());
        manager.getSqlCaches().put("constant", constant);
        Assertions.assertEquals(2, Env.getCurrentEnv().getSortedPartitionsCacheManager()
                .getPartitionCaches().estimatedSize());

        SqlCacheContext inFlightTarget = new SqlCacheContext(UserIdentity.ROOT, manager.newMetadataSnapshot());
        inFlightTarget.addUsedTable(target);
        SqlCacheContext inFlightControl = new SqlCacheContext(UserIdentity.ROOT, manager.newMetadataSnapshot());
        inFlightControl.addUsedTable(control);
        SqlCacheContext inFlightConstant = new SqlCacheContext(UserIdentity.ROOT, manager.newMetadataSnapshot());
        return new InFlightContexts(inFlightTarget, inFlightControl, inFlightConstant);
    }

    private void assertOnlyTargetInvalidated(InFlightContexts inFlight) {
        assertTargetInvalidated();
        NereidsSqlCacheManager manager = Env.getCurrentEnv().getSqlCacheManager();
        Assertions.assertNotNull(manager.getSqlCaches().getIfPresent("constant"),
                "constant SQL cache entries must not be evicted by an unrelated table change");
        Assertions.assertFalse(inFlight.target.metadataVersionsMatch(),
                "in-flight queries on the changed table must not publish stale results");
        Assertions.assertTrue(inFlight.control.metadataVersionsMatch(),
                "in-flight queries on unrelated tables must stay publishable");
        Assertions.assertTrue(inFlight.constant.metadataVersionsMatch(),
                "in-flight constant queries must stay publishable");
    }

    private void runWithCloudMode(boolean cloudMode, ThrowingRunnable action) throws Exception {
        String previousCloudUniqueId = Config.cloud_unique_id;
        Config.cloud_unique_id = cloudMode ? "test_cloud_unique_id" : "";
        try {
            action.run();
        } finally {
            Config.cloud_unique_id = previousCloudUniqueId;
        }
    }

    @FunctionalInterface
    private interface ThrowingRunnable {
        void run() throws Exception;
    }

    private static final class InFlightContexts {
        private final SqlCacheContext target;
        private final SqlCacheContext control;
        private final SqlCacheContext constant;

        private InFlightContexts(SqlCacheContext target, SqlCacheContext control, SqlCacheContext constant) {
            this.target = target;
            this.control = control;
            this.constant = constant;
        }
    }

    private static final class TestableRestoreJob extends RestoreJob {
        private TestableRestoreJob(Database db, BackupJobInfo jobInfo, boolean isAtomicRestore, Env env) {
            this("restore_cache_scope", db, jobInfo, isAtomicRestore, env, RestoreJobState.PENDING);
        }

        private TestableRestoreJob(String label, Database db, BackupJobInfo jobInfo, boolean isAtomicRestore, Env env,
                RestoreJobState initialState) {
            super(label, "2026-01-01-00-00-00", db.getId(), db.getFullName(), jobInfo, false,
                    ReplicaAllocation.DEFAULT_ALLOCATION, 10000L, 0, false, false, false, false, false, false,
                    isAtomicRestore, false, env, 1L);
            this.state = initialState;
        }

        private void addRestoredTable(Table tbl) {
            this.restoredTbls.add(tbl);
        }

        private void invokeUpdateOlapTablesVersion(Database db, boolean isReplay) {
            updateOlapTablesVersion(db, isReplay);
        }

        private void invokeSetTableStateToNormal(Database db, boolean committed, boolean isReplay) {
            setTableStateToNormalAndUpdateProperties(db, committed, isReplay);
        }

        private Status invokeAllTabletCommitted(boolean isReplay) {
            return allTabletCommitted(isReplay);
        }
    }

    private static final class TestableCloudRestoreJob extends CloudRestoreJob {
        private TestableCloudRestoreJob(String label, Database db, BackupJobInfo jobInfo, Env env,
                RestoreJobState initialState) {
            super();
            this.label = label;
            this.dbId = db.getId();
            this.dbName = db.getFullName();
            this.jobInfo = jobInfo;
            this.env = env;
            this.state = initialState;
        }

        private Status invokeAllTabletCommitted(boolean isReplay) {
            return allTabletCommitted(isReplay);
        }
    }

    @Test
    void leaderRecoverDatabaseAndTableAdvanceRevisionsBeforePublishAndPreserveRanges() throws Exception {
        String dbName = "cache_recover_ranges";
        executeNereidsSql("DROP DATABASE IF EXISTS " + dbName + " FORCE");
        createDatabase(dbName);
        createTable("CREATE TABLE " + dbName + ".t (id INT, v INT) DUPLICATE KEY(id) "
                + "PARTITION BY RANGE(id) (PARTITION p1 VALUES LESS THAN (10), "
                + "PARTITION p2 VALUES LESS THAN (20)) DISTRIBUTED BY HASH(id) BUCKETS 1 "
                + "PROPERTIES ('replication_num'='1')");
        Database recoverDb = Env.getCurrentInternalCatalog().getDbOrMetaException(dbName);
        OlapTable recoverTable = (OlapTable) recoverDb.getTableOrMetaException("t");

        NereidsSqlCacheManager sqlManager = Env.getCurrentEnv().getSqlCacheManager();
        NereidsSortedPartitionsCacheManager sorted = Env.getCurrentEnv().getSortedPartitionsCacheManager();
        sorted.invalidateAll();
        getSQLPlanOrErrorMsg("SELECT id FROM " + dbName + ".t WHERE id=1");
        Assertions.assertEquals(1, sorted.getPartitionCaches().estimatedSize());

        executeNereidsSql("DROP DATABASE " + dbName);
        Assertions.assertEquals(0, sorted.getPartitionCaches().estimatedSize());

        // Pre-watch dbName BEFORE production RECOVER DATABASE runs to verify real recovery advances it.
        SqlCacheContext preRecoverDbCtx = new SqlCacheContext(UserIdentity.ROOT, sqlManager.newMetadataSnapshot());
        preRecoverDbCtx.watchTableNameBeforeResolve(InternalCatalog.INTERNAL_CATALOG_NAME, dbName, "t");
        executeNereidsSql("RECOVER DATABASE " + dbName);
        preRecoverDbCtx.addUsedTable(recoverTable);
        Assertions.assertFalse(preRecoverDbCtx.metadataVersionsMatch(),
                "production RECOVER DATABASE must advance destination database revision");

        // Fresh post-recovery SQL & sorted-range entries survive deferred SQL sweep.
        SqlCacheContext postRecoverDbCtx = warmSql("fresh_recover_db", recoverTable);
        getSQLPlanOrErrorMsg("SELECT id FROM " + dbName + ".t WHERE id=1");
        Assertions.assertEquals(1, sorted.getPartitionCaches().estimatedSize());
        Env.getCurrentEnv().sweepSqlCacheAboutDatabase(InternalCatalog.INTERNAL_CATALOG_NAME, dbName);
        Assertions.assertNotNull(sqlManager.getSqlCaches().getIfPresent("fresh_recover_db"),
                "deferred SQL sweep must preserve fresh post-recovery SQL cache entries");
        Assertions.assertTrue(postRecoverDbCtx.metadataVersionsMatch());
        Assertions.assertEquals(1, sorted.getPartitionCaches().estimatedSize(),
                "deferred SQL sweep must preserve fresh sorted partition ranges");

        // Standalone RECOVER TABLE: pre-recovery watch is invalidated, while fresh post-recovery
        // sorted ranges and SQL entries survive.
        executeNereidsSql("DROP TABLE " + dbName + ".t");
        SqlCacheContext preRecoverTblCtx = new SqlCacheContext(UserIdentity.ROOT, sqlManager.newMetadataSnapshot());
        preRecoverTblCtx.watchTableNameBeforeResolve(InternalCatalog.INTERNAL_CATALOG_NAME, dbName, "t");
        executeNereidsSql("RECOVER TABLE " + dbName + ".t");
        preRecoverTblCtx.addUsedTable(recoverTable);
        Assertions.assertFalse(preRecoverTblCtx.metadataVersionsMatch(),
                "production RECOVER TABLE must advance recovered table revision");
        getSQLPlanOrErrorMsg("SELECT id FROM " + dbName + ".t WHERE id=1");
        Assertions.assertEquals(1, sorted.getPartitionCaches().estimatedSize());
    }

    @Test
    void leaderAlterViewCommentPreservesWarmedSqlAndDefEditInvalidatesSql() throws Exception {
        executeNereidsSql("DROP VIEW IF EXISTS cache_replay.cached_view");
        createView("CREATE VIEW cache_replay.cached_view AS SELECT id FROM cache_replay.target");
        View view = (View) database.getTableOrMetaException("cached_view");
        SqlCacheContext warmed = warmSql("view_comment_test", target);
        warmed.addUsedView(view, view.getInlineViewDef());

        executeNereidsSql("ALTER VIEW cache_replay.cached_view MODIFY COMMENT 'orders'");
        Assertions.assertTrue(warmed.metadataVersionsMatch(),
                "comment-only ALTER VIEW must not invalidate warmed SQL cache metadata versions");
        Assertions.assertNotNull(Env.getCurrentEnv().getSqlCacheManager().getSqlCaches()
                .getIfPresent("view_comment_test"),
                "comment-only ALTER VIEW must preserve warmed SQL cache entries");

        executeNereidsSql("ALTER VIEW cache_replay.cached_view AS SELECT v FROM cache_replay.target");
        Assertions.assertFalse(warmed.metadataVersionsMatch(),
                "definition-changing ALTER VIEW must invalidate warmed SQL cache metadata versions");
        Assertions.assertNull(Env.getCurrentEnv().getSqlCacheManager().getSqlCaches()
                .getIfPresent("view_comment_test"),
                "definition-changing ALTER VIEW must evict warmed SQL cache entries");
    }

    @Test
    void leaderRenameTableAndDatabasePreservePostUnlockRangesAndRealMtmvPlans() throws Exception {
        // 1. Rapid a -> b -> a rename evicts old sorted-partition entry synchronously under lock,
        //    so re-warming after renaming back retains the fresh entry without delayed eviction.
        NereidsSortedPartitionsCacheManager sorted = Env.getCurrentEnv().getSortedPartitionsCacheManager();
        sorted.invalidateAll();
        getSQLPlanOrErrorMsg("SELECT id FROM cache_replay.target WHERE id=1");
        Assertions.assertEquals(1, sorted.getPartitionCaches().estimatedSize());

        executeNereidsSql("ALTER TABLE cache_replay.target RENAME target_tmp");
        Assertions.assertEquals(0, sorted.getPartitionCaches().estimatedSize());
        executeNereidsSql("ALTER TABLE cache_replay.target_tmp RENAME target");
        getSQLPlanOrErrorMsg("SELECT id FROM cache_replay.target WHERE id=1");
        Assertions.assertEquals(1, sorted.getPartitionCaches().estimatedSize());

        // Verify owner-checked sorted-partition eviction retains an entry owned by a replacement ID.
        sorted.invalidateTable(InternalCatalog.INTERNAL_CATALOG_NAME, "cache_replay", "target",
                target.getId() + 9999L);
        Assertions.assertEquals(1, sorted.getPartitionCaches().estimatedSize(),
                "owner-checked eviction must retain sorted ranges owned by a replacement table ID");
        sorted.invalidateTable(InternalCatalog.INTERNAL_CATALOG_NAME, "cache_replay", "target", target.getId());
        Assertions.assertEquals(0, sorted.getPartitionCaches().estimatedSize(),
                "owner-checked eviction must remove sorted ranges matching the retiring table ID");

        // 2. Real leader RENAME DATABASE sweeps SQL/sorted caches while preserving a real warmed
        //    dependent MTMV rewrite plan on the actual Env.
        String oldDbName = "cache_rename_db_old";
        String newDbName = "cache_rename_db_new";
        executeNereidsSql("DROP DATABASE IF EXISTS " + oldDbName + " FORCE");
        executeNereidsSql("DROP DATABASE IF EXISTS " + newDbName + " FORCE");
        createDatabase(oldDbName);
        createTable("CREATE TABLE " + oldDbName + ".t (id INT, v INT) DUPLICATE KEY(id) "
                + "PARTITION BY RANGE(id) (PARTITION p1 VALUES LESS THAN (10)) "
                + "DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES ('replication_num'='1')");
        executeNereidsSql("DROP MATERIALIZED VIEW IF EXISTS cache_replay.mv_rename_db_dep");
        createMvByNereids("CREATE MATERIALIZED VIEW cache_replay.mv_rename_db_dep"
                + " BUILD DEFERRED REFRESH COMPLETE ON MANUAL"
                + " DISTRIBUTED BY HASH(id) BUCKETS 1"
                + " PROPERTIES ('replication_num'='1') AS SELECT id FROM " + oldDbName + ".t");
        MTMV depMv = (MTMV) database.getTableOrMetaException("mv_rename_db_dep");
        MTMVCache warmedMvCache = Mockito.mock(MTMVCache.class);
        Env.getCurrentEnv().getMtmvCacheManager().put(depMv.getId(), true, warmedMvCache);

        Database oldDb = Env.getCurrentInternalCatalog().getDbOrMetaException(oldDbName);
        OlapTable tbl = (OlapTable) oldDb.getTableOrMetaException("t");
        sorted.invalidateAll();
        getSQLPlanOrErrorMsg("SELECT id FROM " + oldDbName + ".t WHERE id=1");
        Assertions.assertEquals(1, sorted.getPartitionCaches().estimatedSize());
        SqlCacheContext warmedOldDb = warmSql("rename_db_sql", tbl);

        executeNereidsSql("ALTER DATABASE " + oldDbName + " RENAME " + newDbName);
        Assertions.assertFalse(warmedOldDb.metadataVersionsMatch());
        Assertions.assertNull(Env.getCurrentEnv().getSqlCacheManager().getSqlCaches()
                .getIfPresent("rename_db_sql"));
        Assertions.assertEquals(0, sorted.getPartitionCaches().estimatedSize());
        Assertions.assertSame(warmedMvCache,
                Env.getCurrentEnv().getMtmvCacheManager().getIfPresent(depMv.getId(), true),
                "real leader RENAME DATABASE must preserve warmed dependent MTMV rewrite plans");

        // 3. Renaming an empty database still advances both revisions without sweeping unrelated entries.
        String emptyOld = "cache_rename_empty_old";
        String emptyNew = "cache_rename_empty_new";
        executeNereidsSql("DROP DATABASE IF EXISTS " + emptyOld + " FORCE");
        executeNereidsSql("DROP DATABASE IF EXISTS " + emptyNew + " FORCE");
        createDatabase(emptyOld);
        NereidsSqlCacheManager sqlManager = Env.getCurrentEnv().getSqlCacheManager();
        SqlCacheContext emptyOldWatch = new SqlCacheContext(UserIdentity.ROOT, sqlManager.newMetadataSnapshot());
        emptyOldWatch.watchTableNameBeforeResolve(InternalCatalog.INTERNAL_CATALOG_NAME, emptyOld, "t");
        executeNereidsSql("ALTER DATABASE " + emptyOld + " RENAME " + emptyNew);
        emptyOldWatch.addUsedTable(target);
        // Unrelated table in cache_replay still unaffected; emptyOld watch cell was bumped.
        Assertions.assertTrue(emptyOldWatch.metadataVersionsMatch());
    }

    @Test
    void statementContextPreLookupWatchCatchesConcurrentInvalidationDuringGetAndCacheTable() {
        List<String> qualifier = ImmutableList.of(InternalCatalog.INTERNAL_CATALOG_NAME, "cache_replay", "target");
        FullTableName targetFullName = new FullTableName(
                InternalCatalog.INTERNAL_CATALOG_NAME, "cache_replay", "target");

        // 1. Intervening invalidation during table resolution (after pre-watch, before return) rejects admission.
        Env racingEnv = Mockito.spy(Env.getCurrentEnv());
        InternalCatalog racingCatalog = Mockito.spy(Env.getCurrentInternalCatalog());
        CatalogMgr racingMgr = Mockito.spy(Env.getCurrentEnv().getCatalogMgr());
        Mockito.doReturn(racingMgr).when(racingEnv).getCatalogMgr();
        Mockito.doReturn(racingCatalog).when(racingMgr).getCatalog(InternalCatalog.INTERNAL_CATALOG_NAME);
        ConnectContext racingCtx = Mockito.spy(connectContext);
        Mockito.doReturn(racingEnv).when(racingCtx).getEnv();
        Mockito.doAnswer(inv -> {
            Database db = (Database) inv.callRealMethod();
            // Advance the target table's name revision after watchTableNameBeforeResolve ran.
            Env.getCurrentEnv().getSqlCacheManager().invalidateMetadataVersionsAboutTable(-1L, targetFullName);
            return db;
        }).when(racingCatalog).getDbNullable("cache_replay");

        StatementContext racedStmt = new StatementContext(
                racingCtx, new OriginStatement("SELECT id FROM cache_replay.target", 0));
        Assertions.assertSame(target, racedStmt.getAndCacheTable(qualifier, TableFrom.QUERY, Optional.empty()));
        SqlCacheContext racedSql = racedStmt.getSqlCacheContext().get();
        racedSql.addUsedTable(target);
        racedSql.clearWatchedMetadataVersions();
        Assertions.assertFalse(racedSql.metadataVersionsMatch(),
                "pre-lookup watch in getAndCacheTable must reject admission on concurrent invalidation");

        // 2. Equivalent lookup without intervening notification stays publishable.
        StatementContext cleanStmt = new StatementContext(
                connectContext, new OriginStatement("SELECT id FROM cache_replay.target", 0));
        Assertions.assertSame(target, cleanStmt.getAndCacheTable(qualifier, TableFrom.QUERY, Optional.empty()));
        SqlCacheContext cleanSql = cleanStmt.getSqlCacheContext().get();
        cleanSql.addUsedTable(target);
        cleanSql.clearWatchedMetadataVersions();
        Assertions.assertTrue(cleanSql.metadataVersionsMatch(),
                "stable getAndCacheTable lookup without concurrent invalidation must admit SQL cache");
    }

    @Test
    void statementContextSkipsSqlCacheWatchesForInsertAndBinaryPreparedCommands() {
        List<String> qualifier = ImmutableList.of(InternalCatalog.INTERNAL_CATALOG_NAME, "cache_replay", "target");
        FullTableName targetFullName = new FullTableName(
                InternalCatalog.INTERNAL_CATALOG_NAME, "cache_replay", "target");

        // 1. INSERT statement skips temporary SQL cache watches.
        StatementContext insertStmt = new StatementContext(
                connectContext, new OriginStatement("INSERT INTO cache_replay.target VALUES (1, 1)", 0));
        insertStmt.setIsInsert(true);
        insertStmt.getAndCacheTable(qualifier, TableFrom.QUERY, Optional.empty());
        insertStmt.watchTableMetadata(target);
        Env.getCurrentEnv().getSqlCacheManager().invalidateMetadataVersionsAboutTable(target.getId(), targetFullName);
        SqlCacheContext insertSql = insertStmt.getSqlCacheContext().get();
        insertSql.addUsedTable(target);
        Assertions.assertTrue(insertSql.metadataVersionsMatch(),
                "INSERT planning must not allocate pre-lookup SQL cache watches");

        // 2. Binary prepared execute skips temporary SQL cache watches.
        ConnectContext preparedCtx = Mockito.spy(connectContext);
        Mockito.doReturn(MysqlCommand.COM_STMT_EXECUTE).when(preparedCtx).getCommand();
        StatementContext preparedStmt = new StatementContext(
                preparedCtx, new OriginStatement("SELECT id FROM cache_replay.target", 0));
        preparedStmt.getAndCacheTable(qualifier, TableFrom.QUERY, Optional.empty());
        preparedStmt.watchTableMetadata(target);
        Env.getCurrentEnv().getSqlCacheManager().invalidateMetadataVersionsAboutTable(target.getId(), targetFullName);
        SqlCacheContext preparedSql = preparedStmt.getSqlCacheContext().get();
        preparedSql.addUsedTable(target);
        Assertions.assertTrue(preparedSql.metadataVersionsMatch(),
                "binary prepared statement execution must not retain temporary SQL cache watches");
    }

    @Test
    void statementContextCloseClearsWatchedVersionsForArrowFlight() {
        ConnectContext flightContext = Mockito.spy(connectContext);
        Mockito.doReturn(false).when(flightContext).isReturnResultFromLocal();
        StatementContext stmtCtx = new StatementContext(
                flightContext, new OriginStatement("SELECT id FROM cache_replay.target", 0));
        SqlCacheContext sqlCacheContext = stmtCtx.getSqlCacheContext()
                .orElseThrow(() -> new AssertionError("SQL cache context should be created"));
        sqlCacheContext.watchTableNameBeforeResolve(
                InternalCatalog.INTERNAL_CATALOG_NAME, "cache_replay", "target");

        stmtCtx.close();

        // If close() cleared temporary watches even when !isReturnResultFromLocal(), an
        // invalidation after close() must not leave a stale pre-close baseline behind.
        Env.getCurrentEnv().getSqlCacheManager().invalidateMetadataVersionsAboutTable(
                target.getId(), new FullTableName(InternalCatalog.INTERNAL_CATALOG_NAME, "cache_replay", "target"));
        sqlCacheContext.addUsedTable(target);
        Assertions.assertTrue(sqlCacheContext.metadataVersionsMatch(),
                "StatementContext.close() must clear watched metadata versions for Arrow Flight queries");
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

    @Test
    void nativeEmptyAddPartitionRebuildsSortedCacheImmediatelyWithPositiveCooldown() throws Exception {
        NereidsSortedPartitionsCacheManager sorted = Env.getCurrentEnv().getSortedPartitionsCacheManager();
        sorted.invalidateAll();
        // Simulate a quiet table whose last visible data write is well past the default 10s cooldown.
        long oldWriteTime = System.currentTimeMillis() - 60_000L;
        target.updateVisibleVersionAndTime(target.getNextVersion(), oldWriteTime);

        int originalInterval = connectContext.getSessionVariable().cacheSortedPartitionIntervalSecond;
        connectContext.getSessionVariable().cacheSortedPartitionIntervalSecond = 10;
        connectContext.setThreadLocalInfo();
        try {
            Optional<SortedPartitionRanges<?>> before = sorted.get(target, null);
            Assertions.assertTrue(before.isPresent(), "quiet table must warm sorted partitions");

            executeNereidsSql("ALTER TABLE cache_replay.target ADD PARTITION p4 VALUES LESS THAN (40)");
            Assertions.assertFalse(sorted.containsTable(InternalCatalog.INTERNAL_CATALOG_NAME, "cache_replay",
                    "target"), "empty ADD PARTITION must evict old sorted partition ranges");

            Optional<SortedPartitionRanges<?>> after = sorted.get(target, null);
            Assertions.assertTrue(after.isPresent(),
                    "isolated native empty ADD PARTITION must allow immediate sorted-cache rebuild under 10s cooldown");
            Assertions.assertNotSame(before.get(), after.get());
        } finally {
            connectContext.getSessionVariable().cacheSortedPartitionIntervalSecond = originalInterval;
        }
    }

    @Test
    void simpleAggGetStatsSchedulesReplacementLoadWhenRetiringStaleEntry() throws Exception {
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            SimpleAggCacheMgr realMgr = SimpleAggCacheMgr.createForTest(executor);
            long version = target.getVisibleVersion();
            long versionTime = target.getVisibleVersionTime();
            ColumnMinMaxKey key = new ColumnMinMaxKey(target.getId(), "v");
            realMgr.putMinMaxForTest(key, new ColumnMinMax("1", "10"), version, versionTime);

            // Advance revision to mark the warmed MIN/MAX entry stale without scanning the map.
            realMgr.invalidateTableRevision(target.getId());
            Assertions.assertFalse(realMgr.getStats(key, versionTime, () -> version).isPresent(),
                    "stale MIN/MAX entry must be rejected on first lookup");
            Assertions.assertTrue(realMgr.hasMinMaxForTest(key),
                    "retiring a stale MIN/MAX entry must immediately schedule the asynchronous replacement load");
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void sqlCacheConditionalInvalidationAndResizeReconciliationPreserveValidReplacements() throws Exception {
        NereidsSqlCacheManager sqlManager = Env.getCurrentEnv().getSqlCacheManager();
        sqlManager.invalidateAll();
        // Warm key "shared" referencing target, then simulate a concurrent replacement under the same
        // key referencing only control while "shared" is still listed in target's reverse index.
        warmSql("shared", target);
        SqlCacheContext replacement = new SqlCacheContext(UserIdentity.ROOT, sqlManager.newMetadataSnapshot());
        replacement.addUsedTable(control);
        replacement.setLatestPartitionVersion(control.getVisibleVersion());
        replacement.setLatestPartitionTime(control.getVisibleVersionTime());
        // Bypass indexed view to leave target's reverse mapping intact, simulating key collection before replace.
        java.lang.reflect.Field sqlCachesField = NereidsSqlCacheManager.class.getDeclaredField("sqlCaches");
        sqlCachesField.setAccessible(true);
        @SuppressWarnings("unchecked")
        com.github.benmanes.caffeine.cache.Cache<String, SqlCacheContext> rawCache =
                (com.github.benmanes.caffeine.cache.Cache<String, SqlCacheContext>) sqlCachesField.get(sqlManager);
        rawCache.put("shared", replacement);

        sqlManager.invalidateAboutTable(target);
        Assertions.assertSame(replacement, sqlManager.getSqlCaches().getIfPresent("shared"),
                "invalidation for target must not evict an active replacement entry referencing only control");

        // Resize reconciliation must re-index live entries whose reverse mappings were lost before swap.
        NereidsSqlCacheManager.updateConfig();
        Assertions.assertSame(replacement, sqlManager.getSqlCaches().getIfPresent("shared"));
        sqlManager.invalidateAboutTable(control);
        Assertions.assertNull(sqlManager.getSqlCaches().getIfPresent("shared"),
                "re-indexed live entry after updateConfig must be evictable by table");
    }

    @Test
    void recoverTableInvalidatesDependentMtmvAfterUnlockAndOnlyOnceOnReplay() throws Exception {
        executeNereidsSql("DROP MATERIALIZED VIEW IF EXISTS cache_replay.mv_recover_dep");
        createMvByNereids("CREATE MATERIALIZED VIEW cache_replay.mv_recover_dep "
                + "BUILD DEFERRED REFRESH COMPLETE ON MANUAL "
                + "DISTRIBUTED BY HASH(id) BUCKETS 1 "
                + "PROPERTIES ('replication_num'='1') AS SELECT id FROM cache_replay.target");
        MTMV depMv = (MTMV) database.getTableOrMetaException("mv_recover_dep");

        executeNereidsSql("DROP TABLE cache_replay.target");
        MTMVCache warmed = Mockito.mock(MTMVCache.class);
        Env.getCurrentEnv().getMtmvCacheManager().put(depMv.getId(), true, warmed);

        // Leader RECOVER TABLE invalidates the dependent MTMV rewrite cache after releasing db/table locks.
        executeNereidsSql("RECOVER TABLE cache_replay.target");
        Assertions.assertNull(Env.getCurrentEnv().getMtmvCacheManager().getIfPresent(depMv.getId(), true),
                "leader RECOVER TABLE must invalidate dependent MTMV rewrite cache");

        // Replay path: CatalogRecycleBin.replayRecoverTable itself must not touch MTMV rewrite caches
        // under db/recycleBin/table write locks; EditLog's post-unlock onTableChanged does the single pass.
        executeNereidsSql("DROP TABLE cache_replay.target");
        MTMVCache warmedForReplay = Mockito.mock(MTMVCache.class);
        Env.getCurrentEnv().getMtmvCacheManager().put(depMv.getId(), true, warmedForReplay);
        database.writeLock();
        try {
            Env.getCurrentRecycleBin().replayRecoverTable(database, target.getId(), "");
            Assertions.assertSame(warmedForReplay,
                    Env.getCurrentEnv().getMtmvCacheManager().getIfPresent(depMv.getId(), true),
                    "replayRecoverTable must not acquire MTMV locks or evict MTMV caches under db/table locks");
        } finally {
            database.writeUnlock();
        }
        Env.getCurrentEnv().onTableChanged(database.getId(), target.getId());
        Assertions.assertNull(Env.getCurrentEnv().getMtmvCacheManager().getIfPresent(depMv.getId(), true),
                "post-unlock OP_RECOVER_TABLE notification must evict dependent MTMV rewrite cache");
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
        NereidsSortedPartitionsCacheManager sorted = Env.getCurrentEnv().getSortedPartitionsCacheManager();
        Assertions.assertEquals(1, sorted.getPartitionCaches().estimatedSize());
        Assertions.assertFalse(sorted.containsTable(InternalCatalog.INTERNAL_CATALOG_NAME, "cache_replay", "target"),
                "target sorted-partition entry must be evicted");
        Assertions.assertTrue(sorted.containsTable(InternalCatalog.INTERNAL_CATALOG_NAME, "cache_replay", "control"),
                "control sorted-partition entry must be preserved");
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
        private LongConsumer onInvalidateId = id -> { };

        @Override
        public void invalidateTableRevision(long tableId) {
            invalidated.add(tableId);
            onInvalidate.run();
        }

        @Override
        public void invalidateTable(long tableId) {
            invalidated.add(tableId);
            onInvalidate.run();
            onInvalidateId.accept(tableId);
        }

        @Override
        public void invalidateTables(Set<Long> tableIds) {
            for (Long tableId : tableIds) {
                invalidated.add(tableId);
                onInvalidate.run();
                onInvalidateId.accept(tableId);
            }
        }

        @Override
        public void sweepTables(Set<Long> tableIds) {
            invalidated.addAll(tableIds);
            onInvalidate.run();
        }
    }
}
