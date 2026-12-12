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

package org.apache.doris.transaction;

import org.apache.doris.analysis.UserIdentity;
import org.apache.doris.catalog.BinlogConfig;
import org.apache.doris.catalog.CatalogTestUtil;
import org.apache.doris.catalog.ChangelogConfig;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.FakeEditLog;
import org.apache.doris.catalog.FakeEnv;
import org.apache.doris.catalog.LocalReplica;
import org.apache.doris.catalog.LocalTablet;
import org.apache.doris.catalog.MTMV;
import org.apache.doris.catalog.MaterializedIndex;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Partition;
import org.apache.doris.catalog.Replica;
import org.apache.doris.catalog.ReplicaAllocation;
import org.apache.doris.catalog.Table;
import org.apache.doris.catalog.Tablet;
import org.apache.doris.catalog.TabletMeta;
import org.apache.doris.catalog.stream.AbstractTableStreamUpdate;
import org.apache.doris.catalog.stream.BaseTableStream;
import org.apache.doris.catalog.stream.TableStreamUpdateInfo;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.Config;
import org.apache.doris.common.FeMetaVersion;
import org.apache.doris.common.Pair;
import org.apache.doris.common.UserException;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.common.util.MetaLockUtils;
import org.apache.doris.common.util.TimeUtils;
import org.apache.doris.job.cdc.split.BinlogSplit;
import org.apache.doris.job.extensions.insert.streaming.StreamingInsertJob;
import org.apache.doris.job.extensions.insert.streaming.StreamingTaskTxnCommitAttachment;
import org.apache.doris.job.offset.jdbc.JdbcOffset;
import org.apache.doris.job.offset.jdbc.JdbcSourceOffsetProvider;
import org.apache.doris.load.DeleteJob;
import org.apache.doris.load.routineload.kafka.KafkaRoutineLoadJob;
import org.apache.doris.meta.MetaContext;
import org.apache.doris.mtmv.ivm.IvmInfo;
import org.apache.doris.mysql.authenticate.TestLogAppender;
import org.apache.doris.persist.BatchRemoveTransactionsOperationV2;
import org.apache.doris.persist.gson.GsonUtils;
import org.apache.doris.resource.Tag;
import org.apache.doris.service.ExecuteEnv;
import org.apache.doris.service.FrontendServiceImpl;
import org.apache.doris.system.Backend;
import org.apache.doris.task.PublishVersionTask;
import org.apache.doris.thrift.TChangelogWriteColumnMapping;
import org.apache.doris.thrift.TChangelogWriteColumnMappings;
import org.apache.doris.thrift.TCommitRemoteTxnRequest;
import org.apache.doris.thrift.TPartitionVersionInfo;
import org.apache.doris.thrift.TStorageMedium;
import org.apache.doris.thrift.TTabletCommitInfo;
import org.apache.doris.thrift.TUniqueId;
import org.apache.doris.transaction.GlobalTransactionMgrTest.SubTransactionInfo;
import org.apache.doris.transaction.TransactionState.LoadJobSourceType;
import org.apache.doris.tso.TSOService;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;

import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Set;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.ReentrantReadWriteLock;

public class DatabaseTransactionMgrTest {
    private static final Logger LOG = LogManager.getLogger(DatabaseTransactionMgrTest.class);
    private List<Long> allBackends = GlobalTransactionMgrTest.allBackends;

    private static FakeEditLog fakeEditLog;
    private static FakeEnv fakeEnv;
    private static FakeTransactionIDGenerator fakeTransactionIDGenerator;
    private static GlobalTransactionMgr masterTransMgr;
    private static GlobalTransactionMgr slaveTransMgr;
    private static Env masterEnv;
    private static Env slaveEnv;
    private static Map<String, Long> LabelToTxnId;

    private TransactionState.TxnCoordinator transactionSource = new TransactionState.TxnCoordinator(
            TransactionState.TxnSourceType.FE, 0, "localfe", System.currentTimeMillis());

    public static void setTransactionFinishPublish(TransactionState transactionState, List<Long> backendIds) {
        setTransactionFinishPublish(transactionState, backendIds, new HashMap<>());
    }

    public static void setTransactionFinishPublish(TransactionState transactionState, List<Long> backendIds,
            Map<String, Map<Long, Long>> keyToSuccessTablets) {
        if (transactionState.getSubTxnIds() != null) {
            LOG.info("txnId={}, subTxnIdToTableCommitInfo={}", transactionState.getTransactionId(),
                    transactionState.getSubTxnIdToTableCommitInfo());
            /** the same with {@link PublishVersionDaemon#publishVersion} */
            for (Entry<Long, TableCommitInfo> entry : transactionState.getSubTxnIdToTableCommitInfo().entrySet()) {
                long subTxnId = entry.getKey();
                List<TPartitionVersionInfo> partitionVersionInfos = entry.getValue().generateTPartitionVersionInfos();
                LOG.info("add publish task, txnId={}, subTxnId={}, backends={}, partitionVersionInfos={}",
                        transactionState.getTransactionId(), subTxnId, backendIds, partitionVersionInfos);
                for (Long backendId : backendIds) {
                    PublishVersionTask task = new PublishVersionTask(backendId, subTxnId,
                            transactionState.getDbId(), partitionVersionInfos, System.currentTimeMillis());
                    task.setFinished(true);
                    task.setSuccTablets(
                            keyToSuccessTablets.getOrDefault(backendId + "-" + subTxnId, new HashMap<>()));
                    transactionState.addPublishVersionTask(backendId, task);
                }
            }
        } else {
            for (long backendId : backendIds) {
                PublishVersionTask task = new PublishVersionTask(backendId, transactionState.getTransactionId(),
                        transactionState.getDbId(), null, System.currentTimeMillis());
                task.setFinished(true);
                task.setSuccTablets(
                        keyToSuccessTablets.getOrDefault(backendId + "-" + transactionState.getTransactionId(),
                                new HashMap<>()));
                transactionState.addPublishVersionTask(backendId, task);
            }
        }
    }

    @BeforeEach
    public void setUp() throws InstantiationException, IllegalAccessException, IllegalArgumentException,
            InvocationTargetException, NoSuchMethodException, SecurityException, UserException {
        fakeEditLog = new FakeEditLog();
        fakeEnv = new FakeEnv();
        fakeTransactionIDGenerator = new FakeTransactionIDGenerator();
        masterEnv = CatalogTestUtil.createTestCatalog();
        slaveEnv = CatalogTestUtil.createTestCatalog();
        MetaContext metaContext = new MetaContext();
        metaContext.setMetaVersion(FeMetaVersion.VERSION_CURRENT);
        metaContext.setThreadLocalInfo();

        masterTransMgr = (GlobalTransactionMgr) masterEnv.getGlobalTransactionMgr();
        masterTransMgr.setEditLog(masterEnv.getEditLog());

        slaveTransMgr = (GlobalTransactionMgr) slaveEnv.getGlobalTransactionMgr();
        slaveTransMgr.setEditLog(slaveEnv.getEditLog());

        LabelToTxnId = addTransactionToTransactionMgr();
    }

    @AfterEach
    public void tearDown() {
        if (fakeEnv != null) {
            fakeEnv.close();
        }
        if (fakeEditLog != null) {
            fakeEditLog.close();
        }
        if (fakeTransactionIDGenerator != null) {
            fakeTransactionIDGenerator.close();
        }
    }

    public Map<String, Long> addTransactionToTransactionMgr() throws UserException {
        Map<String, Long> labelToTxnId = Maps.newHashMap();
        FakeEnv.setEnv(masterEnv);

        // txn1
        long transactionId1 = masterTransMgr.beginTransaction(CatalogTestUtil.testDbId1,
                Lists.newArrayList(CatalogTestUtil.testTableId1),
                CatalogTestUtil.testTxnLabel1,
                transactionSource,
                TransactionState.LoadJobSourceType.FRONTEND, Config.stream_load_default_timeout_second);
        // commit and publish transaction
        List<TabletCommitInfo> transTablets = GlobalTransactionMgrTest.generateTabletCommitInfos(
                CatalogTestUtil.testTabletId1, allBackends);
        Table testTable1 = masterEnv.getInternalCatalog().getDbOrMetaException(CatalogTestUtil.testDbId1)
                .getTableOrMetaException(CatalogTestUtil.testTableId1);
        masterTransMgr.commitTransactionWithoutLock(
                CatalogTestUtil.testDbId1, Lists.newArrayList(testTable1), transactionId1,
                transTablets, null);
        TransactionState transactionState1 = fakeEditLog.getTransaction(transactionId1);
        Map<String, Map<Long, Long>> keyToSuccessTablets = new HashMap<>();
        DatabaseTransactionMgrTest.setSuccessTablet(keyToSuccessTablets,
                allBackends, transactionState1.getTransactionId(), CatalogTestUtil.testTabletId1,
                CatalogTestUtil.testStartVersion + 1);
        setTransactionFinishPublish(transactionState1, allBackends, keyToSuccessTablets);
        Map<Long, Long> partitionVisibleVersions = Maps.newHashMap();
        Map<Long, Set<Long>> backendPartitions = Maps.newHashMap();
        masterTransMgr.finishTransaction(CatalogTestUtil.testDbId1, transactionId1,
                partitionVisibleVersions, backendPartitions);
        labelToTxnId.put(CatalogTestUtil.testTxnLabel1, transactionId1);

        // txn 2, 3, 4
        TransactionState.TxnCoordinator beTransactionSource = new TransactionState.TxnCoordinator(
                TransactionState.TxnSourceType.BE, 0, "be1", System.currentTimeMillis());
        long transactionId2 = masterTransMgr.beginTransaction(CatalogTestUtil.testDbId1,
                Lists.newArrayList(CatalogTestUtil.testTableId1),
                CatalogTestUtil.testTxnLabel2,
                beTransactionSource,
                TransactionState.LoadJobSourceType.ROUTINE_LOAD_TASK, Config.stream_load_default_timeout_second);
        long transactionId3 = masterTransMgr.beginTransaction(CatalogTestUtil.testDbId1,
                Lists.newArrayList(CatalogTestUtil.testTableId1),
                CatalogTestUtil.testTxnLabel3,
                beTransactionSource,
                TransactionState.LoadJobSourceType.BACKEND_STREAMING, Config.stream_load_default_timeout_second);
        long transactionId4 = masterTransMgr.beginTransaction(CatalogTestUtil.testDbId1,
                Lists.newArrayList(CatalogTestUtil.testTableId1),
                CatalogTestUtil.testTxnLabel4,
                beTransactionSource,
                TransactionState.LoadJobSourceType.BACKEND_STREAMING, Config.stream_load_default_timeout_second);
        labelToTxnId.put(CatalogTestUtil.testTxnLabel2, transactionId2);
        labelToTxnId.put(CatalogTestUtil.testTxnLabel3, transactionId3);
        labelToTxnId.put(CatalogTestUtil.testTxnLabel4, transactionId4);

        FakeEnv.setEnv(slaveEnv);
        slaveTransMgr.replayUpsertTransactionState(transactionState1);
        return labelToTxnId;
    }

    @Test
    public void testNormal() throws UserException {
        DatabaseTransactionMgr masterDbTransMgr = masterTransMgr.getDatabaseTransactionMgr(CatalogTestUtil.testDbId1);
        Assertions.assertEquals(4, masterDbTransMgr.getTransactionNum());
        Assertions.assertEquals(3, masterDbTransMgr.getRunningTxnNums());
        Assertions.assertEquals(1, masterDbTransMgr.getFinishedTxnNums());
        DatabaseTransactionMgr slaveDbTransMgr = slaveTransMgr.getDatabaseTransactionMgr(CatalogTestUtil.testDbId1);
        Assertions.assertEquals(1, slaveDbTransMgr.getTransactionNum());
        Assertions.assertEquals(1, slaveDbTransMgr.getFinishedTxnNums());

        Assertions.assertEquals(1, masterDbTransMgr.unprotectedGetTxnIdsByLabel(CatalogTestUtil.testTxnLabel1).size());
        Assertions.assertEquals(1, masterDbTransMgr.unprotectedGetTxnIdsByLabel(CatalogTestUtil.testTxnLabel2).size());
        Assertions.assertEquals(1, masterDbTransMgr.unprotectedGetTxnIdsByLabel(CatalogTestUtil.testTxnLabel3).size());
        Assertions.assertEquals(1, masterDbTransMgr.unprotectedGetTxnIdsByLabel(CatalogTestUtil.testTxnLabel4).size());

        Long txnId1 = masterDbTransMgr.unprotectedGetTxnIdsByLabel(CatalogTestUtil.testTxnLabel1).iterator().next();
        Assertions.assertEquals(txnId1, LabelToTxnId.get(CatalogTestUtil.testTxnLabel1));
        TransactionState transactionState1 = masterDbTransMgr.getTransactionState(
                LabelToTxnId.get(CatalogTestUtil.testTxnLabel1));
        Assertions.assertEquals(txnId1.longValue(), transactionState1.getTransactionId());
        Assertions.assertEquals(TransactionStatus.VISIBLE, transactionState1.getTransactionStatus());

        Long txnId2 = masterDbTransMgr.unprotectedGetTxnIdsByLabel(CatalogTestUtil.testTxnLabel2).iterator().next();
        Assertions.assertEquals(txnId2, LabelToTxnId.get(CatalogTestUtil.testTxnLabel2));
        TransactionState transactionState2 = masterDbTransMgr.getTransactionState(txnId2);
        Assertions.assertEquals(txnId2.longValue(), transactionState2.getTransactionId());
        Assertions.assertEquals(TransactionStatus.PREPARE, transactionState2.getTransactionStatus());
    }

    @Test
    public void testRemoteCommitChecksRollupCreatedAfterSourceReadSchema() throws Exception {
        FakeEnv.setEnv(masterEnv);
        Database db = masterEnv.getInternalCatalog().getDbOrMetaException(CatalogTestUtil.testDbId1);
        OlapTable table = (OlapTable) db.getTableOrMetaException(CatalogTestUtil.testTableId1);
        Partition partition = table.getPartition(CatalogTestUtil.testPartitionId1);
        // The sender plans against the base index and never receives the new rollup's tablets.
        List<TTabletCommitInfo> baseCommits = new ArrayList<>();
        for (long backend : allBackends) {
            baseCommits.add(new TTabletCommitInfo(CatalogTestUtil.testTabletId1, backend));
        }
        MaterializedIndex rollup = new MaterializedIndex(8123L, MaterializedIndex.IndexState.NORMAL);
        LocalTablet rollupTablet = new LocalTablet(8124L);
        rollup.addTablet(rollupTablet, new TabletMeta(db.getId(), table.getId(), partition.getId(),
                rollup.getId(), CatalogTestUtil.testSchemaHash1, TStorageMedium.HDD, false));
        for (long backend : allBackends) {
            rollupTablet.addReplica(new LocalReplica(8200 + backend, backend, Replica.ReplicaState.NORMAL,
                    partition.getVisibleVersion(), CatalogTestUtil.testSchemaHash1));
        }
        partition.createRollupIndex(rollup);
        long txnId = masterTransMgr.beginTransaction(db.getId(), List.of(table.getId()), "remote_stale_rollup",
                transactionSource, LoadJobSourceType.BACKEND_STREAMING, Config.stream_load_default_timeout_second);
        TCommitRemoteTxnRequest request = new TCommitRemoteTxnRequest().setDb(db.getFullName())
                .setTbl(table.getName()).setTxnId(txnId)
                .setCommitInfos(baseCommits).setInsertVisibleTimeoutMs(1000);
        Method commit = FrontendServiceImpl.class.getDeclaredMethod(
                "commitRemoteTxnImpl", TCommitRemoteTxnRequest.class);
        commit.setAccessible(true);
        InvocationTargetException error = Assertions.assertThrows(InvocationTargetException.class,
                () -> commit.invoke(new FrontendServiceImpl(Mockito.mock(ExecuteEnv.class)), request));
        Assertions.assertTrue(error.getCause().getMessage().contains("tablet 8124 succ replica num 0"),
                () -> error.getCause().toString());
        Assertions.assertEquals(TransactionStatus.PREPARE,
                masterTransMgr.getTransactionState(db.getId(), txnId).getTransactionStatus());
    }

    @Test
    public void testResourceGroupSuccessQuorum() throws UserException {
        FakeEnv.setEnv(masterEnv);
        String[] originalResourceGroupSuccQuorum = Config.resource_group_load_success_quorum;
        Backend backend1 = masterEnv.getCurrentSystemInfo().getBackend(CatalogTestUtil.testBackendId1);
        Backend backend2 = masterEnv.getCurrentSystemInfo().getBackend(CatalogTestUtil.testBackendId2);
        Backend backend3 = masterEnv.getCurrentSystemInfo().getBackend(CatalogTestUtil.testBackendId3);
        Map<String, String> backend1TagMap = ImmutableMap.copyOf(backend1.getTagMap());
        Map<String, String> backend2TagMap = ImmutableMap.copyOf(backend2.getTagMap());
        Map<String, String> backend3TagMap = ImmutableMap.copyOf(backend3.getTagMap());
        backend1.setTagMap(ImmutableMap.of(Tag.TYPE_LOCATION, "group1"));
        backend2.setTagMap(ImmutableMap.of(Tag.TYPE_LOCATION, "group1"));
        backend3.setTagMap(ImmutableMap.of(Tag.TYPE_LOCATION, "group2"));
        OlapTable table = (OlapTable) masterEnv.getInternalCatalog().getDbOrMetaException(CatalogTestUtil.testDbId1)
                .getTableOrMetaException(CatalogTestUtil.testTableId1);
        ReplicaAllocation originalAllocation = table.getPartitionInfo()
                .getReplicaAllocation(CatalogTestUtil.testPartitionId1);
        table.getPartitionInfo().setReplicaAllocation(CatalogTestUtil.testPartitionId1,
                new ReplicaAllocation(ImmutableMap.of(
                        Tag.createNotCheck(Tag.TYPE_LOCATION, "group1"), (short) 2,
                        Tag.createNotCheck(Tag.TYPE_LOCATION, "group2"), (short) 1)));

        try {
            Config.resource_group_load_success_quorum = new String[] {"group1:2", "group2:1"};
            long transactionId = masterTransMgr.beginTransaction(CatalogTestUtil.testDbId1,
                    Lists.newArrayList(CatalogTestUtil.testTableId1), "resource_group_quorum_failure",
                    transactionSource,
                    LoadJobSourceType.FRONTEND, Config.stream_load_default_timeout_second);
            List<TabletCommitInfo> commitInfos = GlobalTransactionMgrTest.generateTabletCommitInfos(
                    CatalogTestUtil.testTabletId1,
                    Lists.newArrayList(CatalogTestUtil.testBackendId2, CatalogTestUtil.testBackendId3));
            try {
                masterTransMgr.commitTransactionWithoutLock(CatalogTestUtil.testDbId1, Lists.newArrayList(table),
                        transactionId, commitInfos, null);
                Assertions.fail();
            } catch (TabletQuorumFailedException e) {
                Assertions.assertTrue(e.getMessage().contains("resource group success quorum failed for group1"));
            }

            transactionId = masterTransMgr.beginTransaction(CatalogTestUtil.testDbId1,
                    Lists.newArrayList(CatalogTestUtil.testTableId1), "resource_group_quorum_group2_failure",
                    transactionSource,
                    LoadJobSourceType.FRONTEND, Config.stream_load_default_timeout_second);
            commitInfos = GlobalTransactionMgrTest.generateTabletCommitInfos(CatalogTestUtil.testTabletId1,
                    Lists.newArrayList(CatalogTestUtil.testBackendId1, CatalogTestUtil.testBackendId2));
            try {
                masterTransMgr.commitTransactionWithoutLock(CatalogTestUtil.testDbId1, Lists.newArrayList(table),
                        transactionId, commitInfos, null);
                Assertions.fail();
            } catch (TabletQuorumFailedException e) {
                Assertions.assertTrue(e.getMessage().contains("resource group success quorum failed for group2"));
            }

            backend2.setTagMap(ImmutableMap.of(Tag.TYPE_LOCATION, "group2"));
            table.getPartitionInfo().setReplicaAllocation(CatalogTestUtil.testPartitionId1,
                    new ReplicaAllocation(ImmutableMap.of(
                            Tag.createNotCheck(Tag.TYPE_LOCATION, "group1"), (short) 1,
                            Tag.createNotCheck(Tag.TYPE_LOCATION, "group2"), (short) 2)));
            transactionId = masterTransMgr.beginTransaction(CatalogTestUtil.testDbId1,
                    Lists.newArrayList(CatalogTestUtil.testTableId1), "resource_group_quorum_clamp", transactionSource,
                    LoadJobSourceType.FRONTEND, Config.stream_load_default_timeout_second);
            commitInfos = GlobalTransactionMgrTest.generateTabletCommitInfos(CatalogTestUtil.testTabletId1,
                    Lists.newArrayList(CatalogTestUtil.testBackendId1, CatalogTestUtil.testBackendId2));
            masterTransMgr.commitTransactionWithoutLock(CatalogTestUtil.testDbId1, Lists.newArrayList(table),
                    transactionId, commitInfos, null);

            // Invalid items are ignored. The parse result is cached, so only the first commit after
            // a config change may warn; later commits on the hot path must stay silent.
            Config.resource_group_load_success_quorum = new String[] {"invalid", "group1:not-a-number"};
            try (TestLogAppender appender = TestLogAppender.attach(DatabaseTransactionMgr.class, Level.WARN)) {
                transactionId = masterTransMgr.beginTransaction(CatalogTestUtil.testDbId1,
                        Lists.newArrayList(CatalogTestUtil.testTableId1), "resource_group_quorum_invalid_0",
                        transactionSource, LoadJobSourceType.FRONTEND, Config.stream_load_default_timeout_second);
                masterTransMgr.commitTransactionWithoutLock(CatalogTestUtil.testDbId1, Lists.newArrayList(table),
                        transactionId, commitInfos, null);
                Assertions.assertTrue(appender.contains(Level.WARN, "Invalid resource_group_load_success_quorum item"));
            }
            try (TestLogAppender appender = TestLogAppender.attach(DatabaseTransactionMgr.class, Level.WARN)) {
                transactionId = masterTransMgr.beginTransaction(CatalogTestUtil.testDbId1,
                        Lists.newArrayList(CatalogTestUtil.testTableId1), "resource_group_quorum_invalid_1",
                        transactionSource, LoadJobSourceType.FRONTEND, Config.stream_load_default_timeout_second);
                masterTransMgr.commitTransactionWithoutLock(CatalogTestUtil.testDbId1, Lists.newArrayList(table),
                        transactionId, commitInfos, null);
                Assertions.assertFalse(appender.contains(Level.WARN, "Invalid resource_group_load_success_quorum item"));
            }

        } finally {
            Config.resource_group_load_success_quorum = originalResourceGroupSuccQuorum;
            table.getPartitionInfo().setReplicaAllocation(CatalogTestUtil.testPartitionId1, originalAllocation);
            backend1.setTagMap(backend1TagMap);
            backend2.setTagMap(backend2TagMap);
            backend3.setTagMap(backend3TagMap);
        }
    }

    @Test
    public void testResourceGroupSuccessQuorumDoesNotShrinkAfterReplicaBecomesUnavailable() throws UserException {
        FakeEnv.setEnv(masterEnv);
        String[] originalResourceGroupSuccQuorum = Config.resource_group_load_success_quorum;
        Backend backend1 = masterEnv.getCurrentSystemInfo().getBackend(CatalogTestUtil.testBackendId1);
        Backend backend2 = masterEnv.getCurrentSystemInfo().getBackend(CatalogTestUtil.testBackendId2);
        Backend backend3 = masterEnv.getCurrentSystemInfo().getBackend(CatalogTestUtil.testBackendId3);
        Map<String, String> backend1TagMap = ImmutableMap.copyOf(backend1.getTagMap());
        Map<String, String> backend2TagMap = ImmutableMap.copyOf(backend2.getTagMap());
        Map<String, String> backend3TagMap = ImmutableMap.copyOf(backend3.getTagMap());
        backend1.setTagMap(ImmutableMap.of(Tag.TYPE_LOCATION, "group1"));
        backend2.setTagMap(ImmutableMap.of(Tag.TYPE_LOCATION, "group1"));
        backend3.setTagMap(ImmutableMap.of(Tag.TYPE_LOCATION, "group2"));
        OlapTable table = (OlapTable) masterEnv.getInternalCatalog()
                .getDbOrMetaException(CatalogTestUtil.testDbId1)
                .getTableOrMetaException(CatalogTestUtil.testTableId1);
        ReplicaAllocation originalAllocation = table.getPartitionInfo()
                .getReplicaAllocation(CatalogTestUtil.testPartitionId1);
        table.getPartitionInfo().setReplicaAllocation(CatalogTestUtil.testPartitionId1,
                new ReplicaAllocation(ImmutableMap.of(
                        Tag.createNotCheck(Tag.TYPE_LOCATION, "group1"), (short) 2,
                        Tag.createNotCheck(Tag.TYPE_LOCATION, "group2"), (short) 1)));
        Replica backend2Replica = table.getPartition(CatalogTestUtil.testPartitionId1)
                .getIndex(CatalogTestUtil.testIndexId1).getTablet(CatalogTestUtil.testTabletId1)
                .getReplicaByBackendId(CatalogTestUtil.testBackendId2);

        try {
            Config.resource_group_load_success_quorum = new String[] {"group1:2"};
            List<TabletCommitInfo> commitInfos = GlobalTransactionMgrTest.generateTabletCommitInfos(
                    CatalogTestUtil.testTabletId1,
                    Lists.newArrayList(CatalogTestUtil.testBackendId1, CatalogTestUtil.testBackendId3));
            long transactionId = masterTransMgr.beginTransaction(CatalogTestUtil.testDbId1,
                    Lists.newArrayList(CatalogTestUtil.testTableId1), "resource_group_quorum_dead_after_begin",
                    transactionSource, LoadJobSourceType.FRONTEND, Config.stream_load_default_timeout_second);
            backend2.setAlive(false);
            try {
                masterTransMgr.commitTransactionWithoutLock(CatalogTestUtil.testDbId1, Lists.newArrayList(table),
                        transactionId, commitInfos, null);
                Assertions.fail();
            } catch (TabletQuorumFailedException e) {
                Assertions.assertTrue(e.getMessage().contains("resource group success quorum failed for group1"));
            }
            backend2.setAlive(true);

            transactionId = masterTransMgr.beginTransaction(CatalogTestUtil.testDbId1,
                    Lists.newArrayList(CatalogTestUtil.testTableId1), "resource_group_quorum_bad_after_begin",
                    transactionSource, LoadJobSourceType.FRONTEND, Config.stream_load_default_timeout_second);
            backend2Replica.setBad(true);
            try {
                masterTransMgr.commitTransactionWithoutLock(CatalogTestUtil.testDbId1, Lists.newArrayList(table),
                        transactionId, commitInfos, null);
                Assertions.fail();
            } catch (TabletQuorumFailedException e) {
                Assertions.assertTrue(e.getMessage().contains("resource group success quorum failed for group1"));
            }
        } finally {
            Config.resource_group_load_success_quorum = originalResourceGroupSuccQuorum;
            backend2.setAlive(true);
            backend2Replica.setBad(false);
            table.getPartitionInfo().setReplicaAllocation(CatalogTestUtil.testPartitionId1, originalAllocation);
            backend1.setTagMap(backend1TagMap);
            backend2.setTagMap(backend2TagMap);
            backend3.setTagMap(backend3TagMap);
        }
    }

    @Test
    public void testResourceGroupSuccessQuorumIgnoresExtraReplicaBeyondAllocation() throws UserException {
        FakeEnv.setEnv(masterEnv);
        String[] originalResourceGroupSuccQuorum = Config.resource_group_load_success_quorum;
        Backend backend1 = masterEnv.getCurrentSystemInfo().getBackend(CatalogTestUtil.testBackendId1);
        Backend backend2 = masterEnv.getCurrentSystemInfo().getBackend(CatalogTestUtil.testBackendId2);
        Backend backend3 = masterEnv.getCurrentSystemInfo().getBackend(CatalogTestUtil.testBackendId3);
        Map<String, String> backend1TagMap = ImmutableMap.copyOf(backend1.getTagMap());
        Map<String, String> backend2TagMap = ImmutableMap.copyOf(backend2.getTagMap());
        Map<String, String> backend3TagMap = ImmutableMap.copyOf(backend3.getTagMap());
        backend1.setTagMap(ImmutableMap.of(Tag.TYPE_LOCATION, "group1"));
        backend2.setTagMap(ImmutableMap.of(Tag.TYPE_LOCATION, "group2"));
        backend3.setTagMap(ImmutableMap.of(Tag.TYPE_LOCATION, "group2"));

        long extraBackendId = CatalogTestUtil.testBackendId3 + 100;
        Backend extraBackend = CatalogTestUtil.createBackend(extraBackendId, "extra-host", 123, 124, 125);
        extraBackend.setTagMap(ImmutableMap.of(Tag.TYPE_LOCATION, "group1"));
        masterEnv.getCurrentSystemInfo().addBackend(extraBackend);

        OlapTable table = (OlapTable) masterEnv.getInternalCatalog()
                .getDbOrMetaException(CatalogTestUtil.testDbId1)
                .getTableOrMetaException(CatalogTestUtil.testTableId1);
        ReplicaAllocation originalAllocation = table.getPartitionInfo()
                .getReplicaAllocation(CatalogTestUtil.testPartitionId1);
        table.getPartitionInfo().setReplicaAllocation(CatalogTestUtil.testPartitionId1,
                new ReplicaAllocation(ImmutableMap.of(
                        Tag.createNotCheck(Tag.TYPE_LOCATION, "group1"), (short) 1,
                        Tag.createNotCheck(Tag.TYPE_LOCATION, "group2"), (short) 2)));
        Tablet tablet = table.getPartition(CatalogTestUtil.testPartitionId1)
                .getIndex(CatalogTestUtil.testIndexId1).getTablet(CatalogTestUtil.testTabletId1);
        Replica extraReplica = new LocalReplica(CatalogTestUtil.testReplicaId3 + 100,
                extraBackendId, Replica.ReplicaState.NORMAL,
                CatalogTestUtil.testStartVersion, CatalogTestUtil.testSchemaHash1);
        tablet.addReplica(extraReplica);

        try {
            Assertions.assertEquals(3, table.getPartitionInfo()
                    .getReplicaAllocation(CatalogTestUtil.testPartitionId1).getTotalReplicaNum());
            Assertions.assertEquals(4, tablet.getReplicas().size());
            Assertions.assertEquals(Replica.ReplicaState.NORMAL,
                    tablet.getReplicaByBackendId(extraBackendId).getState());

            Config.resource_group_load_success_quorum = new String[] {"group1:2"};
            long transactionId = masterTransMgr.beginTransaction(CatalogTestUtil.testDbId1,
                    Lists.newArrayList(CatalogTestUtil.testTableId1), "resource_group_quorum_ignore_extra_replica",
                    transactionSource, LoadJobSourceType.FRONTEND, Config.stream_load_default_timeout_second);
            List<TabletCommitInfo> commitInfos = GlobalTransactionMgrTest.generateTabletCommitInfos(
                    CatalogTestUtil.testTabletId1,
                    Lists.newArrayList(CatalogTestUtil.testBackendId1, CatalogTestUtil.testBackendId2));

            masterTransMgr.commitTransactionWithoutLock(CatalogTestUtil.testDbId1, Lists.newArrayList(table),
                    transactionId, commitInfos, null);
        } finally {
            tablet.deleteReplica(extraReplica);
            masterEnv.getCurrentSystemInfo().dropBackend(extraBackendId);
            Config.resource_group_load_success_quorum = originalResourceGroupSuccQuorum;
            table.getPartitionInfo().setReplicaAllocation(CatalogTestUtil.testPartitionId1, originalAllocation);
            backend1.setTagMap(backend1TagMap);
            backend2.setTagMap(backend2TagMap);
            backend3.setTagMap(backend3TagMap);
        }
    }

    @Test
    public void testAbortTransaction() throws UserException {
        DatabaseTransactionMgr masterDbTransMgr = masterTransMgr.getDatabaseTransactionMgr(CatalogTestUtil.testDbId1);

        long txnId2 = LabelToTxnId.get(CatalogTestUtil.testTxnLabel2);
        masterDbTransMgr.abortTransaction(txnId2, "test abort transaction", null);
        Assertions.assertEquals(2, masterDbTransMgr.getRunningTxnNums());
        Assertions.assertEquals(2, masterDbTransMgr.getFinishedTxnNums());
        Assertions.assertEquals(4, masterDbTransMgr.getTransactionNum());

        long txnId3 = LabelToTxnId.get(CatalogTestUtil.testTxnLabel3);
        masterDbTransMgr.abortTransaction(txnId3, "test abort transaction", null);
        Assertions.assertEquals(1, masterDbTransMgr.getRunningTxnNums());
        Assertions.assertEquals(3, masterDbTransMgr.getFinishedTxnNums());
        Assertions.assertEquals(4, masterDbTransMgr.getTransactionNum());
    }

    @Test
    public void testAbortTransactionWithNotFoundException() throws UserException {
        DatabaseTransactionMgr masterDbTransMgr = masterTransMgr.getDatabaseTransactionMgr(CatalogTestUtil.testDbId1);

        long txnId1 = LabelToTxnId.get(CatalogTestUtil.testTxnLabel1);
        UserException e = Assertions.assertThrows(UserException.class, () -> {
            masterDbTransMgr.abortTransaction(txnId1, "test abort transaction", null);
        });
        Assertions.assertTrue(e.getMessage().contains("transaction not found"),
                "unexpected message: " + e.getMessage());
    }

    private long beginAbortTestTransaction(String label, LoadJobSourceType sourceType, boolean commit)
            throws UserException {
        Table table = masterEnv.getInternalCatalog().getDbOrMetaException(CatalogTestUtil.testDbId1)
                .getTableOrMetaException(CatalogTestUtil.testTableId1);
        long txnId = masterTransMgr.beginTransaction(CatalogTestUtil.testDbId1, Lists.newArrayList(table.getId()),
                label, transactionSource, sourceType, Config.stream_load_default_timeout_second);
        if (commit) {
            masterTransMgr.commitTransactionWithoutLock(CatalogTestUtil.testDbId1, Lists.newArrayList(table), txnId,
                    GlobalTransactionMgrTest.generateTabletCommitInfos(CatalogTestUtil.testTabletId1, allBackends),
                    null);
        }
        return txnId;
    }

    private static void abortForTest(String mode, long txnId) throws UserException {
        DatabaseTransactionMgr dbTransMgr = masterTransMgr.getDatabaseTransactionMgr(CatalogTestUtil.testDbId1);
        if (mode.equals("2pc")) {
            dbTransMgr.abortTransaction2PC(txnId);
        } else {
            dbTransMgr.abortTransaction(txnId, "abort for test", null);
        }
    }

    // Registers a real routine load job as the callback of the transaction, whose beforeAborted() takes the job's
    // write lock and whose afterAborted() releases it. Records whether afterAborted() ran under the txn monitor.
    private static KafkaRoutineLoadJob addRoutineLoadJobCallback(TransactionState state,
            AtomicBoolean afterAbortedHoldsMonitor) throws UserException {
        KafkaRoutineLoadJob job = Mockito.spy(new KafkaRoutineLoadJob(state.getTransactionId(), "abort_test_job",
                CatalogTestUtil.testDbId1, CatalogTestUtil.testTableId1, "host:port", "topic", UserIdentity.ADMIN));
        Mockito.doAnswer(invocation -> {
            afterAbortedHoldsMonitor.set(Thread.holdsLock(state));
            return invocation.callRealMethod();
        }).when(job).afterAborted(Mockito.any(), Mockito.anyBoolean(), Mockito.any());
        masterTransMgr.getCallbackFactory().addCallback(job);
        state.setCallbackId(job.getId());
        return job;
    }

    @ParameterizedTest
    @CsvSource({"normal,false", "normal,true", "2pc,false", "2pc,true"})
    public void testRejectedAbortReleasesRoutineLoadJobLock(String mode, boolean logOutsideLock) throws Exception {
        boolean originalLogOutsideLock = Config.enable_txn_log_outside_lock;
        ReentrantReadWriteLock jobLock = null;
        try {
            Config.enable_txn_log_outside_lock = logOutsideLock;
            FakeEnv.setEnv(masterEnv);
            long txnId = beginAbortTestTransaction("rejected_abort_" + mode + "_" + logOutsideLock,
                    LoadJobSourceType.ROUTINE_LOAD_TASK, true);
            TransactionState state = masterTransMgr.getTransactionState(CatalogTestUtil.testDbId1, txnId);
            Assertions.assertEquals(TransactionStatus.COMMITTED, state.getTransactionStatus());
            AtomicBoolean afterAbortedHoldsMonitor = new AtomicBoolean(true);
            KafkaRoutineLoadJob job = addRoutineLoadJobCallback(state, afterAbortedHoldsMonitor);
            jobLock = Deencapsulation.getField(job, "lock");
            Mockito.clearInvocations(masterEnv.getEditLog());

            // A late abort, such as a BE rollback after its commit RPC timed out, is rejected.
            UserException e = Assertions.assertThrows(UserException.class, () -> abortForTest(mode, txnId));
            Assertions.assertTrue(e.getMessage().contains("is already COMMITTED, could not abort"), e.getMessage());
            Assertions.assertEquals(TransactionStatus.COMMITTED, state.getTransactionStatus());
            Mockito.verifyNoInteractions(masterEnv.getEditLog());

            // The publish thread must still finish the transaction: afterVisible() takes the job's write lock.
            Map<String, Map<Long, Long>> successTablets = new HashMap<>();
            setSuccessTablet(successTablets, allBackends, txnId, CatalogTestUtil.testTabletId1,
                    CatalogTestUtil.testStartVersion + 2);
            setTransactionFinishPublish(state, allBackends, successTablets);
            FutureTask<Void> publishTask = new FutureTask<>(() -> {
                try (FakeEnv threadEnv = new FakeEnv()) {
                    masterTransMgr.finishTransaction(CatalogTestUtil.testDbId1, txnId, Maps.newHashMap(),
                            Maps.newHashMap());
                    return null;
                }
            });
            new Thread(publishTask, "publish-after-rejected-abort").start();
            Assertions.assertDoesNotThrow(() -> publishTask.get(10, TimeUnit.SECONDS),
                    "publishing the committed transaction waits for the routine load job lock");
            Assertions.assertEquals(TransactionStatus.VISIBLE, state.getTransactionStatus());

            Mockito.verify(job).beforeAborted(state);
            Mockito.verify(job).afterAborted(Mockito.eq(state), Mockito.eq(false), Mockito.any());
            Assertions.assertFalse(afterAbortedHoldsMonitor.get(), "afterAborted() ran under the transaction monitor");
            Mockito.verify(job).afterVisible(state, true);
            Assertions.assertFalse(jobLock.isWriteLocked(), "the routine load job lock is still held");
        } finally {
            Config.enable_txn_log_outside_lock = originalLogOutsideLock;
            // Release a lock leaked on this thread so that a blocked publish thread can exit.
            while (jobLock != null && jobLock.isWriteLockedByCurrentThread()) {
                jobLock.writeLock().unlock();
            }
        }
    }

    @ParameterizedTest
    @CsvSource({"normal,false,false", "normal,true,false", "2pc,false,false", "2pc,true,false",
            "normal,false,true", "normal,true,true", "2pc,false,true", "2pc,true,true"})
    public void testAbortReleasesRoutineLoadJobLock(String mode, boolean logOutsideLock, boolean failEditLog)
            throws Exception {
        boolean originalLogOutsideLock = Config.enable_txn_log_outside_lock;
        ReentrantReadWriteLock jobLock = null;
        try {
            Config.enable_txn_log_outside_lock = logOutsideLock;
            FakeEnv.setEnv(masterEnv);
            long txnId = beginAbortTestTransaction("abort_" + mode + "_" + logOutsideLock + "_" + failEditLog,
                    LoadJobSourceType.ROUTINE_LOAD_TASK, false);
            TransactionState state = masterTransMgr.getTransactionState(CatalogTestUtil.testDbId1, txnId);
            AtomicBoolean afterAbortedHoldsMonitor = new AtomicBoolean(true);
            KafkaRoutineLoadJob job = addRoutineLoadJobCallback(state, afterAbortedHoldsMonitor);
            jobLock = Deencapsulation.getField(job, "lock");

            if (failEditLog) {
                // What EditLog throws when it has no edit log stream; the abort is already done in memory.
                Error editLogFailure = new Error("Fatal Error : no editLog stream");
                Mockito.doThrow(editLogFailure).when(masterEnv.getEditLog())
                        .logInsertTransactionState(Mockito.any(TransactionState.class));
                Mockito.doThrow(editLogFailure).when(masterEnv.getEditLog())
                        .submitEdit(Mockito.anyShort(), Mockito.any());
                Error thrown = Assertions.assertThrows(Error.class, () -> abortForTest(mode, txnId));
                Assertions.assertSame(editLogFailure, thrown);
            } else {
                abortForTest(mode, txnId);
            }

            Assertions.assertFalse(jobLock.isWriteLocked(), "the routine load job lock is still held");
            Assertions.assertEquals(TransactionStatus.ABORTED, state.getTransactionStatus());
            Mockito.verify(job).beforeAborted(state);
            // The transaction is aborted in memory before the edit log write, so txnOperated is true either way.
            Mockito.verify(job).afterAborted(Mockito.eq(state), Mockito.eq(true), Mockito.any());
            Assertions.assertFalse(afterAbortedHoldsMonitor.get(), "afterAborted() ran under the transaction monitor");
        } finally {
            Config.enable_txn_log_outside_lock = originalLogOutsideLock;
            while (jobLock != null && jobLock.isWriteLockedByCurrentThread()) {
                jobLock.writeLock().unlock();
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"normal", "2pc"})
    public void testAbortSkipsAfterCallbackWhenBeforeCallbackFails(String mode) throws Exception {
        FakeEnv.setEnv(masterEnv);
        long txnId = beginAbortTestTransaction("before_callback_fails_" + mode, LoadJobSourceType.FRONTEND, false);
        TransactionState state = masterTransMgr.getTransactionState(CatalogTestUtil.testDbId1, txnId);
        TxnStateChangeCallback callback = Mockito.mock(TxnStateChangeCallback.class);
        Mockito.when(callback.getId()).thenReturn(txnId);
        TransactionException beforeFailure = new TransactionException("before callback failed");
        Mockito.doThrow(beforeFailure).when(callback).beforeAborted(state);
        masterTransMgr.getCallbackFactory().addCallback(callback);
        state.setCallbackId(txnId);

        TransactionException thrown = Assertions.assertThrows(TransactionException.class,
                () -> abortForTest(mode, txnId));
        Assertions.assertSame(beforeFailure, thrown);
        Assertions.assertEquals(TransactionStatus.PREPARE, state.getTransactionStatus());
        Mockito.verify(callback, Mockito.never()).afterAborted(Mockito.any(), Mockito.anyBoolean(), Mockito.any());
    }

    @ParameterizedTest
    @ValueSource(strings = {"normal", "2pc"})
    public void testRejectedAbortKeepsAbortFailureWhenAfterCallbackFails(String mode) throws Exception {
        FakeEnv.setEnv(masterEnv);
        long txnId = beginAbortTestTransaction("after_callback_fails_" + mode, LoadJobSourceType.FRONTEND, true);
        TransactionState state = masterTransMgr.getTransactionState(CatalogTestUtil.testDbId1, txnId);
        TxnStateChangeCallback callback = Mockito.mock(TxnStateChangeCallback.class);
        Mockito.when(callback.getId()).thenReturn(txnId);
        Mockito.doThrow(new RuntimeException("after callback failed")).when(callback)
                .afterAborted(Mockito.any(), Mockito.anyBoolean(), Mockito.any());
        masterTransMgr.getCallbackFactory().addCallback(callback);
        state.setCallbackId(txnId);

        UserException e = Assertions.assertThrows(UserException.class, () -> abortForTest(mode, txnId));
        Assertions.assertTrue(e.getMessage().contains("is already COMMITTED, could not abort"), e.getMessage());
        Assertions.assertEquals(TransactionStatus.COMMITTED, state.getTransactionStatus());
        Mockito.verify(callback).afterAborted(Mockito.eq(state), Mockito.eq(false), Mockito.any());
    }

    @Test
    public void testRejectedAbortKeepsDeleteJobCallback() throws Exception {
        FakeEnv.setEnv(masterEnv);
        TxnStateCallbackFactory callbackFactory = masterTransMgr.getCallbackFactory();
        // DeleteJob.cancel() aborts the transaction; a committed delete still needs afterVisible() to finish.
        long committedTxnId = beginAbortTestTransaction("delete_committed", LoadJobSourceType.FRONTEND, true);
        DeleteJob committedJob = new DeleteJob(committedTxnId, committedTxnId, "delete_committed",
                Maps.newHashMap(), null);
        callbackFactory.addCallback(committedJob);
        masterTransMgr.getTransactionState(CatalogTestUtil.testDbId1, committedTxnId)
                .setCallbackId(committedJob.getId());
        Assertions.assertThrows(UserException.class, () -> abortForTest("normal", committedTxnId));
        Assertions.assertSame(committedJob, callbackFactory.getCallback(committedJob.getId()));

        long preparedTxnId = beginAbortTestTransaction("delete_prepared", LoadJobSourceType.FRONTEND, false);
        DeleteJob abortedJob = new DeleteJob(preparedTxnId, preparedTxnId, "delete_prepared", Maps.newHashMap(),
                null);
        callbackFactory.addCallback(abortedJob);
        masterTransMgr.getTransactionState(CatalogTestUtil.testDbId1, preparedTxnId)
                .setCallbackId(abortedJob.getId());
        abortForTest("normal", preparedTxnId);
        Assertions.assertNull(callbackFactory.getCallback(abortedJob.getId()));
    }

    @Test
    public void testUpdateCatalogAfterCommittedAdvancesIvmSequencePrefixForNormalCommitAndReplay()
            throws Exception {
        DatabaseTransactionMgr masterDbTransMgr = masterTransMgr.getDatabaseTransactionMgr(CatalogTestUtil.testDbId1);
        Database masterDb = masterEnv.getInternalCatalog().getDbOrMetaException(CatalogTestUtil.testDbId1);
        IvmInfo normalCommitIvmInfo = new IvmInfo();
        BaseTableStream normalCommitStream = mockStreamTable(masterDb, 10001L, "stream_refresh_version_commit");
        long normalCommitStreamId = normalCommitStream.getId();
        injectTable(masterDb, mockIvmTable(10000L, "mv_refresh_version_commit", normalCommitIvmInfo));

        TransactionState normalCommitTxn = buildStreamRefreshTransaction(
                masterDb.getId(), 9000L, 10000L, normalCommitStreamId, 123L);

        Method method = DatabaseTransactionMgr.class.getDeclaredMethod(
                "updateCatalogAfterCommitted", TransactionState.class, Database.class, boolean.class);
        method.setAccessible(true);
        method.invoke(masterDbTransMgr, normalCommitTxn, masterDb, false);

        Assertions.assertEquals(1L, normalCommitIvmInfo.getSequencePrefix());
        Mockito.verify(normalCommitStream).unprotectedUpdateStreamUpdate(
                normalCommitTxn.getStreamUpdateInfos().get(0).getUpdate(), normalCommitTxn.getCommitTime());

        DatabaseTransactionMgr slaveDbTransMgr = slaveTransMgr.getDatabaseTransactionMgr(CatalogTestUtil.testDbId1);
        Database slaveDb = slaveEnv.getInternalCatalog().getDbOrMetaException(CatalogTestUtil.testDbId1);
        IvmInfo replayIvmInfo = new IvmInfo();
        BaseTableStream replayStream = mockStreamTable(slaveDb, 10003L, "stream_refresh_version_replay");
        long replayStreamId = replayStream.getId();
        injectTable(slaveDb, mockIvmTable(10002L, "mv_refresh_version_replay", replayIvmInfo));

        TransactionState replayTxn = buildStreamRefreshTransaction(
                slaveDb.getId(), 9001L, 10002L, replayStreamId, 456L);
        method.invoke(slaveDbTransMgr, replayTxn, slaveDb, true);

        Assertions.assertEquals(1L, replayIvmInfo.getSequencePrefix());
        Mockito.verify(replayStream).unprotectedUpdateStreamUpdate(
                replayTxn.getStreamUpdateInfos().get(0).getUpdate(), replayTxn.getCommitTime());
    }

    private TransactionState buildStreamRefreshTransaction(long dbId, long txnId, long ivmTableId, long streamId,
            long commitTime) {
        TransactionState transactionState = new TransactionState(dbId, Lists.newArrayList(ivmTableId), txnId,
                "ut_ivm_refresh_" + txnId, new TUniqueId(txnId, txnId),
                LoadJobSourceType.FRONTEND, transactionSource, -1L,
                Config.stream_load_default_timeout_second * 1000L);
        transactionState.setCommitTime(commitTime);
        transactionState.setStreamUpdateInfos(Collections.singletonList(
                new TableStreamUpdateInfo(dbId, streamId, Mockito.mock(AbstractTableStreamUpdate.class))));
        return transactionState;
    }

    private MTMV mockIvmTable(long tableId, String tableName, IvmInfo ivmInfo) {
        MTMV ivm = Mockito.mock(MTMV.class);
        Mockito.when(ivm.getId()).thenReturn(tableId);
        Mockito.when(ivm.getName()).thenReturn(tableName);
        Mockito.when(ivm.isIvm()).thenReturn(true);
        Mockito.when(ivm.getIvmInfo()).thenReturn(ivmInfo);
        return ivm;
    }

    private BaseTableStream mockStreamTable(Database db, long streamId, String streamName) {
        BaseTableStream stream = Mockito.mock(BaseTableStream.class);
        Mockito.when(stream.getId()).thenReturn(streamId);
        Mockito.when(stream.getName()).thenReturn(streamName);
        injectTable(db, stream);
        return stream;
    }

    private void injectTable(Database db, Table table) {
        Map<Long, Table> idToTable = Deencapsulation.getField(db, "idToTable");
        @SuppressWarnings("unchecked")
        ConcurrentMap<String, Table> nameToTable = Deencapsulation.getField(db, "nameToTable");
        idToTable.put(table.getId(), table);
        nameToTable.put(table.getName(), table);
    }

    @Test
    public void testGetTransactionIdByCoordinateBe() throws UserException {
        DatabaseTransactionMgr masterDbTransMgr = masterTransMgr.getDatabaseTransactionMgr(CatalogTestUtil.testDbId1);
        List<Pair<Long, Long>> transactionInfoList = masterDbTransMgr.getPrepareTransactionIdByCoordinateBe(0, "be1", 10);
        Assertions.assertEquals(3, transactionInfoList.size());
        Assertions.assertEquals(CatalogTestUtil.testDbId1, transactionInfoList.get(0).first.longValue());
        Assertions.assertEquals(TransactionStatus.PREPARE,
                masterDbTransMgr.getTransactionState(transactionInfoList.get(0).second).getTransactionStatus());
    }

    @Test
    public void testGetSingleTranInfo() throws AnalysisException {
        DatabaseTransactionMgr masterDbTransMgr = masterTransMgr.getDatabaseTransactionMgr(CatalogTestUtil.testDbId1);
        long txnId = LabelToTxnId.get(CatalogTestUtil.testTxnLabel1);
        List<List<String>> singleTranInfos = masterDbTransMgr.getSingleTranInfo(CatalogTestUtil.testDbId1, txnId);
        Assertions.assertEquals(1, singleTranInfos.size());
        List<String> txnInfo = singleTranInfos.get(0);
        Assertions.assertEquals("1000", txnInfo.get(0));
        Assertions.assertEquals(CatalogTestUtil.testTxnLabel1, txnInfo.get(1));
        Assertions.assertEquals("FE: localfe", txnInfo.get(2));
        Assertions.assertEquals("VISIBLE", txnInfo.get(3));
        Assertions.assertEquals("FRONTEND", txnInfo.get(4));
        long currentTime = System.currentTimeMillis();
        Assertions.assertTrue(currentTime > TimeUtils.timeStringToLong(txnInfo.get(5)));
        Assertions.assertTrue(currentTime > TimeUtils.timeStringToLong(txnInfo.get(6)));
        Assertions.assertTrue(currentTime > TimeUtils.timeStringToLong(txnInfo.get(7)));
        Assertions.assertTrue(currentTime > TimeUtils.timeStringToLong(txnInfo.get(8)));
        Assertions.assertTrue(currentTime > TimeUtils.timeStringToLong(txnInfo.get(9)));
        Assertions.assertEquals("", txnInfo.get(10));
        Assertions.assertEquals("0", txnInfo.get(11));
        Assertions.assertEquals("-1", txnInfo.get(12));
        Assertions.assertEquals(String.valueOf(Config.stream_load_default_timeout_second * 1000), txnInfo.get(13));
    }

    @Test
    public void testRemoveExpiredTxns() throws AnalysisException {
        DatabaseTransactionMgr masterDbTransMgr = masterTransMgr.getDatabaseTransactionMgr(CatalogTestUtil.testDbId1);
        Config.label_keep_max_second = -1;
        long currentMillis = System.currentTimeMillis();
        masterDbTransMgr.removeUselessTxns(currentMillis);
        Assertions.assertEquals(0, masterDbTransMgr.getFinishedTxnNums());
        Assertions.assertEquals(3, masterDbTransMgr.getTransactionNum());
        Assertions.assertNull(masterDbTransMgr.unprotectedGetTxnIdsByLabel(CatalogTestUtil.testTxnLabel1));
    }

    @Test
    public void testRemoveOverLimitTxns() throws AnalysisException {
        DatabaseTransactionMgr masterDbTransMgr = masterTransMgr.getDatabaseTransactionMgr(CatalogTestUtil.testDbId1);
        Config.label_num_threshold = 0;
        masterDbTransMgr.removeUselessTxns(System.currentTimeMillis());
        Assertions.assertEquals(0, masterDbTransMgr.getFinishedTxnNums());
        Assertions.assertEquals(3, masterDbTransMgr.getTransactionNum());
        Assertions.assertNull(masterDbTransMgr.unprotectedGetTxnIdsByLabel(CatalogTestUtil.testTxnLabel1));
    }

    @Test
    public void testGetTableTransInfo() throws AnalysisException {
        DatabaseTransactionMgr masterDbTransMgr = masterTransMgr.getDatabaseTransactionMgr(CatalogTestUtil.testDbId1);
        Long txnId = LabelToTxnId.get(CatalogTestUtil.testTxnLabel1);
        List<List<Comparable>> tableTransInfos = masterDbTransMgr.getTableTransInfo(txnId);
        Assertions.assertEquals(1, tableTransInfos.size());
        List<Comparable> tableTransInfo = tableTransInfos.get(0);
        Assertions.assertEquals(2, tableTransInfo.size());
        Assertions.assertEquals(2L, tableTransInfo.get(0));
        Assertions.assertEquals("3", tableTransInfo.get(1));
    }

    @Test
    public void testGetPartitionTransInfo() throws AnalysisException {
        DatabaseTransactionMgr masterDbTransMgr = masterTransMgr.getDatabaseTransactionMgr(CatalogTestUtil.testDbId1);
        Long txnId = LabelToTxnId.get(CatalogTestUtil.testTxnLabel1);
        List<List<Comparable>> partitionTransInfos = masterDbTransMgr.getPartitionTransInfo(txnId,
                CatalogTestUtil.testTableId1);
        Assertions.assertEquals(1, partitionTransInfos.size());
        List<Comparable> partitionTransInfo = partitionTransInfos.get(0);
        Assertions.assertEquals(2, partitionTransInfo.size());
        Assertions.assertEquals(3L, partitionTransInfo.get(0));
        Assertions.assertEquals(13L, partitionTransInfo.get(1));
    }

    @Test
    public void testDeleteTransaction() throws AnalysisException {
        DatabaseTransactionMgr masterDbTransMgr = masterTransMgr.getDatabaseTransactionMgr(CatalogTestUtil.testDbId1);
        long txnId = LabelToTxnId.get(CatalogTestUtil.testTxnLabel1);
        TransactionState transactionState = masterDbTransMgr.getTransactionState(txnId);
        masterDbTransMgr.replayDeleteTransaction(transactionState);
        Assertions.assertEquals(3, masterDbTransMgr.getRunningTxnNums());
        Assertions.assertEquals(0, masterDbTransMgr.getFinishedTxnNums());
        Assertions.assertEquals(3, masterDbTransMgr.getTransactionNum());
        Assertions.assertNull(masterDbTransMgr.unprotectedGetTxnIdsByLabel(CatalogTestUtil.testTxnLabel1));
    }

    @Test
    public void testSubTransaction() throws UserException {
        addSubTransaction();
        DatabaseTransactionMgr masterDbTransMgr = masterTransMgr.getDatabaseTransactionMgr(
                CatalogTestUtil.testDbId1);
        Assertions.assertEquals(4 + 4, masterDbTransMgr.getTransactionNum());
        Assertions.assertEquals(3 + 2, masterDbTransMgr.getRunningTxnNums());
        Assertions.assertEquals(1 + 2, masterDbTransMgr.getFinishedTxnNums());
        // LoadJobSourceType.INSERT_STREAMING does not write edit log when begin txn
        DatabaseTransactionMgr slaveDbTransMgr = slaveTransMgr.getDatabaseTransactionMgr(CatalogTestUtil.testDbId1);
        Assertions.assertEquals(1, slaveDbTransMgr.getTransactionNum());

        Assertions.assertEquals(1, masterDbTransMgr.unprotectedGetTxnIdsByLabel(CatalogTestUtil.testTxnLabel5).size());
        Assertions.assertEquals(1, masterDbTransMgr.unprotectedGetTxnIdsByLabel(CatalogTestUtil.testTxnLabel6).size());
        Assertions.assertEquals(1, masterDbTransMgr.unprotectedGetTxnIdsByLabel(CatalogTestUtil.testTxnLabel7).size());
        Assertions.assertEquals(1, masterDbTransMgr.unprotectedGetTxnIdsByLabel(CatalogTestUtil.testTxnLabel8).size());

        // test get transaction state by subTxnId
        TransactionState transactionState6 = masterDbTransMgr.getTransactionState(
                LabelToTxnId.get(CatalogTestUtil.testTxnLabel6));
        long transactionId6 = transactionState6.getTransactionId();
        long subTransactionId3 = transactionState6.getSubTxnIds().get(2);
        TransactionState subTransactionState = masterTransMgr.getTransactionState(CatalogTestUtil.testDbId1,
                subTransactionId3);
        Assertions.assertNull(subTransactionState); // Ordinary finished transactions remove sub transaction aliases.
        // test show transaction state command
        /*List<List<String>> singleTranInfos = masterDbTransMgr.getSingleTranInfo(CatalogTestUtil.testDbId1,
                subTransactionId3);
        Assert.assertEquals(1, singleTranInfos.size());
        List<String> txnInfo = singleTranInfos.get(0);
        Assert.assertEquals(String.valueOf(transactionId6), txnInfo.get(0));*/

        // test get table transaction info: table_id to partition_id map
        List<List<Comparable>> tableTransInfos = masterDbTransMgr.getTableTransInfo(transactionId6);
        LOG.info("tableTransInfos: {}", tableTransInfos);
        Assertions.assertEquals(3, tableTransInfos.size());
        List<Comparable> tableTransInfo0 = tableTransInfos.get(0);
        Assertions.assertEquals(2, tableTransInfo0.size());
        Assertions.assertEquals(2L, tableTransInfo0.get(0));
        Assertions.assertEquals("3", tableTransInfo0.get(1));
        List<Comparable> tableTransInfo1 = tableTransInfos.get(1);
        Assertions.assertEquals(2, tableTransInfo1.size());
        Assertions.assertEquals(15L, tableTransInfo1.get(0));
        Assertions.assertEquals("16", tableTransInfo1.get(1));
        List<Comparable> tableTransInfo2 = tableTransInfos.get(2);
        Assertions.assertEquals(2, tableTransInfo2.size());
        Assertions.assertEquals(2L, tableTransInfo2.get(0));
        Assertions.assertEquals("3", tableTransInfo2.get(1));

        // test get partition transaction info
        List<List<Comparable>> partitionTransInfos1 = masterDbTransMgr.getPartitionTransInfo(transactionId6,
                CatalogTestUtil.testTableId1);
        LOG.info("partitionTransInfos for table1: {}", partitionTransInfos1);
        Assertions.assertEquals(2, partitionTransInfos1.size());
        List<Comparable> partitionTransInfo0 = partitionTransInfos1.get(0);
        Assertions.assertEquals(2, partitionTransInfo0.size());
        Assertions.assertEquals(3L, partitionTransInfo0.get(0));
        Assertions.assertEquals(14L, partitionTransInfo0.get(1));
        List<Comparable> partitionTransInfo1 = partitionTransInfos1.get(1);
        Assertions.assertEquals(2, partitionTransInfo1.size());
        Assertions.assertEquals(3L, partitionTransInfo1.get(0));
        Assertions.assertEquals(15L, partitionTransInfo1.get(1));
        List<List<Comparable>> partitionTransInfos2 = masterDbTransMgr.getPartitionTransInfo(transactionId6,
                CatalogTestUtil.testTableId2);
        LOG.info("partitionTransInfos for table2: {}", partitionTransInfos2);
        Assertions.assertEquals(1, partitionTransInfos2.size());
        List<Comparable> partitionTransInfo3 = partitionTransInfos2.get(0);
        Assertions.assertEquals(2, partitionTransInfo3.size());
        Assertions.assertEquals(16L, partitionTransInfo3.get(0));
        Assertions.assertEquals(13L, partitionTransInfo3.get(1));

        // test delete transaction
        masterDbTransMgr.replayDeleteTransaction(transactionState6);
        Assertions.assertEquals(4 + 3, masterDbTransMgr.getTransactionNum());
        Assertions.assertEquals(3 + 2, masterDbTransMgr.getRunningTxnNums());
        Assertions.assertEquals(1 + 1, masterDbTransMgr.getFinishedTxnNums());
        Assertions.assertNull(masterDbTransMgr.unprotectedGetTxnIdsByLabel(CatalogTestUtil.testTxnLabel6));
        Assertions.assertNull(masterDbTransMgr.getTransactionState(subTransactionId3));
    }

    @Test
    public void testValuesBeginInstallsSnapshotBeforeReturningAndChecksRetries() throws Exception {
        FakeEnv.setEnv(masterEnv);
        Database db = masterEnv.getInternalCatalog().getDbOrMetaException(CatalogTestUtil.testDbId1);
        OlapTable table = (OlapTable) db.getTableOrMetaException(CatalogTestUtil.testTableId1);
        TxnWriteSchemaSnapshot snapshot = TxnWriteSchemaSnapshot.capture(table, false);
        DatabaseTransactionMgr manager = masterTransMgr.getDatabaseTransactionMgr(db.getId());
        TUniqueId requestId = new TUniqueId(91, 92);
        long id = manager.beginTransaction(Collections.singletonList(table.getId()), "values_schema_begin",
                requestId, transactionSource, LoadJobSourceType.BACKEND_STREAMING, -1, 60, snapshot);
        TransactionState state = manager.getTransactionState(id);
        Assertions.assertEquals(snapshot, state.getWriteSchema(id, table.getId()));
        Assertions.assertEquals(snapshot.getIndexIds(), state.getLoadedTblIndexes().get(table.getId()));
        Assertions.assertThrows(org.apache.doris.common.DuplicatedRequestException.class,
                () -> manager.beginTransaction(Collections.singletonList(table.getId()), "values_schema_begin",
                        requestId, transactionSource, LoadJobSourceType.BACKEND_STREAMING, -1, 60, snapshot));
        Map<Long, Integer> changed = new HashMap<>(snapshot.getIndexSchemaVersions());
        changed.replaceAll((index, version) -> version + 1);
        Assertions.assertThrows(BeginTransactionException.class,
                () -> manager.beginTransaction(Collections.singletonList(table.getId()), "values_schema_begin",
                        requestId, transactionSource, LoadJobSourceType.BACKEND_STREAMING, -1, 60,
                        new TxnWriteSchemaSnapshot(table.getId(), changed, Collections.emptyMap(), false)));
        Assertions.assertEquals(snapshot, state.getWriteSchema(id, table.getId()));
    }

    @Test
    public void testValuesBeginRejectsSchemaMismatchWithoutCreatingTransaction() throws Exception {
        FakeEnv.setEnv(masterEnv);
        Database db = masterEnv.getInternalCatalog().getDbOrMetaException(CatalogTestUtil.testDbId1);
        OlapTable table = (OlapTable) db.getTableOrMetaException(CatalogTestUtil.testTableId1);
        DatabaseTransactionMgr manager = masterTransMgr.getDatabaseTransactionMgr(db.getId());
        int before = manager.getTransactionNum();
        Assertions.assertThrows(UserException.class, () -> masterTransMgr.beginTransactionForValues(
                db.getId(), table.getId(), "values_bad_schema", new TUniqueId(93, 94), transactionSource,
                LoadJobSourceType.BACKEND_STREAMING, 60, Collections.emptyMap()));
        Assertions.assertEquals(before, manager.getTransactionNum());
    }

    @Test
    public void testMappedVisibleChildAliasSurvivesReplayUntilEviction() throws Exception {
        DatabaseTransactionMgr dbMgr = masterTransMgr.getDatabaseTransactionMgr(CatalogTestUtil.testDbId1);
        TransactionState state = new TransactionState(CatalogTestUtil.testDbId1, Collections.emptyList(),
                987650, "mapped_visible", null, LoadJobSourceType.FRONTEND, transactionSource, -1, 1000);
        state.setSubTxnIds(List.of(987650L, 987651L));
        ChangelogWriteMapping mapping = ChangelogWriteMapping.fromThrift(new TChangelogWriteColumnMappings()
                .setNeedHistoricalValue(true).setEntries(Collections.singletonList(
                        new TChangelogWriteColumnMapping().setSourceColumnUniqueId(1).setCurrentColumnUniqueId(2))));
        state.registerWriteSchema(987651, new TxnWriteSchemaSnapshot(1, Collections.singletonMap(5L, 1),
                Collections.singletonMap(5L, mapping), false));
        state.setTransactionStatus(TransactionStatus.VISIBLE);
        TransactionState replay = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(state), TransactionState.class);
        dbMgr.unprotectUpsertTransactionState(replay, true);
        Assertions.assertSame(replay, dbMgr.getTransactionState(987651L));
        Assertions.assertEquals(mapping, dbMgr.getTransactionState(987651L).getChangelogWriteMappings(987651).get(5L));
        // A tablet report can observe this exact point between parent eviction and alias cleanup.
        Map<Long, TransactionState> finished = Deencapsulation.getField(dbMgr, "idToFinalStatusTransactionState");
        finished.remove(987650L);
        Assertions.assertNull(dbMgr.getTransactionState(987650L));
        Assertions.assertNull(dbMgr.getTransactionState(987651L));
        finished.put(987650L, replay);
        // Replay the current batch-eviction record, which also removes older retained transactions.
        dbMgr.replayBatchRemoveTransaction(new BatchRemoveTransactionsOperationV2(
                CatalogTestUtil.testDbId1, -1, replay.getTransactionId()));
        Assertions.assertNull(dbMgr.getTransactionState(987650L));
        Assertions.assertNull(dbMgr.getTransactionState(987651L));
    }

    @Test
    public void testRemoveExpiredTxnsWithSubTxn() throws UserException {
        addSubTransaction();
        DatabaseTransactionMgr masterDbTransMgr = masterTransMgr.getDatabaseTransactionMgr(CatalogTestUtil.testDbId1);
        Config.label_keep_max_second = -1;
        Config.streaming_label_keep_max_second = -1;
        long currentMillis = System.currentTimeMillis();
        masterDbTransMgr.removeUselessTxns(currentMillis);
        Assertions.assertEquals(0, masterDbTransMgr.getFinishedTxnNums());
        Assertions.assertEquals(3 + 2, masterDbTransMgr.getTransactionNum());
        Assertions.assertNull(masterDbTransMgr.unprotectedGetTxnIdsByLabel(CatalogTestUtil.testTxnLabel1));
        Assertions.assertNull(masterDbTransMgr.unprotectedGetTxnIdsByLabel(CatalogTestUtil.testTxnLabel6));
    }

    @Test
    public void testRemoveOverLimitTxnsWithSubTxn() throws UserException {
        addSubTransaction();
        // TODO: the 0 does not work
        Config.label_num_threshold = 0;
        DatabaseTransactionMgr masterDbTransMgr = masterTransMgr.getDatabaseTransactionMgr(CatalogTestUtil.testDbId1);
        masterDbTransMgr.removeUselessTxns(System.currentTimeMillis());
        /*Assert.assertEquals(0, masterDbTransMgr.getFinishedTxnNums());
        Assert.assertEquals(3 + 2, masterDbTransMgr.getTransactionNum());
        Assert.assertNull(masterDbTransMgr.unprotectedGetTxnIdsByLabel(CatalogTestUtil.testTxnLabel1));
        Assert.assertNull(masterDbTransMgr.unprotectedGetTxnIdsByLabel(CatalogTestUtil.testTxnLabel6));*/
    }

    private Pair<TransactionState, List<Long>> beginTransactionWithSubTxn(String label, List<Long> tableIds)
            throws UserException {
        Assertions.assertTrue(tableIds.size() > 0);
        long transactionId = masterTransMgr.beginTransaction(CatalogTestUtil.testDbId1,
                Lists.newArrayList(tableIds.get(0)),
                label, transactionSource, LoadJobSourceType.INSERT_STREAMING,
                Config.stream_load_default_timeout_second);
        TransactionState transactionState = masterTransMgr.getDatabaseTransactionMgr(CatalogTestUtil.testDbId1)
                .getTransactionState(transactionId);
        List<Long> subTxnIds = new ArrayList<>();
        subTxnIds.add(transactionId);
        for (int i = 1; i < tableIds.size(); i++) {
            /** add sub txn, the same as {@link TransactionEntry#beginTransaction} */
            transactionState.addTableId(tableIds.get(i));
            Long subTransactionId = masterTransMgr.getNextTransactionId();
            subTxnIds.add(subTransactionId);
            masterTransMgr.addSubTransaction(CatalogTestUtil.testDbId1, transactionId, subTransactionId);

            // get transaction state by subTransactionId
            TransactionState subTransactionState = masterTransMgr.getTransactionState(CatalogTestUtil.testDbId1,
                    subTransactionId);
            Assertions.assertEquals(subTransactionState, transactionState);
        }
        return Pair.of(transactionState, subTxnIds);
    }

    protected static void setSuccessTablet(Map<String, Map<Long, Long>> keyToSuccessTablets, List<Long> beIds,
            long txnId, long tabletId, long tabletVersion) {
        for (Long beId : beIds) {
            String key = beId + "-" + txnId;
            Map<Long, Long> tabletVersionMap = keyToSuccessTablets.get(key);
            if (tabletVersionMap == null) {
                tabletVersionMap = new HashMap<>();
                keyToSuccessTablets.put(key, tabletVersionMap);
            }
            tabletVersionMap.put(tabletId, tabletVersion);
        }
    }

    /**
     * txn with label5: prepare
     *   sub_txn: table1
     *   sub_txn: table1
     *   sub_txn: table2
     * txn with label6: visible
     *   sub_txn: table1
     *   sub_txn: table2
     *   sub_txn: table1, load fail
     *   sub_txn: table1
     * txn with label7: aborted
     *   sub_txn: table1
     *   sub_txn: table2
     *   sub_txn: table2
     * txn with label7: committed
     *   sub_txn: table1
     *   sub_txn: table2
     *   sub_txn: table1
     */
    private void addSubTransaction() throws UserException {
        FakeEnv.setEnv(masterEnv);
        Table table1 = masterEnv.getInternalCatalog().getDbOrMetaException(CatalogTestUtil.testDbId1)
                .getTableOrMetaException(CatalogTestUtil.testTableId1);
        Table table2 = masterEnv.getInternalCatalog().getDbOrMetaException(CatalogTestUtil.testDbId1)
                .getTableOrMetaException(CatalogTestUtil.testTableId2);

        // txn with label5
        TransactionState transactionState5 = beginTransactionWithSubTxn(CatalogTestUtil.testTxnLabel5,
                Lists.newArrayList(CatalogTestUtil.testTableId1, CatalogTestUtil.testTableId1,
                        CatalogTestUtil.testTableId2)).first;

        // txn with label6
        Pair<TransactionState, List<Long>> txnInfo6 = beginTransactionWithSubTxn(CatalogTestUtil.testTxnLabel6,
                Lists.newArrayList(CatalogTestUtil.testTableId1));
        TransactionState transactionState6 = txnInfo6.first;
        if (true) {
            long transactionId = transactionState6.getTransactionId();
            // add sub txn2
            long subTxnId2 = masterTransMgr.getNextTransactionId();
            transactionState6.addTableId(CatalogTestUtil.testTableId2);
            masterTransMgr.addSubTransaction(CatalogTestUtil.testDbId1, transactionId, subTxnId2);
            // add sub txn3
            long subTxnId3 = masterTransMgr.getNextTransactionId();
            transactionState6.addTableId(CatalogTestUtil.testTableId1);
            masterTransMgr.addSubTransaction(CatalogTestUtil.testDbId1, transactionId, subTxnId3);
            // sub txn3 fail
            transactionState6.removeTableId(CatalogTestUtil.testTableId1);
            Env.getCurrentGlobalTransactionMgr().removeSubTransaction(CatalogTestUtil.testDbId1, subTxnId3);
            // add sub txn4
            long subTxnId4 = masterTransMgr.getNextTransactionId();
            transactionState6.addTableId(CatalogTestUtil.testTableId1);
            masterTransMgr.addSubTransaction(CatalogTestUtil.testDbId1, transactionId, subTxnId4);

            // commit transaction
            ArrayList<SubTransactionInfo> subTransactionInfos = Lists.newArrayList(
                    new SubTransactionInfo(table1, CatalogTestUtil.testTabletId1, allBackends, transactionId),
                    new SubTransactionInfo(table2, CatalogTestUtil.testTabletId2, allBackends, subTxnId2),
                    new SubTransactionInfo(table1, CatalogTestUtil.testTabletId1, allBackends, subTxnId4));
            Map<String, Map<Long, Long>> keyToSuccessTablets = new HashMap<>();
            setSuccessTablet(keyToSuccessTablets, allBackends, transactionId, CatalogTestUtil.testTabletId1, 14);
            setSuccessTablet(keyToSuccessTablets, allBackends, subTxnId2, CatalogTestUtil.testTabletId2, 13);
            setSuccessTablet(keyToSuccessTablets, allBackends, subTxnId4, CatalogTestUtil.testTabletId1, 15);
            masterTransMgr.commitTransactionWithoutLock(
                    CatalogTestUtil.testDbId1, Lists.newArrayList(table1, table2, table1),
                    transactionState6.getTransactionId(),
                    GlobalTransactionMgrTest.generateSubTransactionStates(masterTransMgr, transactionState6,
                            subTransactionInfos), 300000);
            Assertions.assertEquals(TransactionStatus.COMMITTED, transactionState6.getTransactionStatus());

            // finish transaction
            DatabaseTransactionMgrTest.setTransactionFinishPublish(transactionState6, allBackends, keyToSuccessTablets);
            Map<Long, Long> partitionVisibleVersions = Maps.newHashMap();
            Map<Long, Set<Long>> backendPartitions = Maps.newHashMap();
            masterTransMgr.finishTransaction(CatalogTestUtil.testDbId1, transactionId, partitionVisibleVersions,
                    backendPartitions);
            Assertions.assertEquals(TransactionStatus.VISIBLE, transactionState6.getTransactionStatus());
        }

        // txn with label7
        TransactionState transactionState7 = beginTransactionWithSubTxn(CatalogTestUtil.testTxnLabel7,
                Lists.newArrayList(CatalogTestUtil.testTableId1, CatalogTestUtil.testTableId2,
                        CatalogTestUtil.testTableId2)).first;
        // abort transaction
        masterTransMgr.abortTransaction(CatalogTestUtil.testDbId1, transactionState7.getTransactionId(),
                "user rollback");
        Assertions.assertEquals(TransactionStatus.ABORTED, transactionState7.getTransactionStatus());

        // txn with label8
        Pair<TransactionState, List<Long>> txnInfo8 = beginTransactionWithSubTxn(CatalogTestUtil.testTxnLabel8,
                Lists.newArrayList(CatalogTestUtil.testTableId1, CatalogTestUtil.testTableId2,
                        CatalogTestUtil.testTableId1));
        TransactionState transactionState8 = txnInfo8.first;
        if (true) {
            List<Long> subTxnIds8 = txnInfo8.second;
            // commit transaction
            ArrayList<SubTransactionInfo> subTransactionInfos = Lists.newArrayList(
                    new SubTransactionInfo(table1, CatalogTestUtil.testTabletId1, allBackends, subTxnIds8.get(0)),
                    new SubTransactionInfo(table2, CatalogTestUtil.testTabletId2, allBackends, subTxnIds8.get(1)),
                    new SubTransactionInfo(table1, CatalogTestUtil.testTabletId1, allBackends, subTxnIds8.get(2)));
            masterTransMgr.commitTransactionWithoutLock(
                    CatalogTestUtil.testDbId1, Lists.newArrayList(table1, table2),
                    transactionState8.getTransactionId(),
                    GlobalTransactionMgrTest.generateSubTransactionStates(masterTransMgr, transactionState8,
                            subTransactionInfos), 300000);
            Assertions.assertEquals(TransactionStatus.COMMITTED, transactionState8.getTransactionStatus());
        }

        LabelToTxnId.put(CatalogTestUtil.testTxnLabel5, transactionState5.getTransactionId());
        LabelToTxnId.put(CatalogTestUtil.testTxnLabel6, transactionState6.getTransactionId());
        LabelToTxnId.put(CatalogTestUtil.testTxnLabel7, transactionState7.getTransactionId());
        LabelToTxnId.put(CatalogTestUtil.testTxnLabel8, transactionState8.getTransactionId());
    }

    /**
     * Enables changelog on the table so tests can control table-level TSO without the legacy enable_tso property.
     */
    private void enableChangelog(OlapTable table) {
        table.setChangelogConfig(new ChangelogConfig(true, ChangelogConfig.TTL_SECONDS, false));
    }

    /**
     * Enables CCR binlog on the table, which does not give it table-level TSO.
     */
    private void enableCcrBinlog(OlapTable table) {
        BinlogConfig binlogConfig = new BinlogConfig(table.getBinlogConfig());
        binlogConfig.setEnable(true);
        table.setBinlogConfig(binlogConfig);
    }

    private void checkAbortDuringCommitTso(List<Table> tables, TransactionState state, Executable commit) throws Exception {
        long txnId = state.getTransactionId();
        OlapTable table = (OlapTable) tables.get(0);
        ReentrantReadWriteLock jobLock = new ReentrantReadWriteLock();
        MetaLockUtils.writeLockTables(tables);
        try {
            JdbcSourceOffsetProvider provider = new JdbcSourceOffsetProvider();
            JdbcOffset initialOffset = (JdbcOffset) provider.deserializeOffset(
                    "[{\"splitId\":\"binlog-split\",\"lsn\":\"100\"}]");
            provider.setCurrentOffset(initialOffset);
            StreamingInsertJob job = Mockito.spy(new StreamingInsertJob() {});
            // Supply a collected task offset, retaining the real afterCommitted behavior.
            Mockito.doAnswer(invocation -> {
                jobLock.writeLock().lock();
                state.setTxnCommitAttachment(new StreamingTaskTxnCommitAttachment(
                        txnId, 1L, 10L, 100L, 0L, 0L, 0L,
                        "[{\"splitId\":\"binlog-split\",\"lsn\":\"200\"}]"));
                return null;
            }).when(job).beforeCommitted(state);
            Deencapsulation.setField(job, "jobId", txnId);
            Deencapsulation.setField(job, "lock", jobLock);
            Deencapsulation.setField(job, "offsetProvider", provider);
            masterTransMgr.getCallbackFactory().removeCallback(txnId);
            masterTransMgr.getCallbackFactory().addCallback(job);
            long nextVersion = table.getPartition(CatalogTestUtil.testPartitionId1).getNextVersion();
            long commitTime = state.getCommitTime();
            int commitInfoCount = state.getIdToTableCommitInfos().size();

            FutureTask<Void> abortTask = new FutureTask<>(() -> {
                try (FakeEnv threadEnv = new FakeEnv()) {
                    // The timeout cleaner aborts through DatabaseTransactionMgr without acquiring table locks.
                    masterTransMgr.getDatabaseTransactionMgr(state.getDbId())
                            .abortTransaction(txnId, "abort while allocating TSO", null);
                    return null;
                }
            });
            TSOService tsoService = Mockito.mock(TSOService.class);
            Mockito.when(tsoService.getTSO()).thenAnswer(invocation -> {
                // Start abort only once the committing thread is inside the TSO call.
                new Thread(abortTask, "abort-during-commit-tso").start();
                abortTask.get(10, TimeUnit.SECONDS);
                Mockito.clearInvocations(masterEnv.getEditLog());
                return 12345L;
            });
            setEnvTSOService(masterEnv, tsoService);

            TransactionCommitFailedException failure = Assertions.assertThrows(
                    TransactionCommitFailedException.class, commit);
            Assertions.assertTrue(failure.getMessage().contains("abort while allocating TSO"));
            Assertions.assertEquals(TransactionStatus.ABORTED, state.getTransactionStatus());
            Assertions.assertEquals(commitTime, state.getCommitTime());
            Assertions.assertEquals(-1L, state.getCommitTSO());
            Assertions.assertEquals(commitInfoCount, state.getIdToTableCommitInfos().size());
            Assertions.assertEquals(nextVersion, table.getPartition(CatalogTestUtil.testPartitionId1).getNextVersion());
            Assertions.assertEquals(Map.of("lsn", "100"),
                    ((BinlogSplit) provider.getCurrentOffset().getSplits().get(0)).getStartingOffset());
            Mockito.verify(job).beforeCommitted(state);
            Mockito.verify(job).afterCommitted(state, false);
            Assertions.assertFalse(jobLock.isWriteLocked());
            Mockito.verifyNoInteractions(masterEnv.getEditLog());
        } finally {
            MetaLockUtils.writeUnlockTables(tables);
            if (jobLock.isWriteLockedByCurrentThread()) {
                jobLock.writeLock().unlock();
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testPrecommitChangelogSnapshotSurvivesReplay(boolean logOutsideLock) throws Exception {
        boolean previous = Config.enable_txn_log_outside_lock;
        try {
            Config.enable_txn_log_outside_lock = logOutsideLock;
            FakeEnv.setEnv(masterEnv);
            Database db = masterEnv.getInternalCatalog().getDbOrMetaException(CatalogTestUtil.testDbId1);
            OlapTable table = (OlapTable) db.getTableOrMetaException(CatalogTestUtil.testTableId1);
            long txnId = masterTransMgr.beginTransaction(db.getId(), Lists.newArrayList(table.getId()),
                    "precommit_changelog_snapshot", transactionSource, LoadJobSourceType.FRONTEND,
                    Config.stream_load_default_timeout_second);
            ChangelogWriteMapping mapping = ChangelogWriteMapping.fromThrift(new TChangelogWriteColumnMappings()
                    .setNeedHistoricalValue(true).setEntries(Collections.singletonList(
                            new TChangelogWriteColumnMapping().setSourceColumnUniqueId(1).setCurrentColumnUniqueId(2))));
            Map<Long, ChangelogWriteMapping> snapshots = Collections.singletonMap(table.getBaseIndexId(), mapping);
            TxnWriteSchemaSnapshot snapshot = new TxnWriteSchemaSnapshot(table.getId(),
                    TxnWriteSchemaSnapshot.schemaVersions(table), snapshots, false);
            masterTransMgr.registerWriteSchema(db.getId(), txnId, snapshot);
            masterTransMgr.preCommitTransaction2PC(db, Lists.newArrayList(table), txnId,
                    GlobalTransactionMgrTest.generateTabletCommitInfos(CatalogTestUtil.testTabletId1, allBackends),
                    1000, null);
            TransactionState persisted = fakeEditLog.getTransaction(txnId);
            Assertions.assertEquals(TransactionStatus.PRECOMMITTED, persisted.getTransactionStatus());
            TransactionState replay = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(persisted), TransactionState.class);
            Assertions.assertEquals(snapshots, replay.getChangelogWriteMappings(txnId));
            replay.registerWriteSchema(txnId, snapshot);
            Assertions.assertThrows(IllegalStateException.class, () -> replay.registerWriteSchema(txnId,
                    new TxnWriteSchemaSnapshot(table.getId(),
                            Collections.singletonMap(table.getBaseIndexId() + 100, 1),
                            Collections.singletonMap(table.getBaseIndexId() + 100, mapping), false)));
            FakeEnv.setEnv(slaveEnv);
            slaveTransMgr.replayUpsertTransactionState(replay);
            Database replayDb = slaveEnv.getInternalCatalog().getDbOrMetaException(db.getId());
            Table replayTable = replayDb.getTableOrMetaException(table.getId());
            slaveTransMgr.commitTransaction2PC(replayDb, Lists.newArrayList(replayTable), txnId, 1000);
            Assertions.assertEquals(TransactionStatus.COMMITTED, replay.getTransactionStatus());
            Assertions.assertEquals(snapshots, replay.getChangelogWriteMappings(txnId));
        } finally {
            Config.enable_txn_log_outside_lock = previous;
        }
    }

    @ParameterizedTest
    @CsvSource({"normal,false,false", "normal,true,false", "2pc,false,false", "2pc,true,false",
            "subtxn,false,false", "subtxn,true,false", "normal,false,true", "normal,true,true",
            "2pc,false,true", "2pc,true,true", "subtxn,false,true", "subtxn,true,true"})
    public void testChangelogCommitBoundaries(String mode, boolean logOutsideLock, boolean abortDuringTso)
            throws Exception {
        boolean twoPhase = mode.equals("2pc");
        boolean multiTable = mode.equals("subtxn");
        boolean originalEnableFeatureChangelog = Config.enable_feature_changelog;
        boolean originalLogOutsideLock = Config.enable_txn_log_outside_lock;
        try {
            Config.enable_txn_log_outside_lock = logOutsideLock;
            Config.enable_feature_changelog = false;
            FakeEnv.setEnv(masterEnv);
            Database db = masterEnv.getInternalCatalog().getDbOrMetaException(CatalogTestUtil.testDbId1);
            OlapTable table = (OlapTable) db.getTableOrMetaException(CatalogTestUtil.testTableId1);
            enableChangelog(table);
            setEnvTSOService(masterEnv, new TSOService());

            long txnId = masterTransMgr.beginTransaction(db.getId(), Lists.newArrayList(table.getId()),
                    "disabled_changelog", transactionSource, LoadJobSourceType.FRONTEND,
                    Config.stream_load_default_timeout_second);
            TransactionState transactionState = masterTransMgr.getTransactionState(db.getId(), txnId);
            List<Table> tables = Lists.newArrayList(table);
            List<TabletCommitInfo> tabletCommitInfos = GlobalTransactionMgrTest.generateTabletCommitInfos(
                    CatalogTestUtil.testTabletId1, allBackends);
            List<SubTransactionState> subTransactions = new ArrayList<>();
            if (twoPhase) {
                masterTransMgr.preCommitTransaction2PC(db, tables, txnId, tabletCommitInfos, 1000, null);
            }
            if (multiTable) {
                OlapTable ccrTable = (OlapTable) db.getTableOrMetaException(CatalogTestUtil.testTableId2);
                enableCcrBinlog(ccrTable);
                tables.add(ccrTable);
                subTransactions.addAll(GlobalTransactionMgrTest.generateSubTransactionStates(
                        masterTransMgr, transactionState, Lists.newArrayList(
                                new SubTransactionInfo(table, CatalogTestUtil.testTabletId1, allBackends),
                                new SubTransactionInfo(ccrTable, CatalogTestUtil.testTabletId2, allBackends))));
            }
            TxnStateChangeCallback callback = Mockito.mock(TxnStateChangeCallback.class);
            Mockito.when(callback.getId()).thenReturn(txnId);
            masterTransMgr.getCallbackFactory().addCallback(callback);
            transactionState.setCallbackId(txnId);
            long nextVersion = table.getPartition(CatalogTestUtil.testPartitionId1).getNextVersion();
            long commitTime = transactionState.getCommitTime();
            int tableCommitInfoCount = transactionState.getIdToTableCommitInfos().size();

            Executable commit = () -> {
                if (twoPhase) {
                    masterTransMgr.commitTransaction2PC(db, tables, txnId, 1000);
                } else if (multiTable) {
                    masterTransMgr.commitTransactionWithoutLock(db.getId(), tables, txnId,
                            subTransactions, 1000);
                } else {
                    masterTransMgr.commitTransactionWithoutLock(db.getId(), tables, txnId, tabletCommitInfos, null);
                }
            };
            TransactionCommitFailedException exception = Assertions.assertThrows(
                    TransactionCommitFailedException.class, commit);

            Assertions.assertTrue(exception.getCause().getMessage().contains("enable_feature_changelog"));
            Mockito.verify(callback, Mockito.never()).beforeCommitted(Mockito.any());
            Assertions.assertEquals(twoPhase ? TransactionStatus.PRECOMMITTED : TransactionStatus.PREPARE,
                    transactionState.getTransactionStatus());
            Assertions.assertEquals(commitTime, transactionState.getCommitTime());
            Assertions.assertEquals(-1L, transactionState.getCommitTSO());
            Assertions.assertEquals(tableCommitInfoCount, transactionState.getIdToTableCommitInfos().size());
            Assertions.assertEquals(nextVersion,
                    table.getPartition(CatalogTestUtil.testPartitionId1).getNextVersion());

            Config.enable_feature_changelog = true;
            if (abortDuringTso) {
                checkAbortDuringCommitTso(tables, transactionState, commit);
                return;
            }
            TSOService tsoService = Mockito.mock(TSOService.class);
            Mockito.when(tsoService.getTSO()).thenReturn(12345L);
            setEnvTSOService(masterEnv, tsoService);
            Assertions.assertDoesNotThrow(commit);
            Mockito.verify(callback).beforeCommitted(transactionState);
            Assertions.assertEquals(TransactionStatus.COMMITTED, transactionState.getTransactionStatus());
            Assertions.assertEquals(12345L, transactionState.getCommitTSO());

            nextVersion = table.getPartition(CatalogTestUtil.testPartitionId1).getNextVersion();
            Mockito.clearInvocations(callback, masterEnv.getEditLog(), tsoService);
            if (twoPhase) {
                Assertions.assertThrows(TransactionCommitFailedException.class, commit);
            } else {
                Assertions.assertDoesNotThrow(commit);
            }
            Assertions.assertEquals(nextVersion, table.getPartition(CatalogTestUtil.testPartitionId1).getNextVersion());
            Mockito.verifyNoInteractions(callback, masterEnv.getEditLog(), tsoService);
        } finally {
            Config.enable_feature_changelog = originalEnableFeatureChangelog;
            Config.enable_txn_log_outside_lock = originalLogOutsideLock;
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"disabled", "replay"})
    public void testCommitTransactionSetsCommitTSOWhenEnableTso(String mode) throws Exception {
        boolean originalEnableFeatureChangelog = Config.enable_feature_changelog;
        try {
            Config.enable_feature_changelog = true;
            FakeEnv.setEnv(masterEnv);

            OlapTable table = (OlapTable) masterEnv.getInternalCatalog()
                    .getDbOrMetaException(CatalogTestUtil.testDbId1)
                    .getTableOrMetaException(CatalogTestUtil.testTableId1);
            enableChangelog(table);

            long expectedCommitTSO = 12345L;
            TSOService tsoService = Mockito.mock(TSOService.class);
            Mockito.when(tsoService.getTSO()).thenReturn(expectedCommitTSO);
            setEnvTSOService(masterEnv, tsoService);

            String label = "commitTSO_test_" + System.nanoTime();
            long txnId = masterTransMgr.beginTransaction(CatalogTestUtil.testDbId1,
                    Lists.newArrayList(CatalogTestUtil.testTableId1),
                    label, transactionSource, TransactionState.LoadJobSourceType.FRONTEND,
                    Config.stream_load_default_timeout_second);
            List<TabletCommitInfo> transTablets = GlobalTransactionMgrTest.generateTabletCommitInfos(
                    CatalogTestUtil.testTabletId1, allBackends);
            masterTransMgr.commitTransactionWithoutLock(CatalogTestUtil.testDbId1, Lists.newArrayList(table),
                    txnId, transTablets, null);

            TransactionState transactionState = fakeEditLog.getTransaction(txnId);
            Assertions.assertNotNull(transactionState);
            Assertions.assertEquals(expectedCommitTSO, transactionState.getCommitTSO());
            TableCommitInfo tableCommitInfo = transactionState.getIdToTableCommitInfos().get(CatalogTestUtil.testTableId1);
            Assertions.assertNotNull(tableCommitInfo);
            Assertions.assertEquals(expectedCommitTSO, tableCommitInfo.getCommitTSO());

            boolean replay = mode.equals("replay");
            Config.enable_feature_changelog = false;
            GlobalTransactionMgr transactionMgr = masterTransMgr;
            Env publishEnv = masterEnv;
            if (replay) {
                publishEnv = slaveEnv;
                transactionMgr = slaveTransMgr;
                table = (OlapTable) slaveEnv.getInternalCatalog().getDbOrMetaException(CatalogTestUtil.testDbId1)
                        .getTableOrMetaException(table.getId());
                enableChangelog(table);
            }
            FakeEnv.setEnv(publishEnv);
            setEnvTSOService(publishEnv, new TSOService());
            if (replay) {
                transactionMgr.replayUpsertTransactionState(transactionState);
            }
            Map<String, Map<Long, Long>> successTablets = new HashMap<>();
            setSuccessTablet(successTablets, allBackends, txnId, CatalogTestUtil.testTabletId1,
                    CatalogTestUtil.testStartVersion + 2);
            setTransactionFinishPublish(transactionState, allBackends, successTablets);
            transactionMgr.finishTransaction(CatalogTestUtil.testDbId1, txnId, Maps.newHashMap(), Maps.newHashMap());

            Assertions.assertEquals(TransactionStatus.VISIBLE, transactionState.getTransactionStatus());
            Assertions.assertEquals(12345L, transactionState.getCommitTSO());
            Assertions.assertEquals(CatalogTestUtil.testStartVersion + 2,
                    table.getPartition(CatalogTestUtil.testPartitionId1).getVisibleVersion());
            Assertions.assertEquals(12345L, table.getPartition(CatalogTestUtil.testPartitionId1).getTso());
        } finally {
            Config.enable_feature_changelog = originalEnableFeatureChangelog;
        }
    }

    @ParameterizedTest
    @CsvSource({"true,true", "false,true", "false,false"})
    public void testCommitTransactionCommitTSORemainsMinusOneWhenTableDisableTso(boolean changelogFeature, boolean ccrEnabled)
            throws Exception {
        boolean originalEnableFeatureChangelog = Config.enable_feature_changelog;
        try {
            Config.enable_feature_changelog = changelogFeature;
            FakeEnv.setEnv(masterEnv);

            OlapTable table = (OlapTable) masterEnv.getInternalCatalog()
                    .getDbOrMetaException(CatalogTestUtil.testDbId1)
                    .getTableOrMetaException(CatalogTestUtil.testTableId1);
            BinlogConfig config = new BinlogConfig();
            config.setEnable(ccrEnabled);
            table.setBinlogConfig(config);

            setEnvTSOService(masterEnv, new TSOService());

            String label = "commitTSO_tableDisable_test_" + System.nanoTime();
            long txnId = masterTransMgr.beginTransaction(CatalogTestUtil.testDbId1,
                    Lists.newArrayList(CatalogTestUtil.testTableId1),
                    label, transactionSource, TransactionState.LoadJobSourceType.FRONTEND,
                    Config.stream_load_default_timeout_second);
            List<TabletCommitInfo> transTablets = GlobalTransactionMgrTest.generateTabletCommitInfos(
                    CatalogTestUtil.testTabletId1, allBackends);
            masterTransMgr.commitTransactionWithoutLock(CatalogTestUtil.testDbId1, Lists.newArrayList(table),
                    txnId, transTablets, null);

            TransactionState transactionState = fakeEditLog.getTransaction(txnId);
            Assertions.assertNotNull(transactionState);
            Assertions.assertEquals(TransactionStatus.COMMITTED, transactionState.getTransactionStatus());
            Assertions.assertEquals(-1L, transactionState.getCommitTSO());
            TableCommitInfo tableCommitInfo = transactionState.getIdToTableCommitInfos().get(CatalogTestUtil.testTableId1);
            Assertions.assertNotNull(tableCommitInfo);
            Assertions.assertEquals(-1L, tableCommitInfo.getCommitTSO());
        } finally {
            Config.enable_feature_changelog = originalEnableFeatureChangelog;
        }
    }

    @Test
    public void testCommitTransactionFailsWhenGetTSOInvalid() throws Exception {
        boolean originalEnableFeatureChangelog = Config.enable_feature_changelog;
        try {
            Config.enable_feature_changelog = true;
            FakeEnv.setEnv(masterEnv);

            OlapTable table = (OlapTable) masterEnv.getInternalCatalog()
                    .getDbOrMetaException(CatalogTestUtil.testDbId1)
                    .getTableOrMetaException(CatalogTestUtil.testTableId1);
            enableChangelog(table);

            TSOService tsoService = Mockito.mock(TSOService.class);
            Mockito.when(tsoService.getTSO()).thenReturn(-1L);
            setEnvTSOService(masterEnv, tsoService);

            String label = "commitTSO_getTSOInvalid_test_" + System.nanoTime();
            long txnId = masterTransMgr.beginTransaction(CatalogTestUtil.testDbId1,
                    Lists.newArrayList(CatalogTestUtil.testTableId1),
                    label, transactionSource, TransactionState.LoadJobSourceType.FRONTEND,
                    Config.stream_load_default_timeout_second);
            List<TabletCommitInfo> transTablets = GlobalTransactionMgrTest.generateTabletCommitInfos(
                    CatalogTestUtil.testTabletId1, allBackends);
            try {
                masterTransMgr.commitTransactionWithoutLock(CatalogTestUtil.testDbId1, Lists.newArrayList(table),
                        txnId, transTablets, null);
                Assertions.fail();
            } catch (UserException e) {
                Assertions.assertTrue(e.getMessage().contains("failed to get TSO"));
            }
        } finally {
            Config.enable_feature_changelog = originalEnableFeatureChangelog;
        }
    }

    @Test
    public void testHasCommittedTxnForTableIndexHandlesOrdinarySubTxnAndStateTransitions() throws Exception {
        DatabaseTransactionMgr dbTxnMgr = masterTransMgr.getDatabaseTransactionMgr(CatalogTestUtil.testDbId1);
        long targetTableId = 900_050L;
        long unrelatedTableId = 900_999L;
        Assertions.assertFalse(dbTxnMgr.hasCommittedTxnForTable(targetTableId));
        Assertions.assertFalse(dbTxnMgr.hasCommittedTxnForTable(unrelatedTableId));

        // 1. PREPARE transaction must not be indexed as COMMITTED.
        TransactionState prepareTxn = new TransactionState(
                CatalogTestUtil.testDbId1, Lists.newArrayList(targetTableId), 800_001L, "lbl_prepare",
                null, TransactionState.LoadJobSourceType.FRONTEND, transactionSource, -1L, 60_000L);
        dbTxnMgr.unprotectUpdateInMemoryState(prepareTxn, false);
        Assertions.assertFalse(dbTxnMgr.hasCommittedTxnForTable(targetTableId));

        // 2. Ordinary COMMITTED transaction on unrelated table (subTxnIds == null) must not throw NPE
        //    and must not affect targetTableId.
        TransactionState unrelatedTxn = new TransactionState(
                CatalogTestUtil.testDbId1, Lists.newArrayList(unrelatedTableId), 800_002L, "lbl_unrelated",
                null, TransactionState.LoadJobSourceType.FRONTEND, transactionSource, -1L, 60_000L);
        Assertions.assertNull(unrelatedTxn.getSubTxnIds());
        unrelatedTxn.setTransactionStatus(TransactionStatus.COMMITTED);
        dbTxnMgr.unprotectUpdateInMemoryState(unrelatedTxn, false);
        Assertions.assertTrue(dbTxnMgr.hasCommittedTxnForTable(unrelatedTableId));
        Assertions.assertFalse(dbTxnMgr.hasCommittedTxnForTable(targetTableId));

        // 3. Ordinary COMMITTED transaction on targetTableId (with duplicate replay upsert) and VISIBLE cleanup.
        TransactionState targetTxn = new TransactionState(
                CatalogTestUtil.testDbId1, Lists.newArrayList(targetTableId), 800_003L, "lbl_target",
                null, TransactionState.LoadJobSourceType.FRONTEND, transactionSource, -1L, 60_000L);
        Assertions.assertNull(targetTxn.getSubTxnIds());
        targetTxn.setTransactionStatus(TransactionStatus.COMMITTED);
        dbTxnMgr.unprotectUpdateInMemoryState(targetTxn, false);
        dbTxnMgr.unprotectUpdateInMemoryState(targetTxn, true);
        Assertions.assertTrue(dbTxnMgr.hasCommittedTxnForTable(targetTableId));

        targetTxn.setTransactionStatus(TransactionStatus.VISIBLE);
        dbTxnMgr.unprotectUpdateInMemoryState(targetTxn, false);
        Assertions.assertFalse(dbTxnMgr.hasCommittedTxnForTable(targetTableId));

        // 4. Sub-transaction with empty tableIdList and subTxnIdToTableCommitInfo targeting targetTableId.
        TransactionState subTxn = new TransactionState(
                CatalogTestUtil.testDbId1, Lists.newArrayList(), 800_004L, "lbl_sub",
                null, TransactionState.LoadJobSourceType.FRONTEND, transactionSource, -1L, 60_000L);
        Table mockTargetTable = Mockito.mock(Table.class);
        Mockito.when(mockTargetTable.getId()).thenReturn(targetTableId);
        SubTransactionState subState = new SubTransactionState(800_005L, mockTargetTable, Lists.newArrayList(),
                SubTransactionState.SubTransactionType.INSERT);
        subTxn.addSubTxnTableCommitInfo(subState, new TableCommitInfo(targetTableId));
        subTxn.setTransactionStatus(TransactionStatus.COMMITTED);
        dbTxnMgr.unprotectUpdateInMemoryState(subTxn, false);
        Assertions.assertTrue(dbTxnMgr.hasCommittedTxnForTable(targetTableId));

        subTxn.setTransactionStatus(TransactionStatus.VISIBLE);
        dbTxnMgr.unprotectUpdateInMemoryState(subTxn, false);
        Assertions.assertFalse(dbTxnMgr.hasCommittedTxnForTable(targetTableId));

        // Clean up unrelated COMMITTED txn so shared test fixture stays clean.
        unrelatedTxn.setTransactionStatus(TransactionStatus.VISIBLE);
        dbTxnMgr.unprotectUpdateInMemoryState(unrelatedTxn, false);
        Assertions.assertFalse(dbTxnMgr.hasCommittedTxnForTable(unrelatedTableId));
    }

    @Test
    public void testHasCommittedTxnForTableIndexConcurrentCommitsAndPublishes() throws Exception {
        DatabaseTransactionMgr dbTxnMgr = masterTransMgr.getDatabaseTransactionMgr(CatalogTestUtil.testDbId1);
        int workerCount = 8;
        int txnsPerWorker = 200;
        long baseTableId = 950_000L;
        long baseTxnId = 950_000L;
        java.util.concurrent.ExecutorService pool = java.util.concurrent.Executors.newFixedThreadPool(workerCount + 1);
        java.util.concurrent.atomic.AtomicBoolean stopReader = new java.util.concurrent.atomic.AtomicBoolean(false);
        java.util.List<java.util.concurrent.Future<?>> futures = new java.util.ArrayList<>();
        try {
            futures.add(pool.submit(() -> {
                while (!stopReader.get()) {
                    for (int w = 0; w < workerCount; w++) {
                        dbTxnMgr.hasCommittedTxnForTable(baseTableId + w);
                    }
                }
            }));
            for (int w = 0; w < workerCount; w++) {
                final int worker = w;
                futures.add(pool.submit(() -> {
                    long tableId = baseTableId + worker;
                    for (int i = 0; i < txnsPerWorker; i++) {
                        long txnId = baseTxnId + (long) worker * 1000L + i;
                        TransactionState txn = new TransactionState(
                                CatalogTestUtil.testDbId1, Lists.newArrayList(tableId), txnId,
                                "lbl_conc_" + worker + "_" + i, null,
                                TransactionState.LoadJobSourceType.FRONTEND, transactionSource, -1L, 60_000L);
                        txn.setTransactionStatus(TransactionStatus.COMMITTED);
                        dbTxnMgr.unprotectUpdateInMemoryState(txn, false);
                        Assertions.assertTrue(dbTxnMgr.hasCommittedTxnForTable(tableId));
                        txn.setTransactionStatus(TransactionStatus.VISIBLE);
                        dbTxnMgr.unprotectUpdateInMemoryState(txn, false);
                    }
                }));
            }
            for (int i = 1; i < futures.size(); i++) {
                futures.get(i).get(30, java.util.concurrent.TimeUnit.SECONDS);
            }
            stopReader.set(true);
            futures.get(0).get(10, java.util.concurrent.TimeUnit.SECONDS);
            for (int w = 0; w < workerCount; w++) {
                Assertions.assertFalse(dbTxnMgr.hasCommittedTxnForTable(baseTableId + w));
            }
        } finally {
            stopReader.set(true);
            pool.shutdownNow();
        }
    }

    private static void setEnvTSOService(Env env, TSOService service) throws Exception {
        Field f = Env.class.getDeclaredField("tsoService");
        f.setAccessible(true);
        f.set(env, service);
    }
}
