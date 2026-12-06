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

package org.apache.doris.nereids.trees.plans.commands.insert;

import org.apache.doris.analysis.UserIdentity;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.EnvFactory;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.stream.TableStreamUpdateInfo;
import org.apache.doris.common.Config;
import org.apache.doris.common.DuplicatedRequestException;
import org.apache.doris.common.Status;
import org.apache.doris.common.profile.ExecutionProfile;
import org.apache.doris.common.profile.Profile;
import org.apache.doris.common.profile.SummaryProfile;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.datasource.doris.RemoteDorisExternalDatabase;
import org.apache.doris.datasource.doris.RemoteOlapTable;
import org.apache.doris.job.manager.JobManager;
import org.apache.doris.job.manager.StreamingTaskManager;
import org.apache.doris.load.EtlJobType;
import org.apache.doris.load.loadv2.LoadManager;
import org.apache.doris.nereids.NereidsPlanner;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.trees.plans.physical.PhysicalOlapTableSink;
import org.apache.doris.planner.PlanFragment;
import org.apache.doris.planner.RemoteOlapTableSink;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.Coordinator;
import org.apache.doris.qe.InsertResult;
import org.apache.doris.qe.QueryState.MysqlStateType;
import org.apache.doris.qe.SessionVariable;
import org.apache.doris.qe.StmtExecutor;
import org.apache.doris.service.ExecuteEnv;
import org.apache.doris.thrift.TQueryOptions;
import org.apache.doris.thrift.TStatusCode;
import org.apache.doris.thrift.TUniqueId;
import org.apache.doris.transaction.GlobalTransactionMgrIface;
import org.apache.doris.transaction.TransactionState;
import org.apache.doris.transaction.TransactionStatus;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Tests for the transaction lifecycle in {@link OlapInsertExecutor}.
 */
class OlapInsertExecutorTest {

    @AfterEach
    void tearDown() {
        ConnectContext.remove();
    }

    @Test
    void testCloudInsertReturnsOkWithOriginalTxnIdOnDuplicateBegin() throws Exception {
        ConnectContext ctx = createExecutorContext();
        ctx.getSessionVariable().setCloudCluster("test_cluster");
        Coordinator coordinator = createCoordinator();
        StmtExecutor stmtExecutor = createStmtExecutor();
        GlobalTransactionMgrIface txnMgr = Mockito.mock(GlobalTransactionMgrIface.class);
        Env currentEnv = createCurrentEnv(Mockito.mock(LoadManager.class));
        long originalTxnId = 10008L;

        try (MockedStatic<EnvFactory> envFactoryMock = Mockito.mockStatic(EnvFactory.class);
                MockedStatic<Env> envMock = Mockito.mockStatic(Env.class);
                MockedStatic<Config> configMock = Mockito.mockStatic(Config.class);
                MockedStatic<ExecuteEnv> executeEnvMock = Mockito.mockStatic(ExecuteEnv.class)) {
            prepareFactoryMocks(envFactoryMock, envMock, coordinator, txnMgr,
                    Mockito.mock(TransactionState.class), currentEnv);
            ctx.setEnv(currentEnv);
            OlapInsertExecutor executor = createExecutor(ctx);
            configMock.when(Config::isCloudMode).thenReturn(true);
            executeEnvMock.when(ExecuteEnv::getInstance).thenReturn(Mockito.mock(ExecuteEnv.class));
            TUniqueId queryId = ctx.queryId();
            Mockito.when(txnMgr.beginTransaction(Mockito.anyLong(), Mockito.anyList(), Mockito.eq("label_test"),
                    Mockito.eq(queryId), Mockito.any(), Mockito.any(), Mockito.anyLong(), Mockito.anyLong()))
                    .thenThrow(new DuplicatedRequestException(queryId.toString(), originalTxnId, "duplicate begin"));
            Mockito.when(txnMgr.commitAndPublishTransactionWithRetry(
                    Mockito.eq(executor.getDatabase()), Mockito.anyList(), Mockito.eq(originalTxnId),
                    Mockito.anyList(), Mockito.anyLong(), Mockito.isNull(), Mockito.anyList())).thenReturn(true);

            executor.beginTransaction();
            executor.executeSingleInsert(stmtExecutor);

            Assertions.assertEquals(MysqlStateType.OK, ctx.getState().getStateType());
            InsertResult result = ctx.getInsertResult();
            Assertions.assertNotNull(result);
            Assertions.assertEquals(originalTxnId, result.txnId);
            Assertions.assertEquals(TransactionStatus.VISIBLE, result.txnStatus);
        }
    }

    @Test
    void remoteNamedTargetsRespectExplicitOverwriteAuthorization() throws Exception {
        for (int mode = 0; mode < 3; mode++) {
            ConnectContext ctx = createExecutorContext();
            Env env = createCurrentEnv(Mockito.mock(LoadManager.class));
            try (MockedStatic<EnvFactory> factory = Mockito.mockStatic(EnvFactory.class);
                    MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class)) {
                prepareFactoryMocks(factory, mockedEnv, createCoordinator(),
                        Mockito.mock(GlobalTransactionMgrIface.class), Mockito.mock(TransactionState.class), env);
                ctx.setEnv(env);
                RemoteOlapTable table = Mockito.mock(RemoteOlapTable.class);
                RemoteDorisExternalDatabase db = Mockito.mock(RemoteDorisExternalDatabase.class);
                Mockito.when(db.getId()).thenReturn(1L);
                Mockito.when(db.getFullName()).thenReturn("test_db");
                Mockito.when(table.getDatabase()).thenReturn(db);
                Mockito.when(table.getId()).thenReturn(2L);
                Mockito.when(table.getName()).thenReturn("test_tbl");
                RemoteOlapInsertExecutor executor = new RemoteOlapInsertExecutor(ctx, table, "label_test",
                        Mockito.mock(NereidsPlanner.class), mode == 2
                                ? Optional.of(new OlapInsertCommandContext(true, true)) : Optional.empty(), false, 0);
                PhysicalOlapTableSink<?> physical = Mockito.mock(PhysicalOlapTableSink.class);
                Mockito.when(physical.getPartitionIds()).thenReturn(mode == 0 ? List.of() : List.of(3L));
                RemoteOlapTableSink sink = Mockito.mock(RemoteOlapTableSink.class);
                executor.finalizeSink(Mockito.mock(PlanFragment.class), sink, physical);
                ArgumentCaptor<OlapInsertCommandContext> context =
                        ArgumentCaptor.forClass(OlapInsertCommandContext.class);
                Mockito.verify(sink).init(Mockito.any(), Mockito.anyLong(), Mockito.anyLong(), Mockito.anyLong(),
                        Mockito.anyInt(), Mockito.eq(false), Mockito.eq(false), Mockito.anyLong(), context.capture());
                Assertions.assertEquals(mode != 1, context.getValue().isAllowAutoPartition());
            }
        }
    }

    @Test
    void testExecuteSingleInsertPublishTimeoutReturnErrorKeepsCommittedAccounting() throws Exception {
        ConnectContext ctx = createExecutorContext();
        ctx.getSessionVariable().setInsertVisibleTimeoutReturnMode(
                SessionVariable.INSERT_VISIBLE_TIMEOUT_RETURN_MODE_ERROR);

        Coordinator coordinator = createCoordinator();
        GlobalTransactionMgrIface txnMgr = Mockito.mock(GlobalTransactionMgrIface.class);
        TransactionState txnState = Mockito.mock(TransactionState.class);
        LoadManager loadManager = Mockito.mock(LoadManager.class);
        Env currentEnv = createCurrentEnv(loadManager);
        StmtExecutor stmtExecutor = createStmtExecutor();

        try (MockedStatic<EnvFactory> envFactoryMock = Mockito.mockStatic(EnvFactory.class);
                MockedStatic<Env> envMock = Mockito.mockStatic(Env.class)) {
            prepareFactoryMocks(envFactoryMock, envMock, coordinator, txnMgr, txnState, currentEnv);
            ctx.setEnv(currentEnv);

            Mockito.when(txnMgr.commitAndPublishTransactionWithRetry(
                    Mockito.any(), Mockito.anyList(), Mockito.anyLong(), Mockito.anyList(), Mockito.anyLong(),
                    Mockito.isNull(), Mockito.anyList())).thenReturn(false);

            OlapInsertExecutor executor = createExecutor(ctx);
            executor.txnId = 10001L;
            executor.executeSingleInsert(stmtExecutor);

            Mockito.verify(stmtExecutor).setCoord(coordinator);

            Assertions.assertEquals(TransactionStatus.COMMITTED, executor.txnStatus);
            Assertions.assertEquals(MysqlStateType.ERR, ctx.getState().getStateType());
            Assertions.assertTrue(ctx.getState().getErrorMessage().contains(
                    "transaction commit successfully, BUT data did not become visible within "
                            + "insert_visible_timeout_ms and will be visible later."));

            InsertResult insertResult = ctx.getInsertResult();
            Assertions.assertNotNull(insertResult);
            Assertions.assertEquals(TransactionStatus.COMMITTED, insertResult.txnStatus);
            Assertions.assertEquals(12L, insertResult.loadedRows);
            Assertions.assertEquals(1L, insertResult.filteredRows);
            Assertions.assertEquals(12L, ctx.getReturnRows());

            Mockito.verify(loadManager).recordFinishedLoadJob(Mockito.eq("label_test"), Mockito.eq(10001L),
                    Mockito.eq("test_db"), Mockito.eq(2L), Mockito.eq(EtlJobType.INSERT), Mockito.anyLong(),
                    Mockito.eq(""), Mockito.isNull(), Mockito.isNull(), Mockito.eq(UserIdentity.ROOT),
                    Mockito.anyLong());
            Mockito.verify(txnMgr, Mockito.never()).abortTransaction(Mockito.anyLong(), Mockito.anyLong(),
                    Mockito.anyString());
        }
    }

    @Test
    void testSkipExecutionFinishesRegisteredLoadJob() throws Exception {
        ConnectContext ctx = createExecutorContext();
        LoadManager loadManager = Mockito.mock(LoadManager.class);
        Env currentEnv = createCurrentEnv(loadManager);

        try (MockedStatic<EnvFactory> envFactoryMock = Mockito.mockStatic(EnvFactory.class);
                MockedStatic<Env> envMock = Mockito.mockStatic(Env.class)) {
            prepareFactoryMocks(envFactoryMock, envMock, createCoordinator(),
                    Mockito.mock(GlobalTransactionMgrIface.class), Mockito.mock(TransactionState.class), currentEnv);
            ctx.setEnv(currentEnv);

            OlapInsertExecutor executor = createExecutor(ctx, true, true);
            Mockito.verify(loadManager).addLoadJob(Mockito.any());
            executor.onSkipExecution();

            Mockito.verify(loadManager).recordFinishedLoadJob(Mockito.eq("label_test"), Mockito.eq(-1L),
                    Mockito.eq("test_db"), Mockito.eq(2L), Mockito.eq(EtlJobType.INSERT), Mockito.anyLong(),
                    Mockito.eq(""), Mockito.isNull(), Mockito.isNull(), Mockito.eq(UserIdentity.ROOT),
                    Mockito.anyLong());
        }
    }

    @Test
    void testSkipExecutionRecordsNothingForUnregisteredLoadJob() throws Exception {
        ConnectContext ctx = createExecutorContext();
        LoadManager loadManager = Mockito.mock(LoadManager.class);
        Env currentEnv = createCurrentEnv(loadManager);

        try (MockedStatic<EnvFactory> envFactoryMock = Mockito.mockStatic(EnvFactory.class);
                MockedStatic<Env> envMock = Mockito.mockStatic(Env.class)) {
            prepareFactoryMocks(envFactoryMock, envMock, createCoordinator(),
                    Mockito.mock(GlobalTransactionMgrIface.class), Mockito.mock(TransactionState.class), currentEnv);
            ctx.setEnv(currentEnv);

            createExecutor(ctx, true, false).onSkipExecution();

            Mockito.verifyNoInteractions(loadManager);
        }
    }

    @Test
    void testPublishTimeoutCommittedModeReturnsOk() throws Exception {
        ConnectContext ctx = createExecutorContext();
        Coordinator coordinator = createCoordinator();
        GlobalTransactionMgrIface txnMgr = Mockito.mock(GlobalTransactionMgrIface.class);
        TransactionState txnState = Mockito.mock(TransactionState.class);
        LoadManager loadManager = Mockito.mock(LoadManager.class);
        Env currentEnv = createCurrentEnv(loadManager);
        StmtExecutor stmtExecutor = createStmtExecutor();

        try (MockedStatic<EnvFactory> envFactoryMock = Mockito.mockStatic(EnvFactory.class);
                MockedStatic<Env> envMock = Mockito.mockStatic(Env.class)) {
            prepareFactoryMocks(envFactoryMock, envMock, coordinator, txnMgr, txnState, currentEnv);
            ctx.setEnv(currentEnv);

            Mockito.when(txnMgr.commitAndPublishTransactionWithRetry(
                    Mockito.any(), Mockito.anyList(), Mockito.anyLong(), Mockito.anyList(), Mockito.anyLong(),
                    Mockito.isNull(), Mockito.anyList())).thenReturn(false);

            OlapInsertExecutor executor = createExecutor(ctx);
            executor.txnId = 10002L;
            executor.executeSingleInsert(stmtExecutor);

            Assertions.assertEquals(TransactionStatus.COMMITTED, executor.txnStatus);
            Assertions.assertEquals(MysqlStateType.OK, ctx.getState().getStateType());
            Assertions.assertTrue(ctx.getState().getInfoMessage().contains("'status':'COMMITTED'"));

            InsertResult insertResult = ctx.getInsertResult();
            Assertions.assertNotNull(insertResult);
            Assertions.assertEquals(TransactionStatus.COMMITTED, insertResult.txnStatus);
            Assertions.assertEquals(12L, insertResult.loadedRows);
            Assertions.assertEquals(1L, insertResult.filteredRows);
            Assertions.assertEquals(12L, ctx.getReturnRows());

            Mockito.verify(txnMgr, Mockito.never()).abortTransaction(Mockito.anyLong(), Mockito.anyLong(),
                    Mockito.anyString());
        }
    }

    @Test
    void testOrdinaryInsertUsesRetryEntry() throws Exception {
        ConnectContext ctx = createExecutorContext();
        Coordinator coordinator = createCoordinator();
        GlobalTransactionMgrIface txnMgr = Mockito.mock(GlobalTransactionMgrIface.class);
        TransactionState txnState = Mockito.mock(TransactionState.class);
        Env currentEnv = createCurrentEnv(Mockito.mock(LoadManager.class));

        try (MockedStatic<EnvFactory> envFactoryMock = Mockito.mockStatic(EnvFactory.class);
                MockedStatic<Env> envMock = Mockito.mockStatic(Env.class)) {
            prepareFactoryMocks(envFactoryMock, envMock, coordinator, txnMgr, txnState, currentEnv);
            ctx.setEnv(currentEnv);
            Mockito.when(txnMgr.commitAndPublishTransactionWithRetry(
                    Mockito.any(), Mockito.anyList(), Mockito.anyLong(), Mockito.anyList(), Mockito.anyLong(),
                    Mockito.isNull(), Mockito.anyList())).thenReturn(true);

            OlapInsertExecutor executor = createExecutor(ctx);
            executor.txnId = 10006L;
            executor.onComplete();

            Mockito.verify(txnMgr).commitAndPublishTransactionWithRetry(
                    Mockito.eq(executor.getDatabase()), Mockito.anyList(), Mockito.eq(10006L),
                    Mockito.anyList(), Mockito.anyLong(), Mockito.isNull(), Mockito.anyList());
            Assertions.assertEquals(TransactionStatus.VISIBLE, executor.txnStatus);
        }
    }

    @Test
    void testOnFailAbortsUncommittedTransaction() throws Exception {
        ConnectContext ctx = createExecutorContext();
        Coordinator coordinator = createCoordinator();
        GlobalTransactionMgrIface txnMgr = Mockito.mock(GlobalTransactionMgrIface.class);
        TransactionState txnState = Mockito.mock(TransactionState.class);
        LoadManager loadManager = Mockito.mock(LoadManager.class);
        Env currentEnv = createCurrentEnv(loadManager);

        try (MockedStatic<EnvFactory> envFactoryMock = Mockito.mockStatic(EnvFactory.class);
                MockedStatic<Env> envMock = Mockito.mockStatic(Env.class)) {
            prepareFactoryMocks(envFactoryMock, envMock, coordinator, txnMgr, txnState, currentEnv);
            ctx.setEnv(currentEnv);

            // Simulate a pre-commit failure so the executor must abort the transaction.
            OlapInsertExecutor executor = createExecutor(ctx);
            executor.txnId = 10003L;
            executor.txnStatus = TransactionStatus.ABORTED;

            executor.onFail(new RuntimeException("pre-commit failure"));

            Assertions.assertEquals(MysqlStateType.ERR, ctx.getState().getStateType());
            Assertions.assertTrue(ctx.getState().getErrorMessage().contains("pre-commit failure"));
            Assertions.assertNull(ctx.getInsertResult());
            Mockito.verify(txnMgr).abortTransaction(Mockito.eq(1L), Mockito.eq(10003L),
                    Mockito.eq("pre-commit failure"));
        }
    }

    @Test
    void testBeforeExecFailureUsesTheNormalAbortAndCleanupPath() throws Exception {
        ConnectContext ctx = createExecutorContext();
        Coordinator coordinator = createCoordinator();
        GlobalTransactionMgrIface txnMgr = Mockito.mock(GlobalTransactionMgrIface.class);
        TransactionState txnState = Mockito.mock(TransactionState.class);
        LoadManager loadManager = Mockito.mock(LoadManager.class);
        Env currentEnv = createCurrentEnv(loadManager);
        StmtExecutor stmtExecutor = createStmtExecutor();

        try (MockedStatic<EnvFactory> envFactoryMock = Mockito.mockStatic(EnvFactory.class);
                MockedStatic<Env> envMock = Mockito.mockStatic(Env.class)) {
            prepareFactoryMocks(envFactoryMock, envMock, coordinator, txnMgr, txnState, currentEnv);
            ctx.setEnv(currentEnv);

            OlapInsertExecutor executor = createExecutorWithBeforeExecFailure(ctx);
            executor.txnId = 10004L;

            Assertions.assertDoesNotThrow(() -> executor.executeSingleInsert(stmtExecutor));
            Assertions.assertEquals(MysqlStateType.ERR, ctx.getState().getStateType());
            Assertions.assertTrue(ctx.getState().getErrorMessage().contains("beforeExec failure"));
            Mockito.verify(txnMgr).abortTransaction(1L, 10004L, "beforeExec failure");
            Mockito.verify(coordinator).close();
            Mockito.verify(stmtExecutor).updateProfile(true);
        }
    }

    @Test
    void testPendingCoordinatorTimeoutFencesBeforeExecSetup() throws Exception {
        ConnectContext ctx = createExecutorContext();
        Coordinator coordinator = createCoordinator();
        Mockito.when(coordinator.getExecStatus())
                .thenReturn(new Status(TStatusCode.TIMEOUT, "timeout before coordinator setup"));
        GlobalTransactionMgrIface txnMgr = Mockito.mock(GlobalTransactionMgrIface.class);
        TransactionState txnState = Mockito.mock(TransactionState.class);
        LoadManager loadManager = Mockito.mock(LoadManager.class);
        Env currentEnv = createCurrentEnv(loadManager);
        StmtExecutor stmtExecutor = createStmtExecutor();

        try (MockedStatic<EnvFactory> envFactoryMock = Mockito.mockStatic(EnvFactory.class);
                MockedStatic<Env> envMock = Mockito.mockStatic(Env.class)) {
            prepareFactoryMocks(envFactoryMock, envMock, coordinator, txnMgr, txnState, currentEnv);
            ctx.setEnv(currentEnv);

            AtomicBoolean beforeExecRan = new AtomicBoolean(false);
            OlapInsertExecutor executor = createExecutorWithBeforeExecProbe(ctx, beforeExecRan);
            executor.txnId = 10006L;

            Assertions.assertDoesNotThrow(() -> executor.executeSingleInsert(stmtExecutor));

            // The retained terminal reason is fenced immediately after coordinator publication, before any
            // executor-specific setup can run or fail with a different error.
            Assertions.assertFalse(beforeExecRan.get(), "beforeExec must not run after a retained timeout");
            Assertions.assertEquals(MysqlStateType.ERR, ctx.getState().getStateType());
            Assertions.assertTrue(ctx.getState().getErrorMessage().contains("timeout before coordinator setup"));
            Mockito.verify(coordinator, Mockito.never()).exec();
            Mockito.verify(coordinator).close();
        }
    }

    @Test
    void testEmptyStreamInsertCommitsWithoutCoordinatorExecution() throws Exception {
        ConnectContext ctx = createExecutorContext();
        Coordinator coordinator = createCoordinator();
        GlobalTransactionMgrIface txnMgr = Mockito.mock(GlobalTransactionMgrIface.class);
        TransactionState txnState = Mockito.mock(TransactionState.class);
        LoadManager loadManager = Mockito.mock(LoadManager.class);
        Env currentEnv = createCurrentEnv(loadManager);
        StmtExecutor stmtExecutor = createStmtExecutor();
        List<TableStreamUpdateInfo> streamUpdateInfos = List.of(Mockito.mock(TableStreamUpdateInfo.class));

        try (MockedStatic<EnvFactory> envFactoryMock = Mockito.mockStatic(EnvFactory.class);
                MockedStatic<Env> envMock = Mockito.mockStatic(Env.class)) {
            prepareFactoryMocks(envFactoryMock, envMock, coordinator, txnMgr, txnState, currentEnv);
            ctx.setEnv(currentEnv);
            Mockito.when(txnMgr.commitAndPublishTransactionWithRetry(
                    Mockito.any(), Mockito.anyList(), Mockito.anyLong(), Mockito.anyList(), Mockito.anyLong(),
                    Mockito.isNull(), Mockito.eq(streamUpdateInfos))).thenReturn(true);

            OlapInsertExecutor executor = createExecutor(ctx, true);
            executor.txnId = 10005L;
            executor.setStreamUpdateInfos(streamUpdateInfos);
            executor.executeSingleInsert(stmtExecutor);

            Mockito.verify(coordinator, Mockito.never()).exec();
            Mockito.verify(txnMgr).commitAndPublishTransactionWithRetry(
                    Mockito.eq(executor.getDatabase()), Mockito.anyList(), Mockito.eq(10005L),
                    Mockito.argThat(List::isEmpty), Mockito.anyLong(), Mockito.isNull(),
                    Mockito.eq(streamUpdateInfos));
            Assertions.assertEquals(TransactionStatus.VISIBLE, executor.txnStatus);
            Assertions.assertEquals(0L, ctx.getReturnRows());
        }
    }

    @Test
    void testCancellationAfterLastStatusReadFencesBeforeCommit() throws Exception {
        ConnectContext ctx = createExecutorContext();
        Coordinator coordinator = createCoordinator();
        // execImpl() reads an OK status; the completion handoff then flips it before onComplete() commits,
        // exactly the window row-level UPDATE/DELETE/MERGE has no command-level listener for.
        AtomicBoolean cancelled = new AtomicBoolean(false);
        Mockito.when(coordinator.getExecStatus()).thenAnswer(invocation -> cancelled.get()
                ? new Status(TStatusCode.TIMEOUT, "timeout after last status read")
                : new Status(TStatusCode.OK, ""));
        GlobalTransactionMgrIface txnMgr = Mockito.mock(GlobalTransactionMgrIface.class);
        TransactionState txnState = Mockito.mock(TransactionState.class);
        LoadManager loadManager = Mockito.mock(LoadManager.class);
        Env currentEnv = createCurrentEnv(loadManager);
        StmtExecutor stmtExecutor = createStmtExecutor();

        try (MockedStatic<EnvFactory> envFactoryMock = Mockito.mockStatic(EnvFactory.class);
                MockedStatic<Env> envMock = Mockito.mockStatic(Env.class)) {
            prepareFactoryMocks(envFactoryMock, envMock, coordinator, txnMgr, txnState, currentEnv);
            ctx.setEnv(currentEnv);

            OlapInsertExecutor executor = createExecutor(ctx);
            executor.txnId = 10007L;
            executor.registerListener(new AbstractInsertExecutor.InsertExecutorListener() {
                @Override
                public void beforeComplete(AbstractInsertExecutor insertExecutor, StmtExecutor executor, long jobId) {
                    cancelled.set(true);
                }
            });

            Assertions.assertDoesNotThrow(() -> executor.executeSingleInsert(stmtExecutor));

            Assertions.assertEquals(MysqlStateType.ERR, ctx.getState().getStateType());
            Assertions.assertTrue(ctx.getState().getErrorMessage().contains("timeout after last status read"));
            Mockito.verify(txnMgr).abortTransaction(Mockito.eq(1L), Mockito.eq(10007L), Mockito.anyString());
        }
    }

    // Build a fresh context per case so insertResult and QueryState do not leak between tests.
    private ConnectContext createExecutorContext() {
        ConnectContext ctx = new ConnectContext();
        ctx.setThreadLocalInfo();
        ctx.setCurrentUserIdentity(UserIdentity.ROOT);
        ctx.setQueryId(new TUniqueId(1, 2));
        ctx.setStatementContext(new StatementContext(ctx, null));
        // Disable strict insert mode because this test intentionally keeps one filtered row.
        ctx.getSessionVariable().setEnableInsertStrict(false);
        ctx.getState().reset();
        ctx.resetReturnRows();
        return ctx;
    }

    // Prepare the mocked coordinator so the executor can run its completion logic without real execution.
    private Coordinator createCoordinator() throws Exception {
        Coordinator coordinator = Mockito.mock(Coordinator.class);
        // Return non-null query options because master registers the coordinator in QeProcessor.
        TQueryOptions queryOptions = new TQueryOptions();
        Mockito.when(coordinator.join(Mockito.anyInt())).thenReturn(true);
        Mockito.when(coordinator.isDone()).thenReturn(true);
        Mockito.when(coordinator.getExecStatus()).thenReturn(new Status(TStatusCode.OK, ""));
        Mockito.when(coordinator.getQueryOptions()).thenReturn(queryOptions);
        Mockito.when(coordinator.getCommitInfos()).thenReturn(Lists.newArrayList());
        Mockito.when(coordinator.getTrackingUrl()).thenReturn(null);
        Mockito.when(coordinator.getFirstErrorMsg()).thenReturn(null);
        Mockito.when(coordinator.getExecutionProfile()).thenReturn(Mockito.mock(ExecutionProfile.class));
        Mockito.when(coordinator.getLoadCounters()).thenReturn(ImmutableMap.of(
                "dpp.norm.ALL", "12",
                "dpp.abnorm.ALL", "1"));
        return coordinator;
    }

    // Use a mocked executor so executeSingleInsert can run the real control flow without a full query setup.
    private StmtExecutor createStmtExecutor() {
        StmtExecutor stmtExecutor = Mockito.mock(StmtExecutor.class);
        Mockito.when(stmtExecutor.getProfile()).thenReturn(Mockito.mock(Profile.class));
        Mockito.when(stmtExecutor.getSummaryProfile()).thenReturn(Mockito.mock(SummaryProfile.class));
        Mockito.when(stmtExecutor.getOriginStmtInString()).thenReturn("insert into test_tbl select 1");
        Mockito.when(stmtExecutor.getParsedStmt()).thenReturn(null);
        Mockito.when(stmtExecutor.isProfileSafeStmt()).thenReturn(false);
        return stmtExecutor;
    }

    // Provide the job-manager chain needed by master-side setTxnCallbackId().
    private Env createCurrentEnv(LoadManager loadManager) {
        Env currentEnv = Mockito.mock(Env.class);
        // Mock the internal catalog because ConnectContext.setEnv() resolves the default catalog on master.
        InternalCatalog internalCatalog = Mockito.mock(InternalCatalog.class);
        JobManager<?, ?> jobManager = Mockito.mock(JobManager.class);
        StreamingTaskManager streamingTaskManager = Mockito.mock(StreamingTaskManager.class);
        Mockito.when(currentEnv.getInternalCatalog()).thenReturn(internalCatalog);
        Mockito.when(internalCatalog.getName()).thenReturn("internal");
        Mockito.when(currentEnv.getLoadManager()).thenReturn(loadManager);
        Mockito.when(currentEnv.getJobManager()).thenReturn(jobManager);
        Mockito.when(jobManager.getStreamingTaskManager()).thenReturn(streamingTaskManager);
        Mockito.when(streamingTaskManager.getStreamingInsertTaskById(Mockito.anyLong())).thenReturn(null);
        return currentEnv;
    }

    // Create an executor with mocked table metadata because this test only validates timeout result handling.
    private OlapInsertExecutor createExecutor(ConnectContext ctx) {
        return createExecutor(ctx, false);
    }

    private OlapInsertExecutor createExecutor(ConnectContext ctx, boolean emptyInsert) {
        return createExecutor(ctx, emptyInsert, false);
    }

    private OlapInsertExecutor createExecutor(ConnectContext ctx, boolean emptyInsert, boolean needRegister) {
        Database database = Mockito.mock(Database.class);
        Mockito.when(database.getFullName()).thenReturn("test_db");
        Mockito.when(database.getId()).thenReturn(1L);

        // Mock OlapTable because the master-side executor now casts the target table to OlapTable.
        OlapTable table = Mockito.mock(OlapTable.class);
        Mockito.when(table.getDatabase()).thenReturn(database);
        Mockito.when(table.getName()).thenReturn("test_tbl");
        Mockito.when(table.getId()).thenReturn(2L);

        return new OlapInsertExecutor(ctx, table, "label_test", Mockito.mock(NereidsPlanner.class),
                Optional.empty(), emptyInsert, 0L, needRegister);
    }

    private OlapInsertExecutor createExecutorWithBeforeExecFailure(ConnectContext ctx) {
        Database database = Mockito.mock(Database.class);
        Mockito.when(database.getFullName()).thenReturn("test_db");
        Mockito.when(database.getId()).thenReturn(1L);

        OlapTable table = Mockito.mock(OlapTable.class);
        Mockito.when(table.getDatabase()).thenReturn(database);
        Mockito.when(table.getName()).thenReturn("test_tbl");
        Mockito.when(table.getId()).thenReturn(2L);

        return new OlapInsertExecutor(ctx, table, "label_test", Mockito.mock(NereidsPlanner.class),
                Optional.empty(), false, 0L) {
            @Override
            protected void beforeExec() {
                throw new RuntimeException("beforeExec failure");
            }
        };
    }

    private OlapInsertExecutor createExecutorWithBeforeExecProbe(ConnectContext ctx, AtomicBoolean beforeExecRan) {
        Database database = Mockito.mock(Database.class);
        Mockito.when(database.getFullName()).thenReturn("test_db");
        Mockito.when(database.getId()).thenReturn(1L);

        OlapTable table = Mockito.mock(OlapTable.class);
        Mockito.when(table.getDatabase()).thenReturn(database);
        Mockito.when(table.getName()).thenReturn("test_tbl");
        Mockito.when(table.getId()).thenReturn(2L);

        return new OlapInsertExecutor(ctx, table, "label_test", Mockito.mock(NereidsPlanner.class),
                Optional.empty(), false, 0L) {
            @Override
            protected void beforeExec() {
                beforeExecRan.set(true);
            }
        };
    }

    // Redirect coordinator creation and transaction access to mocks so the test stays deterministic.
    private void prepareFactoryMocks(MockedStatic<EnvFactory> envFactoryMock, MockedStatic<Env> envMock,
            Coordinator coordinator, GlobalTransactionMgrIface txnMgr, TransactionState txnState, Env currentEnv) {
        EnvFactory envFactory = Mockito.mock(EnvFactory.class);
        envFactoryMock.when(EnvFactory::getInstance).thenReturn(envFactory);
        Mockito.when(envFactory.createCoordinator(Mockito.any(), Mockito.any(), Mockito.any(), Mockito.anyLong()))
                .thenReturn(coordinator);

        envMock.when(Env::getCurrentGlobalTransactionMgr).thenReturn(txnMgr);
        envMock.when(Env::getCurrentEnv).thenReturn(currentEnv);
        Mockito.when(txnMgr.getTransactionState(Mockito.anyLong(), Mockito.anyLong())).thenReturn(txnState);
    }
}
