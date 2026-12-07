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

package org.apache.doris.insertoverwrite;

import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.stream.OlapTableStream;
import org.apache.doris.catalog.stream.OlapTableStream.PartitionStreamState;
import org.apache.doris.catalog.stream.OlapTableStreamUpdate;
import org.apache.doris.catalog.stream.OlapTableStreamUpdate.PartitionUpdate;
import org.apache.doris.catalog.stream.TableStreamUpdateInfo;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.FeConstants;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.insertoverwrite.InsertOverwriteLog.InsertOverwriteOpType;
import org.apache.doris.persist.EditLog;
import org.apache.doris.persist.gson.GsonUtils;
import org.apache.doris.service.ExecuteEnv;
import org.apache.doris.service.FrontendServiceImpl;
import org.apache.doris.thrift.TReplacePartitionRequest;
import org.apache.doris.thrift.TReplacePartitionResult;
import org.apache.doris.thrift.TStatusCode;
import org.apache.doris.transaction.DatabaseTransactionMgr;
import org.apache.doris.transaction.GlobalTransactionMgrIface;
import org.apache.doris.transaction.TransactionIdGenerator;
import org.apache.doris.transaction.TransactionState;
import org.apache.doris.transaction.TransactionStatus;
import org.apache.doris.utframe.TestWithFeService;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

class InsertOverwriteRecoveryTest extends TestWithFeService {
    private OlapTable source;

    @Override
    protected void runBeforeAll() throws Exception {
        FeConstants.runningUnitTest = true;
        createDatabase("overwrite_recovery");
        source = create("source");
    }

    private OlapTable create(String name) throws Exception {
        createTable("CREATE TABLE overwrite_recovery." + name + " (id INT, dt DATE NOT NULL) "
                + "DUPLICATE KEY(id) AUTO PARTITION BY RANGE (date_trunc(dt, 'day')) "
                + "(PARTITION p1 VALUES [('2024-01-01'), ('2024-01-02')), "
                + "PARTITION p2 VALUES [('2024-01-02'), ('2024-01-03'))) "
                + "DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES(\"replication_num\"=\"1\")");
        return (OlapTable) Env.getCurrentInternalCatalog().getDbOrAnalysisException("overwrite_recovery")
                .getTableOrAnalysisException(name);
    }

    private List<Long> replace(OlapTable table, long group) throws Exception {
        FrontendServiceImpl service = new FrontendServiceImpl(ExecuteEnv.getInstance());
        List<Long> replacements = new ArrayList<>();
        // Separate RPCs produce separate child tasks that must recover in one swap.
        for (String name : List.of("p1", "p2")) {
            TReplacePartitionResult result = service.replacePartition(new TReplacePartitionRequest()
                    .setDbId(table.getDatabase().getId()).setTableId(table.getId()).setOverwriteGroupId(group)
                    .setPartitionIds(List.of(table.getPartition(name).getId())));
            Assertions.assertEquals(TStatusCode.OK, result.getStatus().getStatusCode(), result.toString());
            replacements.add(result.getPartitions().get(0).getId());
        }
        return replacements;
    }

    private InsertOverwriteManager checkpoint(InsertOverwriteManager manager) throws Exception {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        manager.write(new DataOutputStream(bytes));
        return InsertOverwriteManager.read(new DataInputStream(new ByteArrayInputStream(bytes.toByteArray())));
    }

    private Map<Long, InsertOverwriteTask> tasks(InsertOverwriteManager manager) {
        return Deencapsulation.getField(manager, "tasks");
    }

    private InsertOverwriteManager replayTasks(List<InsertOverwriteLog> records) {
        InsertOverwriteManager restored = new InsertOverwriteManager();
        records.forEach(restored::replayInsertOverwriteLog);
        return restored;
    }

    private TransactionState transaction(OlapTable table, long txnId, OlapTableStream stream) {
        TransactionState txn = new TransactionState(table.getDatabase().getId(), List.of(table.getId()), txnId,
                "overwrite_recovery_" + txnId, null, TransactionState.LoadJobSourceType.FRONTEND,
                new TransactionState.TxnCoordinator(TransactionState.TxnSourceType.FE, 0,
                        "127.0.0.1", System.currentTimeMillis()), -1, 60_000);
        txn.setStreamUpdateInfos(List.of(new TableStreamUpdateInfo(table.getDatabase().getId(), stream.getId(),
                new OlapTableStreamUpdate(Map.of(source.getPartition("p1").getId(),
                        new PartitionUpdate(100L, PartitionStreamState.initial().atOffset(200L)))))));
        txn.setCommitTime(System.currentTimeMillis());
        return txn;
    }

    @ParameterizedTest
    @EnumSource(value = TransactionStatus.class, names = {"PREPARE", "ABORTED", "COMMITTED", "VISIBLE"})
    void takeoverFollowsDurableCommitAfterJournalReplayAndCheckpoint(TransactionStatus status) throws Exception {
        for (boolean fromCheckpoint : List.of(false, true)) {
            OlapTable table = create("state_" + status.name().toLowerCase() + "_" + fromCheckpoint);
            long dbId = table.getDatabase().getId();
            List<Long> originals = List.of(table.getPartition("p1").getId(), table.getPartition("p2").getId());
            Env env = Mockito.spy(Env.getCurrentEnv());
            EditLog editLog = Mockito.spy(env.getEditLog());
            Mockito.doReturn(editLog).when(env).getEditLog();
            List<InsertOverwriteLog> records = new ArrayList<>();
            Mockito.doAnswer(invocation -> {
                // Copy at the journal call: later COMMIT flags must not mutate earlier ADD records.
                records.add(GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(
                        invocation.getArgument(0, InsertOverwriteLog.class)), InsertOverwriteLog.class));
                return invocation.callRealMethod();
            }).when(editLog).logInsertOverwrite(Mockito.any(InsertOverwriteLog.class));
            InsertOverwriteManager manager = new InsertOverwriteManager();
            Mockito.doReturn(manager).when(env).getInsertOverwriteManager();
            AtomicInteger swaps = new AtomicInteger();
            Mockito.doAnswer(invocation -> {
                swaps.incrementAndGet();
                return invocation.callRealMethod();
            }).when(env).replaceTempPartition(Mockito.any(), Mockito.eq(table), Mockito.any());
            try (MockedStatic<Env> mocked = Mockito.mockStatic(Env.class, Mockito.CALLS_REAL_METHODS)) {
                mocked.when(Env::getCurrentEnv).thenReturn(env);
                long group = manager.registerTaskGroup(table.getId());
                List<Long> replacements = replace(table, group);
                long txnId = env.getNextId();
                manager.prepareTaskGroupRecovery(group, txnId, table, true);
                Assertions.assertEquals(2, tasks(manager).size());
                Assertions.assertEquals(2, records.stream().filter(record -> record.getOpType() == InsertOverwriteOpType.ADD
                        && record.getTask().getRecoveryPartitionPairs() != null).count());
                InsertOverwriteManager restored = fromCheckpoint ? checkpoint(manager) : replayTasks(records);
                Mockito.doReturn(restored).when(env).getInsertOverwriteManager();
                OlapTableStream stream = new OlapTableStream(env.getNextId(), "stream_" + table.getName(), source);
                ((Database) table.getDatabase()).registerTable(stream);
                stream.unprotectedUpdateStreamUpdate(new OlapTableStreamUpdate(Map.of(source.getPartition("p1").getId(),
                        new PartitionUpdate(null, PartitionStreamState.initial().atOffset(100L)))), 1L);
                TransactionState txn = transaction(table, txnId, stream);
                DatabaseTransactionMgr dbMgr = new DatabaseTransactionMgr(table.getDatabase().getId(), env,
                        new TransactionIdGenerator());
                GlobalTransactionMgrIface globalMgr = Mockito.spy(Env.getCurrentGlobalTransactionMgr());
                Mockito.doAnswer(invocation -> Deencapsulation.invoke(dbMgr, "getTransactionState", txnId))
                        .when(globalMgr).getTransactionState(dbId, txnId);
                mocked.when(Env::getCurrentGlobalTransactionMgr).thenReturn(globalMgr);
                boolean committed = status == TransactionStatus.COMMITTED || status == TransactionStatus.VISIBLE;
                if (committed) {
                    txn.setTransactionStatus(TransactionStatus.COMMITTED);
                    dbMgr.replayUpsertTransactionState(txn);
                }
                if (status != TransactionStatus.COMMITTED) {
                    txn.setTransactionStatus(status);
                    dbMgr.replayUpsertTransactionState(txn);
                }
                if (status == TransactionStatus.VISIBLE) {
                    // The durable overwrite decision must outlive transaction history.
                    Deencapsulation.invoke(dbMgr, "cleanLabel", txn.getLabel(), true);
                    Assertions.assertNull(Deencapsulation.invoke(dbMgr, "getTransactionState", txnId));
                }
                if (fromCheckpoint) {
                    restored = checkpoint(restored);
                    Mockito.doReturn(restored).when(env).getInsertOverwriteManager();
                }
                restored.allTaskFail();
                Assertions.assertEquals(committed ? replacements : originals,
                        List.of(table.getPartition("p1").getId(), table.getPartition("p2").getId()));
                Assertions.assertEquals(committed ? 200L : 100L, stream.getPartitionState(source.getPartition("p1").getId()).getOffset());
                Assertions.assertEquals(committed ? 1 : 0, swaps.get());
                Assertions.assertTrue(table.getTempPartitions().isEmpty());
                Assertions.assertTrue(tasks(restored).isEmpty());
                Assertions.assertNull(restored.getLock(group));
                restored.allTaskFail();
                Assertions.assertEquals(committed ? 1 : 0, swaps.get());
            }
        }
    }

    @Test
    void takeoverDoesNotRepeatSwapAfterOnlySomeTaskDropsWereJournaled() throws Exception {
        OlapTable table = create("partial_task_drop");
        Env env = Mockito.spy(Env.getCurrentEnv());
        InsertOverwriteManager manager = new InsertOverwriteManager();
        Mockito.doReturn(manager).when(env).getInsertOverwriteManager();
        try (MockedStatic<Env> mocked = Mockito.mockStatic(Env.class, Mockito.CALLS_REAL_METHODS)) {
            mocked.when(Env::getCurrentEnv).thenReturn(env);
            long group = manager.registerTaskGroup(table.getId());
            List<Long> replacements = replace(table, group);
            manager.prepareTaskGroupRecovery(group, env.getNextId(), table, true);
            tasks(manager).values().forEach(InsertOverwriteTask::setRecoveryCommitted);
            manager.replacePartitionsOfTaskGroup(group, table, true);
            manager.taskSuccess(tasks(manager).keySet().iterator().next());
            InsertOverwriteManager restored = checkpoint(manager);
            Mockito.doReturn(restored).when(env).getInsertOverwriteManager();
            Mockito.clearInvocations(env);
            restored.allTaskFail();
            Assertions.assertEquals(replacements,
                    List.of(table.getPartition("p1").getId(), table.getPartition("p2").getId()));
            Assertions.assertTrue(tasks(restored).isEmpty());
            Mockito.verify(env, Mockito.never()).replaceTempPartition(Mockito.any(), Mockito.eq(table), Mockito.any());
        }
    }

    @Test
    void replacementNamesFitThePartitionNameLimit() {
        List<String> names = InsertOverwriteUtil.generateTempPartitionNames(Long.MAX_VALUE,
                List.of(Long.MAX_VALUE, Long.MAX_VALUE - 1));
        Assertions.assertNotEquals(names.get(0), names.get(1));
        Assertions.assertTrue(names.stream().allMatch(name -> name.length() <= 50));
    }

    @Test
    void failedRecoveryRetainsCommittedTargetsUntilRetry() throws Exception {
        OlapTable table = create("retry_recovery");
        long dbId = table.getDatabase().getId();
        Env env = Mockito.spy(Env.getCurrentEnv());
        InsertOverwriteManager manager = new InsertOverwriteManager();
        Mockito.doReturn(manager).when(env).getInsertOverwriteManager();
        try (MockedStatic<Env> mocked = Mockito.mockStatic(Env.class, Mockito.CALLS_REAL_METHODS)) {
            mocked.when(Env::getCurrentEnv).thenReturn(env);
            long group = manager.registerTaskGroup(table.getId());
            List<Long> replacements = replace(table, group);
            long txnId = env.getNextId();
            manager.prepareTaskGroupRecovery(group, txnId, table, true);
            // Model a live failure just after COMMIT persistence, before the catalog callback.
            TransactionState txn = new TransactionState();
            txn.setTransactionStatus(TransactionStatus.COMMITTED);
            GlobalTransactionMgrIface globalMgr = Mockito.spy(Env.getCurrentGlobalTransactionMgr());
            Mockito.doReturn(txn).when(globalMgr).getTransactionState(dbId, txnId);
            mocked.when(Env::getCurrentGlobalTransactionMgr).thenReturn(globalMgr);
            Mockito.doThrow(new DdlException("injected swap failure")).when(env)
                    .replaceTempPartition(Mockito.any(), Mockito.eq(table), Mockito.any());
            manager.taskGroupFail(group);
            Assertions.assertNull(manager.getLock(group));
            Assertions.assertEquals(2, table.getTempPartitions().getAllPartitions().size());
            Assertions.assertEquals(2, tasks(manager).size());
            Assertions.assertTrue(tasks(manager).values().stream().allMatch(InsertOverwriteTask::isCancel));
            Assertions.assertTrue(tasks(manager).values().stream().allMatch(InsertOverwriteTask::isRecoveryCommitted));
            // Reuse this RPC thread for another overwrite while committed replacements remain.
            // Creation fails because the retained temporary range overlaps. Its rollback must
            // not delete the committed task's partition by reusing that task's temporary name.
            long laterGroup = manager.registerTaskGroup(table.getId());
            TReplacePartitionResult laterResult = new FrontendServiceImpl(ExecuteEnv.getInstance()).replacePartition(
                    new TReplacePartitionRequest().setDbId(dbId).setTableId(table.getId())
                            .setOverwriteGroupId(laterGroup).setPartitionIds(List.of(table.getPartition("p1").getId())));
            Assertions.assertEquals(TStatusCode.RUNTIME_ERROR, laterResult.getStatus().getStatusCode());
            manager.taskGroupFail(laterGroup);
            Assertions.assertEquals(2, tasks(manager).size());
            Assertions.assertEquals(2, table.getTempPartitions().getAllPartitions().size());
            for (long replacement : replacements) {
                Assertions.assertNotNull(table.getTempPartitions().getPartition(replacement));
            }
            Mockito.doReturn(null).when(globalMgr).getTransactionState(dbId, txnId);
            InsertOverwriteManager restored = checkpoint(manager);
            Mockito.doReturn(restored).when(env).getInsertOverwriteManager();
            Mockito.doCallRealMethod().when(env)
                    .replaceTempPartition(Mockito.any(), Mockito.eq(table), Mockito.any());
            restored.runAfterCatalogReady();
            Assertions.assertEquals(replacements,
                    List.of(table.getPartition("p1").getId(), table.getPartition("p2").getId()));
            Assertions.assertTrue(tasks(restored).isEmpty());
        }
    }
}
