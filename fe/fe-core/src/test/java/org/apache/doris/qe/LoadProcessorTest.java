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

import org.apache.doris.catalog.Env;
import org.apache.doris.common.Status;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.load.loadv2.LoadManager;
import org.apache.doris.load.loadv2.ProgressManager;
import org.apache.doris.nereids.trees.plans.distribute.PipelineDistributedPlan;
import org.apache.doris.nereids.trees.plans.distribute.worker.BackendWorker;
import org.apache.doris.nereids.trees.plans.distribute.worker.job.UnassignedJob;
import org.apache.doris.planner.PlanFragment;
import org.apache.doris.planner.PlanFragmentId;
import org.apache.doris.qe.runtime.ChildrenRuntimeTasks;
import org.apache.doris.qe.runtime.LoadProcessor;
import org.apache.doris.qe.runtime.MultiFragmentsPipelineTask;
import org.apache.doris.qe.runtime.PipelineExecutionTask;
import org.apache.doris.qe.runtime.SingleFragmentPipelineTask;
import org.apache.doris.rpc.BackendServiceProxy;
import org.apache.doris.system.Backend;
import org.apache.doris.thrift.TErrorTabletInfo;
import org.apache.doris.thrift.TIcebergCommitData;
import org.apache.doris.thrift.TNetworkAddress;
import org.apache.doris.thrift.TQueryOptions;
import org.apache.doris.thrift.TReportExecStatusParams;
import org.apache.doris.thrift.TStatus;
import org.apache.doris.thrift.TStatusCode;
import org.apache.doris.thrift.TUniqueId;
import org.apache.doris.transaction.GlobalExternalTransactionInfoMgr;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentMatchers;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

class LoadProcessorTest {
    private static final long BACKEND_ID = 10001L;

    @Test
    void errorReportPublishesDiagnosticsBeforeJoinUnblocks() throws Exception {
        CountDownLatch waiterFinished = new CountDownLatch(1);
        Fixture fixture = createFixture(waiterFinished, 0);

        String expectedUrl = "http://127.0.0.1:8040/api/_load_error_log?file=__shard_1/error_log_insert_stmt_1";
        String expectedFirstError = "column_name[id], null value for not null column, type=INT. Src line: ";
        Map<String, String> expectedCounters = new LinkedHashMap<>();
        expectedCounters.put("dpp.norm.ALL", "10");
        expectedCounters.put("dpp.abnorm.ALL", "51");
        TErrorTabletInfo errorTabletInfo = new TErrorTabletInfo().setTabletId(9001L).setMsg("bad row");

        TReportExecStatusParams params = new TReportExecStatusParams()
                .setQueryId(fixture.queryId)
                .setFragmentId(0)
                .setBackendId(BACKEND_ID)
                .setDone(true)
                .setStatus(new TStatus(TStatusCode.DATA_QUALITY_ERROR)
                        .setErrorMsgs(Collections.singletonList("Encountered unqualified data")))
                .setTrackingUrl(expectedUrl)
                .setFirstErrorMsg(expectedFirstError)
                .setLoadCounters(expectedCounters)
                .setErrorTabletInfos(Collections.singletonList(errorTabletInfo));

        AtomicReference<Status> observedStatus = new AtomicReference<>();
        AtomicReference<String> observedUrl = new AtomicReference<>();
        AtomicReference<String> observedFirstError = new AtomicReference<>();
        AtomicReference<Map<String, String>> observedCounters = new AtomicReference<>();
        AtomicReference<List<TErrorTabletInfo>> observedErrorTablets = new AtomicReference<>();

        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            Future<Boolean> joinFuture = executor.submit(() -> {
                boolean joined = fixture.loadProcessor.join(5);
                // Snapshot LoadContext before releasing the report thread from cancelInternal(),
                // and read status afterward because updateStatusIfOk() holds coordinatorContext's monitor.
                observedUrl.set(fixture.loadProcessor.loadContext.getTrackingUrl());
                observedFirstError.set(fixture.loadProcessor.loadContext.getFirstErrorMsg());
                observedCounters.set(fixture.loadProcessor.loadContext.getLoadCounters());
                observedErrorTablets.set(new ArrayList<>(fixture.loadProcessor.loadContext.getErrorTabletInfos()));
                waiterFinished.countDown();
                observedStatus.set(fixture.coordinatorContext.readCloneStatus());
                return joined;
            });

            fixture.loadProcessor.updateFragmentExecStatus(params);

            Assertions.assertTrue(joinFuture.get(5, TimeUnit.SECONDS));
            Assertions.assertEquals(TStatusCode.DATA_QUALITY_ERROR, observedStatus.get().getErrorCode());
            Assertions.assertEquals(expectedUrl, observedUrl.get());
            Assertions.assertEquals(expectedFirstError, observedFirstError.get());
            Assertions.assertEquals("51", observedCounters.get().get("dpp.abnorm.ALL"));
            Assertions.assertEquals(1, observedErrorTablets.get().size());
            Assertions.assertEquals(9001L, observedErrorTablets.get().get(0).getTabletId());
        } finally {
            waiterFinished.countDown();
            executor.shutdownNow();
        }
    }

    @Test
    void multiFragmentErrorReportPublishesDiagnosticsAndNeverUnblocksWithOkStatus() throws Exception {
        CountDownLatch waiterFinished = new CountDownLatch(1);
        Fixture fixture = createFixture(waiterFinished, 0, 1);

        String expectedUrl = "http://127.0.0.1:8040/api/_load_error_log?file=__shard_2/error_log_insert_stmt_2";
        String expectedFirstError = "no partition for this tuple";

        TReportExecStatusParams okScanReport = new TReportExecStatusParams()
                .setQueryId(fixture.queryId)
                .setFragmentId(1)
                .setBackendId(BACKEND_ID)
                .setDone(true)
                .setStatus(new TStatus(TStatusCode.OK));

        TReportExecStatusParams failedSinkReport = new TReportExecStatusParams()
                .setQueryId(fixture.queryId)
                .setFragmentId(0)
                .setBackendId(BACKEND_ID)
                .setDone(true)
                .setStatus(new TStatus(TStatusCode.DATA_QUALITY_ERROR)
                        .setErrorMsgs(Collections.singletonList("Encountered unqualified data")))
                .setTrackingUrl(expectedUrl)
                .setFirstErrorMsg(expectedFirstError);

        AtomicBoolean statusUpdatedBeforeLatchDone = new AtomicBoolean(false);
        Mockito.doAnswer(invocation -> {
            Assertions.assertFalse(fixture.loadProcessor.isDone(),
                    "Completion latch must still be closed before status is published");
            statusUpdatedBeforeLatchDone.set(true);
            return invocation.callRealMethod();
        }).when(fixture.coordinatorContext).updateStatusIfOk(ArgumentMatchers.any(Status.class));

        AtomicReference<Status> observedStatus = new AtomicReference<>();
        AtomicReference<String> observedUrl = new AtomicReference<>();
        AtomicReference<String> observedFirstError = new AtomicReference<>();

        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            Future<Boolean> joinFuture = executor.submit(() -> {
                boolean joined = fixture.loadProcessor.join(5);
                observedUrl.set(fixture.loadProcessor.loadContext.getTrackingUrl());
                observedFirstError.set(fixture.loadProcessor.loadContext.getFirstErrorMsg());
                waiterFinished.countDown();
                observedStatus.set(fixture.coordinatorContext.readCloneStatus());
                return joined;
            });

            fixture.loadProcessor.updateFragmentExecStatus(okScanReport);
            Assertions.assertFalse(fixture.loadProcessor.isDone());

            fixture.loadProcessor.updateFragmentExecStatus(failedSinkReport);

            Assertions.assertTrue(joinFuture.get(5, TimeUnit.SECONDS));
            Assertions.assertTrue(statusUpdatedBeforeLatchDone.get());
            Assertions.assertEquals(TStatusCode.DATA_QUALITY_ERROR, observedStatus.get().getErrorCode());
            Assertions.assertEquals(expectedUrl, observedUrl.get());
            Assertions.assertEquals(expectedFirstError, observedFirstError.get());
        } finally {
            waiterFinished.countDown();
            executor.shutdownNow();
        }
    }

    @Test
    void errorReportStillCancelsCoordinatorWhenAcceptanceThrows() {
        Fixture fixture = createFixture(null, 0);
        Env mockEnv = Mockito.mock(Env.class);
        GlobalExternalTransactionInfoMgr txnMgr = Mockito.mock(GlobalExternalTransactionInfoMgr.class);
        Mockito.when(mockEnv.getGlobalExternalTransactionInfoMgr()).thenReturn(txnMgr);
        Mockito.when(txnMgr.getTxnById(ArgumentMatchers.anyLong()))
                .thenThrow(new IllegalStateException("injected acceptance failure"));

        TReportExecStatusParams params = new TReportExecStatusParams()
                .setQueryId(fixture.queryId)
                .setFragmentId(0)
                .setBackendId(BACKEND_ID)
                .setDone(true)
                .setStatus(new TStatus(TStatusCode.DATA_QUALITY_ERROR)
                        .setErrorMsgs(Collections.singletonList("Encountered unqualified data")))
                .setIcebergCommitDatas(Collections.singletonList(new TIcebergCommitData()));

        try (MockedStatic<Env> env = Mockito.mockStatic(Env.class)) {
            env.when(Env::getCurrentEnv).thenReturn(mockEnv);
            Assertions.assertThrows(IllegalStateException.class,
                    () -> fixture.loadProcessor.updateFragmentExecStatus(params));
        }

        Assertions.assertEquals(TStatusCode.DATA_QUALITY_ERROR,
                fixture.coordinatorContext.readCloneStatus().getErrorCode());
        Assertions.assertTrue(fixture.loadProcessor.isDone());
        Assertions.assertFalse(fixture.fragmentTasks.get(0).isDone());
    }

    @Test
    void okFinalReportPublishesLoadContextBeforeJoinUnblocks() throws Exception {
        Fixture fixture = createFixture(null, 0);

        String expectedUrl = "http://127.0.0.1:8040/api/_load_error_log?file=__shard_3/error_log_insert_stmt_3";
        String expectedFirstError = "column_name[id], null value for not null column";
        Map<String, String> expectedCounters = Collections.singletonMap("dpp.abnorm.ALL", "32");

        TReportExecStatusParams params = new TReportExecStatusParams()
                .setQueryId(fixture.queryId)
                .setFragmentId(0)
                .setBackendId(BACKEND_ID)
                .setDone(true)
                .setStatus(new TStatus(TStatusCode.OK))
                .setTrackingUrl(expectedUrl)
                .setFirstErrorMsg(expectedFirstError)
                .setLoadCounters(expectedCounters);

        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            Future<Boolean> joinFuture = executor.submit(() -> fixture.loadProcessor.join(5));
            fixture.loadProcessor.updateFragmentExecStatus(params);

            Assertions.assertTrue(joinFuture.get(5, TimeUnit.SECONDS));
            Assertions.assertTrue(fixture.coordinatorContext.readCloneStatus().ok());
            Assertions.assertEquals(expectedUrl, fixture.loadProcessor.loadContext.getTrackingUrl());
            Assertions.assertEquals(expectedFirstError, fixture.loadProcessor.loadContext.getFirstErrorMsg());
            Assertions.assertEquals("32", fixture.loadProcessor.loadContext.getLoadCounters().get("dpp.abnorm.ALL"));
        } finally {
            executor.shutdownNow();
        }
    }

    private static Fixture createFixture(CountDownLatch pauseCancelUntilWaiterReads, int... fragmentIds) {
        TUniqueId queryId = new TUniqueId(100L, 200L);
        Coordinator coordinator = Mockito.mock(Coordinator.class);
        CoordinatorContext coordinatorContext = Mockito.mock(CoordinatorContext.class, Mockito.CALLS_REAL_METHODS);

        PlanFragment topFragment = Mockito.mock(PlanFragment.class);
        Mockito.when(topFragment.getFragmentId()).thenReturn(new PlanFragmentId(fragmentIds[0]));
        UnassignedJob topFragmentJob = Mockito.mock(UnassignedJob.class);
        Mockito.when(topFragmentJob.getFragment()).thenReturn(topFragment);
        PipelineDistributedPlan topDistributedPlan = Mockito.mock(PipelineDistributedPlan.class);
        Mockito.when(topDistributedPlan.getFragmentJob()).thenReturn(topFragmentJob);

        Deencapsulation.setField(coordinatorContext, "coordinator", coordinator);
        Deencapsulation.setField(coordinatorContext, "queryId", queryId);
        Deencapsulation.setField(coordinatorContext, "queryOptions", new TQueryOptions());
        Deencapsulation.setField(coordinatorContext, "topDistributedPlan", topDistributedPlan);
        Deencapsulation.setField(coordinatorContext, "status", new Status());
        Deencapsulation.setField(coordinatorContext, "timeoutDeadline",
                (Supplier<Long>) () -> System.currentTimeMillis() + 60_000L);
        Deencapsulation.setField(coordinatorContext, "instanceIds",
                (Supplier<Set<TUniqueId>>) Collections::emptySet);
        Deencapsulation.setField(coordinatorContext, "backends",
                (Supplier<Map<TNetworkAddress, Long>>) () -> Collections.singletonMap(
                        new TNetworkAddress("127.0.0.1", 9060), BACKEND_ID));
        Deencapsulation.setField(coordinatorContext, "scanRangeNum", (Supplier<Integer>) () -> 1);

        Env mockEnv = Mockito.mock(Env.class);
        Mockito.when(mockEnv.getLoadManager()).thenReturn(Mockito.mock(LoadManager.class));
        Mockito.when(mockEnv.getProgressManager()).thenReturn(Mockito.mock(ProgressManager.class));

        LoadProcessor loadProcessor;
        try (MockedStatic<Env> env = Mockito.mockStatic(Env.class)) {
            env.when(Env::getCurrentEnv).thenReturn(mockEnv);
            loadProcessor = new LoadProcessor(coordinatorContext, -1L);
        }
        coordinatorContext.setJobProcessor(loadProcessor);

        Mockito.doAnswer(invocation -> {
            Status reason = invocation.getArgument(0);
            loadProcessor.cancel(reason);
            if (pauseCancelUntilWaiterReads != null) {
                // Hold the report thread right after latch.countDownToZero() so the waiter thread
                // wakes up from join() and reads LoadContext before updateFragmentExecStatus continues.
                Assertions.assertTrue(pauseCancelUntilWaiterReads.await(5, TimeUnit.SECONDS),
                        "Timed out waiting for join() thread to observe LoadContext after cancel");
            }
            return null;
        }).when(coordinator).cancelInternal(ArgumentMatchers.any(Status.class));

        Backend backend = new Backend(BACKEND_ID, "127.0.0.1", 9050);
        BackendWorker worker = Mockito.mock(BackendWorker.class);
        Mockito.when(worker.id()).thenReturn(BACKEND_ID);

        Map<Integer, SingleFragmentPipelineTask> fragmentTasks = new LinkedHashMap<>();
        for (int fragmentId : fragmentIds) {
            fragmentTasks.put(fragmentId, new SingleFragmentPipelineTask(
                    backend, fragmentId, Collections.singleton(new TUniqueId(100L, 200L + fragmentId))));
        }

        MultiFragmentsPipelineTask multiTask = Mockito.mock(MultiFragmentsPipelineTask.class);
        Mockito.when(multiTask.getBackend()).thenReturn(backend);
        Mockito.when(multiTask.getChildrenTasks()).thenReturn(fragmentTasks);
        Deencapsulation.setField(multiTask, "childrenTasks", new ChildrenRuntimeTasks<>(fragmentTasks));

        PipelineExecutionTask executionTask = new PipelineExecutionTask(
                coordinatorContext,
                Mockito.mock(BackendServiceProxy.class),
                Collections.singletonMap(worker, multiTask));
        loadProcessor.setPipelineExecutionTask(executionTask);

        return new Fixture(queryId, coordinatorContext, loadProcessor, fragmentTasks);
    }

    private static final class Fixture {
        final TUniqueId queryId;
        final CoordinatorContext coordinatorContext;
        final LoadProcessor loadProcessor;
        final Map<Integer, SingleFragmentPipelineTask> fragmentTasks;

        Fixture(TUniqueId queryId, CoordinatorContext coordinatorContext, LoadProcessor loadProcessor,
                Map<Integer, SingleFragmentPipelineTask> fragmentTasks) {
            this.queryId = queryId;
            this.coordinatorContext = coordinatorContext;
            this.loadProcessor = loadProcessor;
            this.fragmentTasks = fragmentTasks;
        }
    }
}
