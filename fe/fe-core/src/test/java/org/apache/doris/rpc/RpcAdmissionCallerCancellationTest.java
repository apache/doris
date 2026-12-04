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

package org.apache.doris.rpc;

import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.FeConstants;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.connector.DefaultConnectorValidationContext;
import org.apache.doris.datasource.CatalogProperty;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.load.GroupCommitManager;
import org.apache.doris.nereids.load.NereidsStreamLoadPlanner;
import org.apache.doris.nereids.load.NereidsStreamLoadTask;
import org.apache.doris.nereids.rules.expression.rules.FoldConstantRuleOnBE;
import org.apache.doris.planner.GroupCommitPlanner;
import org.apache.doris.proto.InternalService;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.InsertStreamTxnExecutor;
import org.apache.doris.qe.SessionVariable;
import org.apache.doris.system.Backend;
import org.apache.doris.system.BeSelectionPolicy;
import org.apache.doris.system.SystemInfoService;
import org.apache.doris.thrift.TPipelineFragmentParams;
import org.apache.doris.thrift.TPipelineFragmentParamsList;
import org.apache.doris.thrift.TPipelineInstanceParams;
import org.apache.doris.thrift.TStreamLoadPutRequest;
import org.apache.doris.thrift.TTxnParams;
import org.apache.doris.thrift.TUniqueId;
import org.apache.doris.transaction.TransactionEntry;
import org.apache.doris.transaction.TxnWriteSchemaSnapshot;

import com.google.common.collect.ImmutableMap;
import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.MoreExecutors;
import com.google.common.util.concurrent.SettableFuture;
import com.google.protobuf.ByteString;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedConstruction;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;

class RpcAdmissionCallerCancellationTest {
    private final Backend backend = new Backend(42, "backend.example", 9050);
    private final BackendServiceProxy proxy = Mockito.mock(BackendServiceProxy.class);
    private final Env environment = Mockito.mock(Env.class);
    private ConnectContext context;
    private ConnectContext previousContext;
    private MockedStatic<Env> environments;
    private MockedStatic<BackendServiceProxy> proxies;

    @BeforeEach
    void setUp() throws Exception {
        backend.setAlive(true);
        backend.setBrpcPort(8060);
        SystemInfoService system = Mockito.mock(SystemInfoService.class);
        Mockito.when(system.getAllBackendByCurrentCluster(true)).thenReturn(new ArrayList<>(List.of(42L)));
        Mockito.when(system.getBackend(42L)).thenReturn(backend);
        Mockito.when(system.getBackendsByCurrentCluster()).thenReturn(ImmutableMap.of(42L, backend));
        Mockito.when(system.getAllBackendsByAllCluster()).thenReturn(ImmutableMap.of(42L, backend));
        Mockito.when(system.selectBackendIdsByPolicy(Mockito.any(BeSelectionPolicy.class),
                Mockito.eq(1), Mockito.anyList())).thenReturn(List.of(42L));
        environments = Mockito.mockStatic(Env.class);
        environments.when(Env::getCurrentSystemInfo).thenReturn(system);
        environments.when(Env::getCurrentEnv).thenReturn(environment);
        proxies = Mockito.mockStatic(BackendServiceProxy.class, Mockito.CALLS_REAL_METHODS);
        proxies.when(BackendServiceProxy::getInstance).thenReturn(proxy);
        previousContext = ConnectContext.get();
        context = new ConnectContext();
        context.setSessionVariable(new SessionVariable());
        context.setQueryId(new TUniqueId(1, 2));
        context.setThreadLocalInfo();
    }

    @AfterEach
    void tearDown() {
        ConnectContext.remove();
        if (previousContext != null) {
            previousContext.setThreadLocalInfo();
        }
        proxies.close();
        environments.close();
    }

    @Test
    void boundLocalFragmentsRetainTheKnownWorkerIdentity() throws Exception {
        BackendServiceProxy.BackendRpcTarget target = BackendServiceProxy.bindTarget(
                backend.getBrpcAddress(), InternalCatalog.INTERNAL_CATALOG_ID, backend.getId(), 0);
        target.prepare(ByteString.EMPTY, false);
        Mockito.verify(proxy).execPlanFragmentsAsync(backend.getBrpcAddress(), ByteString.EMPTY, false, 42, 0);
        var start = InternalService.PExecPlanFragmentStartRequest.getDefaultInstance();
        target.start(start);
        Mockito.verify(proxy).execPlanFragmentStartAsync(backend.getBrpcAddress(), start, 42, 0);
    }

    @Test
    void constantFoldingFallbackStopsPendingDispatch() throws Exception {
        DeferredCall<InternalService.PConstantExprResult> pending = new DeferredCall<>();
        Mockito.when(proxy.foldConstantExpr(Mockito.any(), Mockito.any())).thenReturn(pending);
        Map<?, ?> result = Deencapsulation.invoke(FoldConstantRuleOnBE.class, "evalOnBE",
                Map.of(), Map.of(), context);
        Assertions.assertTrue(result.isEmpty());
        pending.assertNoLateDispatch();
    }

    @Test
    void interruptedJdbcValidationStopsPendingDispatch() throws Exception {
        DeferredCall<InternalService.PJdbcTestConnectionResult> pending = new DeferredCall<>();
        Mockito.when(proxy.testJdbcConnection(Mockito.any(), Mockito.any())).thenReturn(pending);
        DefaultConnectorValidationContext validation = new DefaultConnectorValidationContext(
                1, Mockito.mock(CatalogProperty.class));
        validation.requestBeConnectivityTest(new byte[] {1}, 0, "SELECT 1");
        boolean previous = FeConstants.runningUnitTest;
        try {
            FeConstants.runningUnitTest = false;
            Assertions.assertThrows(DdlException.class, validation::executePendingBeTests);
        } finally {
            FeConstants.runningUnitTest = previous;
        }
        pending.assertNoLateDispatch();
    }

    @Test
    void interruptedGroupCommitStopsPendingDispatch() throws Exception {
        DeferredCall<InternalService.PGroupCommitInsertResponse> pending = new DeferredCall<>();
        Mockito.when(proxy.groupCommitInsert(Mockito.any(), Mockito.any())).thenReturn(pending);
        GroupCommitManager manager = Mockito.mock(GroupCommitManager.class);
        Mockito.when(environment.getGroupCommitManager()).thenReturn(manager);
        Mockito.when(manager.selectBackendForGroupCommit(Mockito.anyLong(), Mockito.eq(context))).thenReturn(backend);
        GroupCommitPlanner planner = Mockito.mock(GroupCommitPlanner.class, Mockito.CALLS_REAL_METHODS);
        Deencapsulation.setField(planner, "table", Mockito.mock(OlapTable.class));
        Deencapsulation.setField(planner, "loadId", new TUniqueId(1, 2));
        Deencapsulation.setField(planner, "execPlanFragmentParams",
                new TPipelineFragmentParamsList().setParamsList(List.of()));
        Assertions.assertThrows(InterruptedException.class,
                () -> planner.executeGroupCommitInsert(context, List.of()));
        pending.assertNoLateDispatch();
    }

    @Test
    void streamTransactionTimeoutStopsPendingFragmentDispatch() throws Exception {
        DeferredCall<InternalService.PExecPlanFragmentResult> pending = new DeferredCall<>();
        Mockito.when(proxy.execPlanFragmentsAsync(Mockito.any(),
                Mockito.any(TPipelineFragmentParamsList.class), Mockito.eq(false))).thenReturn(pending);
        TransactionEntry transaction = Mockito.mock(TransactionEntry.class);
        OlapTable table = Mockito.mock(OlapTable.class);
        Mockito.when(table.tryReadLock(1, TimeUnit.MINUTES)).thenReturn(true);
        Mockito.when(transaction.getTable()).thenReturn(table);
        Mockito.when(transaction.getDb()).thenReturn(Mockito.mock(Database.class));
        Mockito.when(transaction.getTxnConf()).thenReturn(new TTxnParams());
        TUniqueId loadId = new TUniqueId(1, 2);
        NereidsStreamLoadTask task = Mockito.mock(NereidsStreamLoadTask.class);
        Mockito.when(task.getId()).thenReturn(loadId);
        TxnWriteSchemaSnapshot schema = Mockito.mock(TxnWriteSchemaSnapshot.class);
        Mockito.when(schema.getIndexSchemaVersions()).thenReturn(Map.of());
        TPipelineFragmentParams params = new TPipelineFragmentParams().setLocalParams(List.of(
                new TPipelineInstanceParams().setFragmentInstanceId(loadId).setPerNodeScanRanges(Map.of())));
        try (MockedStatic<NereidsStreamLoadTask> tasks = Mockito.mockStatic(NereidsStreamLoadTask.class);
                MockedConstruction<NereidsStreamLoadPlanner> planners = Mockito.mockConstruction(
                        NereidsStreamLoadPlanner.class, (planner, construction) -> {
                            Mockito.when(planner.plan(loadId)).thenReturn(params);
                            Mockito.when(planner.getWriteSchemaSnapshot()).thenReturn(schema);
                        })) {
            TStreamLoadPutRequest request = new TStreamLoadPutRequest().setLoadId(loadId);
            tasks.when(() -> NereidsStreamLoadTask.fromTStreamLoadPutRequest(request)).thenReturn(task);
            Assertions.assertThrows(TimeoutException.class,
                    () -> new InsertStreamTxnExecutor(transaction).beginTransaction(request, Map.of()));
        }
        pending.assertNoLateDispatch();
    }

    private static final class DeferredCall<T> implements Future<T> {
        private final SettableFuture<Void> authority = SettableFuture.create();
        private final AtomicInteger dispatches = new AtomicInteger();
        private final AtomicInteger waits = new AtomicInteger();
        private final ListenableFuture<T> response = Futures.transform(authority, unused -> {
            dispatches.incrementAndGet();
            return null;
        }, MoreExecutors.directExecutor());

        @Override
        public T get() throws InterruptedException {
            // Interrupt the real caller's wait while its dispatch still awaits authority.
            waits.incrementAndGet();
            throw new InterruptedException("Caller stopped waiting");
        }

        @Override
        public T get(long timeout, TimeUnit unit) throws TimeoutException {
            waits.incrementAndGet();
            throw new TimeoutException("Caller deadline expired");
        }

        @Override
        public boolean cancel(boolean interrupt) {
            return response.cancel(interrupt);
        }

        @Override
        public boolean isDone() {
            return response.isDone();
        }

        @Override
        public boolean isCancelled() {
            return response.isCancelled();
        }

        private void assertNoLateDispatch() {
            Assertions.assertEquals(1, waits.get(), "The real caller must reach the controlled RPC wait");
            authority.set(null);
            Assertions.assertEquals(0, dispatches.get(), "Abandoned callers must stop executable continuations");
        }
    }
}
