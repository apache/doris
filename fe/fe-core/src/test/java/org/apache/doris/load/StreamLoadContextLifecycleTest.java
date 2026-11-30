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

package org.apache.doris.load;

import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.common.Config;
import org.apache.doris.common.FeConstants;
import org.apache.doris.common.UserException;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.load.NereidsStreamLoadPlanner;
import org.apache.doris.nereids.load.NereidsStreamLoadTask;
import org.apache.doris.qe.AutoCloseConnectContext;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.system.SystemInfoService;
import org.apache.doris.thrift.TPipelineFragmentParams;
import org.apache.doris.thrift.TQueryOptions;
import org.apache.doris.thrift.TStreamLoadPutRequest;
import org.apache.doris.thrift.TStreamLoadPutResult;
import org.apache.doris.thrift.TUniqueId;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedConstruction;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.concurrent.atomic.AtomicReference;

public class StreamLoadContextLifecycleTest {
    private boolean savedUnitTest;
    private MockedStatic<Env> environment;
    private MockedStatic<Config> config;

    @BeforeEach
    public void setUp() {
        savedUnitTest = FeConstants.runningUnitTest;
        FeConstants.runningUnitTest = true;
        environment = Mockito.mockStatic(Env.class);
        Env env = Mockito.mock(Env.class);
        InternalCatalog catalog = Mockito.mock(InternalCatalog.class);
        Mockito.when(catalog.getName()).thenReturn(InternalCatalog.INTERNAL_CATALOG_NAME);
        Mockito.when(env.getInternalCatalog()).thenReturn(catalog);
        environment.when(Env::getCurrentEnv).thenReturn(env);
        config = Mockito.mockStatic(Config.class);
        ConnectContext.remove();
    }

    @AfterEach
    public void tearDown() {
        ConnectContext.remove();
        config.close();
        environment.close();
        FeConstants.runningUnitTest = savedUnitTest;
    }

    private TStreamLoadPutRequest request() {
        return new TStreamLoadPutRequest().setUser("loader").setUserIp("192.0.2.7").setLoadId(new TUniqueId(1, 2));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void planningScopeReleasesContextOnSuccessAndFailure(boolean fail) throws Exception {
        AtomicReference<ConnectContext> planned = new AtomicReference<>();
        StatementContext statement = Mockito.mock(StatementContext.class);
        RuntimeException failure = new RuntimeException("planning failed");
        try {
            try (StreamLoadHandler handler = new StreamLoadHandler(request(), null, new TStreamLoadPutResult())) {
                planned.set(handler.ensurePlanningContext());
                Assertions.assertSame(planned.get(), ConnectContext.get());
                planned.get().setStatementContext(statement);
                if (fail) {
                    throw failure;
                }
            }
        } catch (RuntimeException caught) {
            Assertions.assertSame(failure, caught);
        }
        Assertions.assertNull(ConnectContext.get());
        Assertions.assertTrue(planned.get().isClosingOrClosed());
        Mockito.verify(statement).close();
    }

    @Test
    public void requestInitializationFailureClosesTheOwnedContext() {
        TStreamLoadPutRequest request = Mockito.spy(request());
        RuntimeException failure = new IllegalStateException("request initialization failed");
        AtomicReference<ConnectContext> initializing = new AtomicReference<>();
        Mockito.doAnswer(invocation -> {
            initializing.set(ConnectContext.get());
            throw failure;
        }).when(request).getBackendId();

        try (StreamLoadHandler handler = new StreamLoadHandler(request, null, new TStreamLoadPutResult())) {
            Assertions.assertSame(failure,
                    Assertions.assertThrows(RuntimeException.class, handler::ensurePlanningContext));
        }
        Assertions.assertNotNull(initializing.get());
        Assertions.assertTrue(initializing.get().isClosingOrClosed());
        Assertions.assertNull(ConnectContext.get());
    }

    @Test
    public void borrowedMysqlLoadContextRemainsOpen() throws Exception {
        try (AutoCloseConnectContext caller = new AutoCloseConnectContext()) {
            try (StreamLoadHandler handler = new StreamLoadHandler(request(), null, new TStreamLoadPutResult())) {
                Assertions.assertSame(caller.connectContext, handler.ensurePlanningContext());
                Assertions.assertSame(caller.connectContext, ConnectContext.get());
            }
            Assertions.assertSame(caller.connectContext, ConnectContext.get());
            Assertions.assertFalse(caller.connectContext.isClosingOrClosed());
        }
    }

    @Test
    public void cloudInitializationFailureReleasesItsContext() {
        config.when(Config::isCloudMode).thenReturn(true);
        SystemInfoService systemInfo = Mockito.mock(SystemInfoService.class);
        environment.when(Env::getCurrentSystemInfo).thenReturn(systemInfo);
        TStreamLoadPutRequest request = request().setToken("test-token").setBackendId(99L);
        AtomicReference<ConnectContext> created = new AtomicReference<>();
        Mockito.when(systemInfo.getBackend(99L)).thenAnswer(call -> {
            created.set(ConnectContext.get());
            Assertions.assertEquals(request.getUserIp(), created.get().getRemoteIP());
            return null;
        });
        UserException failure = Assertions.assertThrows(UserException.class, () -> {
            try (StreamLoadHandler handler = new StreamLoadHandler(request, null, new TStreamLoadPutResult())) {
                handler.ensurePlanningContext();
            }
        });
        Assertions.assertNull(ConnectContext.get());
        Assertions.assertTrue(failure.getMessage().contains("Backend 99 does not exist"));
        Assertions.assertNotNull(created.get());
        Assertions.assertTrue(created.get().isClosingOrClosed());
    }

    @ParameterizedTest
    @CsvSource({"false,false", "false,true", "true,false", "true,true"})
    public void cloudPlannerBorrowsHandlerContext(boolean borrowed, boolean fail) throws Exception {
        config.when(Config::isCloudMode).thenReturn(true);
        ConnectContext caller = borrowed ? new ConnectContext() : null;
        if (caller != null) {
            caller.setCloudCluster("previous-cluster");
            caller.setThreadLocalInfo();
        }
        // User-less internal loads do not need to resolve a login identity.
        TStreamLoadPutRequest request = request().setUser("").setCloudCluster("load-cluster");
        OlapTable table = Mockito.mock(OlapTable.class);
        Mockito.when(table.tryReadLock(Mockito.anyLong(), Mockito.any())).thenReturn(true);
        NereidsStreamLoadTask task = Mockito.mock(NereidsStreamLoadTask.class);
        Mockito.when(task.getGroupCommit()).thenReturn("sync_mode");
        AtomicReference<ConnectContext> planningContext = new AtomicReference<>();
        UserException failure = new UserException("planning failed");
        try (MockedStatic<NereidsStreamLoadTask> tasks = Mockito.mockStatic(NereidsStreamLoadTask.class);
                MockedConstruction<NereidsStreamLoadPlanner> planners = Mockito.mockConstruction(
                        NereidsStreamLoadPlanner.class, (planner, construction) ->
                                Mockito.when(planner.plan(Mockito.any(), Mockito.anyInt())).thenAnswer(call -> {
                                    planningContext.set(ConnectContext.get());
                                    if (fail) {
                                        throw failure;
                                    }
                                    return new TPipelineFragmentParams().setQueryOptions(new TQueryOptions());
                                }))) {
            tasks.when(() -> NereidsStreamLoadTask.fromTStreamLoadPutRequest(request)).thenReturn(task);
            try (StreamLoadHandler handler = new StreamLoadHandler(request, null, null)) {
                if (fail) {
                    Assertions.assertSame(failure,
                            Assertions.assertThrows(UserException.class, () -> handler.generatePlan(table)));
                } else {
                    handler.generatePlan(table);
                    Assertions.assertEquals(1, handler.getFragmentParams().size());
                }
                Assertions.assertSame(planningContext.get(), handler.ensurePlanningContext());
                Assertions.assertEquals("load-cluster", planningContext.get().getCloudCluster());
                Assertions.assertFalse(planningContext.get().isClosingOrClosed());
            }
            Assertions.assertSame(caller, ConnectContext.get());
            Assertions.assertEquals(!borrowed, planningContext.get().isClosingOrClosed());
            Mockito.verify(table).readUnlock();
        } finally {
            if (caller != null) {
                caller.cleanup();
            }
        }
    }
}
