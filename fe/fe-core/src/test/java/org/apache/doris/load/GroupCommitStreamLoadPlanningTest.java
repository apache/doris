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

import org.apache.doris.analysis.UserIdentity;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.TableIf.TableType;
import org.apache.doris.catalog.TableProperty;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.MetaNotFoundException;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.mysql.privilege.AccessControllerManager;
import org.apache.doris.mysql.privilege.Auth;
import org.apache.doris.mysql.privilege.PrivPredicate;
import org.apache.doris.nereids.load.NereidsStreamLoadPlanner;
import org.apache.doris.nereids.load.NereidsStreamLoadTask;
import org.apache.doris.qe.MasterOpExecutor;
import org.apache.doris.service.FrontendServiceImpl;
import org.apache.doris.system.Frontend;
import org.apache.doris.thrift.TGroupCommitInfo;
import org.apache.doris.thrift.TMasterOpRequest;
import org.apache.doris.thrift.TMasterOpResult;
import org.apache.doris.thrift.TPipelineFragmentParams;
import org.apache.doris.thrift.TQueryOptions;
import org.apache.doris.thrift.TStatusCode;
import org.apache.doris.thrift.TStreamLoadPutRequest;
import org.apache.doris.thrift.TStreamLoadPutResult;

import org.apache.commons.lang3.function.FailableRunnable;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.InOrder;
import org.mockito.MockedConstruction;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

public class GroupCommitStreamLoadPlanningTest {
    @Test
    public void testJournalSyncChecksTableOnlyWhenRequested() throws Exception {
        Env env = Mockito.mock(Env.class);
        Mockito.when(env.isMaster()).thenReturn(true);
        Mockito.when(env.checkFeExist("follower", 9010)).thenReturn(Mockito.mock(Frontend.class));
        Mockito.when(env.getMaxJournalId()).thenReturn(200L);
        TGroupCommitInfo info = new TGroupCommitInfo().setTableName("tbl");
        TMasterOpRequest request = new TMasterOpRequest().setClientNodeHost("follower").setClientNodePort(9010)
                .setDb("db").setSyncJournalOnly(true).setGroupCommitInfo(info);
        FrontendServiceImpl service = Mockito.mock(FrontendServiceImpl.class, Mockito.CALLS_REAL_METHODS);
        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class)) {
            mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
            Assertions.assertEquals(200L, service.forward(request).getMaxJournalId());
            info.setCheckTableBlocked(false);
            Assertions.assertEquals(200L, service.forward(request).getMaxJournalId());
            info.setCheckTableBlocked(true);
            info.unsetTableName();
            TMasterOpResult missingName = service.forward(request);
            Assertions.assertEquals(TStatusCode.ANALYSIS_ERROR.getValue(), missingName.getStatusCode());
            Assertions.assertEquals(200L, missingName.getMaxJournalId());
            Mockito.verify(env, Mockito.never()).getInternalCatalog();
        }
    }

    @Test
    public void testMasterChecksTableBeforeReturningGlobalJournalId() throws Exception {
        Env env = Mockito.mock(Env.class);
        Mockito.when(env.isMaster()).thenReturn(true);
        Mockito.when(env.checkFeExist("follower", 9010)).thenReturn(Mockito.mock(Frontend.class));
        InternalCatalog catalog = Mockito.mock(InternalCatalog.class);
        Database db = Mockito.mock(Database.class);
        OlapTable table = Mockito.mock(OlapTable.class);
        Mockito.when(env.getInternalCatalog()).thenReturn(catalog);
        Mockito.when(catalog.getDbNullable("db")).thenReturn(db);
        Mockito.when(db.getTableOrMetaException("tbl", TableType.OLAP)).thenReturn(table);
        Mockito.when(table.getId()).thenReturn(42L);
        GroupCommitManager manager = Mockito.mock(GroupCommitManager.class);
        Mockito.when(env.getGroupCommitManager()).thenReturn(manager);
        Mockito.when(manager.isBlock(42L)).thenReturn(true, false);
        Mockito.when(env.getMaxJournalId()).thenReturn(200L);
        Mockito.when(table.getState()).thenReturn(OlapTable.OlapTableState.ROLLUP);
        TMasterOpRequest request = new TMasterOpRequest().setClientNodeHost("follower").setClientNodePort(9010)
                .setDb("db").setSyncJournalOnly(true)
                .setGroupCommitInfo(new TGroupCommitInfo().setTableName("tbl").setCheckTableBlocked(true));
        FrontendServiceImpl service = Mockito.mock(FrontendServiceImpl.class, Mockito.CALLS_REAL_METHODS);
        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class)) {
            mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
            TMasterOpResult blocked = service.forward(request);
            Assertions.assertEquals(TStatusCode.ANALYSIS_ERROR.getValue(), blocked.getStatusCode());
            Assertions.assertTrue(blocked.getErrMessage().contains("insert table 42 is blocked on schema change"));
            Assertions.assertEquals(200L, blocked.getMaxJournalId());
            TMasterOpResult accepted = service.forward(request);
            Assertions.assertTrue(accepted.isSetStatusCode());
            Assertions.assertEquals(TStatusCode.OK.getValue(), accepted.getStatusCode());
            Assertions.assertEquals(200L, accepted.getMaxJournalId());
            table.isDropped = true;
            Assertions.assertEquals(TStatusCode.NOT_FOUND.getValue(), service.forward(request).getStatusCode());
            table.isDropped = false;
            Mockito.when(db.getTableOrMetaException("tbl", TableType.OLAP))
                    .thenThrow(new MetaNotFoundException("unknown table"));
            TMasterOpResult missing = service.forward(request);
            Assertions.assertEquals(TStatusCode.NOT_FOUND.getValue(), missing.getStatusCode());
            Assertions.assertEquals(200L, missing.getMaxJournalId());
            Mockito.verify(table, Mockito.never()).tryReadLock(Mockito.anyLong(), Mockito.any());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void testFollowerUsesReplayedLoadPrivilegeBeforeReportingTableStatus(boolean granted) throws Exception {
        Env env = Mockito.mock(Env.class);
        InternalCatalog catalog = Mockito.mock(InternalCatalog.class);
        Mockito.when(env.getInternalCatalog()).thenReturn(catalog);
        Auth auth = Mockito.mock(Auth.class);
        AccessControllerManager access = Mockito.mock(AccessControllerManager.class);
        Mockito.when(env.isMaster()).thenReturn(false);
        Mockito.when(env.getAuth()).thenReturn(auth);
        Mockito.when(env.getAccessManager()).thenReturn(access);
        UserIdentity user = UserIdentity.createAnalyzedUserIdentWithIp("loader", "%");
        Mockito.doAnswer(invocation -> {
            List<UserIdentity> users = invocation.getArgument(3);
            users.add(user);
            return null;
        }).when(auth).checkPlainPassword(Mockito.eq("loader"), Mockito.eq("client"), Mockito.eq("pwd"),
                Mockito.anyList());
        TStreamLoadPutRequest request = new TStreamLoadPutRequest().setUser("loader").setUserIp("client")
                .setPasswd("pwd").setDb("db").setTbl("tbl").setGroupCommitMode("sync_mode");
        FrontendServiceImpl service = Mockito.mock(FrontendServiceImpl.class, Mockito.CALLS_REAL_METHODS);
        AtomicBoolean hasLoadPrivilege = new AtomicBoolean(!granted);
        Mockito.when(access.checkTblPriv(user, InternalCatalog.INTERNAL_CATALOG_NAME, "db", "tbl", PrivPredicate.LOAD))
                .thenAnswer(invocation -> hasLoadPrivilege.get());
        TMasterOpResult missing = new TMasterOpResult().setStatusCode(TStatusCode.NOT_FOUND.getValue())
                .setErrMessage("unknown table");
        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class);
                MockedConstruction<MasterOpExecutor> executors = Mockito.mockConstruction(MasterOpExecutor.class,
                        (executor, context) -> Mockito.when(
                                executor.syncJournalAndGetGroupCommitTableStatus("db", "tbl", 5000))
                                .thenAnswer(invocation -> {
                                    hasLoadPrivilege.set(granted);
                                    return missing;
                                }))) {
            mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
            TStreamLoadPutResult result = service.streamLoadPut(request);
            Assertions.assertEquals(granted ? TStatusCode.NOT_FOUND : TStatusCode.ANALYSIS_ERROR,
                    result.getStatus().getStatusCode());
            Assertions.assertEquals(granted, result.getStatus().getErrorMsgs().get(0).contains("unknown table"));
            Assertions.assertEquals(1, executors.constructed().size());
            Mockito.verify(catalog, Mockito.never()).getDbNullable("db");
        }
    }

    @ParameterizedTest
    @EnumSource(OlapTable.OlapTableState.class)
    public void testGroupCommitPlanningWithTableReadLock(OlapTable.OlapTableState state) throws Exception {
        Env env = Mockito.mock(Env.class);
        InternalCatalog catalog = Mockito.mock(InternalCatalog.class);
        Database db = Mockito.mock(Database.class);
        OlapTable table = Mockito.mock(OlapTable.class);
        Mockito.when(env.getInternalCatalog()).thenReturn(catalog);
        TStreamLoadPutRequest request = new TStreamLoadPutRequest().setDb("db").setTbl("tbl")
                .setGroupCommitMode("async_mode");
        TStreamLoadPutResult result = new TStreamLoadPutResult();
        StreamLoadHandler handler = Mockito.spy(new StreamLoadHandler(request, null, result));
        Mockito.doNothing().when(handler).setCloudCluster();
        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class)) {
            mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
            Mockito.when(catalog.getDbNullable("db")).thenReturn(db);
            Mockito.when(db.getTableOrMetaException("tbl", TableType.OLAP)).thenReturn(table);
            Mockito.when(table.getId()).thenReturn(42L);
            Mockito.when(table.getState()).thenReturn(state);
            Mockito.when(table.tryReadLock(Mockito.anyLong(), Mockito.eq(TimeUnit.MILLISECONDS))).thenReturn(true);
            Mockito.when(table.getBaseSchemaVersion()).thenReturn(8);
            Mockito.when(table.getTableProperty()).thenReturn(Mockito.mock(TableProperty.class));
            Mockito.when(table.getTableProperty().getUseSchemaLightChange()).thenReturn(true);
            GroupCommitManager manager = Mockito.mock(GroupCommitManager.class);
            Mockito.when(env.getGroupCommitManager()).thenReturn(manager);
            withMockedStreamLoadPlanner(table, request, handler::generatePlan);
            InOrder order = Mockito.inOrder(catalog, db, table);
            order.verify(catalog).getDbNullable("db");
            order.verify(db).getTableOrMetaException("tbl", TableType.OLAP);
            order.verify(table).tryReadLock(Mockito.anyLong(), Mockito.eq(TimeUnit.MILLISECONDS));
            Mockito.verify(table).readUnlock();
            Assertions.assertEquals(42L, result.getTableId());
            Assertions.assertEquals(8, result.getBaseSchemaVersion());
        }
    }

    @Test
    public void testNonMasterPlannerReturnsJournalSyncErrorBeforeCatalogLookup() throws Exception {
        Env env = Mockito.mock(Env.class);
        InternalCatalog catalog = Mockito.mock(InternalCatalog.class);
        Mockito.when(env.getInternalCatalog()).thenReturn(catalog);
        TStreamLoadPutRequest request = new TStreamLoadPutRequest().setDb("db").setTbl("tbl")
                .setUser("").setToken("test-token").setGroupCommitMode("sync_mode");
        FrontendServiceImpl service = Mockito.mock(FrontendServiceImpl.class, Mockito.CALLS_REAL_METHODS);
        Mockito.doReturn(true).when(service).checkToken("test-token");
        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class);
                MockedConstruction<MasterOpExecutor> validators = Mockito.mockConstruction(MasterOpExecutor.class,
                        (validator, context) -> Mockito.doThrow(new DdlException("planner has not replayed the ALTER"))
                                .when(validator).syncJournalAndGetGroupCommitTableStatus("db", "tbl", 5000))) {
            mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
            TStreamLoadPutResult result = service.streamLoadPut(request);
            Assertions.assertEquals(TStatusCode.ANALYSIS_ERROR, result.getStatus().getStatusCode());
            Assertions.assertTrue(result.getStatus().getErrorMsgs().get(0)
                    .contains("planner has not replayed the ALTER"));
            Assertions.assertFalse(result.isSetPipelineParams());
            Assertions.assertEquals(1, validators.constructed().size());
            Mockito.verify(catalog, Mockito.never()).getDbNullable("db");
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void testGroupCommitUnknownDatabasePreservesAnalysisError(boolean planOnMaster) throws Exception {
        Env env = Mockito.mock(Env.class);
        InternalCatalog catalog = Mockito.mock(InternalCatalog.class);
        Mockito.when(env.getInternalCatalog()).thenReturn(catalog);
        Mockito.when(env.isMaster()).thenReturn(true);
        Mockito.when(env.checkFeExist("follower", 9010)).thenReturn(Mockito.mock(Frontend.class));
        Mockito.when(env.getMaxJournalId()).thenReturn(200L);
        Mockito.when(catalog.getDbNullable("db")).thenReturn(null);
        FrontendServiceImpl service = Mockito.spy(new FrontendServiceImpl(null));
        Mockito.doReturn(true).when(service).checkToken("valid");
        Mockito.doReturn(false).when(service).checkToken("invalid");
        TStreamLoadPutRequest request = new TStreamLoadPutRequest().setDb("db").setTbl("tbl")
                .setUser("").setToken("invalid").setGroupCommitMode("async_mode");
        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class)) {
            mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
            TMasterOpRequest blockCheck = new TMasterOpRequest().setClientNodeHost("follower").setClientNodePort(9010)
                    .setDb(request.getDb()).setSyncJournalOnly(true)
                    .setGroupCommitInfo(new TGroupCommitInfo().setTableName(request.getTbl())
                            .setCheckTableBlocked(true));
            TMasterOpResult masterResult = service.forward(blockCheck);
            Assertions.assertEquals(200L, masterResult.getMaxJournalId());
            Mockito.when(env.isMaster()).thenReturn(planOnMaster);
            try (MockedConstruction<MasterOpExecutor> executors = Mockito.mockConstruction(MasterOpExecutor.class,
                    (executor, context) -> Mockito.when(
                            executor.syncJournalAndGetGroupCommitTableStatus("db", "tbl", 5000))
                            .thenReturn(masterResult))) {
                TStreamLoadPutResult denied = service.streamLoadPut(request);
                Assertions.assertEquals(TStatusCode.ANALYSIS_ERROR, denied.getStatus().getStatusCode());
                Assertions.assertTrue(denied.getStatus().getErrorMsgs().get(0).contains("Invalid token"));
                Assertions.assertTrue(executors.constructed().isEmpty());

                request.setToken("valid");
                TStreamLoadPutResult missingDb = service.streamLoadPut(request);
                Assertions.assertEquals(planOnMaster ? 0 : 1, executors.constructed().size());
                if (!planOnMaster) {
                    Mockito.verify(executors.constructed().get(0))
                            .syncJournalAndGetGroupCommitTableStatus("db", "tbl", 5000);
                }
                Assertions.assertEquals(TStatusCode.ANALYSIS_ERROR, missingDb.getStatus().getStatusCode());
                Assertions.assertTrue(missingDb.getStatus().getErrorMsgs().get(0).contains("unknown database"));
            }
        }
    }

    private void withMockedStreamLoadPlanner(OlapTable table, TStreamLoadPutRequest request,
            FailableRunnable<Exception> action) throws Exception {
        NereidsStreamLoadTask task = Mockito.mock(NereidsStreamLoadTask.class);
        Mockito.when(task.getGroupCommit()).thenReturn("sync_mode");
        Mockito.doReturn(false).when(table).getEnableUniqueKeyMergeOnWrite();
        TPipelineFragmentParams plan = new TPipelineFragmentParams();
        plan.setQueryOptions(new TQueryOptions());
        try (MockedStatic<NereidsStreamLoadTask> tasks = Mockito.mockStatic(NereidsStreamLoadTask.class);
                MockedConstruction<NereidsStreamLoadPlanner> planners = Mockito.mockConstruction(
                        NereidsStreamLoadPlanner.class, (planner, context) ->
                                Mockito.when(planner.plan(Mockito.any(), Mockito.anyInt())).thenReturn(plan))) {
            tasks.when(() -> NereidsStreamLoadTask.fromTStreamLoadPutRequest(request)).thenReturn(task);
            action.run();
        }
    }
}
