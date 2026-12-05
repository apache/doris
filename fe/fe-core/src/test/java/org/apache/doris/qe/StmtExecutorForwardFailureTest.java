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

import org.apache.doris.analysis.StatementBase;
import org.apache.doris.catalog.Env;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.nereids.glue.LogicalPlanAdapter;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.spm.BaselinePlan;
import org.apache.doris.nereids.spm.BaselineStatus;
import org.apache.doris.nereids.spm.SPMPlanner;
import org.apache.doris.nereids.spm.SPMUtils;
import org.apache.doris.nereids.spm.manager.BaselineManager;
import org.apache.doris.nereids.spm.manager.BaselineManagerTestAccess;
import org.apache.doris.nereids.spm.manager.BaselineTestDoubles;
import org.apache.doris.nereids.trees.plans.commands.SetOptionsCommand;
import org.apache.doris.utframe.TestWithFeService;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.MockedConstruction;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.nio.ByteBuffer;
import java.util.Map;

public class StmtExecutorForwardFailureTest extends TestWithFeService {
    @Test
    public void testFailedForwardDoesNotModifyReadOnlyVariable() throws Exception {
        String originalVersionComment = GlobalVariable.versionComment;
        String sql = "set global version_comment = 'rejected_forward'";
        StatementBase statement = new NereidsParser().parseSQL(sql).get(0);
        statement.setOrigStmt(new OriginStatement(sql, 0));
        StmtExecutor executor = new StmtExecutor(connectContext, statement);
        SetOptionsCommand command = (SetOptionsCommand) ((LogicalPlanAdapter) statement).getLogicalPlan();
        DdlException rejected = Assertions.assertThrows(DdlException.class,
                () -> command.run(connectContext, executor));
        Assertions.assertTrue(rejected.getMessage().contains("read only"));
        ByteBuffer errorPacket = ByteBuffer.wrap(new byte[] {(byte) 0xff, 1, 2});

        try (MockedConstruction<MasterOpExecutor> masters = Mockito.mockConstruction(MasterOpExecutor.class,
                (master, construction) -> {
                    Mockito.when(master.getProxyStatus()).thenReturn(QueryState.MysqlStateType.ERR.name());
                    Mockito.when(master.getErrMsg()).thenReturn(rejected.getMessage());
                    Mockito.when(master.getOutputPacket()).thenReturn(errorPacket);
                })) {
            Deencapsulation.invoke(executor, "forwardToMaster");

            Assertions.assertEquals(1, masters.constructed().size());
            Assertions.assertEquals(originalVersionComment, GlobalVariable.versionComment);
            Assertions.assertEquals(QueryState.MysqlStateType.ERR.name(), executor.getProxyStatus());
            Assertions.assertEquals(rejected.getMessage(), executor.getProxyErrMsg());
            Assertions.assertSame(errorPacket, executor.getOutputPacket());
        } finally {
            GlobalVariable.versionComment = originalVersionComment;
        }
    }

    @Test
    public void testSuccessfulForwardUpdatesSessionVariable() throws Exception {
        int originalTimeout = connectContext.getSessionVariable().getQueryTimeoutS();
        String sql = "set global query_timeout = 123";
        StatementBase statement = new NereidsParser().parseSQL(sql).get(0);
        statement.setOrigStmt(new OriginStatement(sql, 0));
        StmtExecutor executor = new StmtExecutor(connectContext, statement);

        try (MockedConstruction<MasterOpExecutor> masters = Mockito.mockConstruction(MasterOpExecutor.class,
                (master, construction) -> Mockito.when(master.getProxyStatus())
                        .thenReturn(QueryState.MysqlStateType.OK.name()))) {
            Deencapsulation.invoke(executor, "forwardToMaster");

            Assertions.assertEquals(1, masters.constructed().size());
            Assertions.assertEquals(123, connectContext.getSessionVariable().getQueryTimeoutS());
            Assertions.assertEquals(QueryState.MysqlStateType.OK.name(), executor.getProxyStatus());
        } finally {
            connectContext.getSessionVariable().setQueryTimeoutS(originalTimeout);
        }
    }

    @Test
    public void testEofForwardedCreateConfirmsWarmFollower() throws Exception {
        String sql = "CREATE GLOBAL BASELINE PLAN 'SELECT 1'";
        StatementBase statement = new NereidsParser().parseSQL(sql).get(0);
        statement.setOrigStmt(new OriginStatement(sql, 0));
        StmtExecutor executor = new StmtExecutor(connectContext, statement);
        BaselineTestDoubles.TestBaselineStore store = new BaselineTestDoubles.TestBaselineStore();
        BaselineManager follower = new BaselineManager(store,
                new BaselineTestDoubles.TestClusterGateway(), System::currentTimeMillis);
        BaselineManagerTestAccess.clear(follower);
        BaselinePlan old = new BaselinePlan();
        old.setId(1L);
        old.setBindSql("SELECT 2");
        old.setPlanSql("SELECT 2");
        old.setBindSqlDigest("select-two");
        old.setBindSqlHash(SPMUtils.hashOf("select-two"));
        old.setStatus(BaselineStatus.ENABLED);
        BaselinePlan created = new BaselinePlan();
        created.setId(2L);
        created.setBindSql("SELECT 1");
        created.setPlanSql("SELECT 1");
        String[] identities = SPMPlanner.canonicalForwardedCreateIdentities(connectContext, "SELECT 1", "SELECT 1");
        created.setBindSqlDigest(identities[0]);
        created.setBindSqlHash(SPMUtils.hashOf(identities[0]));
        created.setPlanSqlDigest(identities[1]);
        created.setSchemaFingerprint(identities[2]);
        created.setStatus(BaselineStatus.ENABLED);
        store.snapshotReader = () -> Map.of(1L, old);
        follower.applyRefreshedBaselines(Map.of(1L, old));
        Assertions.assertNotNull(follower.getBaseline(1L));
        Assertions.assertNull(follower.getBaseline(2L));
        store.snapshotReader = () -> Map.of(1L, old, 2L, created);
        try (MockedStatic<BaselineManager> managers = Mockito.mockStatic(BaselineManager.class, Mockito.CALLS_REAL_METHODS);
                MockedConstruction<MasterOpExecutor> masters = Mockito.mockConstruction(MasterOpExecutor.class,
                        (master, construction) -> {
                            Mockito.when(master.getProxyStatus()).thenReturn(QueryState.MysqlStateType.EOF.name());
                            Mockito.when(master.getStatusCode()).thenReturn(1105);
                        })) {
            managers.when(BaselineManager::getInstance).thenReturn(follower);
            Deencapsulation.invoke(executor, "forwardToMaster");
            Assertions.assertEquals(1, masters.constructed().size());
            Assertions.assertNotNull(follower.getBaseline(2L),
                    "a successful result-set CREATE must confirm the new row on a warm follower");
        } finally {
            BaselineManagerTestAccess.clear(follower);
        }
    }

    @Test
    public void testSuccessfulForwardedCreateDoesNotStopBatch() throws Exception {
        Env follower = Mockito.spy(Env.getCurrentEnv());
        Mockito.doReturn(false).when(follower).isMaster();
        BaselineManager manager = Mockito.mock(BaselineManager.class);
        int original = connectContext.getSessionVariable().getQueryTimeoutS();
        boolean originalCache = connectContext.getSessionVariable().enableSqlCache;
        connectContext.getSessionVariable().enableSqlCache = false;
        try (MockedStatic<Env> env = Mockito.mockStatic(Env.class, Mockito.CALLS_REAL_METHODS);
                MockedStatic<BaselineManager> managers = Mockito.mockStatic(
                        BaselineManager.class, Mockito.CALLS_REAL_METHODS);
                MockedConstruction<MasterOpExecutor> masters = Mockito.mockConstruction(MasterOpExecutor.class,
                        (master, construction) -> {
                            Mockito.when(master.getProxyStatus()).thenReturn(QueryState.MysqlStateType.EOF.name());
                            Mockito.when(master.getStatusCode()).thenReturn(1105);
                        })) {
            env.when(Env::getCurrentEnv).thenReturn(follower);
            managers.when(BaselineManager::getInstance).thenReturn(manager);
            new MysqlConnectProcessor(connectContext).executeQuery(
                    "CREATE GLOBAL BASELINE PLAN 'SELECT 1'; SET query_timeout=4321");
            Assertions.assertEquals(1, masters.constructed().size());
            Assertions.assertEquals(4321, connectContext.getSessionVariable().getQueryTimeoutS());
        } finally {
            connectContext.getSessionVariable().setQueryTimeoutS(original);
            connectContext.getSessionVariable().enableSqlCache = originalCache;
        }
    }

}
