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

package org.apache.doris.mysql.protocol;

import org.apache.doris.analysis.UserIdentity;
import org.apache.doris.catalog.Env;
import org.apache.doris.common.Config;
import org.apache.doris.common.FeConstants;
import org.apache.doris.common.cache.NereidsSqlCacheManager;
import org.apache.doris.mysql.DummyMysqlChannel;
import org.apache.doris.mysql.privilege.Auth;
import org.apache.doris.nereids.trees.plans.commands.PrepareCommand;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.PreparedStatementContext;
import org.apache.doris.thrift.TUniqueId;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

/**
 * The workload_group field on ConnectContext, which is written into the audit_log, is resolved before any command that
 * may emit an audit log is dispatched, so a statement that fails before Coordinator.exec() is audited with it too.
 * AuditLogWorkloadGroupTest covers the kernel.
 */
public class MysqlConnectProcessorWorkloadGroupTest {
    private static final String SESSION_WORKLOAD_GROUP = "wg_session";

    // MysqlCommand code constants (see MysqlCommand.java).
    private static final byte COM_QUERY_CODE = 3;
    private static final byte COM_FIELD_LIST_CODE = 4;
    private static final byte COM_STMT_PREPARE_CODE = 22;
    private static final byte COM_STMT_EXECUTE_CODE = 23;

    private boolean savedRunningUnitTest;
    private boolean savedEnableWorkloadGroup;

    @BeforeEach
    public void setUp() {
        savedRunningUnitTest = FeConstants.runningUnitTest;
        FeConstants.runningUnitTest = true;
        savedEnableWorkloadGroup = Config.enable_workload_group;
        Config.enable_workload_group = true;
    }

    @AfterEach
    public void tearDown() {
        Config.enable_workload_group = savedEnableWorkloadGroup;
        FeConstants.runningUnitTest = savedRunningUnitTest;
        ConnectContext.remove();
    }

    @Test
    public void testMysqlDispatchResolvesBeforeComQuery() throws Exception {
        verifyDispatchResolvesForCommand(
                buildPacketWithCode(COM_QUERY_CODE, "select 1".getBytes(StandardCharsets.UTF_8)));
    }

    @Test
    public void testMysqlDispatchResolvesBeforeComStmtPrepare() throws Exception {
        verifyDispatchResolvesForCommand(
                buildPacketWithCode(COM_STMT_PREPARE_CODE, "select 1".getBytes(StandardCharsets.UTF_8)));
    }

    @Test
    public void testMysqlDispatchResolvesBeforeComStmtExecute() throws Exception {
        // COM_STMT_EXECUTE payload: stmtId(4) + flags(1) + iteration_count(4). We just
        // need valid bytes; the processor returns early because no prepared stmt exists,
        // which is fine — we only care that resolveWorkloadGroupName() ran first.
        verifyDispatchResolvesForCommand(buildPacketWithCode(COM_STMT_EXECUTE_CODE, new byte[4 + 1 + 4]));
    }

    @Test
    public void testMysqlDispatchResolvesBeforeComFieldList() throws Exception {
        verifyDispatchResolvesForCommand(
                buildPacketWithCode(COM_FIELD_LIST_CODE, "t\0".getBytes(StandardCharsets.UTF_8)));
    }

    private void verifyDispatchResolvesForCommand(ByteBuffer packet) throws Exception {
        ConnectContext ctx = new ConnectContext(new MysqlProtocolAdapter(new DummyMysqlChannel()));
        ctx.setCurrentUserIdentity(UserIdentity.ROOT);
        ctx.getSessionVariable().setWorkloadGroup(SESSION_WORKLOAD_GROUP);
        ctx.setThreadLocalInfo();
        ctx.setWorkloadGroupName("stale");
        RecordingMysqlProcessor processor = new RecordingMysqlProcessor(ctx);
        // inject packet into the private packetBuf field
        Field packetBuf = MysqlConnectProcessor.class.getDeclaredField("packetBuf");
        packetBuf.setAccessible(true);
        packetBuf.set(processor, packet);

        Method dispatch = MysqlConnectProcessor.class.getDeclaredMethod("dispatch");
        dispatch.setAccessible(true);

        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class, Mockito.CALLS_REAL_METHODS)) {
            Env env = Mockito.mock(Env.class);
            Mockito.when(env.getSqlCacheManager()).thenReturn(new NereidsSqlCacheManager());
            Mockito.when(env.getAuth()).thenReturn(Mockito.mock(Auth.class));
            mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
            try {
                dispatch.invoke(processor);
            } catch (Exception ignored) {
                // The real command handlers are short-circuited; failures are fine.
            }
        }

        Assertions.assertTrue(processor.resolveCalled, "resolveWorkloadGroupName must be invoked by dispatch()");
        // The resolution must have set the session-variable value, not left the stale one.
        Assertions.assertEquals(SESSION_WORKLOAD_GROUP, ctx.getWorkloadGroupName());
    }

    private static ByteBuffer buildPacketWithCode(byte code, byte[] payload) {
        ByteBuffer buf = ByteBuffer.allocate(1 + payload.length);
        buf.put(code);
        buf.put(payload);
        buf.flip();
        return buf;
    }

    /**
     * Records whether resolveWorkloadGroupName() was called by dispatch() and
     * short-circuits every handler so the test does not have to mock the full
     * query/field-list pipeline.
     */
    private static final class RecordingMysqlProcessor extends MysqlConnectProcessor {
        boolean resolveCalled;

        RecordingMysqlProcessor(ConnectContext ctx) {
            super(ctx);
        }

        @Override
        protected void resolveWorkloadGroupName() {
            resolveCalled = true;
            super.resolveWorkloadGroupName();
        }

        @Override
        protected void handleQuery(String originStmt) {
            // short-circuit; do not run the real query pipeline.
        }

        @Override
        protected void handleFieldList(String tableName) {
        }

        @Override
        protected void handleExecute(PrepareCommand command, long stmtId, PreparedStatementContext prepCtx,
                ByteBuffer packetBuf, TUniqueId queryId) {
        }

        // processOnce is not used here; dispatch() is invoked directly via reflection.
    }
}
