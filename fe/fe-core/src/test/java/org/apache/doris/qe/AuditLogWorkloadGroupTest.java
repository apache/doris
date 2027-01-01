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
import org.apache.doris.analysis.UserIdentity;
import org.apache.doris.catalog.Env;
import org.apache.doris.common.Config;
import org.apache.doris.common.FeConstants;
import org.apache.doris.common.cache.NereidsSqlCacheManager;
import org.apache.doris.mysql.privilege.Auth;
import org.apache.doris.proto.Data;
import org.apache.doris.resource.workloadgroup.WorkloadGroupMgr;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedConstruction;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/**
 * Tests that the workload_group field on ConnectContext (which is written into the
 * audit_log by {@link AuditLogHelper}) is resolved before a statement runs, so one
 * that fails before Coordinator.exec() is audited with it too. The modules of the client
 * protocols check the same for the requests of a client.
 */
public class AuditLogWorkloadGroupTest {

    private static final String SESSION_WORKLOAD_GROUP = "wg_session";
    private static final String USER_PROPERTY_WORKLOAD_GROUP = "wg_user";

    private boolean originalEnableWorkloadGroup;

    @BeforeEach
    public void setUp() {
        FeConstants.runningUnitTest = true;
        originalEnableWorkloadGroup = Config.enable_workload_group;
        Config.enable_workload_group = true;
    }

    @AfterEach
    public void tearDown() {
        Config.enable_workload_group = originalEnableWorkloadGroup;
        ConnectContext.remove();
    }

    // ---------- Direct tests of resolveWorkloadGroupName() ---------- //

    @Test
    public void testResolveWorkloadGroupNameDisabled() {
        Config.enable_workload_group = false;
        ConnectContext ctx = newContextWithSessionWorkloadGroup(SESSION_WORKLOAD_GROUP);
        // Pre-populate to confirm the method always clears first.
        ctx.setWorkloadGroupName("stale");

        runResolveUnderMockEnv(ctx, null);

        Assertions.assertEquals("", ctx.getWorkloadGroupName());
    }

    @Test
    public void testResolveWorkloadGroupNameFromSessionVariable() {
        ConnectContext ctx = newContextWithSessionWorkloadGroup(SESSION_WORKLOAD_GROUP);

        runResolveUnderMockEnv(ctx, USER_PROPERTY_WORKLOAD_GROUP);

        // Session variable has highest priority.
        Assertions.assertEquals(SESSION_WORKLOAD_GROUP, ctx.getWorkloadGroupName());
    }

    @Test
    public void testResolveWorkloadGroupNameFromUserProperty() {
        ConnectContext ctx = newContextWithSessionWorkloadGroup("");

        runResolveUnderMockEnv(ctx, USER_PROPERTY_WORKLOAD_GROUP);

        Assertions.assertEquals(USER_PROPERTY_WORKLOAD_GROUP, ctx.getWorkloadGroupName());
    }

    @Test
    public void testResolveWorkloadGroupNameFallbackToDefault() {
        ConnectContext ctx = newContextWithSessionWorkloadGroup("");

        runResolveUnderMockEnv(ctx, null);

        Assertions.assertEquals(WorkloadGroupMgr.DEFAULT_GROUP_NAME, ctx.getWorkloadGroupName());
    }

    // ---------- Multi-statement per-iteration re-resolve ---------- //

    /**
     * Regression test for the "stale audit workload_group" issue on multi-statement
     * requests. {@link ConnectProcessor#executeQuery} splits a single packet into
     * N statements. If an earlier statement in the batch (effectively) changed
     * {@code @@workload_group}, a later statement that fails before
     * {@code Coordinator.exec} must still be audited with the post-change value,
     * because {@link ConnectProcessor#resolveWorkloadGroupName} is invoked at the
     * top of every loop iteration — not only once per packet in dispatch().
     */
    @Test
    public void testExecuteQueryResolvesWorkloadGroupPerStatement() throws Exception {
        final String firstStmtWg = "wg_first";
        final String secondStmtWg = "wg_second";

        ConnectContext ctx = newContextWithSessionWorkloadGroup(firstStmtWg);

        List<StatementBase> parsedStmts = Arrays.asList(
                Mockito.mock(StatementBase.class),
                Mockito.mock(StatementBase.class));
        List<String> auditedWorkloadGroups = new ArrayList<>();
        int[] resolveCallCount = new int[]{0};

        MultiStmtRecordingProcessor processor = new MultiStmtRecordingProcessor(
                ctx, parsedStmts, auditedWorkloadGroups, resolveCallCount);

        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class, Mockito.CALLS_REAL_METHODS);
                MockedConstruction<StmtExecutor> mc = Mockito.mockConstruction(StmtExecutor.class,
                        Mockito.withSettings().defaultAnswer(Mockito.RETURNS_DEEP_STUBS),
                        (mock, mockCtx) -> {
                            if (mockCtx.getCount() == 1) {
                                // First statement simulates "SET workload_group = wg_second"
                                // by mutating the session variable inside execute().
                                Mockito.doAnswer(inv -> {
                                    ctx.getSessionVariable().setWorkloadGroup(secondStmtWg);
                                    return null;
                                }).when(mock).execute();
                            }
                        })) {
            mockEnvAuth(mockedEnv, null);
            try {
                processor.executeQuery("select 1;select 2");
            } catch (Exception ignored) {
                // Not running a real query pipeline; tolerate any pipeline failures.
            }
        }

        // resolveWorkloadGroupName() must be called at least once per statement,
        // in addition to the caller-site invocation verified by the dispatch tests.
        Assertions.assertTrue(resolveCallCount[0] >= 2, "resolveWorkloadGroupName must be called for every statement"
                        + " in the multi-stmt loop, got " + resolveCallCount[0]);
        // Both statements must be audited.
        Assertions.assertEquals(2, auditedWorkloadGroups.size());
        // Statement 1 is audited with the initial session-variable value.
        Assertions.assertEquals(firstStmtWg, auditedWorkloadGroups.get(0));
        // Statement 2 must be audited with the post-change value — *not* the stale
        // value that the old once-per-packet resolve would have left on ctx.
        Assertions.assertEquals(secondStmtWg, auditedWorkloadGroups.get(1));
    }

    // ---------- Helpers ---------- //

    private ConnectContext newContextWithSessionWorkloadGroup(String wg) {
        ConnectContext ctx = new ConnectContext();
        ctx.setCurrentUserIdentity(UserIdentity.ROOT);
        ctx.getSessionVariable().setWorkloadGroup(wg);
        ctx.setThreadLocalInfo();
        return ctx;
    }

    /**
     * Invokes resolveWorkloadGroupName() through a minimal subclass while mocking
     * Env.getCurrentEnv().getAuth().getWorkloadGroup() to return {@code userGroup}.
     */
    private void runResolveUnderMockEnv(ConnectContext ctx, String userGroup) {
        DirectResolveProcessor processor = new DirectResolveProcessor(ctx);
        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class, Mockito.CALLS_REAL_METHODS)) {
            mockEnvAuth(mockedEnv, userGroup);
            processor.resolveWorkloadGroupName();
        }
    }

    private void mockEnvAuth(MockedStatic<Env> mockedEnv, String userGroup) {
        Env env = Mockito.mock(Env.class);
        Mockito.when(env.getSqlCacheManager()).thenReturn(new NereidsSqlCacheManager());
        Auth auth = Mockito.mock(Auth.class);
        Mockito.when(env.getAuth()).thenReturn(auth);
        Mockito.when(auth.getWorkloadGroup(Mockito.anyString())).thenReturn(userGroup);
        mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
    }

    // ---------- Recording subclasses ---------- //

    /** Subclass used purely to invoke the protected resolveWorkloadGroupName(). */
    private static final class DirectResolveProcessor extends ConnectProcessor {
        DirectResolveProcessor(ConnectContext ctx) {
            super(ctx);
        }
    }

    /**
     * Test harness for the multi-statement per-iteration resolve test. Overrides
     * {@code parseWithFallback} to return a pre-built statement list and
     * {@code auditAfterExec} to record the workload group at audit time. Every
     * call to {@code resolveWorkloadGroupName} is counted.
     */
    private static final class MultiStmtRecordingProcessor extends ConnectProcessor {
        private final List<StatementBase> parsedStmts;
        private final List<String> auditedWorkloadGroups;
        private final int[] resolveCallCount;

        MultiStmtRecordingProcessor(ConnectContext ctx, List<StatementBase> parsedStmts,
                List<String> auditedWorkloadGroups, int[] resolveCallCount) {
            super(ctx);
            this.parsedStmts = parsedStmts;
            this.auditedWorkloadGroups = auditedWorkloadGroups;
            this.resolveCallCount = resolveCallCount;
        }

        @Override
        protected void resolveWorkloadGroupName() {
            resolveCallCount[0]++;
            super.resolveWorkloadGroupName();
        }

        @Override
        protected List<StatementBase> parseWithFallback(String originStmt, String convertedStmt,
                SessionVariable sessionVariable) {
            return parsedStmts;
        }

        @Override
        protected void auditAfterExec(String origStmt, StatementBase parsedStmt,
                Data.PQueryStatistics statistics, boolean printFuzzyVariables) {
            // Capture the resolved workload group at the moment the audit is emitted,
            // which is exactly the value that would be written into audit_log.
            auditedWorkloadGroups.add(ctx.getWorkloadGroupName());
        }
    }
}
