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

package org.apache.doris.arrowflight;

import org.apache.doris.analysis.StatementBase;
import org.apache.doris.analysis.UserIdentity;
import org.apache.doris.arrowflight.protocol.FlightProtocolAdapter;
import org.apache.doris.catalog.Env;
import org.apache.doris.common.Config;
import org.apache.doris.common.FeConstants;
import org.apache.doris.mysql.privilege.Auth;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.SessionVariable;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.List;

/**
 * The workload_group field on ConnectContext, which is written into the audit_log, is resolved before the query of a
 * request runs, so a query that fails before Coordinator.exec() is audited with it too. AuditLogWorkloadGroupTest
 * covers the code paths that do not belong to Arrow Flight SQL.
 */
public class FlightSqlConnectProcessorWorkloadGroupTest {
    private static final String SESSION_WORKLOAD_GROUP = "wg_session";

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
    public void testFlightSqlHandleQueryResolvesWorkloadGroup() throws Exception {
        ConnectContext ctx = new ConnectContext(new FlightProtocolAdapter("test-peer-identity"));
        ctx.setCurrentUserIdentity(UserIdentity.ROOT);
        ctx.getSessionVariable().setWorkloadGroup(SESSION_WORKLOAD_GROUP);
        ctx.setThreadLocalInfo();
        RecordingFlightSqlProcessor processor = new RecordingFlightSqlProcessor(ctx);

        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class, Mockito.CALLS_REAL_METHODS)) {
            Env env = Mockito.mock(Env.class);
            Mockito.when(env.getAuth()).thenReturn(Mockito.mock(Auth.class));
            mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
            processor.handleQuery("select 1");
        }

        Assertions.assertTrue(processor.resolvedBeforeHandleQuery,
                "resolveWorkloadGroupName must be called before super.handleQuery");
        Assertions.assertEquals(SESSION_WORKLOAD_GROUP, ctx.getWorkloadGroupName());
    }

    /**
     * Records that resolveWorkloadGroupName() was invoked before super.handleQuery()
     * is called inside FlightSqlConnectProcessor.handleQuery.
     */
    private static final class RecordingFlightSqlProcessor extends FlightSqlConnectProcessor {
        boolean resolveCalled;
        boolean resolvedBeforeHandleQuery;

        RecordingFlightSqlProcessor(ConnectContext ctx) {
            super(ctx);
        }

        @Override
        protected void resolveWorkloadGroupName() {
            resolveCalled = true;
            super.resolveWorkloadGroupName();
        }

        @Override
        protected List<StatementBase> parseWithFallback(String originStmt, String convertedStmt,
                SessionVariable sessionVariable) {
            // Record that resolve ran before the query pipeline starts, and give it nothing to run.
            resolvedBeforeHandleQuery = resolveCalled;
            return null;
        }
    }
}
