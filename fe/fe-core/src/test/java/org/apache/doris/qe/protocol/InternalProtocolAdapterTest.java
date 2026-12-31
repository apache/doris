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

package org.apache.doris.qe.protocol;

import org.apache.doris.analysis.UserIdentity;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.ScalarType;
import org.apache.doris.catalog.Type;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.FeConstants;
import org.apache.doris.mysql.MysqlClientProtocol;
import org.apache.doris.mysql.MysqlCommand;
import org.apache.doris.mysql.protocol.MysqlProtocolAdapter;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.ConnectContext.ConnectType;
import org.apache.doris.qe.FEOpExecutor;
import org.apache.doris.qe.OriginStatement;
import org.apache.doris.qe.QueryState.MysqlStateType;
import org.apache.doris.qe.ShowResultSet;
import org.apache.doris.qe.ShowResultSetMetaData;
import org.apache.doris.system.SystemInfoService;
import org.apache.doris.thrift.TMasterOpRequest;
import org.apache.doris.thrift.TNetworkAddress;
import org.apache.doris.thrift.TResultSinkType;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * The sessions that a frontend makes for itself, e.g. to collect statistics, to refresh a materialized view or to read
 * the rows of a SHOW ... WHERE. They have no client, but the kernel asks them what it asks every session. Their answers
 * decide how a statement is planned and what the audit log and the request to the master say about it.
 */
public class InternalProtocolAdapterTest {
    private boolean savedRunningUnitTest;

    @BeforeEach
    public void setUp() {
        savedRunningUnitTest = FeConstants.runningUnitTest;
        // ConnectContext.init() registers the session with Env unless running as a unit test.
        FeConstants.runningUnitTest = true;
    }

    @AfterEach
    public void tearDown() {
        FeConstants.runningUnitTest = savedRunningUnitTest;
    }

    /** One session for each way to make one. */
    private static Map<String, ConnectContext> sessions() {
        ConnectContext mysql = new ConnectContext(new MysqlProtocolAdapter(new RecordingMysqlChannel()));
        ConnectContext flight = new ConnectContext(new FakeFlightProtocolAdapter("peer-identity"));
        return ImmutableMap.of(
                "a session of the frontend", new ConnectContext(),
                "a query for a MySQL client", mysql.createInternalQueryContext(),
                "a query for an Arrow Flight SQL client", flight.createInternalQueryContext());
    }

    @Test
    public void testAnswersToTheKernel() throws Exception {
        for (Map.Entry<String, ConnectContext> session : sessions().entrySet()) {
            String name = session.getKey();
            ConnectContext ctx = session.getValue();
            ProtocolAdapter adapter = ctx.getProtocolAdapter();
            Assertions.assertEquals(ConnectType.MYSQL, ctx.getConnectType(), name);
            Assertions.assertEquals(TResultSinkType.MYSQL_PROTOCOL, ctx.getResultSinkType(), name);
            Assertions.assertEquals(ResultDelivery.RELAYED, adapter.resultDelivery(), name);
            Assertions.assertTrue(adapter.supportsSqlCacheReplay(), name);
            Assertions.assertTrue(adapter.canReplayForwardedQueryResult(), name);
            Assertions.assertTrue(adapter.supportsFeSideResult(), name);
            Assertions.assertTrue(adapter.supportsShortCircuitPointQuery(), name);
            Assertions.assertTrue(adapter.canRetryQuery(ctx), name);
            Assertions.assertTrue(adapter.finishStatement(ctx, null, 0, 1), name);
            Assertions.assertNull(adapter.sessionKey(), name);
            Assertions.assertFalse(ctx.isProxy(), name);
        }
    }

    @Test
    public void testAuditLogAndProcessListShowNoClientAddress() {
        try (MockedStatic<Env> ignored = mockSelfNode()) {
            sessions().forEach((name, ctx) -> {
                // The address of the caller, which such a session may take over, is not the one of its own client.
                ctx.setRemoteIP("10.0.0.1");
                Assertions.assertEquals("", ctx.getClientIP(), name);
                List<String> row = ctx.toThreadInfo(false).toRow(-1, 0, Optional.empty());
                Assertions.assertEquals("", row.get(3), name);
                Assertions.assertEquals("MySQL", row.get(row.size() - 1), name);
            });
        }
    }

    @Test
    public void testTheMasterLearnsNothingAboutAClient() {
        try (MockedStatic<Env> ignored = mockSelfNode()) {
            sessions().forEach((name, ctx) -> {
                ctx.setCurrentUserIdentity(UserIdentity.ROOT);
                for (MysqlCommand command : MysqlCommand.values()) {
                    String message = name + ", " + command.name();
                    ctx.setCommand(command);
                    TMasterOpRequest untouched = new TMasterOpRequest();
                    ctx.getProtocolAdapter().fillForwardRequest(ctx, untouched);
                    Assertions.assertEquals(new TMasterOpRequest(), untouched, message);

                    TMasterOpRequest request = forward(ctx);
                    Assertions.assertEquals("select 1", request.getSql(), message);
                    Assertions.assertFalse(request.isSetMysqlCapability(), message);
                    Assertions.assertFalse(request.isSetClientDeprecatedEOF(), message);
                    Assertions.assertFalse(request.isSetPrepareExecuteBuffer(), message);
                    Assertions.assertFalse(request.isSetCursorFetchRequested(), message);
                    Assertions.assertFalse(request.isSetEmptyCursorSupported(), message);

                    // The master runs it all the same, as for a client that has not deprecated EOF.
                    ConnectContext proxy = MysqlClientProtocol.newForwardReplay("session-1").getConnectContext();
                    MysqlProtocolAdapter protocol = MysqlProtocolAdapter.of(proxy);
                    protocol.restoreFromForwardRequest(proxy, request);
                    Assertions.assertFalse(protocol.getCapability().isDeprecatedEOF(), message);
                    Assertions.assertFalse(protocol.isCursorFetchRequested(), message);
                }
            });
        }
    }

    @Test
    public void testResultsGoNowhere() throws Exception {
        ShowResultSetMetaData columns = ShowResultSetMetaData.builder()
                .addColumn(new Column("k", ScalarType.createVarchar(20))).build();
        for (Map.Entry<String, ConnectContext> session : sessions().entrySet()) {
            String name = session.getKey();
            ConnectContext ctx = session.getValue();
            // A result belongs to a statement.
            ctx.setStatementContext(new StatementContext());
            MysqlStateType state = ctx.getState().getStateType();
            ResultSender sender = ctx.getResultSender();

            // An empty result, and a value that MySQL has a special encoding for.
            for (boolean binaryRows : new boolean[] {false, true}) {
                sender.sendResultSet(new ShowResultSet(columns, Collections.emptyList()), null, binaryRows);
                sender.sendResultSet(new ShowResultSet(columns, ImmutableList.of(
                        Collections.singletonList("7"), Arrays.asList((String) null))), null, binaryRows);
            }
            sender.sendFields(ImmutableList.of("k"), null, ImmutableList.of(Type.INT));
            sender.sendRow(ByteBuffer.wrap(new byte[] {1, '7'}));

            // Nobody has seen a row, so a query that fails now can run again.
            Assertions.assertTrue(ctx.getProtocolAdapter().canRetryQuery(ctx), name);
            sender.reset();
            Assertions.assertTrue(ctx.getProtocolAdapter().canRetryQuery(ctx), name);
            // How the statement went is for the executor to say.
            Assertions.assertEquals(state, ctx.getState().getStateType(), name);
            Assertions.assertEquals(0, ctx.getState().serverStatus, name);
            Assertions.assertEquals(0, ctx.getReturnRows(), name);
        }
    }

    // Such a session is in no pool: nobody but the code that made it ends it.
    @Test
    public void testThereIsNothingToRelease() {
        sessions().forEach((name, ctx) -> {
            ProtocolAdapter adapter = ctx.getProtocolAdapter();
            ctx.getState().setEof();
            adapter.beforeStatement(ctx);
            adapter.afterStatement(ctx);
            adapter.onIdle(ctx, Long.MAX_VALUE);
            for (int i = 0; i < 2; i++) {
                adapter.releaseSession(ctx);
                adapter.closeConnection(ctx);
            }
            Assertions.assertEquals(MysqlStateType.EOF, ctx.getState().getStateType(), name);
            Assertions.assertFalse(ctx.isKilled(), name);
            // The session can still be used.
            Assertions.assertDoesNotThrow(() -> ctx.getResultSender().sendRow(ByteBuffer.wrap(new byte[] {1, '7'})), name);
        });
    }

    private static MockedStatic<Env> mockSelfNode() {
        Env env = Mockito.mock(Env.class);
        Mockito.when(env.getSelfNode()).thenReturn(new SystemInfoService.HostInfo("127.0.0.1", 9010));
        MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class);
        mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
        return mockedEnv;
    }

    /** The request that forwards {@code select 1} of this session to the master. */
    private static TMasterOpRequest forward(ConnectContext ctx) {
        return new FEOpExecutor(new TNetworkAddress("127.0.0.1", 9010), new OriginStatement("select 1", 0), ctx, true) {
            private TMasterOpRequest build() {
                try {
                    return buildStmtForwardParams();
                } catch (AnalysisException e) {
                    throw new AssertionError(e);
                }
            }
        }.build();
    }
}
