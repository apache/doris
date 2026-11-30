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
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.InternalSchemaInitializer;
import org.apache.doris.catalog.PrimitiveType;
import org.apache.doris.common.Config;
import org.apache.doris.common.FeConstants;
import org.apache.doris.common.Status;
import org.apache.doris.common.util.DebugUtil;
import org.apache.doris.datasource.SplitAssignment;
import org.apache.doris.mysql.MysqlCapability;
import org.apache.doris.mysql.MysqlChannel;
import org.apache.doris.mysql.MysqlCommand;
import org.apache.doris.mysql.MysqlProto;
import org.apache.doris.mysql.MysqlSerializer;
import org.apache.doris.mysql.ProxyMysqlChannel;
import org.apache.doris.nereids.NereidsPlanner;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.planner.PlanFragment;
import org.apache.doris.planner.Planner;
import org.apache.doris.planner.ResultFileSink;
import org.apache.doris.qe.CommonResultSet.CommonResultSetMetaData;
import org.apache.doris.qe.ConnectContext.ConnectType;
import org.apache.doris.service.arrowflight.sessions.FlightSqlConnectContext;
import org.apache.doris.thrift.TMasterOpRequest;
import org.apache.doris.thrift.TMasterOpResult;
import org.apache.doris.thrift.TNetworkAddress;
import org.apache.doris.thrift.TQueryOptions;
import org.apache.doris.thrift.TStatusCode;
import org.apache.doris.thrift.TUniqueId;
import org.apache.doris.utframe.TestWithFeService;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.junit.Assert;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.mockito.MockedConstruction;
import org.mockito.Mockito;
import org.mockito.invocation.InvocationOnMock;
import org.mockito.stubbing.Answer;

import java.io.IOException;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

public class StmtExecutorTest extends TestWithFeService {

    @Override
    protected void runBeforeAll() throws Exception {
        Config.allow_replica_on_same_host = true;
        FeConstants.runningUnitTest = true;
        InternalSchemaInitializer.createDb();
        InternalSchemaInitializer.createTbl();
        createDatabase("testDb");
    }

    @Test
    public void testShow() throws Exception {
        StmtExecutor stmtExecutor = new StmtExecutor(connectContext, "");
        stmtExecutor.execute();
        Assertions.assertEquals(QueryState.MysqlStateType.OK, connectContext.getState().getStateType());
    }

    @Test
    public void testShowNull() throws Exception {
        StmtExecutor stmtExecutor = new StmtExecutor(connectContext, "");
        stmtExecutor.execute();
        Assert.assertEquals(QueryState.MysqlStateType.OK, connectContext.getState().getStateType());
    }

    @Test
    public void testInternalPlanningFailureClosesAlreadyRegisteredSplitTasks() {
        StmtExecutor executor = new StmtExecutor(connectContext, "select 1");
        SplitAssignment assignment = new SplitAssignment(
                null, null, null, Collections.emptyMap(), Collections.emptyList(), false);
        AtomicInteger unregistered = new AtomicInteger();
        try (MockedConstruction<NereidsPlanner> planners = Mockito.mockConstruction(NereidsPlanner.class,
                (planner, ignored) -> Mockito.doAnswer(invocation -> {
                    // A previous scan can start before planning a later relation fails.
                    executor.registerSplitAssignment(assignment, unregistered::incrementAndGet);
                    throw new RuntimeException("later relation planning failed");
                }).when(planner).plan(Mockito.any(StatementBase.class), Mockito.any(TQueryOptions.class)))) {
            Assertions.assertThrows(RuntimeException.class, executor::executeInternalQuery);
            Assertions.assertTrue(assignment.isStop());
            Assertions.assertTrue(assignment.getTerminationFuture().isDone());
            Assertions.assertEquals(1, unregistered.get());
        }
    }

    @ParameterizedTest
    @EnumSource(value = TStatusCode.class, names = {"CANCELLED", "TIMEOUT"})
    public void testTerminateBeforeCoordinatorIsPublished(TStatusCode statusCode) {
        StmtExecutor stmtExecutor = new StmtExecutor(connectContext, "");
        Status cancelReason = new Status(statusCode, "terminate before coordinator publication");
        Coordinator coordinator = Mockito.mock(Coordinator.class);

        stmtExecutor.cancel(cancelReason, false);
        stmtExecutor.setCoord(coordinator);

        Mockito.verify(coordinator).cancel(cancelReason);
    }

    @Test
    public void testCancelAfterCoordinatorIsPublished() {
        StmtExecutor stmtExecutor = new StmtExecutor(connectContext, "");
        Status cancelReason = new Status(TStatusCode.CANCELLED, "cancel after coordinator publication");
        Coordinator coordinator = Mockito.mock(Coordinator.class);

        stmtExecutor.setCoord(coordinator);
        stmtExecutor.cancel(cancelReason, false);

        Mockito.verify(coordinator).cancel(cancelReason);
    }

    @Test
    public void testFirstTerminalReasonWinsAcrossCoordinatorPublication() throws Exception {
        StmtExecutor stmtExecutor = new StmtExecutor(connectContext, "");
        Status timeout = new Status(TStatusCode.TIMEOUT, "first timeout");
        Status cancelled = new Status(TStatusCode.CANCELLED, "later cancellation");
        Coordinator coordinator = Mockito.mock(Coordinator.class);
        CountDownLatch publicationReachedCoordinator = new CountDownLatch(1);
        CountDownLatch finishPublication = new CountDownLatch(1);
        AtomicInteger calls = new AtomicInteger();
        List<Status> delivered = new CopyOnWriteArrayList<>();
        Mockito.doAnswer(invocation -> {
            delivered.add(invocation.getArgument(0));
            if (calls.getAndIncrement() == 0) {
                publicationReachedCoordinator.countDown();
                Assertions.assertTrue(finishPublication.await(10, TimeUnit.SECONDS));
            }
            return null;
        }).when(coordinator).cancel(Mockito.any(Status.class));

        stmtExecutor.cancel(timeout, false);
        ExecutorService executorService = Executors.newSingleThreadExecutor();
        try {
            Future<?> publication = executorService.submit(() -> stmtExecutor.setCoord(coordinator));
            Assertions.assertTrue(publicationReachedCoordinator.await(10, TimeUnit.SECONDS));
            stmtExecutor.cancel(cancelled, false);
            finishPublication.countDown();
            publication.get(10, TimeUnit.SECONDS);
        } finally {
            finishPublication.countDown();
            executorService.shutdownNow();
        }

        Assertions.assertEquals(2, delivered.size());
        Assertions.assertTrue(delivered.stream().allMatch(status -> status.getErrorCode() == TStatusCode.TIMEOUT));
        Assertions.assertTrue(delivered.stream().allMatch(status -> "first timeout".equals(status.getErrorMsg())));
    }

    // The deferral gate (#67503): a coordinator is kept alive past GetFlightInfo only when the BE
    // still fetches splits from it (Coordinator.hasBatchSplitSource), and the execution timeout it
    // ran with is frozen at that moment. SET_VAR hint values are reverted when execute() ends, so
    // the idle reaper must not read the session value later.
    @Test
    public void testDeferForArrowFlightFreezesExecTimeoutInEffect() throws Exception {
        int savedQueryTimeout = connectContext.getSessionVariable().getQueryTimeoutS();
        int savedIdleTimeout = Config.arrow_flight_deferred_query_idle_timeout_second;
        connectContext.setQueryId(new TUniqueId(0x67503L, 0x1L));
        try {
            Config.arrow_flight_deferred_query_idle_timeout_second = 1;
            connectContext.getSessionVariable().setQueryTimeoutS(1234);
            StmtExecutor stmtExecutor = new StmtExecutor(connectContext, "");
            Assertions.assertFalse(stmtExecutor.isDeferredForArrowFlight());
            Assertions.assertEquals(-1, stmtExecutor.getDeferredExecTimeoutS());

            stmtExecutor.deferForArrowFlight();

            Assertions.assertTrue(stmtExecutor.isDeferredForArrowFlight());
            Assertions.assertEquals(1234, stmtExecutor.getDeferredExecTimeoutS());
            // the reaper's bound is floored at the frozen value ...
            Assertions.assertEquals(1234L, connectContext.getFlightSqlDeferredExecutorsIdleTimeoutS());
            // ... even after the session value moved on, as it does when a SET_VAR hint is reverted
            connectContext.getSessionVariable().setQueryTimeoutS(5);
            Assertions.assertEquals(1234, stmtExecutor.getDeferredExecTimeoutS());
            Assertions.assertEquals(1234L, connectContext.getFlightSqlDeferredExecutorsIdleTimeoutS());
        } finally {
            connectContext.closeFlightSqlDeferredExecutors();
            connectContext.getSessionVariable().setQueryTimeoutS(savedQueryTimeout);
            Config.arrow_flight_deferred_query_idle_timeout_second = savedIdleTimeout;
        }
    }

    // ExecuteCommand swaps in a fresh per-EXECUTE StatementContext through this setter (see
    // ExecuteCommandTest). Both the executor's own field and the owning ConnectContext must follow,
    // because the execution and result-sending paths read them (StmtExecutor.executeAndSendResult,
    // sendFields). If they keep pointing at the previous context, the freshly allocated one is dead
    // weight and the per-execution OOM fix has no effect.
    @Test
    public void testSetStatementContextSwitchesExecutorAndConnectContext() throws Exception {
        StmtExecutor stmtExecutor = new StmtExecutor(connectContext, "select 1");
        StatementContext previous = connectContext.getStatementContext();
        StatementContext fresh = new StatementContext(connectContext, new OriginStatement("select 1", 0));
        Assertions.assertNotSame(previous, fresh);

        stmtExecutor.setStatementContext(fresh);

        Assertions.assertSame(fresh, connectContext.getStatementContext(),
                "the ConnectContext must follow the executor onto the fresh context");
        Assertions.assertSame(connectContext, fresh.getConnectContext());
        Assertions.assertEquals("select 1", fresh.getOriginStatement().originStmt);
        Field field = StmtExecutor.class.getDeclaredField("statementContext");
        field.setAccessible(true);
        Assertions.assertSame(fresh, field.get(stmtExecutor),
                "the executor's own field must be switched too");
    }

    // Arrow Flight SQL keeps a query's coordinator alive across GetFlightInfo -> DoGet (see #62259);
    // it is released later by finalizeArrowFlightQuery(), which closes the coordinator and then
    // unregisters the query. The close and the unregister must be independent: if coord.close()
    // throws, the query registration must still be released (the try/finally), otherwise the query
    // leaks in QeProcessorImpl forever. The thrown error is expected to propagate to the caller
    // (ConnectContext.closeFlightSqlDeferredExecutors), which catches and logs it.
    @Test
    public void testFinalizeArrowFlightQueryUnregistersQueryEvenIfCoordCloseThrows() throws Exception {
        StmtExecutor stmtExecutor = new StmtExecutor(connectContext, "");
        TUniqueId queryId = new TUniqueId(0x6226259L, 0x62259L);
        connectContext.setQueryId(queryId);

        Coordinator coord = Mockito.mock(Coordinator.class);
        Mockito.when(coord.getQueryOptions()).thenReturn(new TQueryOptions());
        Mockito.doThrow(new RuntimeException("coord close failed")).when(coord).close();
        stmtExecutor.setCoord(coord);

        // Simulate the in-flight query whose results DoGet is still pulling.
        QeProcessorImpl.INSTANCE.registerQuery(queryId, new QeProcessorImpl.QueryInfo(coord));
        Assert.assertNotNull(QeProcessorImpl.INSTANCE.getCoordinator(queryId));

        try {
            stmtExecutor.finalizeArrowFlightQuery();
            Assert.fail("expected coord.close() failure to propagate after the query is unregistered");
        } catch (RuntimeException e) {
            Assert.assertEquals("coord close failed", e.getMessage());
        }

        // The coordinator close was attempted (releases SplitSource + query queue slot) ...
        Mockito.verify(coord).close();
        // ... and despite it failing, the query registration was still released (no leak).
        Assert.assertNull(QeProcessorImpl.INSTANCE.getCoordinator(queryId));
    }

    @Test
    public void testKill() throws Exception {
        StmtExecutor stmtExecutor = new StmtExecutor(connectContext, "");
        stmtExecutor.execute();
        Assert.assertEquals(QueryState.MysqlStateType.OK, connectContext.getState().getStateType());
    }

    @Test
    public void testKillOtherFail() throws Exception {
        StmtExecutor stmtExecutor = new StmtExecutor(connectContext, "kill 1000");
        stmtExecutor.execute();
        Assert.assertEquals(QueryState.MysqlStateType.ERR, connectContext.getState().getStateType());
    }

    @Test
    public void testKillNoCtx() throws Exception {
        StmtExecutor stmtExecutor = new StmtExecutor(connectContext, "kill 1");
        stmtExecutor.execute();
        Assert.assertEquals(QueryState.MysqlStateType.ERR, connectContext.getState().getStateType());
    }

    @Test
    public void testSet() throws Exception {
        StmtExecutor stmtExecutor = new StmtExecutor(connectContext, "");
        stmtExecutor.execute();
        Assert.assertEquals(QueryState.MysqlStateType.OK, connectContext.getState().getStateType());
    }

    @Test
    public void testDdlFail() throws Exception {
        StmtExecutor executor = new StmtExecutor(connectContext, "CREATE FILE \\\"ca.pem\\\"\\n\"\n"
                + "                + \"PROPERTIES\\n\"\n"
                + "                + \"(\\n\"\n"
                + "                + \"   \\\"url\\\" = \\\"https://test.bj.bcebos.com/kafka-key/ca.pem\\\",\\n\"\n"
                + "                + \"   \\\"catalog\\\" = \\\"kafka\\\"\\n\"\n"
                + "                + \");");
        executor.execute();
        Assert.assertEquals(QueryState.MysqlStateType.ERR, connectContext.getState().getStateType());
    }

    @Test
    public void testUse() throws Exception {
        StmtExecutor executor = new StmtExecutor(connectContext, "use testDb");
        executor.execute();
        Assert.assertEquals(QueryState.MysqlStateType.OK, connectContext.getState().getStateType());
    }

    @Test
    public void testUseFail() throws Exception {
        StmtExecutor executor = new StmtExecutor(connectContext, "use nondb");
        executor.execute();
        Assert.assertEquals(QueryState.MysqlStateType.ERR, connectContext.getState().getStateType());
    }

    @Test
    public void testUseWithCatalog() throws Exception {
        StmtExecutor executor = new StmtExecutor(connectContext, "use internal.testDb");
        executor.execute();
        Assert.assertEquals(QueryState.MysqlStateType.OK, connectContext.getState().getStateType());
    }

    @Test
    public void testUseWithCatalogFail() throws Exception {
        StmtExecutor executor = new StmtExecutor(connectContext, "use internal.nondb");
        executor.execute();
        Assert.assertEquals(QueryState.MysqlStateType.ERR, connectContext.getState().getStateType());
    }

    @Test
    public void testBlockSqlAst() throws Exception {
        useDatabase("testDb");
        Config.block_sql_ast_names = "CreateFileCommand";
        StmtExecutor.initBlockSqlAstNames();
        StmtExecutor executor = new StmtExecutor(connectContext, "CREATE FILE \"ca.pem\"\n"
                + "PROPERTIES\n"
                + "(\n"
                + "   \"url\" = \"https://test.bj.bcebos.com/kafka-key/ca.pem\",\n"
                + "   \"catalog\" = \"kafka\"\n"
                + ");");
        try {
            executor.execute();
        } catch (Exception ignore) {
            // do nothing
            ignore.printStackTrace();
            Assert.assertTrue(ignore.getMessage().contains("SQL is blocked with AST name: CreateFileCommand"));
        }

        Config.block_sql_ast_names = "AlterStmt, CreateFileCommand";
        StmtExecutor.initBlockSqlAstNames();
        executor = new StmtExecutor(connectContext, "CREATE FILE \"ca.pem\"\n"
                + "PROPERTIES\n"
                + "(\"file_type\" = \"PEM\")");
        try {
            executor.execute();
        } catch (Exception ignore) {
            ignore.printStackTrace();
            Assert.assertTrue(ignore.getMessage().contains("SQL is blocked with AST name: CreateFileCommand"));
        }

        Config.block_sql_ast_names = "CreateFunctionStmt, CreateFileCommand";
        StmtExecutor.initBlockSqlAstNames();
        executor = new StmtExecutor(connectContext, "CREATE FUNCTION java_udf_add_one(int) RETURNS int PROPERTIES (\n"
                + "   \"file\"=\"file:///path/to/java-udf-demo-jar-with-dependencies.jar\",\n"
                + "   \"symbol\"=\"org.apache.doris.udf.AddOne\",\n"
                + "   \"always_nullable\"=\"true\",\n"
                + "   \"type\"=\"JAVA_UDF\"\n"
                + ");");
        try {
            executor.execute();
        } catch (Exception ignore) {
            ignore.printStackTrace();
            Assert.assertTrue(ignore.getMessage().contains("SQL is blocked with AST name: CreateFileCommand"));
        }

        executor = new StmtExecutor(connectContext, "use testDb");
        executor.execute();
        Assert.assertEquals(QueryState.MysqlStateType.OK, connectContext.getState().getStateType());

        Config.block_sql_ast_names = "";
        StmtExecutor.initBlockSqlAstNames();
        executor = new StmtExecutor(connectContext, "use testDb");
        executor.execute();
        Assert.assertEquals(QueryState.MysqlStateType.OK, connectContext.getState().getStateType());
    }

    @Test
    public void testSendTextResultRow() throws IOException {
        ConnectContext mockCtx = Mockito.mock(ConnectContext.class);
        MysqlChannel channel = Mockito.mock(MysqlChannel.class);
        Mockito.when(mockCtx.getConnectType()).thenReturn(ConnectType.MYSQL);
        Mockito.when(mockCtx.getMysqlChannel()).thenReturn(channel);
        MysqlSerializer mysqlSerializer = MysqlSerializer.newInstance();
        Mockito.when(channel.getSerializer()).thenReturn(mysqlSerializer);
        SessionVariable sessionVariable = VariableMgr.newSessionVariable();
        Mockito.when(mockCtx.getSessionVariable()).thenReturn(sessionVariable);
        OriginStatement stmt = new OriginStatement("", 1);

        List<List<String>> rows = Lists.newArrayList();
        List<String> row1 = Lists.newArrayList();
        row1.add(null);
        row1.add("row1");
        List<String> row2 = Lists.newArrayList();
        row2.add("1234");
        row2.add("row2");
        rows.add(row1);
        rows.add(row2);
        List<Column> columns = Lists.newArrayList();
        columns.add(new Column());
        columns.add(new Column());
        ResultSet resultSet = new CommonResultSet(new CommonResultSetMetaData(columns), rows);
        AtomicInteger i = new AtomicInteger();
        Mockito.doAnswer(new Answer<Void>() {
            @Override
            public Void answer(InvocationOnMock invocation) {
                byte[] expected0 = new byte[] {-5, 4, 114, 111, 119, 49};
                byte[] expected1 = new byte[] {4, 49, 50, 51, 52, 4, 114, 111, 119, 50};
                ByteBuffer buffer = invocation.getArgument(0);
                if (i.get() == 0) {
                    Assertions.assertArrayEquals(expected0, buffer.array());
                    i.getAndIncrement();
                } else if (i.get() == 1) {
                    Assertions.assertArrayEquals(expected1, buffer.array());
                    i.getAndIncrement();
                }
                return null;
            }
        }).when(channel).sendOnePacket(Mockito.any(ByteBuffer.class));

        StmtExecutor executor = new StmtExecutor(mockCtx, stmt, false);
        executor.sendTextResultRow(resultSet);
    }

    @Test
    public void testStructuredResultsThroughFollower() throws Exception {
        for (String pattern : new String[] {"missing_variable_67810", "query_timeout", "query_%"}) {
            String sql = "SHOW VARIABLES LIKE '" + pattern + "'";
            for (boolean arrow : new boolean[] {false, true}) {
                ConnectContext follower = arrow ? new FlightSqlConnectContext("root") : new ConnectContext(null, true);
                follower.setCurrentUserIdentity(UserIdentity.ROOT);
                follower.setRemoteIP("127.0.0.1");
                follower.setCapability(MysqlCapability.DEFAULT_CAPABILITY);
                follower.setQueryId(new TUniqueId(1, 2));
                follower.setRunningQuery(sql);
                try {
                    FEOpExecutor forward = loopbackForward(follower, sql);
                    forward.execute();
                    Assertions.assertEquals(0, forward.getStatusCode(), forward.getErrMsg());
                    ShowResultSet result = forward.getProxyResultSet();
                    Assertions.assertNotNull(result);
                    List<List<String>> rows = result.getResultRows();
                    if (pattern.equals("query_%")) {
                        Assertions.assertTrue(rows.size() > 1);
                    } else {
                        Assertions.assertEquals(pattern.equals("query_timeout") ? 1 : 0, rows.size());
                    }
                    StatementBase parsed = Mockito.mock(StatementBase.class);
                    Mockito.when(parsed.getOrigStmt()).thenReturn(new OriginStatement(sql, 0));
                    StmtExecutor executor = new StmtExecutor(follower, parsed);
                    executor.receiveForwardedResult(forward);
                    if (arrow) {
                        VectorSchemaRoot root = follower.getFlightSqlChannel()
                                .getResult(DebugUtil.printId(follower.queryId())).getVectorSchemaRoot();
                        Assertions.assertEquals(rows.size(), root.getRowCount());
                        Assertions.assertEquals(result.getMetaData().getColumn(0).getName(),
                                root.getSchema().getFields().get(0).getName());
                        for (int i = 0; i < rows.size(); i++) {
                            Assertions.assertEquals(rows.get(i).get(0), root.getVector(0).getObject(i).toString());
                        }
                    } else {
                        executor.sendResultSetToClient(result, null);
                        List<ByteBuffer> packets = ((ProxyMysqlChannel) follower.getMysqlChannel())
                                .getProxyResultBufferList();
                        int columns = result.getMetaData().getColumnCount();
                        Assertions.assertEquals(columns + 2 + rows.size(), packets.size());
                        for (int i = 0; i < rows.size(); i++) {
                            Assertions.assertEquals(rows.get(i).get(0), new String(
                                    MysqlProto.readLenEncodedString(packets.get(columns + 2 + i).duplicate()),
                                    StandardCharsets.UTF_8));
                        }
                    }
                    Assertions.assertEquals(QueryState.MysqlStateType.EOF, follower.getState().getStateType());
                    Assertions.assertEquals(rows.size(), follower.getReturnRows());
                } finally {
                    if (arrow) {
                        follower.getFlightSqlChannel().close();
                    }
                    connectContext.setThreadLocalInfo();
                }
            }
        }
    }

    @Test
    public void testZeroParameterForwardedExecuteReturnsBinaryRow() throws Exception {
        String sql = "SHOW VARIABLES LIKE 'query_timeout'";
        ConnectContext follower = new ConnectContext(null, true);
        follower.setCurrentUserIdentity(UserIdentity.ROOT);
        follower.setRemoteIP("127.0.0.1");
        follower.setCapability(MysqlCapability.DEFAULT_CAPABILITY);
        follower.setCommand(MysqlCommand.COM_STMT_EXECUTE);
        follower.setPrepareExecuteBuffer(ByteBuffer.allocate(0));
        try {
            FEOpExecutor forward = loopbackForward(follower, sql);
            forward.execute();
            Assertions.assertEquals(0, forward.getStatusCode(), forward.getErrMsg());
            Assertions.assertEquals(QueryState.MysqlStateType.EOF.name(), forward.getProxyStatus());
            Assertions.assertEquals(1, follower.getReturnRows());
            List<ByteBuffer> packets = forward.getQueryResultBufList();
            ByteBuffer row = packets.get(packets.size() - 1).duplicate();
            Assertions.assertEquals(0, MysqlProto.readInt1(row)); // binary row header
            Assertions.assertEquals(0, MysqlProto.readInt1(row)); // null bitmap
            Assertions.assertEquals("query_timeout",
                    new String(MysqlProto.readLenEncodedString(row), StandardCharsets.UTF_8));
        } finally {
            connectContext.setThreadLocalInfo();
        }
    }

    private FEOpExecutor loopbackForward(ConnectContext follower, String sql) {
        return new FEOpExecutor(new TNetworkAddress("127.0.0.1", 9010), new OriginStatement(sql, 0),
                follower, false) {
            @Override
            protected TMasterOpResult forward(TMasterOpRequest params) throws Exception {
                ConnectContext master = new ConnectContext(null, true, params.getSessionId());
                try {
                    TMasterOpResult reply = new MysqlConnectProcessor(master).proxyExecute(params);
                    if (reply.isSetResultSet()) {
                        // Rolling upgrades: legacy followers add affectedRows before sending and
                        // counting structured rows. Only the embedded result may carry that count.
                        Assertions.assertFalse(reply.isSetAffectedRows());
                    }
                    return reply;
                } finally {
                    follower.setThreadLocalInfo();
                }
            }
        };
    }

    @Test
    public void testSendBinaryResultRow() throws IOException {
        ConnectContext mockCtx = Mockito.mock(ConnectContext.class);
        MysqlChannel channel = Mockito.mock(MysqlChannel.class);
        Mockito.when(mockCtx.getConnectType()).thenReturn(ConnectType.MYSQL);
        Mockito.when(mockCtx.getMysqlChannel()).thenReturn(channel);
        MysqlSerializer mysqlSerializer = MysqlSerializer.newInstance();
        Mockito.when(channel.getSerializer()).thenReturn(mysqlSerializer);
        SessionVariable sessionVariable = VariableMgr.newSessionVariable();
        Mockito.when(mockCtx.getSessionVariable()).thenReturn(sessionVariable);
        OriginStatement stmt = new OriginStatement("", 1);

        List<List<String>> rows = Lists.newArrayList();
        List<String> row1 = Lists.newArrayList();
        row1.add(null);
        row1.add("2025-01-01 01:02:03");
        List<String> row2 = Lists.newArrayList();
        row2.add("1234");
        row2.add("2025-01-01 01:02:03.123456");
        rows.add(row1);
        rows.add(row2);
        List<Column> columns = Lists.newArrayList();
        columns.add(new Column("col1", PrimitiveType.BIGINT));
        columns.add(new Column("col2", PrimitiveType.DATETIMEV2));
        ResultSet resultSet = new CommonResultSet(new CommonResultSetMetaData(columns), rows);
        AtomicInteger i = new AtomicInteger();
        Mockito.doAnswer(new Answer<Void>() {
            @Override
            public Void answer(InvocationOnMock invocation) {
                byte[] expected0 = new byte[] {0, 4, 7, -23, 7, 1, 1, 1, 2, 3};
                byte[] expected1 = new byte[] {0, 0, -46, 4, 0, 0, 0, 0, 0, 0, 11, -23, 7, 1, 1, 1, 2, 3,
                        64, -30, 1, 0};
                ByteBuffer buffer = invocation.getArgument(0);
                if (i.get() == 0) {
                    Assertions.assertArrayEquals(expected0, buffer.array());
                    i.getAndIncrement();
                } else if (i.get() == 1) {
                    Assertions.assertArrayEquals(expected1, buffer.array());
                    i.getAndIncrement();
                }
                return null;
            }
        }).when(channel).sendOnePacket(Mockito.any(ByteBuffer.class));

        StmtExecutor executor = new StmtExecutor(mockCtx, stmt, false);
        executor.sendBinaryResultRow(resultSet);
    }

    @Test
    public void testCursorFetchMetadataTerminatorDependsOnConnectorJVersion() throws IOException {
        List<byte[]> connector82Packets = sendEmptyResultSet(true, "MySQL Connector/J", "8.2.0");
        Assertions.assertEquals(3, connector82Packets.size());
        Assertions.assertEquals(0xFE, Byte.toUnsignedInt(connector82Packets.get(2)[0]));
        Assertions.assertTrue(connector82Packets.get(2).length > 5);

        Assertions.assertEquals(3, sendEmptyResultSet(true, "MySQL Connector Java", "5.1.49").size());
        Assertions.assertEquals(3, sendEmptyResultSet(true, "MySQL Connector/J", "6.0.6").size());
        Assertions.assertEquals(3, sendEmptyResultSet(true, "MySQL Connector/J", "9.4.0").size());
        Assertions.assertEquals(2, sendEmptyResultSet(true, "MySQL Connector/J", "9.5.0").size());
        Assertions.assertEquals(2, sendEmptyResultSet(false, "MySQL Connector/J", "8.2.0").size());
        Assertions.assertEquals(2, sendEmptyResultSet(true, "MariaDB Connector/J", "3.5.6").size());
        Assertions.assertEquals(3, sendEmptyResultSet(true, Collections.emptyMap()).size());

        List<byte[]> legacyEofPackets = sendEmptyResultSet(true, "MySQL Connector/J", "8.2.0", false);
        Assertions.assertEquals(3, legacyEofPackets.size());
        Assertions.assertEquals(5, legacyEofPackets.get(2).length);
    }

    @Test
    public void testPrepareMetadataTerminatorsFollowNegotiatedCapability() throws IOException {
        Assertions.assertEquals(3, sendPrepareMetadata(false).size());
        Assertions.assertEquals(2, sendPrepareMetadata(true).size());
    }

    private List<byte[]> sendPrepareMetadata(boolean clientDeprecatedEof) throws IOException {
        ConnectContext mockCtx = Mockito.mock(ConnectContext.class);
        MysqlChannel channel = Mockito.mock(MysqlChannel.class);
        Mockito.when(mockCtx.getConnectType()).thenReturn(ConnectType.MYSQL);
        Mockito.when(mockCtx.getMysqlChannel()).thenReturn(channel);
        Mockito.when(mockCtx.getState()).thenReturn(new QueryState());
        Mockito.when(mockCtx.getSessionVariable()).thenReturn(new SessionVariable());
        Mockito.when(channel.clientDeprecatedEOF()).thenReturn(clientDeprecatedEof);
        Mockito.when(channel.getSerializer()).thenReturn(MysqlSerializer.newInstance());

        List<byte[]> packets = new ArrayList<>();
        Mockito.doAnswer(invocation -> {
            ByteBuffer packet = invocation.getArgument(0);
            byte[] copy = new byte[packet.remaining()];
            packet.duplicate().get(copy);
            packets.add(copy);
            return null;
        }).when(channel).sendOnePacket(Mockito.any(ByteBuffer.class));

        new StmtExecutor(mockCtx, new OriginStatement("", 0), true).sendStmtPrepareOK(
                1, Collections.singletonList("p"), Collections.emptyList());
        return packets;
    }

    private List<byte[]> sendEmptyResultSet(boolean cursorFetchRequested, String clientName,
            String clientVersion) throws IOException {
        return sendEmptyResultSet(cursorFetchRequested, clientName, clientVersion, true);
    }

    private List<byte[]> sendEmptyResultSet(boolean cursorFetchRequested, String clientName,
            String clientVersion, boolean clientDeprecatedEof) throws IOException {
        return sendEmptyResultSet(cursorFetchRequested, ImmutableMap.of(
                "_client_name", clientName, "_client_version", clientVersion), clientDeprecatedEof);
    }

    private List<byte[]> sendEmptyResultSet(boolean cursorFetchRequested,
            Map<String, String> connectAttributes) throws IOException {
        return sendEmptyResultSet(cursorFetchRequested, connectAttributes, true);
    }

    private List<byte[]> sendEmptyResultSet(boolean cursorFetchRequested,
            Map<String, String> connectAttributes, boolean clientDeprecatedEof) throws IOException {
        ConnectContext mockCtx = Mockito.mock(ConnectContext.class);
        MysqlChannel channel = Mockito.mock(MysqlChannel.class);
        Mockito.when(mockCtx.getConnectType()).thenReturn(ConnectType.MYSQL);
        Mockito.when(mockCtx.getMysqlChannel()).thenReturn(channel);
        Mockito.when(mockCtx.getState()).thenReturn(new QueryState());
        Mockito.when(mockCtx.getSessionVariable()).thenReturn(VariableMgr.newSessionVariable());
        Mockito.when(mockCtx.isCursorFetchRequested()).thenReturn(cursorFetchRequested);
        Mockito.when(mockCtx.getConnectAttributes()).thenReturn(connectAttributes);
        Mockito.when(channel.clientDeprecatedEOF()).thenReturn(clientDeprecatedEof);
        Mockito.when(channel.getSerializer()).thenReturn(MysqlSerializer.newInstance());

        List<byte[]> packets = new ArrayList<>();
        Mockito.doAnswer(invocation -> {
            ByteBuffer packet = invocation.getArgument(0);
            byte[] copy = new byte[packet.remaining()];
            packet.duplicate().get(copy);
            packets.add(copy);
            return null;
        }).when(channel).sendOnePacket(Mockito.any(ByteBuffer.class));

        List<Column> columns = Collections.singletonList(new Column("c", PrimitiveType.INT));
        ResultSet resultSet = new CommonResultSet(new CommonResultSetMetaData(columns), Collections.emptyList());
        new StmtExecutor(mockCtx, new OriginStatement("", 0), true).sendResultSet(resultSet);
        return packets;
    }

    @Test
    public void testSendBinaryBooleanResultRow() throws IOException {
        ConnectContext mockCtx = Mockito.mock(ConnectContext.class);
        MysqlChannel channel = Mockito.mock(MysqlChannel.class);
        Mockito.when(mockCtx.getConnectType()).thenReturn(ConnectType.MYSQL);
        Mockito.when(mockCtx.getMysqlChannel()).thenReturn(channel);
        MysqlSerializer mysqlSerializer = MysqlSerializer.newInstance();
        Mockito.when(channel.getSerializer()).thenReturn(mysqlSerializer);
        SessionVariable sessionVariable = VariableMgr.newSessionVariable();
        Mockito.when(mockCtx.getSessionVariable()).thenReturn(sessionVariable);
        OriginStatement stmt = new OriginStatement("", 1);

        List<List<String>> rows = Lists.newArrayList();
        rows.add(Lists.newArrayList("false"));
        rows.add(Lists.newArrayList("1"));
        List<Column> columns = Lists.newArrayList();
        columns.add(new Column("col1", PrimitiveType.BOOLEAN));
        ResultSet resultSet = new CommonResultSet(new CommonResultSetMetaData(columns), rows);
        AtomicInteger i = new AtomicInteger();
        Mockito.doAnswer(new Answer<Void>() {
            @Override
            public Void answer(InvocationOnMock invocation) {
                byte[] expected0 = new byte[] {0, 0, 0};
                byte[] expected1 = new byte[] {0, 0, 1};
                ByteBuffer buffer = invocation.getArgument(0);
                if (i.get() == 0) {
                    Assertions.assertArrayEquals(expected0, buffer.array());
                    i.getAndIncrement();
                } else if (i.get() == 1) {
                    Assertions.assertArrayEquals(expected1, buffer.array());
                    i.getAndIncrement();
                }
                return null;
            }
        }).when(channel).sendOnePacket(Mockito.any(ByteBuffer.class));

        StmtExecutor executor = new StmtExecutor(mockCtx, stmt, false);
        executor.sendBinaryResultRow(resultSet);
    }

    @Test
    public void testClearDeleteExistingFilesInPlan() throws Exception {
        Planner planner = Mockito.mock(Planner.class);
        PlanFragment fragment = Mockito.mock(PlanFragment.class);
        ResultFileSink resultFileSink = Mockito.mock(ResultFileSink.class);
        Mockito.when(fragment.getSink()).thenReturn(resultFileSink);
        Mockito.when(planner.getFragments()).thenReturn(Lists.newArrayList(fragment));

        StmtExecutor executor = new StmtExecutor(connectContext, "");
        Field plannerField = StmtExecutor.class.getDeclaredField("planner");
        plannerField.setAccessible(true);
        plannerField.set(executor, planner);

        Method clearMethod = StmtExecutor.class.getDeclaredMethod("clearDeleteExistingFilesInPlan");
        clearMethod.setAccessible(true);
        clearMethod.invoke(executor);

        Mockito.verify(resultFileSink).setDeleteExistingFiles(false);
    }

    @Test
    public void testParseByNereidsSetsParsedStatementOnStatementContext() throws Exception {
        // This test verifies the fix for a bug in multi-FE environments where
        // parseByNereids() did not propagate the parsed statement to the
        // StatementContext. In the proxy flow (e.g., when a follower FE forwards
        // a query to the master FE), the StmtExecutor is created via the proxy
        // constructor which creates a fresh StatementContext without a
        // parsedStatement. Without the fix, statementContext.getParsedStatement()
        // remains null, causing SessionVariable.canUseNereidsDistributePlanner()
        // to return false, which leads EnvFactory.createCoordinator() to create
        // a legacy Coordinator instead of NereidsCoordinator, resulting in
        // "fragment has no children" error.

        // Simulate the proxy flow: StmtExecutor(ConnectContext, OriginStatement, boolean isProxy)
        StmtExecutor executor = new StmtExecutor(connectContext,
                new OriginStatement("select 1", 0), true);

        // Before parsing, statementContext should exist but parsedStatement should be null
        Assertions.assertNotNull(connectContext.getStatementContext());
        Assertions.assertNull(connectContext.getStatementContext().getParsedStatement(),
                "ParsedStatement should be null before parseByNereids() in proxy flow");

        // Trigger parseByNereids via reflection (it's private)
        Method parseByNereidsMethod = StmtExecutor.class.getDeclaredMethod("parseByNereids");
        parseByNereidsMethod.setAccessible(true);
        parseByNereidsMethod.invoke(executor);

        // After parsing, parsedStatement should be set on the StatementContext
        org.apache.doris.analysis.StatementBase parsedStatement
                = connectContext.getStatementContext().getParsedStatement();
        Assertions.assertNotNull(parsedStatement,
                "ParsedStatement should not be null after parseByNereids() in proxy flow");
        Assertions.assertTrue(
                parsedStatement instanceof org.apache.doris.nereids.glue.LogicalPlanAdapter,
                "ParsedStatement should be a LogicalPlanAdapter after parseByNereids(), but was: "
                        + (parsedStatement == null ? "null" : parsedStatement.getClass().getName()));
    }

    @Test
    public void testShouldDisableCloudVersionCacheOnRetryForE230() {
        String originalCloudUniqueId = Config.cloud_unique_id;
        String originalDeployMode = Config.deploy_mode;
        long originalPartitionTtl = connectContext.getSessionVariable().cloudPartitionVersionCacheTtlMs;
        long originalTableTtl = connectContext.getSessionVariable().cloudTableVersionCacheTtlMs;
        try {
            Config.cloud_unique_id = "test-cloud-id";
            StmtExecutor executor = new StmtExecutor(connectContext, "select 1");

            connectContext.getSessionVariable().cloudPartitionVersionCacheTtlMs = 1000L;
            connectContext.getSessionVariable().cloudTableVersionCacheTtlMs = 1000L;
            Assertions.assertTrue(executor.shouldDisableCloudVersionCacheOnRetry(
                    "errCode = 2, detailMessage = E-230 versions are already compacted"));
            Assertions.assertFalse(executor.shouldDisableCloudVersionCacheOnRetry(
                    "errCode = 2, detailMessage = some other error"));
            // null error message must not trigger the disable.
            Assertions.assertFalse(executor.shouldDisableCloudVersionCacheOnRetry(null));

            // Non-cloud mode must never disable the version cache, even on E-230.
            Config.cloud_unique_id = "";
            Config.deploy_mode = "";
            Assertions.assertFalse(executor.shouldDisableCloudVersionCacheOnRetry(
                    "errCode = 2, detailMessage = E-230 versions are already compacted"));
            Config.cloud_unique_id = "test-cloud-id";

            connectContext.getSessionVariable().cloudPartitionVersionCacheTtlMs = 0L;
            connectContext.getSessionVariable().cloudTableVersionCacheTtlMs = 1000L;
            Assertions.assertTrue(executor.shouldDisableCloudVersionCacheOnRetry(
                    "errCode = 2, detailMessage = E-230 versions are already compacted"));

            connectContext.getSessionVariable().cloudPartitionVersionCacheTtlMs = 1000L;
            connectContext.getSessionVariable().cloudTableVersionCacheTtlMs = 0L;
            Assertions.assertTrue(executor.shouldDisableCloudVersionCacheOnRetry(
                    "errCode = 2, detailMessage = E-230 versions are already compacted"));

            connectContext.getSessionVariable().cloudPartitionVersionCacheTtlMs = 0L;
            connectContext.getSessionVariable().cloudTableVersionCacheTtlMs = 0L;
            Assertions.assertFalse(executor.shouldDisableCloudVersionCacheOnRetry(
                    "errCode = 2, detailMessage = E-230 versions are already compacted"));
        } finally {
            Config.cloud_unique_id = originalCloudUniqueId;
            Config.deploy_mode = originalDeployMode;
            connectContext.getSessionVariable().cloudPartitionVersionCacheTtlMs = originalPartitionTtl;
            connectContext.getSessionVariable().cloudTableVersionCacheTtlMs = originalTableTtl;
        }
    }
}
