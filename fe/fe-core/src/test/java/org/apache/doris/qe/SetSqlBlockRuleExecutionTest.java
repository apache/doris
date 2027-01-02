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
import org.apache.doris.blockrule.SqlBlockRule;
import org.apache.doris.catalog.Env;
import org.apache.doris.common.Config;
import org.apache.doris.common.util.SqlUtils;
import org.apache.doris.mysql.MysqlCommand;
import org.apache.doris.mysql.protocol.MysqlProtocolAdapter;
import org.apache.doris.nereids.glue.LogicalPlanAdapter;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.trees.plans.commands.SetOptionsCommand;
import org.apache.doris.qe.protocol.RecordingMysqlChannel;
import org.apache.doris.thrift.TMasterOpRequest;
import org.apache.doris.thrift.TMasterOpResult;
import org.apache.doris.utframe.TestWithFeService;

import org.apache.commons.codec.digest.DigestUtils;
import org.apache.thrift.TApplicationException;
import org.apache.thrift.protocol.TBinaryProtocol;
import org.apache.thrift.transport.TMemoryBuffer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedConstruction;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.List;

public class SetSqlBlockRuleExecutionTest extends TestWithFeService {
    private static final String RULE = "test_set_execution_hash_rule";

    private boolean originalIgnoreAdmin;
    private int originalGlobalTimeout;

    @Override
    protected void runBeforeEach() {
        originalGlobalTimeout = VariableMgr.getDefaultSessionVariable().getQueryTimeoutS();
        originalIgnoreAdmin = Config.sql_block_rule_ignore_admin;
        Config.sql_block_rule_ignore_admin = false;
    }

    @AfterEach
    public void dropRules() throws Exception {
        connectContext.setThreadLocalInfo();
        Config.sql_block_rule_ignore_admin = originalIgnoreAdmin;
        VariableMgr.getDefaultSessionVariable().setQueryTimeoutS(originalGlobalTimeout);
        executeSql("DROP SQL_BLOCK_RULE IF EXISTS " + RULE + ", " + RULE + "_batch");
    }

    @Test
    public void testSetWithoutParserSourceUsesStatementOrigin() throws Exception {
        String sql = "SET sql_select_limit=501";
        createHashRule(sql);
        ConnectContext ctx = createDefaultCtx();
        ctx.setCommand(MysqlCommand.COM_QUERY);
        SetOptionsCommand parsed = (SetOptionsCommand) new NereidsParser().parseSingle(sql);
        LogicalPlanAdapter statement = new LogicalPlanAdapter(new SetOptionsCommand(parsed.getSetVarOps()),
                createStatementCtx(sql, ctx));
        statement.setOrigStmt(new OriginStatement(sql, 0));
        new StmtExecutor(ctx, statement).execute();
        Assertions.assertEquals(QueryState.ErrType.SET_BLOCK_RULE_ERR, ctx.getState().getErrType());
        Assertions.assertTrue(ctx.getState().getErrorMessage().contains(RULE));
    }

    @Test
    public void testStatementSpansInSetBatch() {
        List<String> sql = List.of(" /* a */ SET @v=';'", " SET @v=2 /* b */ ", "SET @v=3", " SET @v=4  ");
        List<StatementBase> plans = new NereidsParser().parseSQL(";;" + String.join(";;", sql));
        Assertions.assertEquals(sql.size(), plans.size());
        for (int i = 0; i < sql.size(); i++) {
            SetOptionsCommand set = (SetOptionsCommand) ((LogicalPlanAdapter) plans.get(i)).getLogicalPlan();
            Assertions.assertEquals(sql.get(i), set.getRuleSql());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void testLocalSetUsesRulesAfterJournalSync(boolean enabledAfterSync) throws Exception {
        String sql = "SET sql_select_limit=501";
        createHashRule(sql);
        SqlBlockRule rule = Env.getCurrentEnv().getSqlBlockRuleMgr().getSqlBlockRule(RULE).get(0);
        rule.setEnable(!enabledAfterSync);
        ConnectContext ctx = createDefaultCtx();
        ctx.setCommand(MysqlCommand.COM_QUERY);
        ctx.getSessionVariable().enableStrongConsistencyRead = true;
        long before = ctx.getSessionVariable().getSqlSelectLimit();
        Env follower = Mockito.spy(Env.getCurrentEnv());
        Mockito.doReturn(false).when(follower).isMaster();
        ctx.setEnv(follower);
        try (MockedConstruction<MasterOpExecutor> sync = Mockito.mockConstruction(MasterOpExecutor.class,
                (master, construction) -> Mockito.doAnswer(call -> {
                    rule.setEnable(enabledAfterSync);
                    return null;
                }).when(master).syncJournal())) {
            new MysqlConnectProcessor(ctx).executeQuery(sql);
            Assertions.assertEquals(1, sync.constructed().size());
            Mockito.verify(sync.constructed().get(0)).syncJournal();
            Assertions.assertEquals(enabledAfterSync ? QueryState.MysqlStateType.ERR : QueryState.MysqlStateType.OK,
                    ctx.getState().getStateType());
            Assertions.assertEquals(enabledAfterSync ? before : 501, ctx.getSessionVariable().getSqlSelectLimit());
        }
    }

    @Test
    public void testLeaderOnlyDenialClearsFollowerHashAfterAudit() throws Exception {
        String sql = "SET GLOBAL query_timeout=123";
        createHashRule(sql);
        SqlBlockRule rule = Env.getCurrentEnv().getSqlBlockRuleMgr().getSqlBlockRule(RULE).get(0);
        FEOpExecutor sender = new FEOpExecutor(null, new OriginStatement(sql, 0), connectContext, false);
        TMasterOpRequest request = sender.buildStmtForwardParams();
        ConnectContext proxy = ConnectContext.forMysqlProxy("leader");
        TApplicationException rejection = Assertions.assertThrows(TApplicationException.class,
                () -> new MysqlConnectProcessor(proxy).proxyExecute(request));
        TBinaryProtocol wire = new TBinaryProtocol(new TMemoryBuffer(256));
        rejection.write(wire);
        TApplicationException received = TApplicationException.readFrom(wire);

        // The follower has not replayed the rule yet, so only the leader denies this SET.
        rule.setEnable(false);
        ConnectContext ctx = createDefaultCtx();
        MysqlConnectProcessor processor = new MysqlConnectProcessor(ctx);
        PreparedStatementContext select = prepare(processor, ctx, "SELECT 271828 + 1 AS k ORDER BY k");
        ctx.setCommand(MysqlCommand.COM_QUERY);
        Env follower = Mockito.spy(Env.getCurrentEnv());
        Mockito.doReturn(false).when(follower).isMaster();
        ctx.setEnv(follower);
        try (MockedStatic<Env> env = Mockito.mockStatic(Env.class, Mockito.CALLS_REAL_METHODS);
                MockedConstruction<MasterOpExecutor> masters = Mockito.mockConstruction(MasterOpExecutor.class,
                        (master, construction) -> Mockito.doThrow(received).when(master).execute())) {
            env.when(Env::getCurrentEnv).thenReturn(follower);
            processor.handleQuery(sql + ";SET sql_select_limit=456");
            Assertions.assertEquals(1, masters.constructed().size());
            Assertions.assertEquals(QueryState.ErrType.SET_BLOCK_RULE_ERR, ctx.getState().getErrType());
            Assertions.assertTrue(ctx.getState().getErrorMessage().contains(RULE));
            Assertions.assertEquals(DigestUtils.md5Hex(sql), ctx.getAuditEventBuilder().build().sqlHash);
            Assertions.assertNull(ctx.getSqlHash());
        }
        rule.setEnable(true);
        ctx.setEnv(Env.getCurrentEnv());
        execute(processor, ctx, select);
        Assertions.assertNotEquals(QueryState.MysqlStateType.ERR, ctx.getState().getStateType(),
                ctx.getState().getErrorMessage());
    }

    @Test
    public void testAuditHashBlocksWholeSetBeforeAnyAssignment() throws Exception {
        String sql = "SET sql_select_limit=501, query_timeout=123";
        ConnectContext ctx = createDefaultCtx();
        ctx.setCommand(MysqlCommand.COM_QUERY);
        MysqlConnectProcessor processor = new MysqlConnectProcessor(ctx);
        processor.executeQuery(sql + ";");
        String hash = ctx.getAuditEventBuilder().build().sqlHash;
        Assertions.assertEquals(DigestUtils.md5Hex(sql), hash);
        Assertions.assertEquals(501, ctx.getSessionVariable().getSqlSelectLimit());
        Assertions.assertEquals(123, ctx.getSessionVariable().getQueryTimeoutS());

        connectContext.setThreadLocalInfo();
        executeSql("CREATE SQL_BLOCK_RULE " + RULE + " PROPERTIES (\"sqlHash\"=\"" + hash
                + "\", \"global\"=\"true\", \"enable\"=\"true\")");
        ctx.setThreadLocalInfo();
        processor.executeQuery("SET sql_select_limit=100, query_timeout=300");
        processor.executeQuery(sql + ";");
        Assertions.assertEquals(QueryState.ErrType.SET_BLOCK_RULE_ERR, ctx.getState().getErrType());
        Assertions.assertEquals(hash, ctx.getAuditEventBuilder().build().sqlHash);
        Assertions.assertEquals(100, ctx.getSessionVariable().getSqlSelectLimit());
        Assertions.assertEquals(300, ctx.getSessionVariable().getQueryTimeoutS());
    }

    @Test
    public void testFollowerBlocksBeforeForwarding() throws Exception {
        String sql = "SET GLOBAL query_timeout=123";
        createHashRule(sql);
        RecordingMysqlChannel channel = new RecordingMysqlChannel();
        ConnectContext ctx = new ConnectContext(new MysqlProtocolAdapter(channel));
        ctx.setCurrentUserIdentity(connectContext.getCurrentUserIdentity());
        ctx.setRemoteIP("127.0.0.1");
        ctx.getSessionVariable().setQueryTimeoutS(702);
        long limit = ctx.getSessionVariable().getSqlSelectLimit();
        Env follower = Mockito.spy(Env.getCurrentEnv());
        Mockito.doReturn(false).when(follower).isMaster();
        ctx.setEnv(follower);
        ctx.setThreadLocalInfo();
        try (MockedStatic<Env> env = Mockito.mockStatic(Env.class, Mockito.CALLS_REAL_METHODS);
                MockedConstruction<MasterOpExecutor> masters = Mockito.mockConstruction(MasterOpExecutor.class)) {
            env.when(Env::getCurrentEnv).thenReturn(follower);
            channel.queueRequest(("\003" + sql + ";SET sql_select_limit=456").getBytes(StandardCharsets.UTF_8));
            new MysqlConnectProcessor(ctx).processOnce();
            Assertions.assertTrue(masters.constructed().isEmpty());
            Assertions.assertEquals(702, ctx.getSessionVariable().getQueryTimeoutS());
            Assertions.assertEquals(limit, ctx.getSessionVariable().getSqlSelectLimit());
            Assertions.assertEquals(1, channel.getOutbound().size());
            byte[] packet = channel.getOutbound().get(0).getPayload();
            Assertions.assertEquals(0xff, Byte.toUnsignedInt(packet[0]));
            Assertions.assertTrue(new String(packet, StandardCharsets.UTF_8).contains(RULE));
        }
    }

    @ParameterizedTest
    @CsvSource({"false,false,true", "false,true,true", "true,false,true", "false,false,false"})
    public void testUnguarded40Follower(boolean flight, boolean lastInBatch, boolean denied) throws Exception {
        int requested = originalGlobalTimeout + 2;
        String sql = "SET GLOBAL query_timeout=" + requested;
        int session = originalGlobalTimeout + 1;
        RecordingMysqlChannel channel = new RecordingMysqlChannel();
        ConnectContext follower = flight ? ConnectContext.forFlight("legacy-flight")
                : new ConnectContext(new MysqlProtocolAdapter(channel));
        if (denied) {
            createHashRule(sql);
        }
        follower.setEnv(Env.getCurrentEnv());
        follower.setCurrentUserIdentity(connectContext.getCurrentUserIdentity());
        follower.setRemoteIP("127.0.0.1");
        follower.setThreadLocalInfo();
        follower.setCommand(MysqlCommand.COM_QUERY);
        follower.getSessionVariable().setQueryTimeoutS(session);
        createStatementCtx(sql, follower);
        SetOptionsCommand command = (SetOptionsCommand) new NereidsParser().parseSingle(sql);
        OriginStatement origin = lastInBatch ? new OriginStatement("SELECT 1;" + sql, 1)
                : new OriginStatement(sql, 0);
        FEOpExecutor sender = new FEOpExecutor(null, origin, follower, false);
        TMasterOpRequest request = sender.buildStmtForwardParams();
        // 4.0 forwards SQL and an index without full client capabilities.
        request.unsetMysqlCapability();
        Assertions.assertFalse(request.isMoreResultExists());
        ConnectContext proxy = ConnectContext.forMysqlProxy("legacy-set");
        try {
            TMasterOpResult result = new MysqlConnectProcessor(proxy).proxyExecute(request);
            follower.setThreadLocalInfo();
            // Reproduce 4.0 forwardToMaster before #70348: even a normal ERR invokes this callback.
            command.afterForwardToMaster(follower);
            Assertions.assertEquals(QueryState.MysqlStateType.OK.name(), result.getStatus());
        } catch (TApplicationException e) {
            follower.setThreadLocalInfo();
            ConnectProcessor processor = new ConnectProcessor(follower) {
            };
            processor.handleQueryException(e, sql, null, null);
        }

        Assertions.assertEquals(denied ? session : requested, follower.getSessionVariable().getQueryTimeoutS());
        Assertions.assertEquals(denied ? originalGlobalTimeout : requested,
                VariableMgr.getDefaultSessionVariable().getQueryTimeoutS());
        // Flight 4.0 decides whether to synthesize success from this local state alone.
        Assertions.assertEquals(denied ? QueryState.MysqlStateType.ERR : QueryState.MysqlStateType.OK,
                follower.getState().getStateType());
        if (denied) {
            Assertions.assertTrue(follower.getState().getErrorMessage().contains(RULE));
        }
        if (!flight) {
            MysqlProtocolAdapter.of(follower).finishCommand(follower, null);
            Assertions.assertEquals(1, channel.getOutbound().size());
            byte[] packet = channel.getOutbound().get(0).getPayload();
            Assertions.assertEquals(denied ? 0xff : 0, Byte.toUnsignedInt(packet[0]));
            if (denied) {
                Assertions.assertTrue(new String(packet, StandardCharsets.UTF_8).contains(RULE));
            }
        }
    }

    @Test
    public void testLegacyForwardedFragmentUsesOnlySetText() throws Exception {
        String sql = "SET GLOBAL query_timeout=123";
        createHashRule(sql);
        // A legacy splitter can include part of a following comment in the single forwarded fragment.
        OriginStatement fragment = new OriginStatement(sql + ";-- continued", 0);
        FEOpExecutor sender = new FEOpExecutor(null, fragment, connectContext, false);
        TMasterOpRequest request = sender.buildStmtForwardParams();
        request.unsetMysqlCapability();
        request.setMoreResultExists(true);
        ConnectContext proxy = ConnectContext.forMysqlProxy("legacy-fragment");
        TApplicationException error = Assertions.assertThrows(TApplicationException.class,
                () -> new MysqlConnectProcessor(proxy).proxyExecute(request));
        Assertions.assertTrue(error.getMessage().contains("sql match hash sql block rule: " + RULE));
    }

    @Test
    public void testRegexRejectionDoesNotLeakBatchHashToPreparedSelect() throws Exception {
        String first = "SET sql_select_limit=501";
        String batch = first + ";SELECT 1";
        executeSql("CREATE SQL_BLOCK_RULE " + RULE + " PROPERTIES (\"sql\"=\"" + first
                + "\", \"global\"=\"true\", \"enable\"=\"true\")");
        createHashRule(RULE + "_batch", batch);
        ConnectContext context = createDefaultCtx();
        MysqlConnectProcessor processor = new MysqlConnectProcessor(context);
        PreparedStatementContext select = prepare(processor, context, "SELECT 271828 + 1 AS k ORDER BY k");
        context.setCommand(MysqlCommand.COM_QUERY);
        processor.executeQuery(batch);
        Assertions.assertTrue(context.getState().getErrorMessage().contains("sql match regex sql block rule"));
        Assertions.assertNull(context.getSqlHash());
        execute(processor, context, select);
        Assertions.assertNotEquals(QueryState.MysqlStateType.ERR, context.getState().getStateType(),
                context.getState().getErrorMessage());
    }

    @Test
    public void testEqualCountsWithDifferentSetBoundaries() throws Exception {
        String first = "SET @v='x\\'";
        String batch = first + ";-- ' continued\\\nignored; still a comment\nSELECT 918273";
        List<String> split = SqlUtils.splitMultiStmts(batch);
        Assertions.assertEquals(2, split.size());
        Assertions.assertNotEquals(first, split.get(0));
        assertSetBlocked(first, batch, SqlModeHelper.MODE_NO_BACKSLASH_ESCAPES);
    }

    @ParameterizedTest
    @ValueSource(strings = {"SET sql_select_limit=321", " /* leading */ SET sql_select_limit=321 /* trailing */ "})
    public void testOnlySelectedStatementIsCheckedInBatch(String first) throws Exception {
        String second = "-- continued\\\nignored; still a comment\nSELECT 918273";
        String batch = first + ";" + second;
        assertSetBlocked(first, batch, SqlModeHelper.MODE_DEFAULT);
    }

    private void assertSetBlocked(String first, String batch, long sqlMode) throws Exception {
        createHashRule(first);
        ConnectContext context = createDefaultCtx();
        MysqlConnectProcessor processor = new MysqlConnectProcessor(context);
        context.setCommand(MysqlCommand.COM_QUERY);
        context.getSessionVariable().setSqlMode(sqlMode);
        processor.executeQuery(batch);
        Assertions.assertEquals(QueryState.MysqlStateType.ERR, context.getState().getStateType());
        Assertions.assertTrue(context.getState().getErrorMessage()
                .contains("sql match hash sql block rule: " + RULE));
        Assertions.assertNull(context.getSqlHash());
    }

    @Test
    public void testPreparedSetUsesItsOwnSql() throws Exception {
        String blockedSql = "SET sql_select_limit=501";
        createHashRule(blockedSql);
        executeSql("ALTER SQL_BLOCK_RULE " + RULE + " PROPERTIES (\"enable\"=\"false\")");
        ConnectContext context = createDefaultCtx();
        context.getSessionVariable().enablePreparedStmtAuditLog = true;
        MysqlConnectProcessor processor = new MysqlConnectProcessor(context);
        PreparedStatementContext blocked = prepare(processor, context, blockedSql);
        execute(processor, context, blocked);
        Assertions.assertEquals(501, context.getSessionVariable().getSqlSelectLimit());

        // Change the policy on another connection, then execute the same handle again.
        connectContext.setThreadLocalInfo();
        executeSql("ALTER SQL_BLOCK_RULE " + RULE + " PROPERTIES (\"enable\"=\"true\")");
        context.setThreadLocalInfo();
        context.setCommand(MysqlCommand.COM_QUERY);
        processor.executeQuery("SET sql_select_limit=100");
        Assertions.assertEquals(100, context.getSessionVariable().getSqlSelectLimit());

        PreparedStatementContext allowed = prepare(processor, context, "SET sql_select_limit=200");
        context.setCommand(MysqlCommand.COM_QUERY);
        processor.executeQuery("SET query_timeout=300");
        String previousHash = context.getSqlHash();

        execute(processor, context, blocked);
        Assertions.assertEquals(QueryState.MysqlStateType.ERR, context.getState().getStateType());
        Assertions.assertTrue(context.getState().getErrorMessage()
                .contains("sql match hash sql block rule: " + RULE));
        Assertions.assertEquals(100, context.getSessionVariable().getSqlSelectLimit());
        Assertions.assertEquals(DigestUtils.md5Hex(blockedSql), context.getAuditEventBuilder().build().sqlHash);
        Assertions.assertEquals(previousHash, context.getSqlHash());

        context.setSqlHash(DigestUtils.md5Hex(blockedSql));
        execute(processor, context, allowed);
        Assertions.assertEquals(QueryState.MysqlStateType.OK, context.getState().getStateType(),
                context.getState().getErrorMessage());
        Assertions.assertEquals(200, context.getSessionVariable().getSqlSelectLimit());
    }

    private void createHashRule(String sql) throws Exception {
        createHashRule(RULE, sql);
    }

    private void createHashRule(String name, String sql) throws Exception {
        executeSql("CREATE SQL_BLOCK_RULE " + name + " PROPERTIES (\"sqlHash\"=\""
                + DigestUtils.md5Hex(sql) + "\", \"global\"=\"true\", \"enable\"=\"true\")");
    }

    private PreparedStatementContext prepare(MysqlConnectProcessor processor, ConnectContext context, String sql)
            throws Exception {
        context.setCommand(MysqlCommand.COM_STMT_PREPARE);
        processor.executeQuery(sql);
        Assertions.assertEquals(QueryState.MysqlStateType.NOOP, context.getState().getStateType(),
                context.getState().getErrorMessage());
        PreparedStatementContext prepared =
                context.getPreparedStementContext(context.getExecutor().getPrepareStmtName());
        Assertions.assertNotNull(prepared);
        Assertions.assertEquals(DigestUtils.md5Hex(sql), prepared.getSqlHash());
        return prepared;
    }

    private void execute(MysqlConnectProcessor processor, ConnectContext context, PreparedStatementContext prepared) {
        context.getState().reset();
        context.setCommand(MysqlCommand.COM_STMT_EXECUTE);
        processor.handleExecute(prepared.command, Long.parseLong(prepared.command.getName()), prepared,
                ByteBuffer.allocate(0), null);
    }
}
