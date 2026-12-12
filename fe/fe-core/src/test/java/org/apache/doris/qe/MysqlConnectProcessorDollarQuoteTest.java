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

import org.apache.doris.analysis.UserIdentity;
import org.apache.doris.arrowflight.FlightSqlConnectProcessor;
import org.apache.doris.blockrule.SqlBlockRule;
import org.apache.doris.blockrule.SqlBlockRuleMgr;
import org.apache.doris.catalog.Env;
import org.apache.doris.cloud.proto.Cloud;
import org.apache.doris.cloud.system.CloudSystemInfoService;
import org.apache.doris.common.Config;
import org.apache.doris.common.util.DebugPointUtil;
import org.apache.doris.common.util.DebugUtil;
import org.apache.doris.metric.MetricRepo;
import org.apache.doris.mysql.MysqlCapability;
import org.apache.doris.mysql.MysqlHandshakePacket;
import org.apache.doris.mysql.authenticate.TestLogAppender;
import org.apache.doris.mysql.protocol.MysqlProtocolAdapter;
import org.apache.doris.nereids.analyzer.UnboundResultSink;
import org.apache.doris.nereids.parser.Dialect;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.plugin.AuditEvent;
import org.apache.doris.plugin.DialectConverterPlugin;
import org.apache.doris.plugin.PluginMgr;
import org.apache.doris.qe.protocol.RecordingMysqlChannel;
import org.apache.doris.qe.protocol.RecordingMysqlChannel.RecordedPacket;
import org.apache.doris.utframe.TestWithFeService;

import org.apache.commons.codec.digest.DigestUtils;
import org.apache.logging.log4j.Level;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.MockedConstruction;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.UUID;

class MysqlConnectProcessorDollarQuoteTest extends TestWithFeService {
    private static final String VERSION = "select @@version_comment limit 1";
    private static final String PROBE = "select $$";
    private static final String HASH = "270b87d962234a9398b63608eb909947";
    private static final Map<String, String> CLI = Map.of(
            "program_name", "mysql", "_client_name", "libmysql", "_client_version", "8.4.13");

    private RecordingMysqlChannel channel;
    private ConnectContext ctx;
    private MysqlConnectProcessor processor;

    private void open(Map<String, String> attributes) {
        channel = new RecordingMysqlChannel();
        MysqlProtocolAdapter protocol = new MysqlProtocolAdapter(channel);
        protocol.setHandshakePacket(new MysqlHandshakePacket(1));
        ctx = new ConnectContext(protocol);
        ctx.setCurrentUserIdentity(UserIdentity.ROOT);
        ctx.setRemoteIP("127.0.0.1");
        ctx.setEnv(Env.getCurrentEnv());
        ctx.setCapability(MysqlCapability.DEFAULT_CAPABILITY);
        channel.getSerializer().setCapability(ctx.getCapability());
        channel.setClientDeprecatedEOF();
        ctx.setConnectAttributes(attributes);
        ctx.setThreadLocalInfo();
        processor = new MysqlConnectProcessor(ctx);
    }

    @AfterEach
    void restoreContext() {
        connectContext.setThreadLocalInfo();
    }

    private List<RecordedPacket> command(int code, String sql) throws Exception {
        byte[] text = sql.getBytes(StandardCharsets.UTF_8);
        channel.clearOutbound();
        channel.queueRequest(ByteBuffer.allocate(1 + text.length).put((byte) code).put(text).array());
        processor.processOnce();
        return List.copyOf(channel.getOutbound());
    }

    private List<RecordedPacket> query(String sql) throws Exception {
        return command(3, sql);
    }

    private void assertErr(List<RecordedPacket> packets, String message) {
        Assertions.assertEquals(1, packets.size());
        byte[] response = packets.get(0).getPayload();
        Assertions.assertEquals(0xff, Byte.toUnsignedInt(response[0]));
        Assertions.assertEquals(1105, Byte.toUnsignedInt(response[1]) + 256 * Byte.toUnsignedInt(response[2]));
        Assertions.assertTrue(ctx.getState().getErrorMessage().contains(message), ctx.getState().getErrorMessage());
    }

    private void assertRow(String sql, char value) throws Exception {
        List<RecordedPacket> packets = query(sql);
        Assertions.assertEquals(1, packets.get(0).getSequenceId());
        byte[] expectedRow = {1, (byte) value};
        Assertions.assertTrue(packets.stream().anyMatch(p -> Arrays.equals(p.getPayload(), expectedRow)),
                ctx.getState().getErrorMessage());
    }

    private void assertProbeOk() throws Exception {
        List<RecordedPacket> packets = query(PROBE);
        Assertions.assertEquals(1, packets.size());
        RecordedPacket ok = packets.get(0);
        Assertions.assertEquals(1, ok.getSequenceId());
        Assertions.assertTrue(ok.isFlushed());
        Assertions.assertEquals(0, ok.getPayload()[0], ctx.getState().getErrorMessage());
    }

    @Test
    void repeatedAndInterruptedBanners() throws Exception {
        open(CLI);
        query(VERSION);
        query(VERSION);
        assertProbeOk();

        open(CLI);
        query(VERSION);
        query("SET SQL_SAFE_UPDATES=1");
        query(VERSION);
        assertProbeOk();

        open(CLI);
        query(VERSION);
        query("SET @a=1");
        assertErr(query(PROBE), "Unknown column '$$'");
    }

    @Test
    void probeHasOneOkAndOneNonQueryAudit() throws Exception {
        open(CLI);
        query("set @init_command = 1");
        query(VERSION);
        String bannerId = DebugUtil.printId(ctx.queryId());
        long requests = MetricRepo.COUNTER_REQUEST_ALL.getValue();
        long queries = MetricRepo.COUNTER_QUERY_ALL.getValue();
        long errors = MetricRepo.COUNTER_QUERY_ERR.getValue();
        try (TestLogAppender logs = TestLogAppender.attach(StmtExecutor.class)) {
            assertProbeOk();
            Assertions.assertFalse(logs.contains(Level.WARN, "Analyze failed"));
            Assertions.assertFalse(logs.contains(Level.WARN, "Nereids plan query failed"));
        }
        Assertions.assertEquals(requests + 1, MetricRepo.COUNTER_REQUEST_ALL.getValue());
        Assertions.assertEquals(queries, MetricRepo.COUNTER_QUERY_ALL.getValue());
        Assertions.assertEquals(errors, MetricRepo.COUNTER_QUERY_ERR.getValue());
        AuditEvent audit = ctx.getAuditEventBuilder().build();
        Assertions.assertEquals(AuditEvent.EventType.AFTER_QUERY, audit.type);
        Assertions.assertEquals(PROBE, audit.stmt);
        Assertions.assertEquals("OK", audit.state);
        Assertions.assertEquals(0, audit.errorCode);
        Assertions.assertFalse(audit.isQuery);
        Assertions.assertFalse(audit.isNereids);
        Assertions.assertEquals("Query", audit.commandType);
        Assertions.assertEquals("OTHER", audit.stmtType);
        Assertions.assertEquals(0, audit.stmtId);
        Assertions.assertEquals(HASH, audit.sqlHash);
        Assertions.assertEquals(4, new UUID(ctx.queryId().getHi(), ctx.queryId().getLo()).version());
        Assertions.assertEquals(DebugUtil.printId(ctx.queryId()), audit.queryId);
        Assertions.assertNotEquals(bannerId, audit.queryId);

        assertRow("SELECT 1", '1');
        query(VERSION);
        assertErr(query(PROBE), "Unknown column '$$'");
        assertRow("WITH t AS (SELECT 7 AS `$$`) SELECT $$ FROM t", '7');
    }

    @Test
    void reconnectAndOtherClientsKeepOrdinaryErrors() throws Exception {
        open(CLI);
        assertErr(query(PROBE), "Unknown column '$$'");
        open(CLI);
        assertRow("SELECT 1", '1');
        query(VERSION);
        assertErr(query(PROBE), "Unknown column '$$'");
        for (Map<String, String> other : List.of(Map.<String, String>of(),
                Map.of("program_name", "mysql", "_client_name", "libmysql", "_client_version", "8.0.45"),
                Map.of("_client_name", "MySQL Connector/J", "_client_version", "8.4.0"))) {
            open(other);
            query(VERSION);
            assertErr(query(PROBE), "Unknown column '$$'");
        }
    }

    @Test
    void proxyRequestsCannotArmTheWindow() throws Exception {
        open(CLI);
        ctx = Mockito.spy(ctx);
        Mockito.doReturn(true).when(ctx).isProxy();
        ctx.setThreadLocalInfo();
        processor = new MysqlConnectProcessor(ctx);
        query(VERSION);
        assertErr(query(PROBE), "Unknown column '$$'");
    }

    @Test
    void overdueRefusalPrecedesCountingAndOk() throws Exception {
        open(CLI);
        query(VERSION);
        ctx.setCurrentUserIdentity(UserIdentity.createAnalyzedUserIdentWithIp("overdue_user", "%"));
        long requests = MetricRepo.COUNTER_REQUEST_ALL.getValue();
        CloudSystemInfoService info = Mockito.mock(CloudSystemInfoService.class);
        Mockito.when(info.getInstanceStatus()).thenReturn(Cloud.InstanceInfoPB.Status.OVERDUE);
        try (MockedStatic<Config> config = Mockito.mockStatic(Config.class, Mockito.CALLS_REAL_METHODS);
                MockedStatic<Env> env = Mockito.mockStatic(Env.class, Mockito.CALLS_REAL_METHODS);
                MockedStatic<AuditLogHelper> audit = Mockito.mockStatic(AuditLogHelper.class)) {
            config.when(Config::isCloudMode).thenReturn(true);
            env.when(Env::getCurrentSystemInfo).thenReturn(info);
            assertErr(query(PROBE), "warehouse is overdue");
            audit.verify(() -> AuditLogHelper.logAuditLog(ctx, PROBE, null, null, true));
        }
        Assertions.assertEquals(requests, MetricRepo.COUNTER_REQUEST_ALL.getValue());
    }

    @Test
    void commandsConsumeTheWindowAndNeverRearmIt() throws Exception {
        open(CLI);
        query(VERSION);
        command(0x1f, "");
        query(VERSION);
        assertErr(query(PROBE), "Unknown column '$$'");

        open(CLI);
        query(VERSION);
        command(0x11, "root\0\0\0!\0mysql_native_password\0");
        query(VERSION);
        assertErr(query(PROBE), "Unknown column '$$'");

        open(CLI);
        ctx.getSessionVariable().enableServeSidePreparedStatement = true;
        query(VERSION);
        assertErr(command(0x16, PROBE), "Unknown column");
        query(VERSION);
        assertErr(query(PROBE), "Unknown column '$$'");
    }

    @Test
    void explicitRulesUseTheOrdinaryRejectionOnce() throws Exception {
        SqlBlockRuleMgr rules = Env.getCurrentEnv().getSqlBlockRuleMgr();
        for (boolean byHash : List.of(true, false)) {
            SqlBlockRule rule = new SqlBlockRule("probe_rule", byHash ? "NULL" : "^select \\$\\$$",
                    byHash ? HASH : "NULL", 0L, 0L, 0L, false, true, true);
            rules.replayCreate(rule);
            try {
                open(CLI);
                query(VERSION);
                long requests = MetricRepo.COUNTER_REQUEST_ALL.getValue();
                long hits = MetricRepo.COUNTER_HIT_SQL_BLOCK_RULE.getValue();
                assertErr(query(PROBE), "sql block rule: probe_rule");
                Assertions.assertEquals("ERR", ctx.getAuditEventBuilder().build().state);
                Assertions.assertEquals(requests + 1, MetricRepo.COUNTER_REQUEST_ALL.getValue());
                Assertions.assertEquals(hits + 1, MetricRepo.COUNTER_HIT_SQL_BLOCK_RULE.getValue());
                Assertions.assertEquals(1L, rule.getBlockCount().getValue());
            } finally {
                rules.replayDrop(List.of("probe_rule"));
            }
        }

        open(CLI);
        query(VERSION);
        Assertions.assertEquals(UnboundResultSink.class, new NereidsParser().parseSingle(PROBE).getClass());
        String old = Config.block_sql_ast_names;
        try {
            Config.block_sql_ast_names = "UnboundResultSink";
            StmtExecutor.initBlockSqlAstNames();
            assertErr(query(PROBE), "SQL is blocked with AST name: UnboundResultSink");
            Assertions.assertEquals("ERR", ctx.getAuditEventBuilder().build().state);
        } finally {
            Config.block_sql_ast_names = old;
            StmtExecutor.initBlockSqlAstNames();
        }
    }

    @Test
    void userBoundRuleAppliesToTheProbe() throws Exception {
        open(CLI);
        String name = "probe_bound_rule";
        SqlBlockRuleMgr rules = Env.getCurrentEnv().getSqlBlockRuleMgr();
        SqlBlockRule rule = new SqlBlockRule(name, "NULL", HASH, 0L, 0L, 0L, false, false, true);
        rules.replayCreate(rule);
        try {
            query("CREATE USER 'probe_rule_user'");
            Assertions.assertEquals(QueryState.MysqlStateType.OK, ctx.getState().getStateType());
            query("SET PROPERTY FOR 'probe_rule_user' 'sql_block_rules' = '" + name + "'");
            Assertions.assertEquals(QueryState.MysqlStateType.OK, ctx.getState().getStateType());
            open(CLI);
            query(VERSION);
            query(PROBE);
            Assertions.assertEquals(QueryState.MysqlStateType.OK, ctx.getState().getStateType());
            open(CLI);
            ctx.setCurrentUserIdentity(UserIdentity.createAnalyzedUserIdentWithIp("probe_rule_user", "%"));
            query(VERSION);
            assertErr(query(PROBE), "sql block rule: " + name);
            Assertions.assertEquals(1L, rule.getBlockCount().getValue());
        } finally {
            rules.replayDrop(List.of(name));
            open(CLI);
            query("DROP USER IF EXISTS 'probe_rule_user'");
        }
    }

    @Test
    void dialectConversionUsesTheConvertedHashForBlocking() throws Exception {
        open(CLI);
        query(VERSION);
        ctx.getSessionVariable().setSqlDialect("hive");
        String converted = "SELECT $$";
        DialectConverterPlugin plugin = Mockito.mock(DialectConverterPlugin.class);
        Mockito.when(plugin.convertSql(PROBE, ctx.getSessionVariable())).thenReturn(converted);
        PluginMgr plugins = Mockito.mock(PluginMgr.class);
        Mockito.when(plugins.getActiveDialectPluginList(Dialect.HIVE)).thenReturn(List.of(plugin));
        Env env = Mockito.spy(Env.getCurrentEnv());
        Mockito.doReturn(plugins).when(env).getPluginMgr();
        SqlBlockRuleMgr rules = env.getSqlBlockRuleMgr();
        SqlBlockRule rule = new SqlBlockRule("converted_probe", "NULL", DigestUtils.md5Hex(converted),
                0L, 0L, 0L, false, true, true);
        rules.replayCreate(rule);
        try (MockedStatic<Env> current = Mockito.mockStatic(Env.class, Mockito.CALLS_REAL_METHODS)) {
            current.when(Env::getCurrentEnv).thenReturn(env);
            assertErr(query(PROBE), "sql block rule: converted_probe");
            Mockito.verify(plugin).convertSql(PROBE, ctx.getSessionVariable());
            Assertions.assertEquals(1L, rule.getBlockCount().getValue());
            Assertions.assertEquals(DigestUtils.md5Hex(converted), ctx.getAuditEventBuilder().build().sqlHash);
        } finally {
            rules.replayDrop(List.of("converted_probe"));
        }
    }

    @Test
    void pluginPresenceDeterminesFallbackEvenForTheDefaultDialect() throws Exception {
        PluginMgr plugins = Mockito.mock(PluginMgr.class);
        DialectConverterPlugin plugin = Mockito.mock(DialectConverterPlugin.class);
        Mockito.when(plugins.getActiveDialectPluginList(Dialect.DORIS)).thenReturn(List.of(plugin));
        Env env = Mockito.spy(Env.getCurrentEnv());
        Mockito.doReturn(plugins).when(env).getPluginMgr();
        try (MockedStatic<Env> current = Mockito.mockStatic(Env.class, Mockito.CALLS_REAL_METHODS)) {
            current.when(Env::getCurrentEnv).thenReturn(env);
            open(CLI);
            query(VERSION);
            assertErr(query(PROBE), "Unknown column '$$'");
            Mockito.verify(plugin).parseSqlWithDialect(PROBE, ctx.getSessionVariable());

            open(CLI);
            ctx.getSessionVariable().setSqlDialect("spark2");
            query(VERSION);
            assertProbeOk();
        }
    }

    // Keep the simulated FE role local to the request thread. Background services still see the real Env.
    private MockedStatic<Env> asFollower(boolean canRead) {
        Env follower = Mockito.spy(Env.getCurrentEnv());
        Mockito.doReturn(false).when(follower).isMaster();
        Mockito.doReturn(canRead).when(follower).canRead();
        ctx.setEnv(follower);
        MockedStatic<Env> current = Mockito.mockStatic(Env.class, Mockito.CALLS_REAL_METHODS);
        current.when(Env::getCurrentEnv).thenReturn(follower);
        return current;
    }

    @Test
    void followerChecksRulesAfterJournalReplay() throws Exception {
        open(CLI);
        query(VERSION);
        ctx.getSessionVariable().enableStrongConsistencyRead = true;
        SqlBlockRuleMgr rules = Env.getCurrentEnv().getSqlBlockRuleMgr();
        SqlBlockRule rule = new SqlBlockRule("replayed_probe", "NULL", HASH, 0L, 0L, 0L, false, true, true);
        try (MockedStatic<Env> ignored = asFollower(true);
                MockedConstruction<MasterOpExecutor> masters = Mockito.mockConstruction(MasterOpExecutor.class,
                        (master, creation) -> Mockito.doAnswer(invocation -> {
                            rules.replayCreate(rule);
                            return null;
                        }).when(master).syncJournal())) {
            assertErr(query(PROBE), "sql block rule: replayed_probe");
            Mockito.verify(masters.constructed().get(0)).syncJournal();
            Assertions.assertEquals(1L, rule.getBlockCount().getValue());
            Assertions.assertEquals("ERR", ctx.getAuditEventBuilder().build().state);
        } finally {
            rules.replayDrop(List.of("replayed_probe"));
        }
    }

    @Test
    void followerCanAnswerAfterSuccessfulSync() throws Exception {
        open(CLI);
        query(VERSION);
        ctx.getSessionVariable().enableStrongConsistencyRead = true;
        try (MockedStatic<Env> ignored = asFollower(true);
                MockedConstruction<MasterOpExecutor> masters = Mockito.mockConstruction(MasterOpExecutor.class)) {
            assertProbeOk();
            Assertions.assertEquals(1, masters.constructed().size());
            Mockito.verify(masters.constructed().get(0)).syncJournal();
            Assertions.assertEquals("OK", ctx.getAuditEventBuilder().build().state);
        }
    }

    @Test
    void failedJournalSyncIsAuditedWithoutRetry() throws Exception {
        open(CLI);
        query(VERSION);
        String bannerId = DebugUtil.printId(ctx.queryId());
        ctx.getSessionVariable().enableStrongConsistencyRead = true;
        long requests = MetricRepo.COUNTER_REQUEST_ALL.getValue();
        try (MockedStatic<Env> ignored = asFollower(true);
                MockedConstruction<MasterOpExecutor> masters = Mockito.mockConstruction(MasterOpExecutor.class,
                        (master, creation) -> Mockito.doThrow(new Exception("journal sync failed"))
                                .when(master).syncJournal())) {
            assertErr(query(PROBE), "journal sync failed");
            Assertions.assertEquals(1, masters.constructed().size());
            Mockito.verify(masters.constructed().get(0)).syncJournal();
            Assertions.assertEquals(requests + 1, MetricRepo.COUNTER_REQUEST_ALL.getValue());
            AuditEvent event = ctx.getAuditEventBuilder().build();
            Assertions.assertEquals("ERR", event.state);
            Assertions.assertEquals(1105, event.errorCode);
            Assertions.assertEquals(PROBE, event.stmt);
            Assertions.assertEquals(HASH, event.sqlHash);
            Assertions.assertEquals(0, event.stmtId);
            Assertions.assertNotEquals(bannerId, event.queryId);
            Assertions.assertEquals(4, new UUID(ctx.queryId().getHi(), ctx.queryId().getLo()).version());
            Assertions.assertEquals(DebugUtil.printId(ctx.queryId()), event.queryId);
        }
    }

    @Test
    void followerDefersToNormalForwarding() throws Exception {
        boolean originalForce = Config.force_forward_all_queries;
        boolean originalDebug = Config.enable_debug_points;
        String name = "StmtExecutor.forward_all_queries";
        try {
            Config.force_forward_all_queries = false;
            Config.enable_debug_points = false;
            assertForwarded(false, false);
            assertForwarded(true, true);
            Config.force_forward_all_queries = true;
            assertForwarded(true, false);
            Config.force_forward_all_queries = false;
            Config.enable_debug_points = true;
            DebugPointUtil.DebugPoint point = new DebugPointUtil.DebugPoint();
            point.executeLimit = 1;
            point.params.put("forwardAllQueries", "true");
            DebugPointUtil.addDebugPoint(name, point);
            assertForwarded(true, false);
            Assertions.assertEquals(1, point.executeNum.get());
        } finally {
            DebugPointUtil.removeDebugPoint(name);
            Config.enable_debug_points = originalDebug;
            Config.force_forward_all_queries = originalForce;
        }
    }

    private void assertForwarded(boolean canRead, boolean forceForward) throws Exception {
        open(CLI);
        query(VERSION);
        ctx.getSessionVariable().forceForwardAllQueries = forceForward;
        ctx.getSessionVariable().enableStrongConsistencyRead = true;
        byte[] errorPacket = {(byte) 0xff, 0x51, 0x04, '#', 'H', 'Y', '0', '0', '0'};
        try (MockedStatic<Env> ignored = asFollower(canRead);
                MockedConstruction<MasterOpExecutor> masters = Mockito.mockConstruction(MasterOpExecutor.class,
                        (master, creation) -> {
                            Mockito.when(master.getProxyStatus()).thenReturn("ERR");
                            Mockito.when(master.getStatusCode()).thenReturn(1105);
                            Mockito.when(master.getOutputPacket()).thenReturn(ByteBuffer.wrap(errorPacket));
                        })) {
            List<RecordedPacket> packets = query(PROBE);
            Assertions.assertEquals(1, masters.constructed().size());
            Mockito.verify(masters.constructed().get(0)).execute();
            Mockito.verify(masters.constructed().get(0), Mockito.never()).syncJournal();
            Assertions.assertEquals(1, packets.size());
            Assertions.assertArrayEquals(errorPacket, packets.get(0).getPayload());
        }
    }

    @Test
    void flightTextQueryRemainsSql() throws Exception {
        ConnectContext flight = ConnectContext.forFlight("dollar-quote-test");
        flight.setCurrentUserIdentity(UserIdentity.ROOT);
        flight.setEnv(Env.getCurrentEnv());
        flight.setConnectAttributes(CLI);
        flight.setThreadLocalInfo();
        try (FlightSqlConnectProcessor processor = new FlightSqlConnectProcessor(flight)) {
            processor.handleQuery(VERSION);
            processor.handleQuery(PROBE);
            Assertions.assertEquals(QueryState.MysqlStateType.ERR, flight.getState().getStateType());
            Assertions.assertTrue(flight.getState().getErrorMessage().contains("Unknown column '$$'"));
        } finally {
            flight.getFlightSqlChannel().close();
        }
    }
}
