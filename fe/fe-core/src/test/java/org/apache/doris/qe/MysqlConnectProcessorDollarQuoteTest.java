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
import org.apache.doris.common.util.DebugUtil;
import org.apache.doris.metric.MetricRepo;
import org.apache.doris.mysql.MysqlCapability;
import org.apache.doris.mysql.MysqlHandshakePacket;
import org.apache.doris.mysql.authenticate.TestLogAppender;
import org.apache.doris.mysql.protocol.MysqlProtocolAdapter;
import org.apache.doris.nereids.analyzer.UnboundResultSink;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.plugin.AuditEvent;
import org.apache.doris.qe.protocol.RecordingMysqlChannel;
import org.apache.doris.qe.protocol.RecordingMysqlChannel.RecordedPacket;
import org.apache.doris.utframe.TestWithFeService;

import org.apache.logging.log4j.Level;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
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
            List<RecordedPacket> packets = query(PROBE);
            Assertions.assertEquals(1, packets.size());
            RecordedPacket ok = packets.get(0);
            Assertions.assertEquals(1, ok.getSequenceId());
            Assertions.assertTrue(ok.isFlushed());
            Assertions.assertEquals(0, ok.getPayload()[0]);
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
        assertRow("SELECT 1", '1');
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
