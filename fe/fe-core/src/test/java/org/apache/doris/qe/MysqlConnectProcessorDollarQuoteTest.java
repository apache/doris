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
import org.apache.doris.blockrule.SqlBlockRule;
import org.apache.doris.blockrule.SqlBlockRuleMgr;
import org.apache.doris.catalog.Env;
import org.apache.doris.common.Config;
import org.apache.doris.common.util.DebugUtil;
import org.apache.doris.metric.MetricRepo;
import org.apache.doris.mysql.MysqlCapability;
import org.apache.doris.mysql.authenticate.TestLogAppender;
import org.apache.doris.mysql.protocol.MysqlProtocolAdapter;
import org.apache.doris.nereids.parser.Dialect;
import org.apache.doris.plugin.AuditEvent;
import org.apache.doris.plugin.DialectConverterPlugin;
import org.apache.doris.plugin.PluginMgr;
import org.apache.doris.qe.protocol.RecordingMysqlChannel;
import org.apache.doris.qe.protocol.RecordingMysqlChannel.RecordedPacket;
import org.apache.doris.utframe.TestWithFeService;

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

    private void open() {
        channel = new RecordingMysqlChannel();
        MysqlProtocolAdapter protocol = new MysqlProtocolAdapter(channel);
        ctx = new ConnectContext(protocol);
        ctx.setCurrentUserIdentity(UserIdentity.ROOT);
        ctx.setRemoteIP("127.0.0.1");
        ctx.setEnv(Env.getCurrentEnv());
        ctx.setCapability(MysqlCapability.DEFAULT_CAPABILITY);
        channel.getSerializer().setCapability(ctx.getCapability());
        channel.setClientDeprecatedEOF();
        ctx.setConnectAttributes(CLI);
        ctx.setThreadLocalInfo();
        processor = new MysqlConnectProcessor(ctx);
    }

    @AfterEach
    void restoreContext() {
        connectContext.setThreadLocalInfo();
    }

    private List<RecordedPacket> query(String sql) throws Exception {
        channel.clearOutbound();
        byte[] text = sql.getBytes(StandardCharsets.UTF_8);
        channel.queueRequest(ByteBuffer.allocate(1 + text.length).put((byte) 3).put(text).array()); // COM_QUERY
        processor.processOnce();
        return List.copyOf(channel.getOutbound());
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
    void probeHasOneOkAndOneNonQueryAudit() throws Exception {
        open();
        ctx.getSessionVariable().setEnableSqlCache(true);
        query("SET NAMES 'utf8mb4'");
        query(VERSION);
        String bannerId = DebugUtil.printId(ctx.queryId());
        long searches = MetricRepo.COUNTER_SQL_SQL_CACHE_TOTAL_SEARCH_TIMES.getValue();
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
        Assertions.assertEquals(searches, MetricRepo.COUNTER_SQL_SQL_CACHE_TOTAL_SEARCH_TIMES.getValue());
        AuditEvent audit = ctx.getAuditEventBuilder().build();
        Assertions.assertEquals(AuditEvent.EventType.AFTER_QUERY, audit.type);
        Assertions.assertEquals(PROBE, audit.stmt);
        Assertions.assertEquals("OK", audit.state);
        Assertions.assertEquals(0, audit.errorCode);
        Assertions.assertFalse(audit.isQuery);
        Assertions.assertTrue(audit.isNereids);
        Assertions.assertTrue(audit.isHandledInFe);
        Assertions.assertEquals("Query", audit.commandType);
        Assertions.assertEquals("SELECT", audit.stmtType);
        Assertions.assertTrue(audit.stmtId > 0);
        Assertions.assertEquals(HASH, audit.sqlHash);
        Assertions.assertEquals(4, new UUID(ctx.queryId().getHi(), ctx.queryId().getLo()).version());
        Assertions.assertEquals(DebugUtil.printId(ctx.queryId()), audit.queryId);
        Assertions.assertNotEquals(bannerId, audit.queryId);

        assertRow("SELECT 1", '1');
        Assertions.assertTrue(MetricRepo.COUNTER_SQL_SQL_CACHE_TOTAL_SEARCH_TIMES.getValue() > searches);
        query(VERSION);
        assertErr(query(PROBE), "Unknown column '$$'");
        assertRow("WITH t AS (SELECT 7 AS `$$`) SELECT $$ FROM t", '7');
    }

    @Test
    void ordinaryTrafficAndOtherClientsDoNotArmTheProbe() throws Exception {
        open();
        assertRow("SELECT 1", '1');
        query(VERSION);
        assertErr(query(PROBE), "Unknown column '$$'");

        open();
        ctx.setConnectAttributes(Map.of());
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
                open();
                query(VERSION);
                long requests = MetricRepo.COUNTER_REQUEST_ALL.getValue();
                long hits = MetricRepo.COUNTER_HIT_SQL_BLOCK_RULE.getValue();
                assertErr(query(PROBE), "sql block rule: probe_rule");
                Assertions.assertEquals("ERR", ctx.getAuditEventBuilder().build().state);
                Assertions.assertTrue(ctx.getAuditEventBuilder().build().isQuery);
                Assertions.assertEquals(requests + 1, MetricRepo.COUNTER_REQUEST_ALL.getValue());
                Assertions.assertEquals(hits + 1, MetricRepo.COUNTER_HIT_SQL_BLOCK_RULE.getValue());
                Assertions.assertEquals(1L, rule.getBlockCount().getValue());
                assertRow("SELECT 1", '1');
            } finally {
                rules.replayDrop(List.of("probe_rule"));
            }
        }

        open();
        query(VERSION);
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
    void pluginPresenceDeterminesFallbackEvenForTheDefaultDialect() throws Exception {
        PluginMgr plugins = Mockito.mock(PluginMgr.class);
        DialectConverterPlugin plugin = Mockito.mock(DialectConverterPlugin.class);
        Mockito.when(plugins.getActiveDialectPluginList(Dialect.DORIS)).thenReturn(List.of(plugin));
        Env env = Mockito.spy(Env.getCurrentEnv());
        Mockito.doReturn(plugins).when(env).getPluginMgr();
        try (MockedStatic<Env> current = Mockito.mockStatic(Env.class, Mockito.CALLS_REAL_METHODS)) {
            current.when(Env::getCurrentEnv).thenReturn(env);
            open();
            query(VERSION);
            assertErr(query(PROBE), "Unknown column '$$'");
            Mockito.verify(plugin).parseSqlWithDialect(PROBE, ctx.getSessionVariable());

            open();
            ctx.getSessionVariable().setSqlDialect("spark2");
            query(VERSION);
            assertProbeOk();
        }
    }

    // Keep the simulated FE role local to the request thread. Background services still see the real Env.
    private MockedStatic<Env> asFollower() {
        Env follower = Mockito.spy(Env.getCurrentEnv());
        Mockito.doReturn(false).when(follower).isMaster();
        Mockito.doReturn(true).when(follower).canRead();
        ctx.setEnv(follower);
        MockedStatic<Env> current = Mockito.mockStatic(Env.class, Mockito.CALLS_REAL_METHODS);
        current.when(Env::getCurrentEnv).thenReturn(follower);
        return current;
    }

    @Test
    void followerChecksRulesAfterJournalReplay() throws Exception {
        open();
        query(VERSION);
        ctx.getSessionVariable().enableStrongConsistencyRead = true;
        SqlBlockRuleMgr rules = Env.getCurrentEnv().getSqlBlockRuleMgr();
        SqlBlockRule rule = new SqlBlockRule("replayed_probe", "NULL", HASH, 0L, 0L, 0L, false, true, true);
        try (MockedStatic<Env> ignored = asFollower();
                MockedConstruction<MasterOpExecutor> masters = Mockito.mockConstruction(MasterOpExecutor.class,
                        (master, creation) -> Mockito.doAnswer(invocation -> {
                            rules.replayCreate(rule);
                            return null;
                        }).when(master).syncJournal())) {
            assertErr(query(PROBE), "sql block rule: replayed_probe");
            Assertions.assertEquals(1, masters.constructed().size());
            Mockito.verify(masters.constructed().get(0)).syncJournal();
            Assertions.assertEquals(1L, rule.getBlockCount().getValue());
            Assertions.assertEquals("ERR", ctx.getAuditEventBuilder().build().state);
        } finally {
            rules.replayDrop(List.of("replayed_probe"));
        }
    }
}
