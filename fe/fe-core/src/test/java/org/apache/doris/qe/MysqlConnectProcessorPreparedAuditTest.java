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
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.MysqlColType;
import org.apache.doris.common.Config;
import org.apache.doris.common.ErrorCode;
import org.apache.doris.common.profile.SummaryProfile;
import org.apache.doris.datasource.CatalogMgr;
import org.apache.doris.mysql.MysqlChannel;
import org.apache.doris.mysql.MysqlCommand;
import org.apache.doris.mysql.MysqlSerializer;
import org.apache.doris.mysql.privilege.Auth;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.glue.LogicalPlanAdapter;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.trees.expressions.Placeholder;
import org.apache.doris.nereids.trees.plans.PlaceholderId;
import org.apache.doris.nereids.trees.plans.commands.PrepareCommand;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.plugin.AuditEvent;
import org.apache.doris.resource.workloadschedpolicy.WorkloadRuntimeStatusMgr;
import org.apache.doris.thrift.TUniqueId;

import com.google.common.collect.ImmutableList;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedConstruction;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.List;
import java.util.function.Consumer;

public class MysqlConnectProcessorPreparedAuditTest {
    // query_audit_always_on: the FE that received a COM_STMT_EXECUTE audits it, although the session does not ask to.
    @Test
    public void testAlwaysOnAuditsExecuteWithoutSessionSwitch() throws Throwable {
        withAlwaysOn(true, () -> {
            Harness h = new Harness(MysqlColType.MYSQL_TYPE_LONG);
            Assertions.assertFalse(h.context.getSessionVariable().isEnablePreparedStmtAuditLog());
            h.context.setSqlHash("previous-query-hash");
            h.execute(new byte[] {0, 1, 3, 0, 42, 0, 0, 0}, audit -> audit.verify(() -> AuditLogHelper.logAuditLog(
                    Mockito.same(h.context), Mockito.eq("EXECUTE `7` USING 42 /*originalSql = select ?*/"),
                    Mockito.isNull(), Mockito.isNull(), Mockito.eq(true), Mockito.isNull(),
                    Mockito.eq("1fe1379fe2a31b8d16219655761820a2"))));
            Assertions.assertEquals("previous-query-hash", h.context.getSqlHash());
        });
    }

    // The master leaves an execution forwarded to it to the FE that received it, even when the forwarded session asks
    // for prepared statement audit. With the policy off, it audits such an execution as before.
    @Test
    public void testAlwaysOnLeavesForwardedExecuteToReceivingFe() throws Throwable {
        withAlwaysOn(true, () -> {
            Harness master = new Harness(true);
            master.context.setPreparedAuditByReceiver(true);
            master.context.getSessionVariable().enablePreparedStmtAuditLog = true;
            master.execute(new byte[] {0, 1, 3, 0, 42, 0, 0, 0}, audit -> {
                audit.verify(() -> AuditLogHelper.updateMetrics(master.context));
                audit.verifyNoMoreInteractions();
            });
        });
        withAlwaysOn(false, () -> {
            Harness master = new Harness(true);
            master.context.getSessionVariable().enablePreparedStmtAuditLog = true;
            master.execute(new byte[] {0, 1, 3, 0, 42, 0, 0, 0}, audit -> audit.verify(() -> AuditLogHelper.logAuditLog(
                    Mockito.same(master.context), Mockito.startsWith("EXECUTE `7` USING 42"), Mockito.isNull(),
                    Mockito.isNull(), Mockito.eq(true))));
        });
    }

    @Test
    public void testBindingFailureAuditResetsPreviousStatementIdentity() throws Throwable {
        for (boolean alwaysOn : new boolean[] {true, false}) {
            withAlwaysOn(alwaysOn, () -> {
                Harness h = new Harness(MysqlColType.MYSQL_TYPE_LONG);
                h.context.getSessionVariable().enablePreparedStmtAuditLog = !alwaysOn;
                h.context.setQueryId(new TUniqueId(8, 8));
                h.context.setStmtId(42);
                h.context.setSqlHash("previous-query-hash");
                h.context.setEffectiveCloudCluster("previous-statement-group");
                if (alwaysOn) {
                    AuditEvent event = captureAudit(h, () -> h.bind(new byte[] {0}));
                    Assertions.assertEquals("ERR", event.state);
                    Assertions.assertEquals("select ?", event.stmt);
                    Assertions.assertEquals("NaN", event.queryId);
                    Assertions.assertEquals(0, event.stmtId);
                    Assertions.assertEquals("1fe1379fe2a31b8d16219655761820a2", event.sqlHash);
                    Assertions.assertEquals("", h.context.getEffectiveCloudCluster());
                } else {
                    try (MockedStatic<AuditLogHelper> audit = Mockito.mockStatic(AuditLogHelper.class)) {
                        h.bind(new byte[] {0});
                        audit.verify(() -> AuditLogHelper.updateMetrics(h.context));
                        audit.verifyNoMoreInteractions();
                    }
                }
                Assertions.assertEquals(QueryState.MysqlStateType.ERR, h.context.getState().getStateType());
                Assertions.assertEquals("previous-query-hash", h.context.getSqlHash());
            });
        }
    }

    @Test
    public void testAlwaysOnExecutePreservesEffectivePreparationHash() throws Throwable {
        withAlwaysOn(true, () -> {
            ConnectContext context = new ConnectContext();
            context.setSqlHash("effective-sql-conversion-fallback-hash");
            Harness h = new Harness(context, ImmutableList.of(
                    new Placeholder(new PlaceholderId(0), MysqlColType.MYSQL_TYPE_LONG.getCode())));
            context.setSqlHash("another-command-hash");
            try (MockedConstruction<StmtExecutor> ignored = Mockito.mockConstruction(StmtExecutor.class,
                    (executor, construction) -> Mockito.doAnswer(invocation -> {
                        Assertions.assertEquals("another-command-hash", context.getSqlHash());
                        return null;
                    }).when(executor).execute())) {
                ByteBuffer params = ByteBuffer.wrap(new byte[] {0, 1, 3, 0, 42, 0, 0, 0})
                        .order(ByteOrder.LITTLE_ENDIAN);
                AuditEvent event = captureAudit(h, () -> h.processor.handleExecute(h.prepared.command, 7,
                        h.prepared, params, null));
                Assertions.assertEquals("OK", event.state);
                Assertions.assertEquals("effective-sql-conversion-fallback-hash", event.sqlHash);
            }
            Assertions.assertEquals("another-command-hash", context.getSqlHash());
        });
    }

    @Test
    public void testPreparedAuditMasksSensitiveSql() throws Throwable {
        String sql = "/* audit fixture 😀 */ CREATE USER 'audit_fixture' IDENTIFIED BY 'synthetic-fixture-secret'";
        String maskedSql = "/* audit fixture 😀 */ CREATE USER 'audit_fixture' IDENTIFIED BY '*XXX'";
        LogicalPlan plan = ((LogicalPlanAdapter) new NereidsParser().parseSQL(sql).get(0)).getLogicalPlan();
        for (boolean alwaysOn : new boolean[] {true, false}) {
            withAlwaysOn(alwaysOn, () -> {
                Harness h = new Harness(new ConnectContext(), ImmutableList.of(), plan, sql);
                h.context.getSessionVariable().enablePreparedStmtAuditLog = !alwaysOn;
                try (MockedConstruction<StmtExecutor> ignored = Mockito.mockConstruction(StmtExecutor.class,
                        (executor, construction) -> Mockito.doAnswer(invocation -> {
                            h.context.setQueryId(new TUniqueId(8, 8));
                            return null;
                        }).when(executor).execute())) {
                    AuditEvent success = captureAudit(h, () -> h.processor.handleExecute(h.prepared.command, 7,
                            h.prepared, ByteBuffer.allocate(0), null));
                    Assertions.assertEquals("OK", success.state);
                    Assertions.assertEquals(maskedSql, success.stmt);
                }
            });
        }
    }

    @Test
    public void testPreparedInsertFailureMasksPrefixCteInAuditEvent() throws Throwable {
        withAlwaysOn(true, () -> {
            String sql = "WITH audit_items AS (SELECT * FROM S3('uri'='s3://fixture/items.parquet',"
                    + " 'format'='parquet', 's3.secret_key'='synthetic-item-key'))"
                    + " INSERT INTO sample_db.items SELECT * FROM audit_items WHERE id = ?";
            ConnectContext context = new ConnectContext();
            try (AutoCloseConnectContext ignored = new AutoCloseConnectContext(context)) {
                LogicalPlanAdapter parsed = (LogicalPlanAdapter) new NereidsParser().parseSQL(sql).get(0);
                Harness h = new Harness(context, parsed.getStatementContext().getPlaceholders(),
                        parsed.getLogicalPlan(), sql);
                Assertions.assertEquals(1, h.prepared.command.placeholderCount());
                AuditEvent event = captureAudit(h, () -> h.processor.handleExecute(h.prepared.command, 7,
                        h.prepared, ByteBuffer.wrap(new byte[] {0}).order(ByteOrder.LITTLE_ENDIAN), null));
                Assertions.assertEquals("ERR", event.state);
                Assertions.assertTrue(event.stmt.contains("INSERT INTO sample_db.items"), event.stmt);
                Assertions.assertTrue(event.stmt.contains("*XXX"), event.stmt);
                Assertions.assertFalse(event.stmt.contains("synthetic-item-key"), event.stmt);
            }
        });
    }

    @Test
    public void testPreparedAuditRedactsPropertiesAcrossCommandShapes() throws Throwable {
        withAlwaysOn(true, () -> {
            for (String sql : new String[] {
                    "WITH items AS (SELECT * FROM S3('uri'='s3://fixture/items.parquet',"
                            + " 'format'='parquet', 's3.secret_key'='synthetic-audit-key')) SELECT * FROM items",
                    "SELECT (SELECT count(*) FROM S3('uri'='s3://fixture/items.parquet',"
                            + " 'format'='parquet', 's3.secret_key'='synthetic-audit-key'))",
                    "ALTER RESOURCE 'audit_fixture' PROPERTIES ('password'='synthetic-audit-key')",
                    "CREATE STAGE audit_fixture PROPERTIES ('sk'='synthetic-audit-key')",
                    "ADMIN SET ENCRYPTION ROOT KEY PROPERTIES ('sk'='synthetic-audit-key')",
                    "CREATE ENCRYPTKEY sample_db.audit_key AS 'synthetic-audit-key'",
                    "CREATE ROUTINE LOAD sample_db.audit_fixture ON items FROM KAFKA ("
                            + " 'kafka_broker_list'='fixture:9092', 'kafka_topic'='items',"
                            + " 'property.sasl.password'='synthetic-audit-key-password',"
                            + " 'property.sasl.jaas.config'='synthetic-audit-key-config')",
                    "CREATE CATALOG audit_fixture PROPERTIES ('type'='iceberg',"
                            + " 'aws.glue.session-token'='synthetic-audit-key')",
                    "EXPLAIN SELECT * FROM S3('uri'='s3://fixture/items.parquet',"
                            + " 'format'='parquet', 's3.secret_key'='synthetic-audit-key')",
                    "INSERT INTO S3('uri'='s3://fixture/items/', 'format'='parquet',"
                            + " 's3.secret_key'='synthetic-audit-key') SELECT 1",
                    "WITH items AS (SELECT * FROM S3('uri'='s3://fixture/items.parquet',"
                            + " 'format'='parquet', 's3.secret_key'='synthetic-audit-key'))"
                            + " INSERT OVERWRITE TABLE sample_db.items SELECT * FROM items"}) {
                ConnectContext context = new ConnectContext();
                try (AutoCloseConnectContext ignored = new AutoCloseConnectContext(context);
                        MockedConstruction<StmtExecutor> executor = Mockito.mockConstruction(StmtExecutor.class,
                                (mock, construction) -> Mockito.doAnswer(invocation -> {
                                    context.setQueryId(new TUniqueId(8, 8));
                                    return null;
                                }).when(mock).execute())) {
                    LogicalPlanAdapter parsed = (LogicalPlanAdapter) new NereidsParser().parseSQL(sql).get(0);
                    LogicalPlan plan = parsed.getLogicalPlan();
                    Harness h = new Harness(context, ImmutableList.of(), plan, sql);
                    AuditEvent event = captureAudit(h, () -> h.processor.handleExecute(h.prepared.command, 7,
                            h.prepared, ByteBuffer.allocate(0), null));
                    Assertions.assertEquals("OK", event.state);
                    Assertions.assertTrue(event.stmt.contains("*XXX"), event.stmt);
                    Assertions.assertFalse(event.stmt.contains("synthetic-audit-key"), event.stmt);
                }
            }
        });
    }

    @Test
    public void testPreparedAuditPreservesNonSensitiveBindingsAndDiagnostics() throws Throwable {
        withAlwaysOn(false, () -> {
            String sql = "SELECT ? FROM numbers('number' /* keep */ = '1')";
            ConnectContext context = new ConnectContext();
            context.setCommand(MysqlCommand.COM_STMT_EXECUTE);
            context.getSessionVariable().enablePreparedStmtAuditLog = true;
            try (AutoCloseConnectContext ignored = new AutoCloseConnectContext(context)) {
                LogicalPlanAdapter parsed = (LogicalPlanAdapter) new NereidsParser().parseSQL(sql).get(0);
                try (MockedConstruction<StmtExecutor> executor = Mockito.mockConstruction(StmtExecutor.class,
                        (mock, construction) -> {
                            Mockito.when(mock.getParsedStmt()).thenReturn(parsed);
                            Mockito.when(mock.getSummaryProfile()).thenReturn(new SummaryProfile());
                            Mockito.doAnswer(invocation -> {
                                context.setQueryId(new TUniqueId(8, 8));
                                context.getState().setError(ErrorCode.ERR_UNKNOWN_ERROR, "benign audit fixture");
                                return null;
                            }).when(mock).execute();
                        })) {
                    Harness h = new Harness(context, ImmutableList.of(
                            new Placeholder(new PlaceholderId(0), MysqlColType.MYSQL_TYPE_LONG.getCode())),
                            parsed.getLogicalPlan(), sql);
                    ByteBuffer params = ByteBuffer.wrap(new byte[] {0, 1, 3, 0, 42, 0, 0, 0})
                            .order(ByteOrder.LITTLE_ENDIAN);
                    AuditEvent event = captureAudit(h, () -> h.processor.handleExecute(h.prepared.command, 7,
                            h.prepared, params, null));
                    Assertions.assertTrue(event.stmt.contains("USING 42"), event.stmt);
                    Assertions.assertTrue(event.stmt.contains(sql), event.stmt);
                    Assertions.assertEquals("benign audit fixture", event.errorMessage);
                }
            }
        });
    }

    @Test
    public void testSensitivePreparedFailureOmitsAuditDiagnostic() throws Throwable {
        withAlwaysOn(true, () -> {
            String sql = "ALTER RESOURCE 'audit_fixture' PROPERTIES ('password'='synthetic-audit-key')";
            ConnectContext context = new ConnectContext();
            context.setCommand(MysqlCommand.COM_STMT_EXECUTE);
            try (AutoCloseConnectContext ignored = new AutoCloseConnectContext(context);
                    MockedConstruction<StmtExecutor> executor = Mockito.mockConstruction(StmtExecutor.class,
                            (mock, construction) -> Mockito.doAnswer(invocation -> {
                                context.setQueryId(new TUniqueId(8, 8));
                                context.getState().setError(ErrorCode.ERR_UNKNOWN_ERROR, "synthetic-audit-key");
                                return null;
                            }).when(mock).execute())) {
                LogicalPlan plan = ((LogicalPlanAdapter) new NereidsParser().parseSQL(sql).get(0)).getLogicalPlan();
                Harness h = new Harness(context, ImmutableList.of(), plan, sql);
                AuditEvent event = captureAudit(h, () -> h.processor.handleExecute(h.prepared.command, 7,
                        h.prepared, ByteBuffer.allocate(0), null));
                Assertions.assertEquals("ERR", event.state);
                Assertions.assertEquals("synthetic-audit-key", context.getState().getErrorMessage());
                Assertions.assertEquals("Prepared statement failed", event.errorMessage);
                Assertions.assertTrue(event.stmt.contains("*XXX"), event.stmt);
            }
        });
    }

    @Test
    public void testPreparedAuditKeepsMaskingAcrossSqlModeChange() throws Throwable {
        withAlwaysOn(true, () -> {
            String sql = "CREATE USER 'audit_fixture' IDENTIFIED BY 'sample\\'phrase'";
            LogicalPlan plan = ((LogicalPlanAdapter) new NereidsParser().parseSQL(sql).get(0)).getLogicalPlan();
            Harness h = new Harness(new ConnectContext(), ImmutableList.of(
                    new Placeholder(new PlaceholderId(0), MysqlColType.MYSQL_TYPE_LONG.getCode())),
                    plan, sql);
            h.context.getSessionVariable().setSqlMode(SqlModeHelper.MODE_NO_BACKSLASH_ESCAPES);
            h.context.setEffectiveCloudCluster("previous-statement-group");
            ConnectContext previous = ConnectContext.get();
            h.context.setThreadLocalInfo();
            try {
                AuditEvent event = captureAudit(h, () -> h.bind(new byte[] {0}));
                Assertions.assertEquals("ERR", event.state);
                Assertions.assertEquals("", h.context.getEffectiveCloudCluster());
                Assertions.assertEquals("CREATE USER 'audit_fixture' IDENTIFIED BY '*XXX'", event.stmt);
            } finally {
                if (previous == null) {
                    ConnectContext.remove();
                } else {
                    previous.setThreadLocalInfo();
                }
            }
        });
    }

    @Test
    public void testAlwaysOnDispatchAuditsUnknownPreparedStatement() throws Throwable {
        withAlwaysOn(true, () -> {
            Harness h = new Harness(MysqlColType.MYSQL_TYPE_LONG);
            h.context.setStmtId(42);
            h.context.setSqlHash("previous-query-hash");
            AuditEvent event = captureAudit(h, () -> h.command(unknownExecutePacket()));
            Assertions.assertEquals(ErrorCode.ERR_UNKNOWN_STMT_HANDLER, h.context.getState().getErrorCode());
            Assertions.assertEquals(ErrorCode.ERR_UNKNOWN_STMT_HANDLER.getCode(), event.errorCode);
            Assertions.assertEquals("COM_STMT_EXECUTE", event.commandType);
            Assertions.assertEquals("ERR", event.state);
            Assertions.assertEquals("EXECUTE `8`", event.stmt);
            Assertions.assertEquals("NaN", event.queryId);
            Assertions.assertEquals(0, event.stmtId);
            Assertions.assertNotEquals("previous-query-hash", event.sqlHash);
        });
        withAlwaysOn(false, () -> {
            Harness h = new Harness(MysqlColType.MYSQL_TYPE_LONG);
            h.context.getSessionVariable().enablePreparedStmtAuditLog = true;
            try (MockedStatic<AuditLogHelper> audit = Mockito.mockStatic(AuditLogHelper.class)) {
                h.command(unknownExecutePacket());
                Assertions.assertEquals(ErrorCode.ERR_UNKNOWN_STMT_HANDLER, h.context.getState().getErrorCode());
                audit.verifyNoInteractions();
            }
        });
    }

    private static ByteBuffer unknownExecutePacket() {
        ByteBuffer packet = ByteBuffer.allocate(10).order(ByteOrder.LITTLE_ENDIAN);
        packet.put((byte) 0x17).putInt(8).put((byte) 0).putInt(1);
        packet.flip();
        return packet;
    }

    private static AuditEvent captureAudit(Harness harness, Executable action) throws Throwable {
        harness.context.setCurrentUserIdentity(UserIdentity.ROOT);
        harness.context.setStartTime();
        Env env = Mockito.mock(Env.class);
        Mockito.when(env.getCatalogMgr()).thenReturn(Mockito.mock(CatalogMgr.class));
        Mockito.when(env.getAuth()).thenReturn(Mockito.mock(Auth.class));
        WorkloadRuntimeStatusMgr statusMgr = Mockito.mock(WorkloadRuntimeStatusMgr.class);
        Mockito.when(env.getWorkloadRuntimeStatusMgr()).thenReturn(statusMgr);
        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class)) {
            mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
            action.execute();
            ArgumentCaptor<AuditEvent> event = ArgumentCaptor.forClass(AuditEvent.class);
            Mockito.verify(statusMgr).submitFinishQueryToAudit(event.capture());
            return event.getValue();
        }
    }

    private static void withAlwaysOn(boolean alwaysOn, Executable body) throws Throwable {
        boolean original = Config.query_audit_always_on;
        try {
            Config.query_audit_always_on = alwaysOn;
            body.execute();
        } finally {
            Config.query_audit_always_on = original;
        }
    }

    private static class Harness {
        private final ConnectContext context;
        private final MysqlChannel channel = Mockito.mock(MysqlChannel.class);
        private final MysqlConnectProcessor processor;
        private final PreparedStatementContext prepared;

        Harness(MysqlColType type) throws Exception {
            this(new ConnectContext(), ImmutableList.of(new Placeholder(new PlaceholderId(0), type.getCode())));
        }

        Harness(boolean proxy) throws Exception {
            this(new ConnectContext(null, proxy), ImmutableList.of(new Placeholder(new PlaceholderId(0))));
        }

        Harness(ConnectContext context, List<Placeholder> placeholders) throws Exception {
            this(context, placeholders, null, "select ?");
        }

        Harness(ConnectContext context, List<Placeholder> placeholders, LogicalPlan plan, String sql) throws Exception {
            this.context = context;
            context.mysqlChannel = channel;
            Mockito.when(channel.getSerializer()).thenReturn(MysqlSerializer.newInstance());
            context.getSessionVariable().enableServeSidePreparedStatement = true;
            PrepareCommand command = new PrepareCommand("7", plan, placeholders, new OriginStatement(sql, 0));
            prepared = new PreparedStatementContext(command, context, new StatementContext(), sql,
                    SqlModeHelper.readingMode());
            context.addPreparedStatementContext("7", prepared);
            processor = new MysqlConnectProcessor(context) {
                @Override
                protected void resolveWorkloadGroupName() {
                }
            };
        }

        void command(ByteBuffer packet) throws Exception {
            Mockito.when(channel.fetchOnePacket()).thenReturn(packet);
            processor.processOnce();
        }

        void bind(byte[] payload) {
            processor.handleExecute(prepared.command, 7, prepared,
                    ByteBuffer.wrap(payload).order(ByteOrder.LITTLE_ENDIAN), null);
        }

        void execute(byte[] payload, Consumer<MockedStatic<AuditLogHelper>> checkAudit) throws Exception {
            try (MockedConstruction<StmtExecutor> executors = Mockito.mockConstruction(StmtExecutor.class);
                    MockedStatic<AuditLogHelper> audit = Mockito.mockStatic(AuditLogHelper.class)) {
                context.getState().reset();
                bind(payload);
                Assertions.assertEquals(QueryState.MysqlStateType.OK, context.getState().getStateType(),
                        context.getState().getErrorMessage());
                Assertions.assertEquals(1, executors.constructed().size());
                Mockito.verify(executors.constructed().get(0)).execute();
                checkAudit.accept(audit);
            }
        }
    }
}
