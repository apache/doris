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
import org.apache.doris.catalog.MysqlColType;
import org.apache.doris.common.Config;
import org.apache.doris.common.ErrorCode;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.common.profile.SummaryProfile;
import org.apache.doris.datasource.CatalogMgr;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.mysql.MysqlChannel;
import org.apache.doris.mysql.MysqlClientProtocol;
import org.apache.doris.mysql.MysqlCommand;
import org.apache.doris.mysql.MysqlSerializer;
import org.apache.doris.mysql.privilege.Auth;
import org.apache.doris.nereids.CascadesContext;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.glue.LogicalPlanAdapter;
import org.apache.doris.nereids.parser.AuditSqlRedactor;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.trees.expressions.Cast;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.Placeholder;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLiteral;
import org.apache.doris.nereids.trees.expressions.literal.Literal;
import org.apache.doris.nereids.trees.expressions.literal.NullLiteral;
import org.apache.doris.nereids.trees.expressions.literal.StringLiteral;
import org.apache.doris.nereids.trees.expressions.literal.VarBinaryLiteral;
import org.apache.doris.nereids.trees.plans.PlaceholderId;
import org.apache.doris.nereids.trees.plans.PrepareCommandPlanner;
import org.apache.doris.nereids.trees.plans.commands.PrepareCommand;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.nereids.types.StringType;
import org.apache.doris.nereids.types.VarcharType;
import org.apache.doris.plugin.AuditEvent;
import org.apache.doris.plugin.PluginMgr;
import org.apache.doris.qe.AuditLogHelper;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.OriginStatement;
import org.apache.doris.qe.PreparedStatementContext;
import org.apache.doris.qe.QueryState;
import org.apache.doris.qe.SqlModeHelper;
import org.apache.doris.qe.StmtExecutor;
import org.apache.doris.resource.workloadschedpolicy.WorkloadRuntimeStatusMgr;
import org.apache.doris.thrift.TUniqueId;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedConstruction;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.lang.reflect.Field;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.function.Consumer;
import java.util.stream.IntStream;

public class MysqlConnectProcessorLongDataTest {
    @Test
    public void testUploadHasNoResponseAndPingStillWorks() throws Exception {
        Harness h = new Harness(MysqlColType.MYSQL_TYPE_BLOB);
        h.upload(7, 0, new byte[] {0, (byte) 0xff});
        h.upload(7, 0, new byte[] {1});
        h.upload(123, 0, new byte[] {2}); // Unknown statements must not produce a response either.
        Assertions.assertArrayEquals(new byte[] {0, (byte) 0xff, 1}, h.prepared.getLongData(0));
        Mockito.verify(h.channel, Mockito.never()).sendAndFlush(Mockito.any());
        h.command(ByteBuffer.wrap(new byte[] {(byte) 0x0e}));
        Mockito.verify(h.channel).sendAndFlush(Mockito.any());
    }

    @Test
    public void testExecuteReleasesNormalizedUploadAfterResponse() throws Exception {
        Harness h = new Harness(MysqlColType.MYSQL_TYPE_BLOB);
        h.upload(7, 0, new byte[] {0, (byte) 0xff, (byte) 0x80, 65});
        try (MockedConstruction<StmtExecutor> executors = Mockito.mockConstruction(StmtExecutor.class,
                (executor, construction) -> Mockito.doAnswer(invocation -> {
                    // The complete upload must remain available while execution can forward it.
                    Assertions.assertArrayEquals(new byte[] {0, 1, (byte) 252, 0, 4, 0, (byte) 0xff, (byte) 0x80, 65},
                            MysqlProtocolAdapter.of(h.context).getPrepareExecuteBuffer().array());
                    return null;
                }).when(executor).execute());
                MockedStatic<AuditLogHelper> audit = Mockito.mockStatic(AuditLogHelper.class)) {
            h.command(ByteBuffer.wrap(new byte[] {0x17, 7, 0, 0, 0, 0, 1, 0, 0, 0, 0, 1, (byte) 252, 0}));
            Assertions.assertEquals(QueryState.MysqlStateType.OK, h.context.getState().getStateType(),
                    h.context.getState().getErrorMessage());
            Mockito.verify(executors.constructed().get(0)).execute();
            Mockito.verify(h.channel).sendAndFlush(Mockito.any());
            Assertions.assertFalse(h.prepared.hasLongData());
            Assertions.assertNull(MysqlProtocolAdapter.of(h.context).getPrepareExecuteBuffer());
        }
    }

    @Test
    public void testMixedParametersAndForwardingWithCachedTypes() throws Exception {
        Harness h = new Harness(MysqlColType.MYSQL_TYPE_BLOB, MysqlColType.MYSQL_TYPE_LONG,
                MysqlColType.MYSQL_TYPE_VARSTRING, MysqlColType.MYSQL_TYPE_VARSTRING);
        h.upload(7, 0, new byte[] {0, (byte) 0xff});
        h.upload(7, 0, new byte[] {(byte) 0x80});
        // Split one UTF-8 character across upload packets.
        byte[] text = "中文".getBytes(StandardCharsets.UTF_8);
        h.upload(7, 2, new byte[] {text[0]});
        h.upload(7, 2, java.util.Arrays.copyOfRange(text, 1, text.length));
        // The fourth parameter is NULL. Uploaded parameters have no inline values.
        h.execute(new byte[] {8, 0, 42, 0, 0, 0});
        Assertions.assertEquals(new VarBinaryLiteral(new byte[] {0, (byte) 0xff, (byte) 0x80}), h.bound(0));
        Assertions.assertEquals(new IntegerLiteral(42), h.bound(1));
        Assertions.assertEquals(new StringLiteral("中文"), h.bound(2));
        Assertions.assertInstanceOf(NullLiteral.class, h.bound(3));
        Assertions.assertFalse(h.prepared.hasLongData());

        assertForwardedParameters(h);
    }

    @Test
    public void testForwardInlineParametersWithCachedTypes() throws Exception {
        Harness h = new Harness(MysqlColType.MYSQL_TYPE_VARSTRING, MysqlColType.MYSQL_TYPE_LONG,
                MysqlColType.MYSQL_TYPE_VARSTRING);
        MysqlSerializer initial = MysqlSerializer.newInstance();
        initial.writeInt1(4); // Third parameter is NULL, but still has a cached type.
        initial.writeInt1(1);
        initial.writeInt2(MysqlColType.MYSQL_TYPE_VARSTRING.getCode());
        initial.writeInt2(MysqlColType.MYSQL_TYPE_LONG.getCode() | 0x8000);
        initial.writeInt2(MysqlColType.MYSQL_TYPE_VARSTRING.getCode());
        initial.writeLenEncodedString("first");
        initial.writeInt4(-1);
        h.execute(initial.toArray());
        assertForwardedParameters(h);

        MysqlSerializer cached = MysqlSerializer.newInstance();
        cached.writeInt1(1); // First parameter becomes NULL; third becomes non-NULL.
        cached.writeInt1(0);
        cached.writeInt4(-2);
        cached.writeLenEncodedString("second");
        h.execute(cached.toArray());
        Assertions.assertInstanceOf(NullLiteral.class, h.bound(0));
        Assertions.assertEquals(new StringLiteral("second"), h.bound(2));
        assertForwardedParameters(h);
    }

    @Test
    public void testForwardUpdatedTypesAndAllNullParameters() throws Exception {
        Harness h = new Harness(MysqlColType.MYSQL_TYPE_LONG);
        h.execute(new byte[] {0, 1, 3, 0, 42, 0, 0, 0});
        assertForwardedParameters(h);
        h.execute(new byte[] {0, 0, 43, 0, 0, 0});
        assertForwardedParameters(h);
        h.execute(new byte[] {0, 1, (byte) 253, 0, 1, 65});
        assertForwardedParameters(h);
        h.execute(new byte[] {1, 0});
        Assertions.assertInstanceOf(NullLiteral.class, h.bound(0));
        assertForwardedParameters(h);
        h.execute(new byte[] {0, 0, 1, 66});
        Assertions.assertEquals(new StringLiteral("B"), h.bound(0));
        assertForwardedParameters(h);
    }

    @Test
    public void testForwardDateFollowedByDecimal() throws Exception {
        Harness h = new Harness(MysqlColType.MYSQL_TYPE_DATE, MysqlColType.MYSQL_TYPE_NEWDECIMAL);
        MysqlSerializer initial = MysqlSerializer.newInstance();
        initial.writeInt1(0); // NULL bitmap
        initial.writeInt1(1); // New parameter types
        initial.writeInt2(MysqlColType.MYSQL_TYPE_DATE.getCode());
        initial.writeInt2(MysqlColType.MYSQL_TYPE_NEWDECIMAL.getCode());
        initial.writeInt1(4);
        initial.writeInt2(2024);
        initial.writeInt1(2);
        initial.writeInt1(29);
        initial.writeLenEncodedString("12.34");
        h.execute(initial.toArray());
        Assertions.assertEquals("12.34", ((Literal) h.bound(1)).getStringValue());
        assertForwardedParameters(h);

        // Older Connector/J versions include three zero time bytes in a DATE.
        MysqlSerializer cached = MysqlSerializer.newInstance();
        cached.writeInt1(0);
        cached.writeInt1(0); // Reuse parameter types
        cached.writeInt1(7);
        cached.writeInt2(2025);
        cached.writeInt1(1);
        cached.writeInt1(2);
        cached.writeInt3(0);
        cached.writeLenEncodedString("56.78");
        h.execute(cached.toArray());
        Assertions.assertEquals("2025-01-02", ((Literal) h.bound(0)).getStringValue());
        Assertions.assertEquals("56.78", ((Literal) h.bound(1)).getStringValue());
        assertForwardedParameters(h);

        h.executeError(new byte[] {0, 0, 7, (byte) 0xe8, 7, 2, 29}, "Truncated binary DATE parameter");
        // A NULL date has no length byte. The next execution must still bind the decimal.
        h.execute(new byte[] {1, 0, 1, '9'});
        Assertions.assertInstanceOf(NullLiteral.class, h.bound(0));
        Assertions.assertEquals("9", ((Literal) h.bound(1)).getStringValue());
        assertForwardedParameters(h);
    }

    private static void assertForwardedParameters(Harness follower) throws Exception {
        ByteBuffer forwarded = MysqlProtocolAdapter.of(follower.context).getPrepareExecuteBuffer().duplicate();
        byte[] payload = new byte[forwarded.remaining()];
        forwarded.get(payload);
        // A proxy EXECUTE starts with a fresh PREPARE, without the client's cached parameter types.
        Harness master = new Harness(follower.prepared.command.placeholderCount());
        for (Placeholder placeholder : master.prepared.command.getPlaceholders()) {
            Assertions.assertFalse(placeholder.hasMysqlColType());
        }
        master.execute(payload);
        for (int i = 0; i < follower.prepared.command.placeholderCount(); ++i) {
            Assertions.assertEquals(follower.bound(i), master.bound(i));
            Assertions.assertEquals(follower.prepared.command.getPlaceholders().get(i).getMysqlTypeCode(),
                    master.prepared.command.getPlaceholders().get(i).getMysqlTypeCode());
        }
    }

    @Test
    public void testEmptyUploadAndStatementIsolation() throws Exception {
        Harness h = new Harness(MysqlColType.MYSQL_TYPE_VARSTRING);
        PreparedStatementContext other = new PreparedStatementContext(h.prepared.command, h.context,
                new StatementContext(), "select ?");
        h.context.addPreparedStatementContext("8", other);
        h.upload(8, 0, new byte[] {65});
        h.upload(7, 0, new byte[0]);
        Assertions.assertTrue(h.prepared.hasLongData(0));
        h.execute(new byte[] {0, 0});
        Assertions.assertEquals(new StringLiteral(""), h.bound(0));
        Assertions.assertArrayEquals(new byte[] {65}, other.getLongData(0));
        // The next execution must consume its inline value instead of reusing uploaded data.
        h.execute(new byte[] {0, 0, 1, 66});
        Assertions.assertEquals(new StringLiteral("B"), h.bound(0));
    }

    @Test
    public void testUploadErrorsAreDeferredAndResetClearsThem() throws Exception {
        Harness h = new Harness(MysqlColType.MYSQL_TYPE_VARSTRING);
        h.context.getSessionVariable().maxAllowedPacket = 3;
        h.upload(7, 0, new byte[] {65, 66});
        h.upload(7, 0, new byte[] {67, 68});
        Assertions.assertNotNull(h.prepared.getLongDataError());
        Assertions.assertFalse(h.prepared.hasLongData());
        Mockito.verify(h.channel, Mockito.never()).sendAndFlush(Mockito.any());
        h.executeError(new byte[] {0, 0}, "max_allowed_packet");
        Assertions.assertNull(h.prepared.getLongDataError());
        h.upload(7, 65535, new byte[0]);
        Assertions.assertNotNull(h.prepared.getLongDataError());
        h.processor.handleStmtResetById(7);
        Assertions.assertNull(h.prepared.getLongDataError());
        h.upload(7, 0, new byte[] {65});
        h.processor.handleStmtResetById(7);
        Assertions.assertFalse(h.prepared.hasLongData());
        h.execute(new byte[] {0, 0, 1, 66});
        Assertions.assertEquals(new StringLiteral("B"), h.bound(0));
    }

    @Test
    public void testBindingFailureClearsUploadWithAuditEnabled() throws Exception {
        Harness h = new Harness(MysqlColType.MYSQL_TYPE_LONG);
        h.context.getSessionVariable().enablePreparedStmtAuditLog = true;
        h.upload(7, 0, new byte[] {65});
        h.executeError(new byte[] {0, 0}, "Invalid MySQL type for long data");
        Assertions.assertFalse(h.prepared.hasLongData());
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "UPDATE audit_tbl SET score = ? WHERE id = 7",
            "DELETE FROM audit_tbl WHERE score = ?",
            "UPDATE audit_tbl SET label = 'fixture\\'s note' WHERE id = ?"
    })
    public void testPreparedDmlAuditPreservesSqlAndBindings(String originalSql) throws Exception {
        Harness h = new Harness(MysqlColType.MYSQL_TYPE_LONG);
        h.context.getSessionVariable().enablePreparedStmtAuditLog = true;
        h.context.setCommand(MysqlCommand.COM_STMT_EXECUTE);
        h.context.setStartTime();
        ConnectContext previous = ConnectContext.get();
        h.context.setThreadLocalInfo();
        try (MockedStatic<AuditSqlRedactor> redactor = Mockito.mockStatic(
                AuditSqlRedactor.class, Mockito.CALLS_REAL_METHODS)) {
            var parsed = new NereidsParser().parseMultiple(originalSql).get(0);
            h.prepared.command = new PrepareCommand("7", parsed.first, h.prepared.command.getPlaceholders(),
                    new OriginStatement(originalSql, 0));
            LogicalPlanAdapter statement = new LogicalPlanAdapter(parsed.first, parsed.second);
            h.context.getSessionVariable().setSqlMode(SqlModeHelper.MODE_NO_BACKSLASH_ESCAPES);
            for (boolean failed : new boolean[] {false, true}) {
                int boundValue = failed ? 43 : 42;
                h.context.getState().reset();
                Env env = Mockito.mock(Env.class);
                WorkloadRuntimeStatusMgr sink = Mockito.mock(WorkloadRuntimeStatusMgr.class);
                Mockito.when(env.isMaster()).thenReturn(true);
                Mockito.when(env.getCatalogMgr()).thenReturn(Mockito.mock(CatalogMgr.class));
                Mockito.when(env.getWorkloadRuntimeStatusMgr()).thenReturn(sink);
                try (MockedStatic<Env> currentEnv = Mockito.mockStatic(Env.class);
                        MockedConstruction<StmtExecutor> executors = Mockito.mockConstruction(StmtExecutor.class,
                                (executor, construction) -> {
                                    Mockito.when(executor.getParsedStmt()).thenReturn(statement);
                                    Mockito.when(executor.getSummaryProfile())
                                            .thenReturn(Mockito.mock(SummaryProfile.class));
                                    Mockito.doAnswer(invocation -> {
                                        if (failed) {
                                            h.context.getState().setError("fixture execution error");
                                        }
                                        return null;
                                    }).when(executor).execute();
                                })) {
                    currentEnv.when(Env::getCurrentEnv).thenReturn(env);
                    ByteBuffer parameters = ByteBuffer.wrap(new byte[] {0, 0, (byte) boundValue, 0, 0, 0})
                            .order(ByteOrder.LITTLE_ENDIAN);
                    h.processor.handleExecute(h.prepared.command, 7, h.prepared, parameters, null);
                    Mockito.verify(executors.constructed().get(0)).execute();
                    ArgumentCaptor<AuditEvent> event = ArgumentCaptor.forClass(AuditEvent.class);
                    Mockito.verify(sink).submitFinishQueryToAudit(event.capture());
                    Assertions.assertEquals("EXECUTE `7` USING " + boundValue + " /*originalSql = " + originalSql + "*/",
                            event.getValue().stmt);
                    Assertions.assertEquals(SqlModeHelper.MODE_NO_BACKSLASH_ESCAPES,
                            h.context.getSessionVariable().getSqlMode());
                    if (failed) {
                        Assertions.assertEquals("fixture execution error", event.getValue().errorMessage);
                    }
                }
            }
            redactor.verify(() -> AuditSqlRedactor.redactCommand(originalSql, false), Mockito.times(1));
        } finally {
            if (previous == null) {
                ConnectContext.remove();
            } else {
                previous.setThreadLocalInfo();
            }
        }
    }

    // query_audit_always_on: the FE that received a COM_STMT_EXECUTE audits it, although the session does not ask to.
    @Test
    public void testAlwaysOnAuditsExecuteWithoutSessionSwitch() throws Throwable {
        withAlwaysOn(true, () -> {
            Harness h = new Harness(MysqlColType.MYSQL_TYPE_LONG);
            Assertions.assertFalse(h.context.getSessionVariable().isEnablePreparedStmtAuditLog());
            h.context.setSqlHash("previous-query-hash");
            try (MockedConstruction<StmtExecutor> executors = Mockito.mockConstruction(StmtExecutor.class)) {
                ByteBuffer params = ByteBuffer.wrap(new byte[] {0, 1, 3, 0, 42, 0, 0, 0})
                        .order(ByteOrder.LITTLE_ENDIAN);
                AuditEvent event = captureAudit(h, () -> h.processor.handleExecute(h.prepared.command, 7,
                        h.prepared, params, null));
                Mockito.verify(executors.constructed().get(0)).execute();
                Assertions.assertEquals("EXECUTE `7` USING 42 /*originalSql = select ?*/", event.stmt);
                Assertions.assertEquals("1fe1379fe2a31b8d16219655761820a2", event.sqlHash);
            }
            Assertions.assertEquals("previous-query-hash", h.context.getSqlHash());
        });
    }

    // The master leaves an execution forwarded to it to the FE that received it, even when the forwarded session asks
    // for prepared statement audit. With the policy off, it audits such an execution as before.
    @Test
    public void testAlwaysOnLeavesForwardedExecuteToReceivingFe() throws Throwable {
        withAlwaysOn(true, () -> {
            Harness master = new Harness(1);
            master.context.getSessionVariable().enablePreparedStmtAuditLog = true;
            master.execute(new byte[] {0, 1, 3, 0, 42, 0, 0, 0}, audit -> {
                audit.verify(() -> AuditLogHelper.updateMetrics(master.context));
                audit.verifyNoMoreInteractions();
            });
        });
        withAlwaysOn(false, () -> {
            Harness master = new Harness(1);
            master.context.getSessionVariable().enablePreparedStmtAuditLog = true;
            master.execute(new byte[] {0, 1, 3, 0, 42, 0, 0, 0}, audit -> audit.verify(
                    () -> AuditLogHelper.logPreparedAuditLog(Mockito.same(master.context), Mockito.same(master.prepared),
                            Mockito.isNull(), Mockito.isNull(), Mockito.isNull(), Mockito.argThat(display -> display != null
                                    && display.get().equals("EXECUTE `7` USING 42")))));
        });
    }

    // An execution that fails before its executor exists, here on its uploaded data, is audited with the statement it
    // was prepared from, and without the query id of the connection's previous statement.
    @Test
    public void testAlwaysOnAuditsExecuteFailedOnUploadedData() throws Throwable {
        withAlwaysOn(true, () -> {
            Harness h = new Harness(MysqlColType.MYSQL_TYPE_VARSTRING);
            h.context.getSessionVariable().maxAllowedPacket = 3;
            h.upload(7, 0, new byte[] {65, 66});
            h.upload(7, 0, new byte[] {67, 68});
            Assertions.assertNotNull(h.context.queryId());
            h.executeError(new byte[] {0, 0}, "max_allowed_packet", audit -> audit.verify(() -> AuditLogHelper
                    .logPreparedAuditLog(Mockito.same(h.context), Mockito.same(h.prepared),
                            Mockito.isNull(), Mockito.isNull(), Mockito.eq("1fe1379fe2a31b8d16219655761820a2"), Mockito.isNull())));
            Assertions.assertNull(h.context.queryId());
        });
    }

    // The same for an execution whose parameters fail to bind.
    @Test
    public void testAlwaysOnAuditsExecuteFailedOnBinding() throws Throwable {
        withAlwaysOn(true, () -> {
            Harness h = new Harness(MysqlColType.MYSQL_TYPE_LONG);
            h.upload(7, 0, new byte[] {65});
            h.executeError(new byte[] {0, 0}, "Invalid MySQL type for long data", audit -> audit.verify(
                    () -> AuditLogHelper.logPreparedAuditLog(Mockito.same(h.context), Mockito.same(h.prepared),
                            Mockito.isNull(), Mockito.isNull(), Mockito.eq("1fe1379fe2a31b8d16219655761820a2"), Mockito.isNull())));
        });
    }

    @Test
    public void testAlwaysOnEarlyFailuresDoNotReusePreviousStatementIdentity() throws Throwable {
        withAlwaysOn(true, () -> {
            for (MysqlColType type : new MysqlColType[] {MysqlColType.MYSQL_TYPE_LONG,
                    MysqlColType.MYSQL_TYPE_VARSTRING}) {
                Harness h = new Harness(type);
                h.context.getSessionVariable().maxAllowedPacket = 1;
                h.upload(7, 0, new byte[] {65});
                if (type == MysqlColType.MYSQL_TYPE_VARSTRING) {
                    h.upload(7, 0, new byte[] {66});
                }
                // An unrelated COM_QUERY left this identity on the same connection.
                h.context.setStmtId(42);
                h.context.setSqlHash("previous-query-hash");
                h.context.setCurrentUserIdentity(UserIdentity.ROOT);
                h.context.setStartTime();
                h.context.getState().reset();

                Env env = Mockito.mock(Env.class);
                Mockito.when(env.getCatalogMgr()).thenReturn(Mockito.mock(CatalogMgr.class));
                WorkloadRuntimeStatusMgr statusMgr = Mockito.mock(WorkloadRuntimeStatusMgr.class);
                Mockito.when(env.getWorkloadRuntimeStatusMgr()).thenReturn(statusMgr);
                try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class)) {
                    mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
                    h.processor.handleExecute(h.prepared.command, 7, h.prepared,
                            ByteBuffer.wrap(new byte[] {0, 0}).order(ByteOrder.LITTLE_ENDIAN), null);

                    ArgumentCaptor<AuditEvent> event = ArgumentCaptor.forClass(AuditEvent.class);
                    Mockito.verify(statusMgr).submitFinishQueryToAudit(event.capture());
                    Assertions.assertEquals("ERR", event.getValue().state);
                    Assertions.assertEquals("select ?", event.getValue().stmt);
                    Assertions.assertEquals("NaN", event.getValue().queryId);
                    Assertions.assertEquals(0, event.getValue().stmtId);
                    Assertions.assertEquals("1fe1379fe2a31b8d16219655761820a2", event.getValue().sqlHash);
                }
                h.context.setQueryId(new TUniqueId(8L, 8L));
                h.execute(new byte[] {0, 1, 3, 0, 42, 0, 0, 0});
                Assertions.assertEquals("previous-query-hash", h.context.getSqlHash());
            }
        });
    }

    @Test
    public void testAlwaysOnExecutePreservesEffectivePreparationHash() throws Throwable {
        withAlwaysOn(true, () -> {
            ConnectContext context = new ConnectContext();
            context.setSqlHash("effective-sql-conversion-fallback-hash");
            Harness h = new Harness(context, List.of(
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
                Harness h = new Harness(new ConnectContext(), List.of(), plan, sql);
                h.context.getSessionVariable().enablePreparedStmtAuditLog = !alwaysOn;
                if (alwaysOn) {
                    h.prepared.setLongDataError("Synthetic input failure");
                    AuditEvent failed = captureAudit(h, () -> h.processor.handleExecute(h.prepared.command, 7,
                            h.prepared, ByteBuffer.allocate(0), null));
                    Assertions.assertEquals("ERR", failed.state);
                    Assertions.assertEquals(maskedSql, failed.stmt);
                    h.context.getState().reset();
                }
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
    public void testPreparedAuditUsesInitialLexerModeBeforeSetVarHint() throws Exception {
        Harness h = new Harness();
        h.context.setCurrentUserIdentity(UserIdentity.ROOT);
        h.context.getSessionVariable().setSqlMode(SqlModeHelper.MODE_DEFAULT);
        h.context.getSessionVariable().setEnableSqlCache(false);
        h.context.getSessionVariable().enablePreparedStmtAuditLog = true;
        h.context.getSessionVariable().setPipelineTaskNum("1");
        Env env = Mockito.mock(Env.class);
        InternalCatalog catalog = Mockito.mock(InternalCatalog.class);
        Mockito.when(catalog.getName()).thenReturn(InternalCatalog.INTERNAL_CATALOG_NAME);
        Mockito.when(env.getInternalCatalog()).thenReturn(catalog);
        h.context.setEnv(env);
        WorkloadRuntimeStatusMgr sink = Mockito.mock(WorkloadRuntimeStatusMgr.class);
        CatalogMgr catalogs = Mockito.mock(CatalogMgr.class);
        Mockito.when(catalogs.getCatalog(InternalCatalog.INTERNAL_CATALOG_NAME)).thenReturn(catalog);
        Mockito.when(env.isMaster()).thenReturn(true);
        Mockito.when(env.getCatalogMgr()).thenReturn(catalogs);
        Mockito.when(env.getPluginMgr()).thenReturn(Mockito.mock(PluginMgr.class));
        Mockito.when(env.getWorkloadRuntimeStatusMgr()).thenReturn(sink);
        CascadesContext cascades = Mockito.mock(CascadesContext.class);
        LogicalPlan planned = Mockito.mock(LogicalPlan.class);
        Mockito.when(cascades.getRewritePlan()).thenReturn(planned);
        Mockito.when(planned.getOutput()).thenReturn(List.of());

        String sql = "SELECT /*+ SET_VAR(sql_mode='NO_BACKSLASH_ESCAPES') */ 'fixture\\'s note', ?";
        byte[] sqlBytes = sql.getBytes(StandardCharsets.UTF_8);
        ByteBuffer preparePacket = ByteBuffer.allocate(1 + sqlBytes.length).put((byte) 0x16).put(sqlBytes).flip();
        long statementId = h.context.getPreparedStmtId();
        ConnectContext previous = ConnectContext.get();
        h.context.setThreadLocalInfo();
        try (MockedStatic<Env> currentEnv = Mockito.mockStatic(Env.class)) {
            currentEnv.when(Env::getCurrentEnv).thenReturn(env);
            try (MockedConstruction<PrepareCommandPlanner> planners = Mockito.mockConstruction(
                    PrepareCommandPlanner.class, (planner, construction) -> {
                        Assertions.assertEquals(SqlModeHelper.MODE_NO_BACKSLASH_ESCAPES,
                                h.context.getSessionVariable().getSqlMode());
                        Mockito.when(planner.getCascadesContext()).thenReturn(cascades);
                    })) {
                h.command(preparePacket);
                Assertions.assertEquals(1, planners.constructed().size(), h.context.getState()::getErrorMessage);
            }
            PreparedStatementContext prepared = h.context.getPreparedStementContext(String.valueOf(statementId));
            Assertions.assertNotNull(prepared, h.context.getState().getErrorMessage());
            Assertions.assertEquals(SqlModeHelper.MODE_DEFAULT, h.context.getSessionVariable().getSqlMode());
            Long prepareSqlMode = Deencapsulation.getField(prepared, "prepareSqlMode");
            Assertions.assertEquals(SqlModeHelper.MODE_DEFAULT, prepareSqlMode);

            Mockito.clearInvocations(sink);
            LogicalPlanAdapter statement = new LogicalPlanAdapter(
                    prepared.command.getLogicalPlan(), prepared.getStatementContext());
            try (MockedConstruction<StmtExecutor> executors = Mockito.mockConstruction(StmtExecutor.class,
                    (executor, construction) -> {
                        Mockito.when(executor.getParsedStmt()).thenReturn(statement);
                        Mockito.when(executor.getSummaryProfile()).thenReturn(Mockito.mock(SummaryProfile.class));
                    })) {
                ByteBuffer executePacket = ByteBuffer.allocate(18).order(ByteOrder.LITTLE_ENDIAN);
                executePacket.put((byte) 0x17).putInt((int) statementId).put((byte) 0).putInt(1);
                executePacket.put((byte) 0).put((byte) 1).putChar((char) MysqlColType.MYSQL_TYPE_LONG.getCode());
                executePacket.putInt(42).flip();
                h.command(executePacket);
                Mockito.verify(executors.constructed().get(0)).execute();
            }
            ArgumentCaptor<AuditEvent> event = ArgumentCaptor.forClass(AuditEvent.class);
            Mockito.verify(sink).submitFinishQueryToAudit(event.capture());
            Assertions.assertEquals("EXECUTE `" + statementId + "` USING 42 /*originalSql = " + sql + "*/",
                    event.getValue().stmt);
            Assertions.assertEquals(SqlModeHelper.MODE_DEFAULT, h.context.getSessionVariable().getSqlMode());
        } finally {
            if (previous == null) {
                ConnectContext.remove();
            } else {
                previous.setThreadLocalInfo();
            }
        }
    }

    @Test
    public void testPreparedAuditKeepsMaskingAcrossSqlModeChange() throws Throwable {
        withAlwaysOn(true, () -> {
            String sql = "CREATE USER 'audit_fixture' IDENTIFIED BY 'sample\\'phrase'";
            LogicalPlan plan = ((LogicalPlanAdapter) new NereidsParser().parseSQL(sql).get(0)).getLogicalPlan();
            Harness h = new Harness(new ConnectContext(), List.of(), plan, sql);
            h.context.getSessionVariable().setSqlMode(SqlModeHelper.MODE_NO_BACKSLASH_ESCAPES);
            h.context.setEffectiveCloudCluster("previous-statement-group");
            h.prepared.setLongDataError("Synthetic input failure");
            ConnectContext previous = ConnectContext.get();
            h.context.setThreadLocalInfo();
            try {
                AuditEvent event = captureAudit(h, () -> h.processor.handleExecute(h.prepared.command, 7,
                        h.prepared, ByteBuffer.allocate(0), null));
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
        return packet.put((byte) 0x17).putInt(8).put((byte) 0).putInt(1).flip();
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

    // With the policy off, neither failure is audited, as before.
    @Test
    public void testFailedExecuteIsNotAuditedWhenAlwaysOnIsOff() throws Throwable {
        withAlwaysOn(false, () -> {
            Harness h = new Harness(MysqlColType.MYSQL_TYPE_LONG);
            h.context.getSessionVariable().enablePreparedStmtAuditLog = true;
            h.upload(7, 0, new byte[] {65});
            h.executeError(new byte[] {0, 0}, "Invalid MySQL type for long data", audit -> {
                audit.verify(() -> AuditLogHelper.updateMetrics(h.context));
                audit.verifyNoMoreInteractions();
            });
            h.context.getSessionVariable().maxAllowedPacket = 3;
            h.upload(7, 0, new byte[] {65, 66});
            h.upload(7, 0, new byte[] {67, 68});
            h.executeError(new byte[] {0, 0}, "max_allowed_packet", audit -> audit.verifyNoInteractions());
        });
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

    @Test
    public void testMalformedUploadAndCloseHaveNoResponse() throws Exception {
        Harness h = new Harness(MysqlColType.MYSQL_TYPE_VARSTRING);
        h.command(ByteBuffer.wrap(new byte[] {0x18}));
        h.command(ByteBuffer.wrap(new byte[] {0x18, 7, 0, 0, 0}));
        Assertions.assertNotNull(h.prepared.getLongDataError());
        Mockito.verify(h.channel, Mockito.never()).sendAndFlush(Mockito.any());
        h.processor.handleStmtResetById(7);
        h.upload(7, 0, new byte[] {65});
        h.context.setThreadLocalInfo();
        try {
            h.command(ByteBuffer.wrap(new byte[] {0x19, 7, 0, 0, 0}));
            Assertions.assertNull(h.context.getPreparedStementContext("7"));
            Mockito.verify(h.channel, Mockito.never()).sendAndFlush(Mockito.any());
        } finally {
            ConnectContext.remove();
        }
    }

    @Test
    public void testUploadOverridesNullBitmap() throws Exception {
        Harness h = new Harness(MysqlColType.MYSQL_TYPE_VARSTRING);
        h.upload(7, 0, new byte[] {65});
        h.execute(new byte[] {1, 0});
        Assertions.assertEquals(new StringLiteral("A"), h.bound(0));
        Assertions.assertEquals(0, MysqlProtocolAdapter.of(h.context).getPrepareExecuteBuffer().get(0));
    }

    @Test
    public void testBlobTypesPreserveBytes() throws Exception {
        for (MysqlColType type : new MysqlColType[] {MysqlColType.MYSQL_TYPE_TINY_BLOB,
                MysqlColType.MYSQL_TYPE_MEDIUM_BLOB, MysqlColType.MYSQL_TYPE_LONG_BLOB,
                MysqlColType.MYSQL_TYPE_BLOB}) {
            MysqlSerializer value = MysqlSerializer.newInstance();
            byte[] bytes = new byte[] {0, (byte) 0x80, (byte) 0xff, 65};
            value.writeLenEncodedBytes(bytes);
            Assertions.assertEquals(new VarBinaryLiteral(bytes),
                    MysqlBinaryParameters.getLiteralByMysqlType(type, false, value.toByteBuffer()));
        }
    }

    @Test
    public void testUploadedBlobIsBinaryEvenIfItHoldsText() throws Exception {
        byte[] text = "中文".getBytes(StandardCharsets.UTF_8);
        Harness h = new Harness(MysqlColType.MYSQL_TYPE_BLOB);
        h.upload(7, 0, text);
        h.execute(new byte[] {0, 0});
        Assertions.assertEquals(new VarBinaryLiteral(text), h.bound(0));
    }

    @Test
    public void testStringWireTypesPreserveBinaryUploadsAndForwarding() throws Exception {
        for (MysqlColType type : new MysqlColType[] {MysqlColType.MYSQL_TYPE_STRING,
                MysqlColType.MYSQL_TYPE_VARSTRING, MysqlColType.MYSQL_TYPE_VARCHAR}) {
            Harness h = new Harness(type, MysqlColType.MYSQL_TYPE_LONG);
            byte[] bytes = new byte[] {0, (byte) 0x80, (byte) 0xff, 65, (byte) 0xc3, 40};
            h.upload(7, 0, new byte[] {0, (byte) 0x80});
            h.upload(7, 0, new byte[] {(byte) 0xff, 65, (byte) 0xc3, 40});
            h.execute(new byte[] {0, 0, 42, 0, 0, 0});
            Expression expected = new Cast(new VarBinaryLiteral(bytes), type == MysqlColType.MYSQL_TYPE_VARCHAR
                    ? VarcharType.createVarcharType(bytes.length) : StringType.INSTANCE);
            Assertions.assertEquals(expected, h.bound(0));
            Assertions.assertEquals(new IntegerLiteral(42), h.bound(1));
            assertForwardedParameters(h);

            MysqlSerializer inline = MysqlSerializer.newInstance();
            inline.writeInt1(0);
            inline.writeInt1(0); // Reuse the parameter types cached by the upload execution.
            inline.writeLenEncodedBytes(bytes);
            inline.writeInt4(43);
            h.execute(inline.toArray());
            Assertions.assertEquals(expected, h.bound(0));
            Assertions.assertEquals(new IntegerLiteral(43), h.bound(1));
            assertForwardedParameters(h);
        }
    }

    @Test
    public void testTruncatedBlobFailsBinding() {
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> MysqlBinaryParameters.getLiteralByMysqlType(MysqlColType.MYSQL_TYPE_BLOB, false,
                        ByteBuffer.wrap(new byte[] {5, 65})));
    }

    @Test
    public void testForwardedPrepareUsesParserContext() throws Exception {
        ConnectContext context = MysqlClientProtocol.newForwardReplay("session-1").getConnectContext();
        OriginStatement sql = new OriginStatement("SELECT HEX(?)", 0);
        StmtExecutor executor = new StmtExecutor(context, sql, true);
        StatementContext constructorContext = context.getStatementContext();
        StatementContext parsedContext = new StatementContext(context, sql);
        parsedContext.setPrepareStage(true);
        LogicalPlan plan = Mockito.mock(LogicalPlan.class);
        executor.setParsedStmt(new LogicalPlanAdapter(plan, parsedContext));
        context.setStatementContext(parsedContext);
        CascadesContext cascades = Mockito.mock(CascadesContext.class);
        Mockito.when(cascades.getRewritePlan()).thenReturn(plan);
        Mockito.when(plan.getOutput()).thenReturn(List.of());
        try (MockedConstruction<PrepareCommandPlanner> planners = Mockito.mockConstruction(
                PrepareCommandPlanner.class, (planner, construction) -> {
                    Assertions.assertSame(parsedContext, construction.arguments().get(0));
                    Mockito.when(planner.getCascadesContext()).thenReturn(cascades);
                })) {
            Assertions.assertFalse(constructorContext.isPrepareStage());
            Assertions.assertTrue(executor.planPrepareStatementSlots().isEmpty());
            Assertions.assertEquals(1, planners.constructed().size());
        }
    }

    private static class Harness {
        private final ConnectContext context;
        private final MysqlChannel channel = Mockito.mock(MysqlChannel.class);
        private final MysqlConnectProcessor processor;
        private final PreparedStatementContext prepared;

        Harness(MysqlColType... types) throws Exception {
            this(new ConnectContext(), IntStream.range(0, types.length)
                    .mapToObj(i -> new Placeholder(new PlaceholderId(i), types[i].getCode())).toList());
        }

        Harness(int parameterCount) throws Exception {
            this(MysqlClientProtocol.newForwardReplay("session-1").getConnectContext(),
                    IntStream.range(0, parameterCount)
                            .mapToObj(i -> new Placeholder(new PlaceholderId(i))).toList());
        }

        private Harness(ConnectContext context, List<Placeholder> placeholders) throws Exception {
            this(context, placeholders, null, "select ?");
        }

        private Harness(ConnectContext context, List<Placeholder> placeholders, LogicalPlan plan, String sql)
                throws Exception {
            this.context = context;
            Field adapter = ConnectContext.class.getDeclaredField("protocolAdapter");
            adapter.setAccessible(true);
            adapter.set(context, new MysqlProtocolAdapter(channel));
            Mockito.when(channel.getSerializer()).thenReturn(MysqlSerializer.newInstance());
            context.getSessionVariable().enableServeSidePreparedStatement = true;
            PrepareCommand command = new PrepareCommand("7", plan, placeholders, new OriginStatement(sql, 0));
            prepared = new PreparedStatementContext(command, context, new StatementContext(), sql,
                    context.getSessionVariable().getSqlMode());
            context.addPreparedStatementContext("7", prepared);
            // The query id the COM_STMT_PREPARE of the statement left on the connection; the mocked executors
            // below never execute, so they do not set one.
            context.setQueryId(new TUniqueId(7L, 7L));
            processor = new MysqlConnectProcessor(context) {
                @Override
                protected void resolveWorkloadGroupName() {
                }
            };
        }

        void upload(int statement, int parameter, byte[] bytes) throws Exception {
            ByteBuffer packet = ByteBuffer.allocate(7 + bytes.length).order(ByteOrder.LITTLE_ENDIAN);
            packet.put((byte) 0x18);
            packet.putInt(statement).putShort((short) parameter).put(bytes).flip();
            command(packet);
            Assertions.assertEquals(QueryState.MysqlStateType.NOOP, context.getState().getStateType());
        }

        void command(ByteBuffer packet) throws Exception {
            Mockito.when(channel.fetchOnePacket()).thenReturn(packet);
            processor.processOnce();
        }

        void execute(byte[] payload) throws Exception {
            execute(payload, audit -> { });
        }

        // checkAudit verifies the calls the execution made to the mocked AuditLogHelper.
        void execute(byte[] payload, Consumer<MockedStatic<AuditLogHelper>> checkAudit) throws Exception {
            try (MockedConstruction<StmtExecutor> executors = Mockito.mockConstruction(StmtExecutor.class);
                    MockedStatic<AuditLogHelper> audit = Mockito.mockStatic(AuditLogHelper.class)) {
                context.getState().reset();
                processor.handleExecute(prepared.command, 7, prepared,
                        ByteBuffer.wrap(payload).order(ByteOrder.LITTLE_ENDIAN), null);
                Assertions.assertEquals(QueryState.MysqlStateType.OK, context.getState().getStateType(),
                        context.getState().getErrorMessage());
                Assertions.assertEquals(1, executors.constructed().size());
                Mockito.verify(executors.constructed().get(0)).execute();
                checkAudit.accept(audit);
            }
        }

        void executeError(byte[] payload, String message) throws Exception {
            executeError(payload, message, audit -> { });
        }

        void executeError(byte[] payload, String message, Consumer<MockedStatic<AuditLogHelper>> checkAudit)
                throws Exception {
            try (MockedStatic<AuditLogHelper> audit = Mockito.mockStatic(AuditLogHelper.class)) {
                context.getState().reset();
                processor.handleExecute(prepared.command, 7, prepared,
                        ByteBuffer.wrap(payload).order(ByteOrder.LITTLE_ENDIAN), null);
                Assertions.assertEquals(QueryState.MysqlStateType.ERR, context.getState().getStateType());
                Assertions.assertTrue(context.getState().getErrorMessage().contains(message),
                        context.getState().getErrorMessage());
                checkAudit.accept(audit);
            }
        }

        Expression bound(int parameter) {
            return prepared.getStatementContext().getIdToPlaceholderRealExpr()
                    .get(prepared.command.getPlaceholders().get(parameter).getPlaceholderId());
        }
    }
}
