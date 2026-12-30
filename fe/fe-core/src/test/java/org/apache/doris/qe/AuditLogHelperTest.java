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
import org.apache.doris.common.Status;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.common.profile.SummaryProfile;
import org.apache.doris.datasource.CatalogIf;
import org.apache.doris.datasource.CatalogMgr;
import org.apache.doris.metric.MetricRepo;
import org.apache.doris.mysql.MysqlCommand;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.glue.LogicalPlanAdapter;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.trees.plans.commands.NeedAuditEncryption;
import org.apache.doris.nereids.trees.plans.commands.PrepareCommand;
import org.apache.doris.nereids.trees.plans.commands.insert.AbstractInsertExecutor;
import org.apache.doris.nereids.trees.plans.commands.insert.InsertIntoTableCommand;
import org.apache.doris.plugin.AuditEvent;
import org.apache.doris.plugin.audit.AuditLoader;
import org.apache.doris.plugin.audit.AuditLogBuilder;
import org.apache.doris.resource.workloadschedpolicy.WorkloadRuntimeStatusMgr;

import com.google.common.base.Strings;
import org.apache.commons.codec.digest.DigestUtils;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.List;

public class AuditLogHelperTest {
    private static final String PLACEHOLDER = "synthetic-audit-credential";

    @BeforeAll
    public static void setUp() {
        FeConstants.runningUnitTest = true;
        MetricRepo.init();
    }

    private ConnectContext createMockContext(boolean isQuery, boolean isInternal) {
        ConnectContext ctx = new ConnectContext();
        ctx.setStartTime();
        ctx.setCurrentUserIdentity(UserIdentity.ROOT);
        ctx.getState().setIsQuery(isQuery);
        ctx.getState().setInternal(isInternal);
        return ctx;
    }

    @Test
    public void testUpdateMetricsQueryOk() {
        ConnectContext ctx = createMockContext(true, false);
        ctx.getState().setOk(0, 0, "");

        long before = MetricRepo.COUNTER_QUERY_ALL.getValue();
        AuditLogHelper.updateMetrics(ctx);
        long after = MetricRepo.COUNTER_QUERY_ALL.getValue();

        Assertions.assertEquals(1, after - before);
    }

    @Test
    public void testUpdateMetricsQueryErr() {
        ConnectContext ctx = createMockContext(true, false);
        ctx.getState().setError("test error");

        long beforeAll = MetricRepo.COUNTER_QUERY_ALL.getValue();
        long beforeErr = MetricRepo.COUNTER_QUERY_ERR.getValue();
        AuditLogHelper.updateMetrics(ctx);
        long afterAll = MetricRepo.COUNTER_QUERY_ALL.getValue();
        long afterErr = MetricRepo.COUNTER_QUERY_ERR.getValue();

        Assertions.assertEquals(1, afterAll - beforeAll);
        Assertions.assertEquals(1, afterErr - beforeErr);
    }

    @Test
    public void testUpdateMetricsNotQuery() {
        // INSERT scenario: isQuery = false, counters should not change
        ConnectContext ctx = createMockContext(false, false);
        ctx.getState().setOk(1, 0, "");

        long before = MetricRepo.COUNTER_QUERY_ALL.getValue();
        AuditLogHelper.updateMetrics(ctx);
        long after = MetricRepo.COUNTER_QUERY_ALL.getValue();

        Assertions.assertEquals(0, after - before);
    }

    @Test
    public void testUpdateMetricsDebugModeShortCircuit() {
        boolean original = Config.enable_bdbje_debug_mode;
        try {
            Config.enable_bdbje_debug_mode = true;

            ConnectContext ctx = createMockContext(true, false);
            ctx.getState().setOk(0, 0, "");

            long before = MetricRepo.COUNTER_QUERY_ALL.getValue();
            AuditLogHelper.updateMetrics(ctx);
            long after = MetricRepo.COUNTER_QUERY_ALL.getValue();

            Assertions.assertEquals(0, after - before);
        } finally {
            Config.enable_bdbje_debug_mode = original;
        }
    }

    @Test
    public void testSuccessfulAlterUserEnqueuesMaskedAuditEvent() {
        assertCredentialMaskedInBothSinks("ALTER USER 'audit_user' IDENTIFIED BY '<credential>'");
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "CREATE ENCRYPTKEY audit_key AS '<credential>'",
            "CREATE CATALOG audit_catalog PROPERTIES ('s3.access_key'='<credential>',"
                    + " 's3.secret_key'='<credential>')",
            "CREATE CATALOG audit_catalog PROPERTIES (BINARY ' s3.access_key '=BINARY '<credential>',"
                    + " BINARY 'S3.SECRET_KEY'='<credential>')",
            "ADMIN SET ENCRYPTION ROOT KEY PROPERTIES ('ak'='<credential>', 'sk'='<credential>')",
            "ADMIN SET ENCRYPTION ROOT KEY PROPERTIES (BINARY 'sk'=BINARY '<credential>')",
            "ADMIN ROTATE TDE ROOT KEY PROPERTIES ('doris_tde_key_password'='<credential>')",
            "CREATE ROUTINE LOAD test.audit_job ON audit_tbl FROM KAFKA"
                    + " ('kafka_topic'='public-topic', 'property.sasl.jaas.config'='<credential>')",
            "ALTER ROUTINE LOAD FOR test.audit_job FROM KAFKA ('property.ssl.key.pem'='<credential>')",
            "CREATE CATALOG audit_catalog PROPERTIES ('jdbc_url'='jdbc:mysql://host/db?password=<credential>')",
            "CREATE REPOSITORY audit_repo WITH S3 ON LOCATION 's3://bucket/path?token=<credential>'"
                    + " PROPERTIES ('s3.endpoint'='https://s3.us-east-1.amazonaws.com', 's3.region'='us-east-1',"
                    + " 's3.access_key'='<credential>', 's3.secret_key'='<credential>')",
            "INSTALL PLUGIN FROM 'https://host/plugin.zip?token=<credential>'",
            "INSTALL PLUGIN FROM `https://example.invalid/plugin.zip?token=<credential>`",
            "SET LDAP_ADMIN_PASSWORD = PASSWORD('<credential>')"
    })
    public void testCommandCredentialsMaskedInBothAuditSinks(String template) {
        assertCredentialMaskedInBothSinks(template);
        String sql = template.replace("<credential>", PLACEHOLDER);
        String feLogSql = NeedAuditEncryption.maskSql(sql, true);
        Assertions.assertFalse(feLogSql.contains(PLACEHOLDER));
        Assertions.assertTrue(feLogSql.contains("*XXX"));
    }

    @Test
    public void testFailedCredentialCommandMasksStatementAndErrorInBothAuditSinks() {
        String sql = "CREATE ENCRYPTKEY audit_key AS '" + PLACEHOLDER + "'";
        ConnectContext ctx = createMockContext(false, false);
        ctx.getState().setError("Cannot process " + PLACEHOLDER);
        AuditEvent event = captureAuditEvent(ctx, sql, null);
        Assertions.assertEquals("CREATE ENCRYPTKEY audit_key AS \"*XXX\"", event.stmt);
        Assertions.assertEquals("Statement failed (credential details redacted)", event.errorMessage);
        assertMaskedInBothSinks(event);
    }

    @Test
    public void testAuditPreservesOrdinaryCommandText() {
        String sql = "CREATE ROLE audit_role COMMENT 'public note'";
        AuditEvent event = successfulCommandEvent(sql);
        Assertions.assertEquals(sql, event.stmt);
    }

    @Test
    public void testNonPreparedAuditUsesOriginalLexerMode() {
        String sql = "SET sql_mode = 'NO_BACKSLASH_ESCAPES', @note = concat('a\\'b')";
        LogicalPlanAdapter statement = SqlModeHelper.withSqlMode(SqlModeHelper.MODE_DEFAULT,
                () -> (LogicalPlanAdapter) new NereidsParser().parseSQL(sql).get(0));
        ConnectContext ctx = createMockContext(false, false);
        ctx.getState().setOk();

        SqlModeHelper.withSqlMode(SqlModeHelper.MODE_NO_BACKSLASH_ESCAPES, () -> {
            Assertions.assertEquals(sql, captureAuditEvent(ctx, sql, statement).stmt);
            Assertions.assertEquals(SqlModeHelper.MODE_NO_BACKSLASH_ESCAPES, SqlModeHelper.readingMode());
            return null;
        });
    }

    @Test
    public void testAuditPreservesUnplannedMultiStatementTextAndError() {
        String sql = "SET @note = 'public; note'; SHOW DATABASES";
        ConnectContext ctx = createMockContext(false, false);
        ctx.getState().setError("ordinary diagnostic");

        AuditEvent event = captureAuditEvent(ctx, sql, null);
        Assertions.assertEquals(sql, event.stmt);
        Assertions.assertEquals("ordinary diagnostic", event.errorMessage);
    }

    @Test
    public void testNonCommandAuditSuppressesErrorDetailsForCredentialProperties() {
        String sql = "SELECT * FROM S3('s3.access_key' = '*XXX')";
        LogicalPlanAdapter statement = (LogicalPlanAdapter) new NereidsParser().parseSQL(sql).get(0);
        ConnectContext ctx = createMockContext(true, false);
        ctx.getState().setError("source unavailable");

        AuditEvent event = captureAuditEvent(ctx, sql, statement);
        Assertions.assertEquals("Statement failed (credential details redacted)", event.errorMessage);
    }

    @Test
    public void testAuditPreservesExistingPropertyListRendering() {
        String sql = "CREATE CATALOG audit_catalog PROPERTIES (BINARY ' comment '=BINARY 'keep', "
                + "'password'='" + PLACEHOLDER + "')";
        AuditEvent event = successfulCommandEvent(sql);
        Assertions.assertEquals("CREATE CATALOG audit_catalog PROPERTIES (\"comment\" = \"keep\","
                + " \"password\" = \"*XXX\")", event.stmt);
        assertMaskedInBothSinks(event);
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "CREATE CATALOG audit_catalog PROPERTIES ('s3.secret_key'='<credential>')",
            "CREATE CATALOG audit_catalog PROPERTIES ('jdbc_url'=?)",
            "CREATE CATALOG audit_catalog PROPERTIES (?='public-value')"
    })
    public void testPreparedAuditMasksCredentialPropertiesBeforeRenderingBindings(String template) {
        String sql = template.replace("<credential>", PLACEHOLDER);
        ConnectContext ctx = createMockContext(false, false);
        ctx.getState().setError("Cannot process " + PLACEHOLDER);
        AuditEvent event = captureAuditEvent(() -> AuditLogHelper.logPreparedAuditLog(
                ctx, preparedAuditContext(ctx, sql), null, null, null, () -> {
                    throw new AssertionError("Credential-bearing statements must skip binding display");
                }));
        Assertions.assertTrue(event.stmt.contains("*XXX"));
        Assertions.assertEquals("Statement failed (credential details redacted)", event.errorMessage);
        assertMaskedInBothSinks(event);
    }

    @Test
    public void testPreparedAuditMasksUnparseableSql() {
        ConnectContext ctx = createMockContext(false, false);
        ctx.getState().setError("Cannot process " + PLACEHOLDER);
        String sql = "UPDATE " + PLACEHOLDER + " SET";
        AuditEvent event = captureAuditEvent(() -> AuditLogHelper.logPreparedAuditLog(
                ctx, preparedAuditContext(ctx, sql), null, null, null, () -> {
                    throw new AssertionError("An unparseable statement must skip binding display");
                }));
        Assertions.assertEquals("[statement redacted]", event.stmt);
        Assertions.assertEquals("Statement failed (credential details redacted)", event.errorMessage);
        assertMaskedInBothSinks(event);
    }

    @Test
    public void testPreparedAuditUsesUpdatedSensitivePropertyPattern() {
        ConnectContext ctx = createMockContext(false, false);
        String sql = "CREATE CATALOG audit_catalog PROPERTIES ('custom.value'='" + PLACEHOLDER + "')";
        PreparedStatementContext prepared = preparedAuditContext(ctx, sql);
        String originalPattern = Config.datasource_sensitive_property_pattern;
        try {
            Config.datasource_sensitive_property_pattern = "(?!)";
            AuditEvent before = captureAuditEvent(() -> AuditLogHelper.logPreparedAuditLog(
                    ctx, prepared, null, null, null, null));
            Assertions.assertEquals(sql, before.stmt);

            Config.datasource_sensitive_property_pattern = "custom[.]value";
            AuditEvent after = captureAuditEvent(() -> AuditLogHelper.logPreparedAuditLog(
                    ctx, prepared, null, null, null, null));
            Assertions.assertTrue(after.stmt.contains("*XXX"));
            assertMaskedInBothSinks(after);
        } finally {
            Config.datasource_sensitive_property_pattern = originalPattern;
        }
    }

    private PreparedStatementContext preparedAuditContext(ConnectContext ctx, String sql) {
        PrepareCommand command = new PrepareCommand("7", null, List.of(), new OriginStatement(sql, 0));
        return new PreparedStatementContext(command, ctx, null, "7", SqlModeHelper.MODE_DEFAULT);
    }

    private void assertCredentialMaskedInBothSinks(String template) {
        String sql = "/* 🧪 audit */ " + template.replace("<credential>", PLACEHOLDER);
        AuditEvent event = successfulCommandEvent(sql);
        Assertions.assertTrue(event.stmt.contains("/* 🧪 audit */"));
        Assertions.assertTrue(event.stmt.contains("*XXX"));
        Assertions.assertFalse(event.stmt.contains(PLACEHOLDER));
        if (template.contains("public-topic")) {
            Assertions.assertTrue(event.stmt.contains("public-topic"));
        }
        assertMaskedInBothSinks(event);
    }

    private void assertMaskedInBothSinks(AuditEvent event) {
        String log = Deencapsulation.invoke(new AuditLogBuilder(), "getAuditLogString", event);
        StringBuilder row = new StringBuilder();
        Deencapsulation.invoke(new AuditLoader(), "fillLogBuffer", event, row);
        Assertions.assertTrue(log.contains("|Stmt=" + event.stmt));
        Assertions.assertTrue(row.toString().contains(event.stmt));
        Assertions.assertFalse(log.contains(PLACEHOLDER));
        Assertions.assertFalse(row.toString().contains(PLACEHOLDER));
    }

    private AuditEvent successfulCommandEvent(String sql) {
        ConnectContext ctx = createMockContext(false, false);
        ctx.getState().setOk();
        ConnectContext previous = ConnectContext.get();
        ctx.setThreadLocalInfo();
        try {
            LogicalPlanAdapter statement = new LogicalPlanAdapter(new NereidsParser().parseSingle(sql),
                    new StatementContext());
            return captureAuditEvent(ctx, sql, statement);
        } finally {
            if (previous == null) {
                ConnectContext.remove();
            } else {
                previous.setThreadLocalInfo();
            }
        }
    }

    private AuditEvent captureAuditEvent(ConnectContext ctx, String sql, LogicalPlanAdapter statement) {
        return captureAuditEvent(() -> AuditLogHelper.logAuditLog(ctx, sql, statement, null, false));
    }

    private AuditEvent captureAuditEvent(Runnable logAudit) {
        Env env = Mockito.mock(Env.class);
        WorkloadRuntimeStatusMgr auditSink = Mockito.mock(WorkloadRuntimeStatusMgr.class);
        Mockito.when(env.isMaster()).thenReturn(true);
        Mockito.when(env.getWorkloadRuntimeStatusMgr()).thenReturn(auditSink);
        // The audit helper also resolves the session catalog.
        Mockito.when(env.getCatalogMgr()).thenReturn(Mockito.mock(CatalogMgr.class));
        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class)) {
            mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
            logAudit.run();
        }

        ArgumentCaptor<AuditEvent> event = ArgumentCaptor.forClass(AuditEvent.class);
        Mockito.verify(auditSink).submitFinishQueryToAudit(event.capture());
        return event.getValue();
    }

    @Test
    public void testGetCloudClusterForAuditPrefersEffectiveCluster() throws Exception {
        ConnectContext ctx = createMockContext(true, false);
        ctx.getSessionVariable().setCloudCluster("session_cluster");
        ctx.setEffectiveCloudCluster("hint_cluster");

        Assertions.assertEquals("hint_cluster", AuditLogHelper.getCloudClusterForAudit(ctx));
    }

    // With query_audit_always_on, a statement is truncated at the default audit_plugin_max_sql_length at the
    // earliest, whatever the variable says.
    @Test
    public void testAlwaysOnTruncatesAtTheDefaultLengthAtTheEarliest() {
        int originalMaxSqlLength = GlobalVariable.auditPluginMaxSqlLength;
        boolean alwaysOn = Config.query_audit_always_on;
        try {
            Config.query_audit_always_on = true;
            GlobalVariable.auditPluginMaxSqlLength = 0;
            Assertions.assertEquals("select 1", auditAndCapture("select 1").stmt);
            String head = "select '" + Strings.repeat("x", 2097152 - 8);
            String stmt = auditAndCapture(head + "tail'").stmt;
            Assertions.assertEquals(head + " ... /* truncated. audit_plugin_max_sql_length=2097152 */", stmt);
        } finally {
            GlobalVariable.auditPluginMaxSqlLength = originalMaxSqlLength;
            Config.query_audit_always_on = alwaysOn;
        }
    }

    // audit_plugin_max_insert_stmt_length cannot cut INSERT ... VALUES shorter either.
    @Test
    public void testAlwaysOnKeepsInsertValuesAtTheSqlLength() {
        int originalMaxSqlLength = GlobalVariable.auditPluginMaxSqlLength;
        int originalMaxInsertStmtLength = GlobalVariable.auditPluginMaxInsertStmtLength;
        boolean alwaysOn = Config.query_audit_always_on;
        ConnectContext ctx = new ConnectContext();
        ctx.changeDefaultCatalog("internal");
        ctx.setDatabase("db1");
        try {
            ctx.setThreadLocalInfo();
            String insert = "INSERT INTO t VALUES (1, 'a'), (2, 'b')";
            StatementBase parsed = new NereidsParser().parseSQL(insert).get(0);
            GlobalVariable.auditPluginMaxSqlLength = 0;
            GlobalVariable.auditPluginMaxInsertStmtLength = 10;

            Config.query_audit_always_on = false;
            Assertions.assertEquals(" ... /* total 2 rows, truncated. audit_plugin_max_insert_stmt_length=0 */",
                    AuditLogHelper.handleStmt(insert, parsed));
            Config.query_audit_always_on = true;
            Assertions.assertEquals(insert, AuditLogHelper.handleStmt(insert, parsed));
        } finally {
            GlobalVariable.auditPluginMaxSqlLength = originalMaxSqlLength;
            GlobalVariable.auditPluginMaxInsertStmtLength = originalMaxInsertStmtLength;
            Config.query_audit_always_on = alwaysOn;
            ConnectContext.remove();
        }
    }

    private ConnectContext createSlowInsertContext(boolean internal) {
        ConnectContext ctx = Mockito.spy(createMockContext(false, internal));
        Mockito.doReturn(System.currentTimeMillis() - Config.sql_digest_generation_threshold_ms - 1)
                .when(ctx).getStartTime();
        ctx.changeDefaultCatalog("internal");
        ctx.setDatabase("db1");
        return ctx;
    }

    @ParameterizedTest
    @CsvSource({
            "OK,  ,        false, true",
            "EOF, ,        false, true",
            "OK,  OK,      false, true",
            "OK,  EOF,     false, true",
            "OK,  ERR,     false, false",
            "OK,  UNKNOWN, false, false",
            "ERR, OK,      false, false",
            "ERR, ,        false, false",
            "OK,  ,        true,  false"
    })
    public void testInsertSelectAuditDigest(QueryState.MysqlStateType localState, String proxyStatus,
            boolean internal, boolean expectDigest) {
        ConnectContext ctx = createSlowInsertContext(internal);
        try {
            ctx.setThreadLocalInfo();
            if (localState == QueryState.MysqlStateType.ERR) {
                ctx.getState().setError("insert failed");
            } else if (localState == QueryState.MysqlStateType.EOF) {
                ctx.getState().setEof();
            }
            if (proxyStatus != null) {
                StmtExecutor executor = Mockito.mock(StmtExecutor.class);
                Mockito.when(executor.getSummaryProfile()).thenReturn(Mockito.mock(SummaryProfile.class));
                Mockito.when(executor.hasForwardedToMaster()).thenReturn(true);
                Mockito.when(executor.getProxyStatus()).thenReturn(proxyStatus);
                ctx.setExecutor(executor);
            }
            NereidsParser parser = new NereidsParser();
            String select = "SELECT a FROM src WHERE b > 10";
            String sql = "INSERT INTO dst " + select;
            StatementBase parsed = parser.parseSQL(sql).get(0);
            long queries = MetricRepo.COUNTER_QUERY_ALL.getValue();
            AuditEvent event = auditAndCapture(ctx, sql, parsed);
            Assertions.assertEquals(expectDigest ? DigestUtils.md5Hex(parser.parseSingle(select).toDigest()) : "",
                    event.sqlDigest);
            Assertions.assertFalse(event.isQuery);
            Assertions.assertEquals("INSERT", event.stmtType);
            Assertions.assertEquals(queries, MetricRepo.COUNTER_QUERY_ALL.getValue());
        } finally {
            ConnectContext.remove();
        }
    }

    @Test
    public void testCancelledInsertAndSuccessfulEmptyRetry() throws Exception {
        ConnectContext ctx = createSlowInsertContext(false);
        try {
            ctx.setThreadLocalInfo();
            NereidsParser parser = new NereidsParser();
            String select = "SELECT a FROM src WHERE 1 = 0";
            String sql = "INSERT INTO dst " + select;
            InsertIntoTableCommand insert = Mockito.spy((InsertIntoTableCommand) parser.parseSingle(sql));
            LogicalPlanAdapter parsed = LogicalPlanAdapter.of(insert);
            StmtExecutor executor = Mockito.mock(StmtExecutor.class);
            Mockito.when(executor.getSummaryProfile()).thenReturn(Mockito.mock(SummaryProfile.class));
            ctx.setExecutor(executor);
            insert.cancel();
            insert.run(ctx, executor);
            Mockito.verify(insert, Mockito.never()).initPlan(ctx, executor);
            AuditEvent cancelled = auditAndCapture(ctx, sql, parsed);
            Assertions.assertEquals("OK", cancelled.state);
            Assertions.assertTrue(cancelled.sqlDigest.isEmpty());

            // Reuse the same command. The planner proves the source empty, so no transaction is needed.
            AbstractInsertExecutor emptyInsert = Mockito.mock(AbstractInsertExecutor.class);
            Mockito.when(emptyInsert.requiresTransaction()).thenReturn(false);
            Mockito.doReturn(emptyInsert).when(insert).initPlan(ctx, executor);
            insert.run(ctx, executor);
            Mockito.verify(emptyInsert).onSkipExecution();
            insert.cancel(); // A cancellation after completion cannot change this execution's digest.
            Mockito.when(executor.getPendingCancelReason()).thenReturn(Status.CANCELLED);
            AuditEvent completed = auditAndCapture(ctx, sql, parsed);
            Assertions.assertEquals("OK", completed.state);
            Assertions.assertEquals(DigestUtils.md5Hex(parser.parseSingle(select).toDigest()), completed.sqlDigest);
        } finally {
            ConnectContext.remove();
        }
    }

    @Test
    public void testPrepareInsertSelectHasNoDigest() {
        ConnectContext ctx = createSlowInsertContext(false);
        try {
            ctx.setThreadLocalInfo();
            ctx.setCommand(MysqlCommand.COM_STMT_PREPARE);
            String sql = "INSERT INTO dst SELECT a FROM src";
            StatementBase parsed = new NereidsParser().parseSQL(sql).get(0);
            ctx.getState().setNoop();
            AuditEvent event = auditAndCapture(ctx, sql, parsed);
            Assertions.assertEquals("OK", event.state);
            Assertions.assertTrue(event.sqlDigest.isEmpty());
        } finally {
            ConnectContext.remove();
        }
    }

    @Test
    public void testFastInsertSelectHasNoDigest() {
        ConnectContext ctx = Mockito.spy(createMockContext(false, false));
        Mockito.doAnswer(invocation -> System.currentTimeMillis()).when(ctx).getStartTime();
        try {
            ctx.setThreadLocalInfo();
            String sql = "INSERT INTO internal.mysql.dst SELECT 1";
            StatementBase parsed = new NereidsParser().parseSQL(sql).get(0);
            Assertions.assertTrue(auditAndCapture(ctx, sql, parsed).sqlDigest.isEmpty());
        } finally {
            ConnectContext.remove();
        }
    }

    // Runs logAuditLog for a statement and returns the event it submitted.
    private AuditEvent auditAndCapture(String stmt) {
        ConnectContext ctx = createMockContext(false, false);
        ctx.getState().setOk();
        return auditAndCapture(ctx, stmt, null);
    }

    private AuditEvent auditAndCapture(ConnectContext ctx, String stmt, StatementBase parsed) {
        Env env = Mockito.mock(Env.class);
        CatalogMgr catalogMgr = Mockito.mock(CatalogMgr.class);
        CatalogIf catalog = Mockito.mock(CatalogIf.class);
        WorkloadRuntimeStatusMgr statusMgr = Mockito.mock(WorkloadRuntimeStatusMgr.class);
        Mockito.when(env.getCatalogMgr()).thenReturn(catalogMgr);
        Mockito.when(catalogMgr.getCatalog(Mockito.anyString())).thenReturn(catalog);
        Mockito.when(catalog.getName()).thenReturn("internal");
        Mockito.when(env.getWorkloadRuntimeStatusMgr()).thenReturn(statusMgr);
        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class)) {
            mockedEnv.when(Env::getCurrentEnv).thenReturn(env);

            AuditLogHelper.logAuditLog(ctx, stmt, parsed, null, true);

            ArgumentCaptor<AuditEvent> captor = ArgumentCaptor.forClass(AuditEvent.class);
            Mockito.verify(statusMgr).submitFinishQueryToAudit(captor.capture());
            return captor.getValue();
        }
    }

    @Test
    public void testAuthenticatedUserFollowsTheSwitcher() {
        ConnectContext ctx = new ConnectContext();
        ctx.setCurrentUserIdentity(UserIdentity.createAnalyzedUserIdentWithIp("alice", "%"));
        // an ordinary session: the account that authenticated is the session user
        Assertions.assertEquals("alice", AuditLogHelper.authenticatedUser(ctx));

        // a session-narrowed (SU) session: the effective identity is the target, the switcher stays
        // the authenticated account -- the audit row names both
        ctx.setAuthenticatedIdentity(ctx.getCurrentUserIdentity());
        ctx.setCurrentUserIdentity(UserIdentity.createAnalyzedUserIdentWithIp("bob", "%"));
        Assertions.assertEquals("bob", ctx.getQualifiedUser());
        Assertions.assertEquals("alice", AuditLogHelper.authenticatedUser(ctx));

        // reverting the switch restores the plain mapping
        ctx.revertSessionNarrowing();
        Assertions.assertEquals("alice", ctx.getQualifiedUser());
        Assertions.assertEquals("alice", AuditLogHelper.authenticatedUser(ctx));

        // never null, even before any identity is set
        Assertions.assertEquals("", AuditLogHelper.authenticatedUser(new ConnectContext()));
    }
}
