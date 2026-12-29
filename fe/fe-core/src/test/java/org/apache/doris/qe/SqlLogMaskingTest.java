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

import org.apache.doris.catalog.Env;
import org.apache.doris.common.Config;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.http.HttpServerCompatibilityTest;
import org.apache.doris.httpv2.entity.ResponseBody;
import org.apache.doris.httpv2.entity.RestBaseResult;
import org.apache.doris.httpv2.rest.LoadAction;
import org.apache.doris.httpv2.rest.StmtExecutionAction;
import org.apache.doris.httpv2.util.ExecutionResultSet;
import org.apache.doris.httpv2.util.StatementSubmitter;
import org.apache.doris.load.StreamLoadHandler;
import org.apache.doris.mysql.authenticate.TestLogAppender;
import org.apache.doris.nereids.trees.plans.commands.NeedAuditEncryption;
import org.apache.doris.service.ExecuteEnv;
import org.apache.doris.service.FrontendServiceImpl;
import org.apache.doris.thrift.TStatusCode;
import org.apache.doris.thrift.TStreamLoadPutRequest;
import org.apache.doris.thrift.TStreamLoadPutResult;
import org.apache.doris.thrift.TUniqueId;
import org.apache.doris.utframe.TestWithFeService;

import com.google.gson.Gson;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.core.LogEvent;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;
import org.mockito.Mockito;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.http.ResponseEntity;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.sql.SQLSyntaxErrorException;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicReference;

public class SqlLogMaskingTest extends TestWithFeService {
    private static final String SECRET = "fixture-sql-log-secret-😀";
    private static final String TVF = "S3('uri'='s3://fixture/file.csv', 'format'='csv', 's3.secret_key'='"
            + SECRET + "')";
    private static final String MISSING_ALIAS = "SELECT * FROM (SELECT * FROM " + TVF + ")";

    @Override
    protected void runBeforeAll() throws Exception {
        createDatabase("sql_log_masking");
        useDatabase("sql_log_masking");
        createTable("CREATE TABLE items (id INT) DISTRIBUTED BY HASH(id) BUCKETS 1 "
                + "PROPERTIES('replication_num'='1')");
        executeNereidsSql("CREATE USER http_user IDENTIFIED BY 'Http_password1'");
    }

    @Test
    public void testClientParseFailureDoesNotLogSql() throws Exception {
        connectContext.getState().reset();
        boolean sqlCache = connectContext.getSessionVariable().isEnableSqlCache();
        connectContext.getSessionVariable().setEnableSqlCache(false);
        MysqlConnectProcessor processor = new MysqlConnectProcessor(connectContext);
        try (TestLogAppender logs = TestLogAppender.attach(ConnectProcessor.class)) {
            processor.handleQuery(MISSING_ALIAS);
            Assertions.assertEquals(QueryState.MysqlStateType.ERR, connectContext.getState().getStateType());
            Assertions.assertTrue(connectContext.getState().getErrorMessage()
                    .contains("Every derived table must have its own alias"));
            Assertions.assertTrue(logs.contains(Level.DEBUG, "Nereids parse sql failed"));
            assertNoSecret(logs);
        } finally {
            connectContext.getSessionVariable().setEnableSqlCache(sqlCache);
        }
    }

    @Test
    public void testOriginalSqlRetryFailureDoesNotLogEitherSql() {
        SessionVariable session = Mockito.mock(SessionVariable.class);
        Mockito.when(session.isRetryOriginSqlOnConvertFail()).thenReturn(true);
        MysqlConnectProcessor processor = new MysqlConnectProcessor(connectContext);
        try (TestLogAppender logs = TestLogAppender.attach(ConnectProcessor.class)) {
            Assertions.assertNull(processor.tryRetryOriginalSql(MISSING_ALIAS, MISSING_ALIAS + " ", session));
            Assertions.assertTrue(logs.contains(Level.DEBUG, "Retry with original SQL failed"));
            assertNoSecret(logs);
        }
    }

    @Test
    public void testOrdinarySqlStillParses() throws Exception {
        MysqlConnectProcessor processor = new MysqlConnectProcessor(connectContext);
        Assertions.assertEquals(1, processor.parseWithFallback("SELECT 1", "SELECT 1",
                connectContext.getSessionVariable()).size());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testHttpParseFailureDoesNotLogSql(boolean debug) throws Exception {
        Level level = debug ? Level.DEBUG : Level.WARN;
        FrontendServiceImpl service = Mockito.spy(new FrontendServiceImpl(Mockito.mock(ExecuteEnv.class)));
        Mockito.doReturn(true).when(service).checkToken("fixture-internal-token");
        TStreamLoadPutRequest request = httpRequest("INSERT INTO sql_log_masking.items " + MISSING_ALIAS);
        ConnectContext.remove();
        try (TestLogAppender serviceLogs = TestLogAppender.attach(FrontendServiceImpl.class, level);
                TestLogAppender handlerLogs = TestLogAppender.attach(StreamLoadHandler.class, level);
                TestLogAppender executorLogs = TestLogAppender.attach(StmtExecutor.class, level)) {
            TStreamLoadPutResult result = service.streamLoadPut(request);
            Assertions.assertEquals(TStatusCode.ANALYSIS_ERROR, result.getStatus().getStatusCode());
            Assertions.assertTrue(result.getStatus().getErrorMsgs().get(0)
                    .contains("Every derived table must have its own alias"));
            Assertions.assertTrue(serviceLogs.contains(Level.WARN, "exec sql"));
            Assertions.assertTrue(request.getLoadSql().contains(SECRET));
            assertNoSecret(serviceLogs);
            assertNoSecret(handlerLogs);
            assertNoSecret(executorLogs);
        } finally {
            connectContext.setThreadLocalInfo();
        }
    }

    @Test
    public void testValidHttpPlanStillSucceeds() throws Exception {
        FrontendServiceImpl service = Mockito.spy(new FrontendServiceImpl(Mockito.mock(ExecuteEnv.class)));
        Mockito.doReturn(true).when(service).checkToken("fixture-internal-token");
        TStreamLoadPutRequest request = httpRequest("INSERT INTO sql_log_masking.items "
                + "SELECT * FROM http_stream('format'='csv','csv_schema'='id:int')");
        ConnectContext.remove();
        try {
            TStreamLoadPutResult result = service.streamLoadPut(request);
            Assertions.assertEquals(TStatusCode.OK, result.getStatus().getStatusCode(),
                    result.getStatus().toString());
            Assertions.assertNotNull(result.getPipelineParams());
        } finally {
            connectContext.setThreadLocalInfo();
        }
    }

    @Test
    public void testHttpOuterFailureDoesNotLogExceptionChain() throws Exception {
        FrontendServiceImpl service = Mockito.spy(new FrontendServiceImpl(Mockito.mock(ExecuteEnv.class)));
        IllegalStateException failure = new IllegalStateException("fixture failure",
                new IllegalArgumentException(SECRET));
        failure.addSuppressed(new UnsupportedOperationException(SECRET));
        Mockito.doThrow(failure).when(service).checkToken("fixture-internal-token");
        TStreamLoadPutRequest request = httpRequest("INSERT INTO sql_log_masking.items "
                + "SELECT * FROM http_stream('format'='csv','csv_schema'='id:int')");
        ConnectContext.remove();
        try (TestLogAppender logs = TestLogAppender.attach(FrontendServiceImpl.class)) {
            TStreamLoadPutResult result = service.streamLoadPut(request);
            Assertions.assertEquals(TStatusCode.INTERNAL_ERROR, result.getStatus().getStatusCode());
            Assertions.assertTrue(logs.contains(Level.WARN, "stream load catch unknown result"));
            assertNoSecret(logs);
        } finally {
            connectContext.setThreadLocalInfo();
        }
    }

    @Test
    public void testOrdinaryStreamLoadFailureKeepsItsDiagnostics() throws Exception {
        FrontendServiceImpl service = Mockito.spy(new FrontendServiceImpl(Mockito.mock(ExecuteEnv.class)));
        Mockito.doReturn(false).when(service).checkToken("fixture-internal-token");
        TStreamLoadPutRequest request = httpRequest(null).setGroupCommitMode("sync_mode");
        ConnectContext.remove();
        try (TestLogAppender logs = TestLogAppender.attach(FrontendServiceImpl.class)) {
            TStreamLoadPutResult result = service.streamLoadPut(request);
            Assertions.assertEquals(TStatusCode.ANALYSIS_ERROR, result.getStatus().getStatusCode());
            Assertions.assertTrue(logs.contains(Level.WARN, "failed to get stream load plan"));
            List<LogEvent> events = Deencapsulation.getField(logs, "events");
            Assertions.assertTrue(events.stream().anyMatch(event -> event.getThrownProxy() != null
                    && event.getThrownProxy().getExtendedStackTraceAsString().contains("Invalid token")));
        } finally {
            connectContext.setThreadLocalInfo();
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"CREATE VIEW", "ALTER VIEW"})
    public void testViewExecutionLogsMaskDeferredQuery(String command) throws Exception {
        boolean printRequest = Config.enable_print_request_before_execution;
        Config.enable_print_request_before_execution = true;
        // Views in an external catalog are rejected before the deferred query is analyzed.
        String sql = "/* 😀 view */\n" + command + " external_sql_log_catalog.db.v AS SELECT * FROM " + TVF;
        try (TestLogAppender logs = TestLogAppender.attach(StmtExecutor.class)) {
            connectContext.getState().reset();
            new StmtExecutor(connectContext, sql).execute();
            Assertions.assertEquals(QueryState.MysqlStateType.ERR, connectContext.getState().getStateType());
            String masked = sql.replace(SECRET, "*XXX");
            Assertions.assertTrue(logs.contains(Level.INFO, masked));
            Assertions.assertTrue(logs.contains(Level.DEBUG, masked));
            assertNoSecret(logs);
        } finally {
            Config.enable_print_request_before_execution = printRequest;
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testHttpQueryLogsMaskedSql(boolean parseable) {
        String sql = (parseable ? "SELECT * FROM " : "SELEC * FROM ") + TVF;
        StatementSubmitter submitter = Mockito.mock(StatementSubmitter.class);
        Mockito.when(submitter.submit(Mockito.any())).thenReturn(
                CompletableFuture.completedFuture(new ExecutionResultSet(Map.of())));
        try (TestLogAppender logs = TestLogAppender.attach(StmtExecutionAction.class)) {
            Assertions.assertEquals(0, httpQuery(submitter, sql).getCode());
            assertLoggedMasked(logs, "stmt: ", sql, parseable);
            ArgumentCaptor<StatementSubmitter.StmtContext> submitted =
                    ArgumentCaptor.forClass(StatementSubmitter.StmtContext.class);
            Mockito.verify(submitter).submit(submitted.capture());
            Assertions.assertEquals(sql, submitted.getValue().stmt);
        }
    }

    @Test
    public void testHttpQueryFailureDoesNotLogSql() {
        for (SQLException failure : List.of(new SQLSyntaxErrorException(SECRET), new SQLException(SECRET))) {
            StatementSubmitter submitter = Mockito.mock(StatementSubmitter.class);
            Mockito.when(submitter.submit(Mockito.any())).thenReturn(CompletableFuture.failedFuture(failure));
            try (TestLogAppender logs = TestLogAppender.attach(StmtExecutionAction.class)) {
                Assertions.assertTrue(httpQuery(submitter, "SELECT 1").getData().toString().contains(SECRET));
                Assertions.assertTrue(logs.contains(Level.WARN,
                        "failed to execute stmt (" + failure.getClass().getSimpleName() + ")"));
                assertNoSecret(logs);
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testHttpQuerySchemaLogsMaskedSql(boolean parseable) {
        // The first statement only lacks an alias, so it can still be masked.
        String sql = parseable ? MISSING_ALIAS : "SELEC * FROM " + TVF;
        try (TestLogAppender logs = TestLogAppender.attach(StmtExecutionAction.class)) {
            ResponseEntity<?> response = (ResponseEntity<?>) new StmtExecutionAction().querySchema("internal",
                    "sql_log_masking", httpServletRequest(), Mockito.mock(HttpServletResponse.class), sql);
            ResponseBody<?> body = (ResponseBody<?>) response.getBody();
            Assertions.assertEquals(500, body.getCode());
            // The client still gets the message, which repeats the SQL when a later check rejects it.
            Assertions.assertTrue(body.getData().toString().contains(parseable ? SECRET : "mismatched input"),
                    body.getData().toString());
            assertLoggedMasked(logs, "sql: ", sql, parseable);
            Assertions.assertTrue(logs.contains(Level.WARN, "failed to parse sql ("));
        } finally {
            connectContext.setThreadLocalInfo();
        }
    }

    @Test
    public void testHttpQuerySchemaMasksSqlAfterLineComment() {
        // On a single line, the comment would hide the credentials from the masking.
        String sql = "SELECT * -- note\r\nFROM " + TVF;
        try (TestLogAppender logs = TestLogAppender.attach(StmtExecutionAction.class)) {
            // The endpoint parses the single line, where nothing is left after the comment.
            new StmtExecutionAction().querySchema("internal", "sql_log_masking", httpServletRequest(),
                    Mockito.mock(HttpServletResponse.class), sql);
            assertLoggedMasked(logs, "sql: ", sql.replace("\r\n", "  "), true);
        } finally {
            connectContext.setThreadLocalInfo();
        }
    }

    @Test
    public void testHttpEndpointsDoNotParseForDisabledLog() {
        StatementSubmitter submitter = Mockito.mock(StatementSubmitter.class);
        Mockito.when(submitter.submit(Mockito.any())).thenReturn(
                CompletableFuture.completedFuture(new ExecutionResultSet(Map.of())));
        try (TestLogAppender logs = TestLogAppender.attach(StmtExecutionAction.class, Level.WARN);
                MockedStatic<NeedAuditEncryption> masking = Mockito.mockStatic(NeedAuditEncryption.class)) {
            httpQuery(submitter, "SELECT 1");
            new StmtExecutionAction().querySchema("internal", "sql_log_masking", httpServletRequest(),
                    Mockito.mock(HttpServletResponse.class), "SELEC 1");
            masking.verify(() -> NeedAuditEncryption.maskSqlForLog(Mockito.any()), Mockito.never());
        } finally {
            connectContext.setThreadLocalInfo();
        }
    }

    @Test
    public void testHttpQuerySchemaParseFailureOverHttp() throws Exception {
        try (ConfigurableApplicationContext server = new SpringApplicationBuilder(
                HttpServerCompatibilityTest.TestApplication.class, StmtExecutionAction.class)
                .web(WebApplicationType.SERVLET)
                .properties("server.address=127.0.0.1", "server.port=0", "spring.main.banner-mode=off").run();
                TestLogAppender logs = TestLogAppender.attach(StmtExecutionAction.class)) {
            String uri = "http://127.0.0.1:" + server.getEnvironment().getProperty("local.server.port")
                    + "/api/query_schema/internal/sql_log_masking";
            for (String accept : List.of("application/json", "text/plain")) {
                HttpResponse<String> response = HttpClient.newHttpClient().send(HttpRequest.newBuilder(URI.create(uri))
                        .header("Authorization", httpServletRequest().getHeader("Authorization"))
                        .header("Accept", accept)
                        .POST(HttpRequest.BodyPublishers.ofString(MISSING_ALIAS)).build(),
                        HttpResponse.BodyHandlers.ofString());
                boolean json = accept.equals("application/json");
                Assertions.assertEquals(json ? 200 : 406, response.statusCode(), response.body());
                Assertions.assertEquals(json, response.body().contains("must have its own alias"), response.body());
            }
            assertLoggedMasked(logs, "sql: ", MISSING_ALIAS, true);
        }
    }

    @Test
    public void testHttpStreamDoesNotLogSql() {
        // The table has no database, so the group commit check fails with the SQL in its message.
        String sql = "INSERT INTO items SELECT * FROM " + TVF;
        HttpServletRequest request = httpServletRequest();
        Mockito.when(request.getHeader("sql")).thenReturn(sql);
        Mockito.when(request.getHeader("label")).thenReturn("fixture-label");
        Mockito.when(request.getHeader("group_commit")).thenReturn("sync_mode");
        try (TestLogAppender logs = TestLogAppender.attach(LoadAction.class)) {
            RestBaseResult result = (RestBaseResult) new LoadAction().streamLoadWithSql(request,
                    Mockito.mock(HttpServletResponse.class));
            Assertions.assertTrue(result.msg.contains(sql), result.msg);
            Assertions.assertTrue(logs.contains(Level.INFO, "label: fixture-label, group_commit: sync_mode"));
            Assertions.assertTrue(logs.contains(Level.INFO, "failed to check group commit (Exception)"));
            Assertions.assertFalse(logs.contains(Level.INFO, "INSERT INTO items"));
            assertNoSecret(logs);
        }
    }

    @Test
    public void testMaskingForLogSurvivesDeeplyNestedSql() throws Exception {
        String sql = "SELECT " + "(".repeat(20000) + "'" + SECRET + "'" + ")".repeat(20000);
        AtomicReference<String> masked = new AtomicReference<>();
        Thread thread = new Thread(null, () -> masked.set(NeedAuditEncryption.maskSqlForLog(sql)),
                "small-stack", 256 * 1024);
        thread.start();
        thread.join();
        Assertions.assertEquals(NeedAuditEncryption.LOG_SQL_UNAVAILABLE, masked.get());
    }

    private ResponseBody<?> httpQuery(StatementSubmitter submitter, String sql) {
        StatementSubmitter original = Deencapsulation.getField(StmtExecutionAction.class, StatementSubmitter.class);
        Deencapsulation.setField(StmtExecutionAction.class, "stmtSubmitter", submitter);
        try {
            ResponseEntity<?> response = (ResponseEntity<?>) new StmtExecutionAction().executeSQL("internal",
                    "sql_log_masking", httpServletRequest(), Mockito.mock(HttpServletResponse.class),
                    new Gson().toJson(Map.of("stmt", sql)));
            return (ResponseBody<?>) response.getBody();
        } finally {
            Deencapsulation.setField(StmtExecutionAction.class, "stmtSubmitter", original);
            connectContext.setThreadLocalInfo();
        }
    }

    private HttpServletRequest httpServletRequest() {
        HttpServletRequest request = Mockito.mock(HttpServletRequest.class);
        Mockito.when(request.getScheme()).thenReturn("https");
        Mockito.when(request.getRemoteAddr()).thenReturn("127.0.0.1");
        Mockito.when(request.getHeader("Authorization")).thenReturn("Basic "
                + Base64.getEncoder().encodeToString("http_user:Http_password1".getBytes(StandardCharsets.UTF_8)));
        Mockito.when(request.getHeader("X-Doris-Stream")).thenReturn("false");
        return request;
    }

    private void assertLoggedMasked(TestLogAppender logs, String prefix, String sql, boolean parseable) {
        Assertions.assertTrue(logs.contains(Level.INFO, prefix
                + (parseable ? sql.replace(SECRET, "*XXX") : NeedAuditEncryption.LOG_SQL_UNAVAILABLE)));
        assertNoSecret(logs);
    }

    private TStreamLoadPutRequest httpRequest(String sql) throws Exception {
        return new TStreamLoadPutRequest().setLoadSql(sql).setToken("fixture-internal-token")
                .setUser("root").setDb("sql_log_masking").setTbl("items").setUserIp("127.0.0.1")
                .setLoadId(new TUniqueId(1, 2)).setGroupCommitMode("")
                .setBackendId(Env.getCurrentSystemInfo().getAllBackendsByAllCluster().keySet().iterator().next());
    }

    private void assertNoSecret(TestLogAppender logs) {
        List<LogEvent> events = Deencapsulation.getField(logs, "events");
        for (LogEvent event : events) {
            Assertions.assertFalse(event.getMessage().getFormattedMessage().contains(SECRET));
            if (event.getThrownProxy() != null) {
                Assertions.assertFalse(event.getThrownProxy().getExtendedStackTraceAsString().contains(SECRET));
            }
        }
    }
}
