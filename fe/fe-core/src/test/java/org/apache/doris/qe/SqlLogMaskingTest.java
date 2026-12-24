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
import org.apache.doris.load.StreamLoadHandler;
import org.apache.doris.mysql.authenticate.TestLogAppender;
import org.apache.doris.service.ExecuteEnv;
import org.apache.doris.service.FrontendServiceImpl;
import org.apache.doris.thrift.TStatusCode;
import org.apache.doris.thrift.TStreamLoadPutRequest;
import org.apache.doris.thrift.TStreamLoadPutResult;
import org.apache.doris.thrift.TUniqueId;
import org.apache.doris.utframe.TestWithFeService;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.core.LogEvent;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;

import java.util.List;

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
