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
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.httpv2.entity.ResponseBody;
import org.apache.doris.httpv2.exception.UnauthorizedException;
import org.apache.doris.httpv2.rest.StmtExecutionAction;
import org.apache.doris.httpv2.util.ExecutionResultSet;
import org.apache.doris.httpv2.util.StatementSubmitter;
import org.apache.doris.qe.QueryState.MysqlStateType;
import org.apache.doris.service.ExecuteEnv;
import org.apache.doris.thrift.TMasterOpRequest;
import org.apache.doris.thrift.TMasterOpResult;

import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;
import org.springframework.http.ResponseEntity;

import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

public class ExternalCatalogLookupFailureTest extends ExternalCatalogLookupFailureTestBase {
    @Test
    public void testForwardedRefreshSurvivesUnavailableDefaultDatabase() throws Exception {
        FailingProvider.unavailable = true;
        TMasterOpResult result = forward("REFRESH CATALOG " + CATALOG);
        Assertions.assertEquals(MysqlStateType.OK.name(), result.getStatus(), result.getErrMessage());
    }

    @Test
    public void testForwardedAlterSurvivesUnavailableDefaultDatabase() throws Exception {
        FailingProvider.unavailable = true;
        TMasterOpResult result = forward("ALTER CATALOG " + CATALOG
                + " SET PROPERTIES ('metadata_refresh_interval_sec' = '123')");
        Assertions.assertEquals(MysqlStateType.OK.name(), result.getStatus(), result.getErrMessage());
        Assertions.assertEquals("123", catalog.getProperties().get("metadata_refresh_interval_sec"));
    }

    @Test
    public void testForwardedDatabaseAccessStillReportsFailure() throws Exception {
        FailingProvider.unavailable = true;
        TMasterOpResult result = forward("SHOW TABLES");
        Assertions.assertEquals(MysqlStateType.ERR.name(), result.getStatus());
        Assertions.assertTrue(result.getErrMessage().contains(FAILURE), result.getErrMessage());
        Assertions.assertTrue(FailingProvider.lookupCount > 1, "The statement must attempt database access");
    }

    @Test
    public void testForwardedDatabaseAccessRestoresHealthyDefault() throws Exception {
        TMasterOpResult result = forward("SHOW TABLES");
        Assertions.assertNotEquals(MysqlStateType.ERR.name(), result.getStatus(), result.getErrMessage());
    }

    @Test
    public void testForwardedAlterStillChecksCatalogPrivilege() throws Exception {
        FailingProvider.unavailable = true;
        TMasterOpResult result = forward("ALTER CATALOG " + CATALOG
                + " SET PROPERTIES ('metadata_refresh_interval_sec' = '123')",
                UserIdentity.createAnalyzedUserIdentWithIp("lookup_unprivileged_user", "%"));
        Assertions.assertEquals(MysqlStateType.ERR.name(), result.getStatus());
        Assertions.assertTrue(result.getErrMessage().contains("Access denied for user"), result.getErrMessage());
        Assertions.assertNull(catalog.getProperties().get("metadata_refresh_interval_sec"));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testForwardedRepairSurvivesResetAfterSuccessfulLookup(boolean alter) throws Exception {
        failAfterLookup = true;
        String sql = alter ? "ALTER CATALOG " + CATALOG + " SET PROPERTIES ('metadata_refresh_interval_sec' = '123')"
                : "REFRESH CATALOG " + CATALOG;
        TMasterOpResult result = forward(sql);
        Assertions.assertTrue(initializationUnavailable, "The successful lookup must trigger the outage");
        Assertions.assertEquals(MysqlStateType.OK.name(), result.getStatus(), result.getErrMessage());
        if (alter) {
            Assertions.assertEquals("123", catalog.getProperties().get("metadata_refresh_interval_sec"));
        }
    }

    @Test
    public void testForwardedActualAccessFailsAfterSuccessfulLookup() throws Exception {
        failAfterLookup = true;
        TMasterOpResult result = forward("SHOW TABLES");
        Assertions.assertTrue(initializationUnavailable);
        Assertions.assertEquals(MysqlStateType.ERR.name(), result.getStatus());
        Assertions.assertTrue(result.getErrMessage().contains(FAILURE), result.getErrMessage());
    }

    @Test
    public void testForwardedHealthyDefaultStillChecksDatabasePrivilege() throws Exception {
        TMasterOpResult result = forward("SELECT 1",
                UserIdentity.createAnalyzedUserIdentWithIp("lookup_unprivileged_user", "%"));
        Assertions.assertEquals(MysqlStateType.ERR.name(), result.getStatus());
        Assertions.assertTrue(result.getErrMessage().contains("Access denied"), result.getErrMessage());
    }

    @Test
    public void testHttpSchemaIgnoresUnavailableDefaultDatabase() {
        FailingProvider.unavailable = true;
        Object schema = Assertions.assertDoesNotThrow(() -> new StmtExecutionAction().querySchema(CATALOG, DATABASE,
                httpRequest("root"), Mockito.mock(HttpServletResponse.class),
                "SELECT * FROM internal." + DATABASE + ".healthy_table"));
        Assertions.assertTrue(schema.toString().contains("CREATE TABLE"), schema.toString());
        Assertions.assertTrue(schema.toString().contains("healthy_table"), schema.toString());
        Assertions.assertEquals(CATALOG, ConnectContext.get().getDefaultCatalog());
        Assertions.assertEquals(DATABASE, ConnectContext.get().getDatabase());
    }

    @Test
    public void testHttpSchemaActualDatabaseAccessStillFails() {
        FailingProvider.unavailable = true;
        RuntimeException error = Assertions.assertThrows(RuntimeException.class,
                () -> new StmtExecutionAction().querySchema(CATALOG, DATABASE,
                        httpRequest("root"), Mockito.mock(HttpServletResponse.class), "SELECT * FROM t"));
        Assertions.assertTrue(error.toString().contains(FAILURE), error.toString());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testHttpEndpointsRejectUnauthenticatedRequests(boolean schema) {
        FailingProvider.unavailable = true;
        StmtExecutionAction action = new StmtExecutionAction();
        HttpServletRequest request = httpRequest("missing_http_user");
        HttpServletResponse response = Mockito.mock(HttpServletResponse.class);
        Assertions.assertThrows(UnauthorizedException.class, () -> {
            if (schema) {
                action.querySchema(CATALOG, DATABASE, request, response,
                        "SELECT * FROM internal." + DATABASE + ".healthy_table");
            } else {
                action.executeSQL(CATALOG, DATABASE, request, response,
                        "{\"stmt\":\"REFRESH CATALOG " + CATALOG + "\"}");
            }
        });
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testHttpRepairReachesSubmissionWithUnavailableDefaultDatabase(boolean alter) throws Exception {
        FailingProvider.unavailable = true;
        StatementSubmitter original = Deencapsulation.getField(StmtExecutionAction.class, StatementSubmitter.class);
        StatementSubmitter submitter = Mockito.mock(StatementSubmitter.class);
        Mockito.when(submitter.submit(Mockito.any())).thenReturn(
                CompletableFuture.completedFuture(new ExecutionResultSet(Map.of())));
        Deencapsulation.setField(StmtExecutionAction.class, "stmtSubmitter", submitter);
        String sql = alter ? "ALTER CATALOG " + CATALOG + " SET PROPERTIES ('metadata_refresh_interval_sec' = '123')"
                : "REFRESH CATALOG " + CATALOG;
        try {
            ResponseEntity<?> response = (ResponseEntity<?>) Assertions.assertDoesNotThrow(
                    () -> new StmtExecutionAction().executeSQL(CATALOG, DATABASE, httpRequest("root"),
                            Mockito.mock(HttpServletResponse.class), "{\"stmt\":\"" + sql + "\"}"));
            Assertions.assertEquals(0, ((ResponseBody<?>) response.getBody()).getCode());
            ArgumentCaptor<StatementSubmitter.StmtContext> submitted =
                    ArgumentCaptor.forClass(StatementSubmitter.StmtContext.class);
            Mockito.verify(submitter).submit(submitted.capture());
            Assertions.assertEquals(sql, submitted.getValue().stmt);
            Assertions.assertEquals("root", submitted.getValue().user);
            Assertions.assertEquals(ROOT_PASSWORD, submitted.getValue().passwd);
            Assertions.assertEquals(CATALOG, ConnectContext.get().getDefaultCatalog());
            Assertions.assertEquals(DATABASE, ConnectContext.get().getDatabase());
        } finally {
            Deencapsulation.setField(StmtExecutionAction.class, "stmtSubmitter", original);
        }
    }

    private HttpServletRequest httpRequest(String user) {
        HttpServletRequest request = Mockito.mock(HttpServletRequest.class);
        Mockito.when(request.getScheme()).thenReturn("https");
        Mockito.when(request.getRemoteAddr()).thenReturn("127.0.0.1");
        Mockito.when(request.getHeader("Authorization")).thenReturn("Basic "
                + Base64.getEncoder().encodeToString((user + ":" + ROOT_PASSWORD).getBytes(StandardCharsets.UTF_8)));
        Mockito.when(request.getHeader("X-Doris-Stream")).thenReturn("false");
        return request;
    }

    private TMasterOpResult forward(String sql) throws Exception {
        return forward(sql, UserIdentity.ROOT);
    }

    private TMasterOpResult forward(String sql, UserIdentity user) throws Exception {
        TMasterOpRequest request = new TMasterOpRequest();
        request.setDb(DATABASE);
        request.setDefaultCatalog(CATALOG);
        request.setDefaultDatabase(DATABASE);
        request.setUser(user.getQualifiedUser());
        request.setCurrentUserIdent(user.toThrift());
        request.setSql(sql);
        return ExecuteEnv.getInstance().getClientProtocols().newForwardReplay("lookup-failure-session")
                .proxyExecute(request);
    }
}
