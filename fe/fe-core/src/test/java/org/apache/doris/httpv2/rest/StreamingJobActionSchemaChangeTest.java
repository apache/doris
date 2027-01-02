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

package org.apache.doris.httpv2.rest;

import org.apache.doris.analysis.UserIdentity;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.TokenManager;
import org.apache.doris.httpv2.entity.ResponseBody;
import org.apache.doris.httpv2.exception.BadRequestException;
import org.apache.doris.httpv2.exception.UnauthorizedException;
import org.apache.doris.job.cdc.CdcColumn;
import org.apache.doris.job.cdc.request.AlterTableRequest;
import org.apache.doris.job.extensions.insert.streaming.StreamingInsertJob;
import org.apache.doris.qe.StmtExecutor;
import org.apache.doris.utframe.TestWithFeService;

import jakarta.servlet.http.HttpServletRequest;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.MockedConstruction;
import org.mockito.MockedStatic;
import org.mockito.Mockito;
import org.springframework.http.ResponseEntity;
import org.springframework.util.AntPathMatcher;
import org.springframework.web.bind.annotation.RequestMapping;

import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.Collections;
import java.util.Map;

public class StreamingJobActionSchemaChangeTest extends TestWithFeService {
    private static final String DB_NAME = "streaming_schema_change_test";
    private static final String TABLE_NAME = "token_auth_tbl";
    private static final String LOAD_ONLY_USER = "streaming_schema_load_only";
    private final StreamingJobAction action = new StreamingJobAction(new TableSchemaAction());

    @Override
    protected void runBeforeAll() throws Exception {
        createDatabase(DB_NAME);
        createTable("CREATE TABLE " + DB_NAME + "." + TABLE_NAME + " (k1 INT, drop_col INT) "
                + "DUPLICATE KEY(k1) DISTRIBUTED BY HASH(k1) BUCKETS 1 PROPERTIES ('replication_num' = '1')");
        StreamingInsertJob job = Mockito.mock(StreamingInsertJob.class);
        Mockito.when(job.getJobId()).thenReturn(123L);
        Mockito.when(job.getCreateUser()).thenReturn(connectContext.getCurrentUserIdentity());
        Mockito.when(job.getCurrentDbName()).thenReturn(DB_NAME);
        Mockito.when(job.getTargetDb()).thenReturn(DB_NAME);
        Mockito.when(job.getSyncTables()).thenReturn(Collections.singletonList(TABLE_NAME));
        Mockito.when(job.getSourceProperties()).thenReturn(Collections.emptyMap());
        Env.getCurrentEnv().getJobManager().createJobInternal(job, true);

        addUser(LOAD_ONLY_USER, false);
        grantPriv("GRANT LOAD_PRIV ON " + DB_NAME + "." + TABLE_NAME + " TO " + LOAD_ONLY_USER + "@'%'");
        StreamingInsertJob loadOnlyJob = Mockito.mock(StreamingInsertJob.class);
        Mockito.when(loadOnlyJob.getJobId()).thenReturn(124L);
        Mockito.when(loadOnlyJob.getCreateUser())
                .thenReturn(UserIdentity.createAnalyzedUserIdentWithIp(LOAD_ONLY_USER, "%"));
        Mockito.when(loadOnlyJob.getCurrentDbName()).thenReturn(DB_NAME);
        Mockito.when(loadOnlyJob.getTargetDb()).thenReturn(DB_NAME);
        Mockito.when(loadOnlyJob.getSyncTables()).thenReturn(Collections.singletonList(TABLE_NAME));
        Mockito.when(loadOnlyJob.getSourceProperties()).thenReturn(Collections.emptyMap());
        Env.getCurrentEnv().getJobManager().createJobInternal(loadOnlyJob, true);
    }

    @Test
    public void testExecuteSchemaChangeWithToken() throws Exception {
        ResponseBody<?> result = execute(addColumn("added_col", "INT"), tokenRequest());
        Assertions.assertEquals(RestApiStatusCode.OK.code, result.getCode(), String.valueOf(result.getData()));
        Assertions.assertNotNull(Env.getCurrentEnv().getInternalCatalog()
                .getDbOrMetaException(DB_NAME).getTableOrMetaException(TABLE_NAME).getColumn("added_col"));
    }

    @Test
    public void testStructuredDrop() throws Exception {
        ResponseBody<?> result = execute(AlterTableRequest.dropColumn(TABLE_NAME, "drop_col"), tokenRequest());
        Assertions.assertEquals(RestApiStatusCode.OK.code, result.getCode(), String.valueOf(result.getData()));
    }

    @Test
    public void testRejectsTableOutsideJobScope() throws Exception {
        ResponseBody<?> result = execute(AlterTableRequest.dropColumn("outside_job", "col"), tokenRequest());
        Assertions.assertEquals(RestApiStatusCode.BAD_REQUEST.code, result.getCode());
    }

    @Test
    public void testMappedTargetIsAcceptedAndSourceNameIsRejectedBeforeDdl() throws Exception {
        StreamingInsertJob job = Mockito.mock(StreamingInsertJob.class);
        Mockito.when(job.getJobId()).thenReturn(125L);
        Mockito.when(job.getCreateUser()).thenReturn(connectContext.getCurrentUserIdentity());
        Mockito.when(job.getCurrentDbName()).thenReturn(DB_NAME);
        Mockito.when(job.getTargetDb()).thenReturn(DB_NAME);
        Mockito.when(job.getSyncTables()).thenReturn(Collections.singletonList("remote_source"));
        Mockito.when(job.getSourceProperties())
                .thenReturn(Map.of("table.remote_source.target_table", TABLE_NAME));
        Env.getCurrentEnv().getJobManager().createJobInternal(job, true);
        Assertions.assertEquals(RestApiStatusCode.OK.code,
                execute(addColumn("mapped_col", "INT"), tokenRequest(125L)).getCode());
        Assertions.assertNotNull(Env.getCurrentEnv().getInternalCatalog()
                .getDbOrMetaException(DB_NAME).getTableOrMetaException(TABLE_NAME).getColumn("mapped_col"));
        try (MockedConstruction<StmtExecutor> executors = Mockito.mockConstruction(StmtExecutor.class)) {
            Assertions.assertEquals(RestApiStatusCode.BAD_REQUEST.code,
                    execute(AlterTableRequest.dropColumn("remote_source", "mapped_col"), tokenRequest(125L))
                            .getCode());
            Assertions.assertTrue(executors.constructed().isEmpty());
        }
    }

    @Test
    public void testRejectsInvalidProtocolBeforeDdl() throws Exception {
        Assertions.assertEquals(RestApiStatusCode.BAD_REQUEST.code,
                execute(new AlterTableRequest(), tokenRequest()).getCode());
        Assertions.assertEquals(RestApiStatusCode.BAD_REQUEST.code,
                execute(addColumn("bad_type", "TYPE_NOT_SUPPORTED"), tokenRequest()).getCode());
        Assertions.assertEquals(RestApiStatusCode.BAD_REQUEST.code,
                execute(AlterTableRequest.addColumn(TABLE_NAME, null), tokenRequest()).getCode());
        Assertions.assertEquals(RestApiStatusCode.BAD_REQUEST.code,
                execute(AlterTableRequest.dropColumn(TABLE_NAME, ""), tokenRequest()).getCode());
        var mapper = new com.fasterxml.jackson.databind.ObjectMapper();
        Assertions.assertThrows(Exception.class, () -> mapper.readValue(
                "{\"stmt\":\"DROP TABLE token_auth_tbl\"}", AlterTableRequest.class));
        Assertions.assertThrows(Exception.class, () -> mapper.readValue(
                "{\"operation\":\"CREATE\"}", AlterTableRequest.class));
    }

    @Test
    public void testIgnoresFieldsUnusedByOperation() throws Exception {
        AlterTableRequest add = addColumn("unused_field_col", "INT");
        add.setColumnName("ignored");
        Assertions.assertEquals(RestApiStatusCode.OK.code, execute(add, tokenRequest()).getCode());
        AlterTableRequest drop = AlterTableRequest.dropColumn(TABLE_NAME, "unused_field_col");
        drop.setColumn(new CdcColumn());
        Assertions.assertEquals(RestApiStatusCode.OK.code, execute(drop, tokenRequest()).getCode());
    }

    @Test
    public void testPreservesNormalAlterPrivileges() throws Exception {
        ResponseBody<?> result = execute(addColumn("forbidden_col", "INT"), tokenRequest(124L));
        Assertions.assertEquals(RestApiStatusCode.COMMON_ERROR.code, result.getCode());
        var json = new com.fasterxml.jackson.databind.ObjectMapper().valueToTree(result);
        Assertions.assertTrue(json.path("sql").asText().contains("ALTER TABLE"));
        Assertions.assertTrue(json.path("sql").asText().contains("forbidden_col"));
        Assertions.assertEquals("Error", result.getMsg());
        Assertions.assertFalse(json.path("data").asText().isEmpty());
        Assertions.assertNull(Env.getCurrentEnv().getInternalCatalog()
                .getDbOrMetaException(DB_NAME).getTableOrMetaException(TABLE_NAME).getColumn("forbidden_col"));
    }

    @Test
    public void testRejectsMissingOrInvalidTokenAndJob() throws Exception {
        HttpServletRequest request = tokenRequest();
        Mockito.when(request.getHeader("token")).thenReturn(null);
        Assertions.assertThrows(UnauthorizedException.class,
                () -> action.executeSchemaChange(addColumn("x", "INT"), request));
        Mockito.when(request.getHeader("token")).thenReturn("invalid");
        Assertions.assertThrows(UnauthorizedException.class,
                () -> action.executeSchemaChange(addColumn("x", "INT"), request));
        Assertions.assertThrows(BadRequestException.class,
                () -> action.executeSchemaChange(addColumn("x", "INT"), tokenRequest(999L)));
    }

    @Test
    public void testSpecialIdentifierCannotExecuteAdditionalStatements() throws Exception {
        AlterTableRequest body = addColumn("x`; DROP TABLE token_auth_tbl; --", "INT");
        execute(body, tokenRequest());
        Assertions.assertNotNull(Env.getCurrentEnv().getInternalCatalog()
                .getDbOrMetaException(DB_NAME).getTableOrMetaException(TABLE_NAME));
    }

    @Test
    public void testExecuteSchemaChangeRejectsNonMaster() throws Exception {
        HttpServletRequest request = tokenRequest();
        Env follower = Mockito.mock(Env.class);
        TokenManager tokenManager = Mockito.mock(TokenManager.class);
        Mockito.when(follower.isMaster()).thenReturn(false);
        Mockito.when(tokenManager.checkAuthToken(Mockito.anyString())).thenReturn(true);
        Mockito.when(follower.getTokenManager()).thenReturn(tokenManager);
        try (MockedStatic<Env> env = Mockito.mockStatic(Env.class);
                MockedConstruction<StmtExecutor> executors = Mockito.mockConstruction(StmtExecutor.class)) {
            env.when(Env::getCurrentEnv).thenReturn(follower);
            ResponseBody<?> result = execute(addColumn("x", "INT"), request);
            Assertions.assertEquals(RestApiStatusCode.COMMON_ERROR.code, result.getCode());
            Assertions.assertTrue(executors.constructed().isEmpty());
        }
    }

    private AlterTableRequest addColumn(String name, String type) {
        return AlterTableRequest.addColumn(TABLE_NAME, new CdcColumn(name, "diagnostic", type, true, "comment"));
    }

    private ResponseBody<?> execute(AlterTableRequest body, HttpServletRequest request) {
        return (ResponseBody<?>) ((ResponseEntity<?>) action.executeSchemaChange(body, request)).getBody();
    }

    @Test
    public void testGetTableSchemaWithToken() throws Exception {
        HttpServletRequest request = tokenRequest(124L);
        ResponseEntity<?> result = (ResponseEntity<?>) action.getTableSchema(DB_NAME, TABLE_NAME, request);

        ResponseBody<?> responseBody = (ResponseBody<?>) result.getBody();
        Assertions.assertEquals(RestApiStatusCode.OK.code, responseBody.getCode());
        Assertions.assertEquals(200, ((Map<?, ?>) responseBody.getData()).get("status"));
    }

    @Test
    public void testStreamingSchemaRouteDoesNotShadowCatalogRoute() throws Exception {
        Method method = StreamingJobAction.class.getMethod(
                "getTableSchema", String.class, String.class, HttpServletRequest.class);
        String route = method.getAnnotation(RequestMapping.class).path()[0];
        AntPathMatcher matcher = new AntPathMatcher();

        Assertions.assertTrue(matcher.match(route, "/api/streaming/schema/db1/tbl1"));
        Assertions.assertFalse(matcher.match(route, "/api/streaming/db1/tbl1/_schema"));
    }

    private HttpServletRequest tokenRequest() throws Exception {
        return tokenRequest(123L);
    }

    private HttpServletRequest tokenRequest(long jobId) throws Exception {
        HttpServletRequest request = Mockito.mock(HttpServletRequest.class);
        Mockito.when(request.getRemoteAddr()).thenReturn("127.0.0.1");
        Mockito.when(request.getHeader("jobId")).thenReturn(String.valueOf(jobId));
        Mockito.when(request.getHeader("token"))
                .thenReturn(Env.getCurrentEnv().getTokenManager().acquireToken());
        String invalidBasic = Base64.getEncoder().encodeToString(
                "admin:invalid-password".getBytes(StandardCharsets.UTF_8));
        Mockito.when(request.getHeader("Authorization")).thenReturn("Basic " + invalidBasic);
        return request;
    }
}
