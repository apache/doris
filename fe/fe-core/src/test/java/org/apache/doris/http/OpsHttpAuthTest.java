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

package org.apache.doris.http;

import org.apache.doris.catalog.Env;
import org.apache.doris.common.Config;
import org.apache.doris.ha.HAProtocol;
import org.apache.doris.httpv2.HttpTokenManager;
import org.apache.doris.httpv2.rest.RestApiStatusCode;
import org.apache.doris.system.SystemInfoService.HostInfo;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import okhttp3.MediaType;
import okhttp3.Request;
import okhttp3.RequestBody;
import okhttp3.Response;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.io.IOException;
import java.util.List;

class OpsHttpAuthTest extends DorisHttpTestCase {
    private boolean oldBasicAuth;
    private String oldToken;

    @BeforeEach
    void configureOpsAuth() {
        oldBasicAuth = Config.enable_ops_http_basic_auth;
        oldToken = Config.http_token;
        Assertions.assertTrue(Config.enable_all_http_auth);
        Assertions.assertFalse(oldBasicAuth);
        HttpTokenManager.getInstance().resetForTest("local-ops");
    }

    @AfterEach
    void restoreOpsAuth() {
        HttpTokenManager.getInstance().resetForTest(oldToken);
        Config.enable_ops_http_basic_auth = oldBasicAuth;
    }

    private JsonObject get(String path, String authorization, int expectedCode) throws IOException {
        Request.Builder request = new Request.Builder().url(CloudURI + path)
                .header("forward_master_ut_test", "false");
        if (authorization != null) {
            request.header("Authorization", authorization);
        }
        try (Response response = networkClient.newCall(request.build()).execute()) {
            Assertions.assertEquals(200, response.code());
            String body = response.body().string();
            Assertions.assertFalse(body.contains("local-ops"), path);
            JsonObject json = JsonParser.parseString(body).getAsJsonObject();
            Assertions.assertEquals(expectedCode, json.get("code").getAsInt(), path + ": " + body);
            return json;
        }
    }

    @Test
    void passwordCompatibilityIsOptInAndDoesNotOverrideBadTokens() throws IOException {
        String path = "/api/show_runtime_info";
        for (boolean compatibility : List.of(false, true)) {
            Config.enable_ops_http_basic_auth = compatibility;
            get(path, null, 401);
            get(path, rootAuth, compatibility ? 0 : 401);
            get(path + "?token=", rootAuth, 401);
            get(path + "?token=wrong", rootAuth, 401);
            get(path + "?token=local-ops&token=wrong", rootAuth, 401);
            get(path + "?detail=true&token=local%2Dops", null, 0);
            Assertions.assertTrue(get(path + "?token=local-ops", null, 0)
                    .getAsJsonObject("data").has("thread_cnt"));
        }
        HttpTokenManager.getInstance().resetForTest("");
        get(path + "?token=local-ops", null, 401);
    }

    @Test
    void doesNotForwardNodeLocalTokenToMaster() throws IOException {
        Request request = new Request.Builder().url(CloudURI + "/api/colocate?token=local-ops")
                .header("forward_master_ut_test", "true").build();
        try (Response response = networkClient.newCall(request).execute()) {
            String body = response.body().string();
            Assertions.assertTrue(body.contains("Use the target FE directly"), body);
            Assertions.assertFalse(body.contains("local-ops"));
        }
    }

    private JsonObject postJson(String path, String jsonBody, String authorization, int expectedCode)
            throws IOException {
        Request.Builder request = new Request.Builder().url(CloudURI + path)
                .header("forward_master_ut_test", "false")
                .post(RequestBody.create(jsonBody, MediaType.parse("application/json; charset=utf-8")));
        if (authorization != null) {
            request.header("Authorization", authorization);
        }
        try (Response response = networkClient.newCall(request.build()).execute()) {
            Assertions.assertEquals(200, response.code());
            String body = response.body().string();
            Assertions.assertFalse(body.contains("local-ops"), path);
            JsonObject json = JsonParser.parseString(body).getAsJsonObject();
            Assertions.assertEquals(expectedCode, json.get("code").getAsInt(), path + ": " + body);
            return json;
        }
    }

    @Test
    void clientEndpointsKeepUserAuthenticationByDefault() throws IOException {
        Env env = Env.getCurrentEnv();
        Mockito.doReturn(Mockito.mock(HAProtocol.class)).when(env).getHaProtocol();
        Mockito.doReturn(new HostInfo("127.0.0.1", 9010)).when(env).getSelfNode();
        env.getTokenManager().initializeMaster(env);
        for (String path : List.of("/api/backends", "/api/basepath", "/api/_set_config",
                "/api/fe_version_info", "/api/show_proc",
                "/rest/v2/manager/node/frontends", "/rest/v2/manager/node/backends",
                "/rest/v2/manager/cluster/cluster_info/conn_info",
                "/rest/v2/api/cluster_overview")) {
            get(path, rootAuth, 0);
            get(path, null, 401);
            get(path + "?token=local-ops", null, 401);
        }
        // Authenticated requests reach the unready test FE, DDL parameter check, and text profile lookup.
        Assertions.assertEquals("not ready",
                get("/api/bootstrap", rootAuth, RestApiStatusCode.COMMON_ERROR.code).get("data").getAsString());
        get("/api/bootstrap", null, 401);
        get("/api/_get_ddl", rootAuth, RestApiStatusCode.BAD_REQUEST.code);
        get("/api/_get_ddl", null, 401);
        get("/api/profile/text", null, 401);
        get("/api/profile/text?token=local-ops", null, 401);
        String missingQueryId = "1234567890abcdef-1234567890abcdef";
        Request profileTextReq = new Request.Builder()
                .url(CloudURI + "/api/profile/text?query_id=" + missingQueryId)
                .header("forward_master_ut_test", "false")
                .header("Authorization", rootAuth).build();
        try (Response response = networkClient.newCall(profileTextReq).execute()) {
            Assertions.assertEquals(200, response.code());
            Assertions.assertEquals("query id " + missingQueryId + " not found", response.body().string());
        }
        for (String path : List.of("/rest/v2/manager/node/set_config/fe",
                "/rest/v2/manager/node/set_config/be")) {
            postJson(path, "{}", rootAuth, 0);
            postJson(path, "{}", null, 401);
            postJson(path + "?token=local-ops", "{}", null, 401);
        }
    }

    @Test
    void protectsOpsButDoesNotGrantUserAccess() throws IOException {
        for (String path : List.of("/api/colocate", "/api/tso", "/api/profile", "/api/show_data",
                "/rest/v2/manager/cluster/cluster_info/cloud_cluster_status",
                "/rest/v2/manager/query/current_queries",
                "/rest/v2/api/cluster_guard/status", "/dump")) {
            get(path, rootAuth, 401);
        }
        get("/api/show_table_data?token=local-ops", null, 401);
    }
}
