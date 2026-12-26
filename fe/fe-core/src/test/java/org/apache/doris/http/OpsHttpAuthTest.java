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

import org.apache.doris.common.Config;
import org.apache.doris.httpv2.HttpTokenManager;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import okhttp3.Request;
import okhttp3.Response;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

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

    @Test
    void protectsOpsButDoesNotGrantUserAccessOrTreatTokenAsConfig() throws IOException {
        for (String path : List.of("/api/backends", "/api/bootstrap", "/api/fe_version_info",
                "/api/show_proc", "/api/colocate", "/api/tso", "/api/profile/text", "/api/show_data",
                "/rest/v2/manager/node/config", "/rest/v2/manager/query/current_queries",
                "/rest/v2/api/cluster_overview", "/rest/v2/api/cluster_guard/status", "/dump")) {
            get(path, rootAuth, 401);
        }
        get("/api/fe_version_info?token=local-ops", null, 0);
        get("/api/show_table_data?token=local-ops", null, 401);
        JsonObject result = get("/api/_set_config?token=local-ops", null, 0).getAsJsonObject("data");
        Assertions.assertTrue(result.getAsJsonObject("set").entrySet().isEmpty());
        Assertions.assertEquals(0, result.getAsJsonArray("err").size());
    }
}
