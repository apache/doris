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

import org.apache.doris.common.Config;
import org.apache.doris.common.ConfigBase;
import org.apache.doris.common.ConfigException;
import org.apache.doris.httpv2.HttpTokenManager;
import org.apache.doris.httpv2.config.HttpToHttpsJettyConfig;
import org.apache.doris.httpv2.entity.ResponseBody;

import jakarta.servlet.http.HttpServletRequest;
import org.eclipse.jetty.ee11.servlet.security.ConstraintSecurityHandler;
import org.eclipse.jetty.ee11.webapp.WebAppContext;
import org.eclipse.jetty.security.Constraint;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.Mockito;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestMethod;

import java.lang.reflect.Method;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicLong;

public class RotateHttpTokenActionTest {
    @TempDir
    Path tempDir;

    private RotateHttpTokenAction action;
    private Path baseConf;
    private Path customConf;
    private String originalHttpToken;
    private boolean originalEnableAllHttpAuth;
    private int originalHttpPort;

    @BeforeEach
    public void setUp() throws Exception {
        originalHttpToken = Config.http_token;
        originalEnableAllHttpAuth = Config.enable_all_http_auth;
        originalHttpPort = Config.http_port;

        baseConf = tempDir.resolve("fe.conf");
        customConf = tempDir.resolve("fe_custom.conf");
        Files.writeString(baseConf, "http_token = token-A\nhttp_port = " + originalHttpPort + "\n");

        Config config = new Config();
        config.init(baseConf.toAbsolutePath().toString());
        config.initCustom(customConf.toAbsolutePath().toString());
        HttpTokenManager.getInstance().resetForTest(Config.http_token);
        action = new RotateHttpTokenAction();
    }

    @AfterEach
    public void tearDown() {
        Config.http_token = originalHttpToken;
        Config.enable_all_http_auth = originalEnableAllHttpAuth;
        Config.http_port = originalHttpPort;
        HttpTokenManager.getInstance().resetForTest(originalHttpToken);
    }

    private static HttpServletRequest mockReq(String queryToken, String authHeader) {
        HttpServletRequest req = Mockito.mock(HttpServletRequest.class);
        Mockito.when(req.getParameter("token")).thenReturn(queryToken);
        Mockito.when(req.getHeader("Authorization")).thenReturn(authHeader);
        return req;
    }

    private static ResponseBody<?> call(RotateHttpTokenAction action, String queryToken,
            String authHeader, String body) {
        ResponseEntity entity = action.rotateHttpToken(mockReq(queryToken, authHeader), body);
        Assertions.assertEquals(HttpStatus.OK, entity.getStatusCode());
        return (ResponseBody<?>) entity.getBody();
    }

    @Test
    public void testEndpointOnlyAllowsPostMethod() throws Exception {
        Method m = RotateHttpTokenAction.class.getMethod(
                "rotateHttpToken", HttpServletRequest.class, String.class);
        RequestMapping mapping = m.getAnnotation(RequestMapping.class);
        Assertions.assertArrayEquals(new String[] {"/api/rotate_http_token"}, mapping.path());
        Assertions.assertArrayEquals(new RequestMethod[] {RequestMethod.POST}, mapping.method());
    }

    @Test
    public void testHttpsConstraintForRotation() throws Exception {
        WebAppContext context = new WebAppContext();
        new HttpToHttpsJettyConfig().configure(context);
        ConstraintSecurityHandler handler = (ConstraintSecurityHandler) context.getSecurityHandler();
        Assertions.assertTrue(handler.getConstraintMappings().stream().anyMatch(mapping ->
                "/api/rotate_http_token".equals(mapping.getPathSpec()) && "POST".equals(mapping.getMethod())
                        && mapping.getConstraint().getTransport() == Constraint.Transport.SECURE));
    }

    @Test
    public void testResetAfterRemovingTokenOverride() throws Exception {
        Files.writeString(customConf, "http_token = token-B\n");
        Assertions.assertTrue(HttpTokenManager.getInstance().rotate(0).ok);
        Files.delete(customConf);
        Assertions.assertTrue(HttpTokenManager.getInstance().rotate(0).ok);
        Files.writeString(customConf, "bad = " + "\\" + "u123\n");
        ConfigBase.persistConfig(Collections.emptyMap(), true);
        Assertions.assertEquals("token-A", ConfigBase.readEffectiveConfigValue("http_token"));
    }

    @Test
    public void testAuthRejectsBypassAndInvalidTokens() throws Exception {
        Config.enable_all_http_auth = false;
        String basic = "Basic " + Base64.getEncoder().encodeToString("root:".getBytes());
        Assertions.assertEquals(RestApiStatusCode.UNAUTHORIZED.code,
                call(action, null, basic, null).getCode());
        Assertions.assertEquals(RestApiStatusCode.UNAUTHORIZED.code,
                call(action, null, "Bearer token-A", null).getCode());
        Assertions.assertEquals(RestApiStatusCode.UNAUTHORIZED.code,
                call(action, "", null, null).getCode());
        Assertions.assertEquals(RestApiStatusCode.UNAUTHORIZED.code,
                call(action, "wrong", null, null).getCode());

        Files.writeString(baseConf, "http_token = token-B\n");
        Assertions.assertEquals(RestApiStatusCode.UNAUTHORIZED.code,
                call(action, "token-B", null, null).getCode());

        HttpTokenManager.getInstance().resetForTest("");
        Assertions.assertEquals(RestApiStatusCode.UNAUTHORIZED.code,
                call(action, "token-A", null, null).getCode());
    }

    @Test
    public void testRotationLifecycleGracePeriodAndConfigProtection() throws Exception {
        AtomicLong fakeNowMs = new AtomicLong(1700000000000L);
        HttpTokenManager.getInstance().setClockForTest(fakeNowMs::get);

        // Idempotent retry before any rotation: no previous_expire_at_ms.
        ResponseBody<?> noop = call(action, "token-A", null, null);
        Assertions.assertEquals(RestApiStatusCode.OK.code, noop.getCode());
        Assertions.assertEquals(Collections.emptyMap(), noop.getData());

        Files.writeString(baseConf, "http_token = token-base\nhttp_port = 19999\n");
        Files.writeString(customConf, "http_token = token-B\n");

        // Invalid grace_period_seconds / JSON rejected without mutating state.
        for (String bad : Arrays.asList("-1", "1.5", "\"60\"", "null", "true", "9223372036854776")) {
            Assertions.assertEquals(RestApiStatusCode.BAD_REQUEST.code,
                    call(action, "token-A", null, "{\"grace_period_seconds\":" + bad + "}").getCode());
        }
        Assertions.assertEquals(RestApiStatusCode.BAD_REQUEST.code,
                call(action, "token-A", null, "not-json").getCode());
        Assertions.assertFalse(HttpTokenManager.getInstance().verify("token-B"));

        // Rotate A -> B: default 10,800s grace, custom override, unrelated config untouched.
        long deadline = fakeNowMs.get() + HttpTokenManager.DEFAULT_GRACE_PERIOD_MS;
        ResponseBody<?> rot = call(action, "token-A", null, "");
        Assertions.assertEquals(RestApiStatusCode.OK.code, rot.getCode());
        Assertions.assertEquals(Collections.singletonMap("previous_expire_at_ms", String.valueOf(deadline)),
                rot.getData());
        Assertions.assertEquals(originalHttpPort, Config.http_port);
        Assertions.assertTrue(HttpTokenManager.getInstance().verify("token-A"));
        Assertions.assertTrue(HttpTokenManager.getInstance().verify("token-B"));
        Assertions.assertFalse(HttpTokenManager.getInstance().verify("token-base"));

        // Generic config update blocked, dump masked, and resetPersist preserves overlay http_token
        // (including when repairing a malformed custom config file).
        Assertions.assertThrows(ConfigException.class,
                () -> ConfigBase.setMutableConfig("http_token", "bypassed"));
        Assertions.assertEquals(ConfigBase.SENSITIVE_CONF_MASK, ConfigBase.dump().get("http_token"));
        ConfigBase.persistConfig(Collections.emptyMap(), true);
        Assertions.assertEquals("token-B", ConfigBase.readEffectiveConfigValue("http_token"));
        Files.writeString(customConf, "bad = " + "\\" + "u123\n");
        ConfigBase.persistConfig(Collections.emptyMap(), true);
        Assertions.assertEquals("token-B", ConfigBase.readEffectiveConfigValue("http_token"));

        // Idempotent retry preserves deadline; exact expiry boundary for A.
        fakeNowMs.addAndGet(1000L * 1000L);
        Assertions.assertEquals(Collections.singletonMap("previous_expire_at_ms", String.valueOf(deadline)),
                call(action, "token-B", null, "{\"grace_period_seconds\":0}").getData());
        fakeNowMs.set(deadline - 1L);
        Assertions.assertTrue(HttpTokenManager.getInstance().verify("token-A"));
        fakeNowMs.set(deadline);
        Assertions.assertFalse(HttpTokenManager.getInstance().verify("token-A"));

        // Rotate B -> C (60s), slide C -> D (30s) during active grace (evicts B), then D -> E (0s).
        Files.writeString(customConf, "http_token = token-C\n");
        long customDeadline = deadline + 60L * 1000L;
        Assertions.assertEquals(Collections.singletonMap("previous_expire_at_ms", String.valueOf(customDeadline)),
                call(action, "token-B", null, "{\"grace_period_seconds\":60}").getData());

        fakeNowMs.set(customDeadline - 1L);
        Files.writeString(customConf, "http_token = token-D\n");
        long slideDeadline = (customDeadline - 1L) + 30L * 1000L;
        Assertions.assertEquals(Collections.singletonMap("previous_expire_at_ms", String.valueOf(slideDeadline)),
                call(action, "token-C", null, "{\"grace_period_seconds\":30}").getData());
        Assertions.assertFalse(HttpTokenManager.getInstance().verify("token-B"));
        Assertions.assertTrue(HttpTokenManager.getInstance().verify("token-C"));
        Assertions.assertTrue(HttpTokenManager.getInstance().verify("token-D"));

        Files.writeString(customConf, "http_token = token-E\n");
        Assertions.assertEquals(Collections.singletonMap("previous_expire_at_ms", String.valueOf(customDeadline - 1L)),
                call(action, "token-D", null, "{\"grace_period_seconds\":0}").getData());
        Assertions.assertFalse(HttpTokenManager.getInstance().verify("token-C"));
        Assertions.assertFalse(HttpTokenManager.getInstance().verify("token-D"));
        Assertions.assertTrue(HttpTokenManager.getInstance().verify("token-E"));

        // Empty custom overlay matches startup (falls back to base); empty base + custom -> BAD_REQUEST.
        fakeNowMs.addAndGet(30L * 1000L);
        Files.writeString(customConf, "http_token =\n");
        Assertions.assertEquals("token-base", ConfigBase.readEffectiveConfigValue("http_token"));
        Files.writeString(baseConf, "http_token =\n");
        Assertions.assertEquals(RestApiStatusCode.BAD_REQUEST.code,
                call(action, "token-E", null, null).getCode());
        Files.delete(customConf);
        Files.createDirectory(customConf);
        Assertions.assertEquals(RestApiStatusCode.INTERNAL_SERVER_ERROR.code,
                call(action, "token-E", null, null).getCode());
        Files.delete(customConf);
        Assertions.assertTrue(HttpTokenManager.getInstance().verify("token-E"));
    }

    @Test
    public void testConcurrentVerifyAndRotate() throws Exception {
        Files.writeString(baseConf, "http_token = token-B\n");
        ExecutorService pool = Executors.newFixedThreadPool(4);
        try {
            List<Future<Boolean>> futures = new ArrayList<>();
            for (int i = 0; i < 4; i++) {
                futures.add(pool.submit(() -> {
                    for (int j = 0; j < 200; j++) {
                        if (!HttpTokenManager.getInstance().verify("token-A")
                                && !HttpTokenManager.getInstance().verify("token-B")) {
                            return false;
                        }
                    }
                    return true;
                }));
            }
            Assertions.assertTrue(HttpTokenManager.getInstance().rotate(60L).ok);
            for (Future<Boolean> f : futures) {
                Assertions.assertTrue(f.get());
            }
        } finally {
            pool.shutdownNow();
        }
    }
}
