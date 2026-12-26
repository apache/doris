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

package org.apache.doris.persist;

import org.apache.doris.authentication.AuthenticationFailureType;
import org.apache.doris.authentication.AuthenticationIntegration;
import org.apache.doris.authentication.AuthenticationIntegrationMeta;
import org.apache.doris.authentication.AuthenticationIntegrationMgr;
import org.apache.doris.authentication.AuthenticationIntegrationRuntime;
import org.apache.doris.authentication.AuthenticationRequest;
import org.apache.doris.authentication.AuthenticationResult;
import org.apache.doris.authentication.BasicPrincipal;
import org.apache.doris.authentication.CredentialType;
import org.apache.doris.authentication.RoleMappingMgr;
import org.apache.doris.authentication.handler.AuthenticationOutcome;
import org.apache.doris.authentication.handler.AuthenticationPluginManager;
import org.apache.doris.authentication.spi.AuthenticationPlugin;
import org.apache.doris.authentication.spi.AuthenticationPluginFactory;
import org.apache.doris.catalog.Env;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.journal.JournalEntity;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

class EditLogAuthenticationIntegrationReplayTest {
    private static final String CREATE_USER = "'root'@'%'";
    private static final String ALTER_USER = "'admin'@'%'";

    @Test
    void testWarmCacheReplayPreservesCommentOnlyAlterAndEvictsOnConfigAlterAndDrop() throws Exception {
        List<String> initializedMarkers = Collections.synchronizedList(new ArrayList<>());
        List<String> closedMarkers = Collections.synchronizedList(new ArrayList<>());
        AuthenticationPluginManager pluginManager = new AuthenticationPluginManager();
        pluginManager.registerFactory(new RecordingPluginFactory(initializedMarkers, closedMarkers));
        AuthenticationIntegrationRuntime runtime = new AuthenticationIntegrationRuntime(pluginManager);
        AuthenticationIntegrationMgr mgr = new AuthenticationIntegrationMgr();

        Env env = newEnv(mgr, runtime);
        try (MockedStatic<Env> envStatic = Mockito.mockStatic(Env.class)) {
            envStatic.when(Env::getCurrentEnv).thenReturn(env);

            AuthenticationIntegrationMeta created = AuthenticationIntegrationMeta.fromCreateSql(
                    "corp_auth", map("type", "recording", "marker", "v1"), "initial", CREATE_USER);
            EditLog.loadJournal(env, 1L, entity(OperationType.OP_CREATE_AUTHENTICATION_INTEGRATION, created));

            AuthenticationOutcome v1Outcome = runtime.authenticate(
                    Collections.singletonList(mgr.getAuthenticationIntegration("corp_auth")), request());
            Assertions.assertTrue(v1Outcome.isSuccess());
            Assertions.assertEquals("v1", v1Outcome.getPrincipal().orElseThrow().getAuthenticator());
            Assertions.assertEquals(Collections.singletonList("v1"), initializedMarkers);
            Assertions.assertTrue(closedMarkers.isEmpty());

            // Comment-only ALTER replay updates metadata without evicting or closing the cached plugin.
            AuthenticationIntegrationMeta commentOnly = created.withComment("updated comment", ALTER_USER);
            EditLog.loadJournal(env, 2L, entity(OperationType.OP_ALTER_AUTHENTICATION_INTEGRATION, commentOnly));
            Assertions.assertEquals("updated comment",
                    mgr.getAuthenticationIntegration("corp_auth").getComment());
            Assertions.assertTrue(closedMarkers.isEmpty());
            Assertions.assertEquals(AuthenticationIntegrationRuntime.RuntimeState.AVAILABLE,
                    runtime.getRuntimeState("corp_auth"));

            AuthenticationOutcome afterComment = runtime.authenticate(
                    Collections.singletonList(mgr.getAuthenticationIntegration("corp_auth")), request());
            Assertions.assertTrue(afterComment.isSuccess());
            Assertions.assertEquals(Collections.singletonList("v1"), initializedMarkers);

            // Property-changing ALTER replay evicts v1 so the next login reloads v2.
            AuthenticationIntegrationMeta altered = commentOnly.withAlterProperties(
                    map("marker", "v2"), ALTER_USER);
            EditLog.loadJournal(env, 3L, entity(OperationType.OP_ALTER_AUTHENTICATION_INTEGRATION, altered));
            Assertions.assertEquals(Collections.singletonList("v1"), closedMarkers);
            Assertions.assertNull(runtime.getRuntimeState("corp_auth"));

            AuthenticationOutcome v2Outcome = runtime.authenticate(
                    Collections.singletonList(mgr.getAuthenticationIntegration("corp_auth")), request());
            Assertions.assertTrue(v2Outcome.isSuccess());
            Assertions.assertEquals("v2", v2Outcome.getPrincipal().orElseThrow().getAuthenticator());
            Assertions.assertEquals(2, initializedMarkers.size());

            // DROP replay removes metadata and evicts and closes v2.
            EditLog.loadJournal(env, 4L, entity(
                    OperationType.OP_DROP_AUTHENTICATION_INTEGRATION,
                    new DropAuthenticationIntegrationOperationLog("corp_auth")));
            Assertions.assertNull(mgr.getAuthenticationIntegration("corp_auth"));
            Assertions.assertNull(runtime.getRuntimeState("corp_auth"));
            Assertions.assertEquals(2, closedMarkers.size());
            Assertions.assertEquals("v2", closedMarkers.get(1));
        }
    }

    @Test
    void testConcurrentLoginCannotReplacePluginAfterAlterReplay() throws Exception {
        assertConcurrentLoginAfterReplay(false);
    }

    @Test
    void testConcurrentLoginCannotRepopulateCacheAfterDropReplay() throws Exception {
        assertConcurrentLoginAfterReplay(true);
    }

    private void assertConcurrentLoginAfterReplay(boolean drop) throws Exception {
        List<String> initialized = Collections.synchronizedList(new ArrayList<>());
        List<String> closed = Collections.synchronizedList(new ArrayList<>());
        AuthenticationPluginManager plugins = Mockito.spy(new AuthenticationPluginManager());
        plugins.registerFactory(new RecordingPluginFactory(initialized, closed));
        AuthenticationIntegrationRuntime runtime = new AuthenticationIntegrationRuntime(plugins);
        Env env = newEnv(new AuthenticationIntegrationMgr(), runtime);
        AuthenticationIntegrationMeta v1 = AuthenticationIntegrationMeta.fromCreateSql(
                "corp_auth", map("type", "recording", "marker", "v1"), null, CREATE_USER);
        AuthenticationIntegrationMeta v2 = v1.withAlterProperties(map("marker", "v2"), ALTER_USER);
        EditLog.loadJournal(env, 1L, entity(OperationType.OP_CREATE_AUTHENTICATION_INTEGRATION, v1));

        CountDownLatch lookupStarted = new CountDownLatch(1);
        CountDownLatch resumeLookup = new CountDownLatch(1);
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try (MockedStatic<Env> envStatic = Mockito.mockStatic(Env.class)) {
            envStatic.when(Env::getCurrentEnv).thenReturn(env);
            runtime.authenticate(Collections.singletonList(v1), request());
            // Park the first login after reading v1, before it can touch the plugin cache.
            Mockito.doAnswer(invocation -> {
                if (lookupStarted.getCount() > 0) {
                    lookupStarted.countDown();
                    Assertions.assertTrue(resumeLookup.await(30, TimeUnit.SECONDS));
                }
                return invocation.callRealMethod();
            }).when(plugins).hasFactory("recording");
            Future<AuthenticationOutcome> login = executor.submit(() -> {
                // Mockito static mocks only apply to the thread that registered them.
                try (MockedStatic<Env> workerEnv = Mockito.mockStatic(Env.class)) {
                    workerEnv.when(Env::getCurrentEnv).thenReturn(env);
                    return runtime.authenticate(Collections.singletonList(v1), request());
                }
            });
            Assertions.assertTrue(lookupStarted.await(30, TimeUnit.SECONDS));
            if (drop) {
                EditLog.loadJournal(env, 2L, entity(OperationType.OP_DROP_AUTHENTICATION_INTEGRATION,
                        new DropAuthenticationIntegrationOperationLog(v1.getName())));
            } else {
                EditLog.loadJournal(env, 2L, entity(OperationType.OP_ALTER_AUTHENTICATION_INTEGRATION, v2));
                AuthenticationOutcome newer = runtime.authenticate(Collections.singletonList(v2), request());
                Assertions.assertEquals("v2", newer.getPrincipal().orElseThrow().getAuthenticator());
            }
            resumeLookup.countDown();
            AuthenticationOutcome outcome = login.get(30, TimeUnit.SECONDS);
            if (drop) {
                Assertions.assertTrue(outcome.isFailure());
                Assertions.assertEquals(AuthenticationFailureType.MISCONFIGURED,
                        outcome.getAuthResult().getException().getFailureType());
                Assertions.assertEquals(0, plugins.getCachedPluginCount());
                Assertions.assertNull(runtime.getRuntimeState(v1.getName()));
                Assertions.assertNull(runtime.getBrokenReason(v1.getName()));
                EditLog.loadJournal(env, 3L, entity(OperationType.OP_CREATE_AUTHENTICATION_INTEGRATION, v2));
            } else {
                Assertions.assertEquals("v2", outcome.getPrincipal().orElseThrow().getAuthenticator());
            }
            AuthenticationOutcome next = runtime.authenticate(Collections.singletonList(v2), request());
            Assertions.assertEquals("v2", next.getPrincipal().orElseThrow().getAuthenticator());
            Assertions.assertEquals(List.of("v1", "v2"), initialized);
            Assertions.assertEquals(Collections.singletonList("v1"), closed);
        } finally {
            resumeLookup.countDown();
            executor.shutdownNow();
        }
    }

    @Test
    void testLoadAuthenticationIntegrationsRebuildsWarmRuntimeCache() throws Exception {
        List<String> initializedMarkers = Collections.synchronizedList(new ArrayList<>());
        List<String> closedMarkers = Collections.synchronizedList(new ArrayList<>());
        AuthenticationPluginManager pluginManager = new AuthenticationPluginManager();
        pluginManager.registerFactory(new RecordingPluginFactory(initializedMarkers, closedMarkers));
        AuthenticationIntegrationRuntime runtime = new AuthenticationIntegrationRuntime(pluginManager);
        AuthenticationIntegrationMgr initialMgr = new AuthenticationIntegrationMgr();

        Env env = newEnv(initialMgr, runtime);
        try (MockedStatic<Env> envStatic = Mockito.mockStatic(Env.class)) {
            envStatic.when(Env::getCurrentEnv).thenReturn(env);

            AuthenticationIntegrationMeta oldMeta = AuthenticationIntegrationMeta.fromCreateSql(
                    "corp_auth", map("type", "recording", "marker", "old_v1"), null, CREATE_USER);
            EditLog.loadJournal(env, 1L, entity(OperationType.OP_CREATE_AUTHENTICATION_INTEGRATION, oldMeta));
            AuthenticationOutcome beforeLoad = runtime.authenticate(
                    Collections.singletonList(initialMgr.getAuthenticationIntegration("corp_auth")), request());
            Assertions.assertEquals("old_v1", beforeLoad.getPrincipal().orElseThrow().getAuthenticator());

            AuthenticationIntegrationMgr imageMgr = new AuthenticationIntegrationMgr();
            imageMgr.replayCreateAuthenticationIntegration(AuthenticationIntegrationMeta.fromCreateSql(
                    "corp_auth", map("type", "recording", "marker", "img_v2"), null, CREATE_USER));

            ByteArrayOutputStream bos = new ByteArrayOutputStream();
            try (DataOutputStream dos = new DataOutputStream(bos)) {
                imageMgr.write(dos);
            }
            try (DataInputStream dis = new DataInputStream(new ByteArrayInputStream(bos.toByteArray()))) {
                long checksum = env.loadAuthenticationIntegrations(dis, 42L);
                Assertions.assertEquals(42L, checksum);
            }

            Assertions.assertEquals(Collections.singletonList("old_v1"), closedMarkers);
            Assertions.assertNull(runtime.getRuntimeState("corp_auth"));

            AuthenticationOutcome afterLoad = runtime.authenticate(
                    Collections.singletonList(
                            env.getAuthenticationIntegrationMgr().getAuthenticationIntegration("corp_auth")),
                    request());
            Assertions.assertTrue(afterLoad.isSuccess());
            Assertions.assertEquals("img_v2", afterLoad.getPrincipal().orElseThrow().getAuthenticator());
        }
    }

    @Test
    void testReplayAndImageLoadSurviveRuntimeExceptionFromPluginClose() throws Exception {
        List<String> initializedMarkers = Collections.synchronizedList(new ArrayList<>());
        List<String> closedMarkers = Collections.synchronizedList(new ArrayList<>());
        AuthenticationPluginManager pluginManager = new AuthenticationPluginManager();
        pluginManager.registerFactory(new RecordingPluginFactory(initializedMarkers, closedMarkers));
        AuthenticationIntegrationRuntime runtime = new AuthenticationIntegrationRuntime(pluginManager);
        AuthenticationIntegrationMgr mgr = new AuthenticationIntegrationMgr();

        Env env = newEnv(mgr, runtime);
        try (MockedStatic<Env> envStatic = Mockito.mockStatic(Env.class)) {
            envStatic.when(Env::getCurrentEnv).thenReturn(env);

            AuthenticationIntegrationMeta v1 = AuthenticationIntegrationMeta.fromCreateSql(
                    "flaky_auth",
                    map("type", "recording", "marker", "flaky_v1", "fail_close", "true"),
                    null,
                    CREATE_USER);
            EditLog.loadJournal(env, 1L, entity(OperationType.OP_CREATE_AUTHENTICATION_INTEGRATION, v1));
            AuthenticationOutcome outcome1 = runtime.authenticate(
                    Collections.singletonList(mgr.getAuthenticationIntegration("flaky_auth")), request());
            Assertions.assertEquals("flaky_v1", outcome1.getPrincipal().orElseThrow().getAuthenticator());

            // ALTER and DROP must complete cleanly even though close() throws RuntimeException.
            AuthenticationIntegrationMeta v2 = v1.withAlterProperties(
                    map("marker", "flaky_v2", "fail_close", "true"), ALTER_USER);
            Assertions.assertDoesNotThrow(() -> EditLog.loadJournal(
                    env, 2L, entity(OperationType.OP_ALTER_AUTHENTICATION_INTEGRATION, v2)));
            AuthenticationOutcome outcome2 = runtime.authenticate(
                    Collections.singletonList(mgr.getAuthenticationIntegration("flaky_auth")), request());
            Assertions.assertEquals("flaky_v2", outcome2.getPrincipal().orElseThrow().getAuthenticator());

            Assertions.assertDoesNotThrow(() -> EditLog.loadJournal(env, 3L, entity(
                    OperationType.OP_DROP_AUTHENTICATION_INTEGRATION,
                    new DropAuthenticationIntegrationOperationLog("flaky_auth"))));
            Assertions.assertNull(mgr.getAuthenticationIntegration("flaky_auth"));
            Assertions.assertEquals(2, closedMarkers.size());
        }
    }

    @Test
    void testIdempotentReplayPreservesAlreadyMatchingCachedPlugin() throws Exception {
        List<String> initializedMarkers = Collections.synchronizedList(new ArrayList<>());
        List<String> closedMarkers = Collections.synchronizedList(new ArrayList<>());
        AuthenticationPluginManager pluginManager = new AuthenticationPluginManager();
        pluginManager.registerFactory(new RecordingPluginFactory(initializedMarkers, closedMarkers));
        AuthenticationIntegrationRuntime runtime = new AuthenticationIntegrationRuntime(pluginManager);
        AuthenticationIntegrationMgr mgr = new AuthenticationIntegrationMgr();

        Env env = newEnv(mgr, runtime);
        try (MockedStatic<Env> envStatic = Mockito.mockStatic(Env.class)) {
            envStatic.when(Env::getCurrentEnv).thenReturn(env);

            AuthenticationIntegrationMeta v1 = AuthenticationIntegrationMeta.fromCreateSql(
                    "same_auth", map("type", "recording", "marker", "v1"), null, CREATE_USER);
            EditLog.loadJournal(env, 1L, entity(OperationType.OP_CREATE_AUTHENTICATION_INTEGRATION, v1));
            runtime.authenticate(
                    Collections.singletonList(mgr.getAuthenticationIntegration("same_auth")), request());

            // Replaying CREATE with identical runtime config keeps the already matching cached plugin.
            EditLog.loadJournal(env, 2L, entity(OperationType.OP_CREATE_AUTHENTICATION_INTEGRATION, v1));
            runtime.authenticate(
                    Collections.singletonList(mgr.getAuthenticationIntegration("same_auth")), request());

            Assertions.assertEquals(Collections.singletonList("v1"), initializedMarkers);
            Assertions.assertTrue(closedMarkers.isEmpty());
        }
    }

    private static Env newEnv(AuthenticationIntegrationMgr mgr, AuthenticationIntegrationRuntime runtime) {
        Env env = Mockito.mock(Env.class, Mockito.CALLS_REAL_METHODS);
        Deencapsulation.setField(env, "authenticationIntegrationMgr", mgr);
        Deencapsulation.setField(env, "authenticationIntegrationRuntime", runtime);
        Deencapsulation.setField(env, "roleMappingMgr", new RoleMappingMgr());
        return env;
    }

    private static JournalEntity entity(short opCode, org.apache.doris.common.io.Writable data) {
        JournalEntity entity = new JournalEntity();
        entity.setOpCode(opCode);
        entity.setData(data);
        return entity;
    }

    private static AuthenticationRequest request() {
        return AuthenticationRequest.builder()
                .username("alice")
                .credentialType(CredentialType.CLEAR_TEXT_PASSWORD)
                .credential("secret".getBytes(StandardCharsets.UTF_8))
                .build();
    }

    private static Map<String, String> map(String... kv) {
        Map<String, String> result = new LinkedHashMap<>();
        for (int i = 0; i < kv.length; i += 2) {
            result.put(kv[i], kv[i + 1]);
        }
        return result;
    }

    private static final class RecordingPluginFactory implements AuthenticationPluginFactory {
        private final List<String> initializedMarkers;
        private final List<String> closedMarkers;

        private RecordingPluginFactory(List<String> initializedMarkers, List<String> closedMarkers) {
            this.initializedMarkers = initializedMarkers;
            this.closedMarkers = closedMarkers;
        }

        @Override
        public String name() {
            return "recording";
        }

        @Override
        public AuthenticationPlugin create() {
            return new RecordingPlugin(initializedMarkers, closedMarkers);
        }
    }

    private static final class RecordingPlugin implements AuthenticationPlugin {
        private final List<String> initializedMarkers;
        private final List<String> closedMarkers;
        private String marker;
        private boolean failClose;

        private RecordingPlugin(List<String> initializedMarkers, List<String> closedMarkers) {
            this.initializedMarkers = initializedMarkers;
            this.closedMarkers = closedMarkers;
        }

        @Override
        public String name() {
            return "recording";
        }

        @Override
        public void initialize(AuthenticationIntegration integration) {
            marker = integration.getProperty("marker", "missing");
            failClose = Boolean.parseBoolean(integration.getProperty("fail_close", "false"));
            initializedMarkers.add(marker);
        }

        @Override
        public void close() {
            if (marker != null) {
                closedMarkers.add(marker);
            }
            if (failClose) {
                throw new IllegalStateException("Simulated close failure for " + marker);
            }
        }

        @Override
        public boolean supports(AuthenticationRequest request) {
            return true;
        }

        @Override
        public AuthenticationResult authenticate(
                AuthenticationRequest request, AuthenticationIntegration integration) {
            return AuthenticationResult.success(BasicPrincipal.builder()
                    .name(request.getUsername())
                    .authenticator(marker)
                    .build());
        }
    }
}
