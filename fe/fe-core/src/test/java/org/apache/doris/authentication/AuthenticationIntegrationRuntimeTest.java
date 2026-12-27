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

package org.apache.doris.authentication;

import org.apache.doris.authentication.handler.AuthenticationOutcome;
import org.apache.doris.authentication.handler.AuthenticationPluginManager;
import org.apache.doris.authentication.spi.AuthenticationPlugin;
import org.apache.doris.authentication.spi.AuthenticationPluginFactory;
import org.apache.doris.catalog.Env;
import org.apache.doris.common.io.Writable;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.journal.JournalEntity;
import org.apache.doris.persist.DropAuthenticationIntegrationOperationLog;
import org.apache.doris.persist.EditLog;
import org.apache.doris.persist.OperationType;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

class AuthenticationIntegrationRuntimeTest {
    private static final String CREATE_USER = "creator";
    private MockedStatic<Env> envMockedStatic;
    private String originalAuthenticationPluginsDir;

    @BeforeEach
    void setUp() {
        envMockedStatic = Mockito.mockStatic(Env.class);
        envMockedStatic.when(Env::getCurrentEnv).thenReturn(null);
        originalAuthenticationPluginsDir = org.apache.doris.common.Config.authentication_plugins_dir;
    }

    @AfterEach
    void tearDown() {
        org.apache.doris.common.Config.authentication_plugins_dir = originalAuthenticationPluginsDir;
        if (envMockedStatic != null) {
            envMockedStatic.close();
        }
    }

    @Test
    void testAuthenticateContinuesOnUserNotFound() throws Exception {
        AuthenticationPluginManager pluginManager = new AuthenticationPluginManager();
        pluginManager.registerFactory(new ChainTestPluginFactory());
        AuthenticationIntegrationRuntime runtime = new AuthenticationIntegrationRuntime(pluginManager);

        AuthenticationIntegrationMeta first = meta("first", "chain_test",
                map("result", "USER_NOT_FOUND"));
        AuthenticationIntegrationMeta second = meta("second", "chain_test",
                map("result", "SUCCESS"));

        AuthenticationIntegrationRuntime.PreparedAuthenticationIntegration preparedFirst =
                runtime.prepareAuthenticationIntegration(first);
        runtime.activatePreparedAuthenticationIntegration(preparedFirst);
        AuthenticationIntegrationRuntime.PreparedAuthenticationIntegration preparedSecond =
                runtime.prepareAuthenticationIntegration(second);
        runtime.activatePreparedAuthenticationIntegration(preparedSecond);

        AuthenticationRequest request = AuthenticationRequest.builder()
                .username("alice")
                .credentialType(CredentialType.CLEAR_TEXT_PASSWORD)
                .credential("secret".getBytes(StandardCharsets.UTF_8))
                .remoteHost("127.0.0.1")
                .clientType("mysql")
                .build();
        AuthenticationOutcome outcome = runtime.authenticate(Arrays.asList(first, second), request);

        Assertions.assertTrue(outcome.isSuccess());
        Assertions.assertEquals("second", outcome.getIntegration().getName());
    }

    @Test
    void testPlaintextChainSkipsIamBeforeLdap() throws Exception {
        AuthenticationIntegrationMeta iam = meta("corp_iam", "aws_iam", Collections.emptyMap());
        AuthenticationIntegrationMeta ldap = meta("corp_ldap", "ldap", Collections.emptyMap());
        AuthenticationPlugin iamPlugin = Mockito.mock(AuthenticationPlugin.class);
        AuthenticationPlugin ldapPlugin = Mockito.mock(AuthenticationPlugin.class);
        AuthenticationPluginManager pluginManager = Mockito.mock(AuthenticationPluginManager.class);
        Mockito.when(pluginManager.hasFactory("aws_iam")).thenReturn(true);
        Mockito.when(pluginManager.hasFactory("ldap")).thenReturn(true);
        Mockito.when(pluginManager.createPlugin(Mockito.argThat(
                integration -> integration != null && integration.getType().equals("aws_iam"))))
                .thenReturn(iamPlugin);
        Mockito.when(pluginManager.createPlugin(Mockito.argThat(
                integration -> integration != null && integration.getType().equals("ldap"))))
                .thenReturn(ldapPlugin);

        AuthenticationRequest request = request();
        Mockito.when(iamPlugin.supports(request)).thenReturn(true);
        Mockito.when(ldapPlugin.supports(request)).thenReturn(true);
        Mockito.when(ldapPlugin.authenticate(Mockito.eq(request), Mockito.any())).thenReturn(
                AuthenticationResult.success(BasicPrincipal.builder().name("alice").authenticator("corp_ldap").build()),
                AuthenticationResult.failure(AuthenticationFailureType.USER_NOT_FOUND, "User not found"),
                AuthenticationResult.failure(AuthenticationFailureType.BAD_CREDENTIAL, "Bad credential"));

        AuthenticationIntegrationRuntime runtime = new AuthenticationIntegrationRuntime(pluginManager);
        List<AuthenticationIntegrationMeta> chain = Arrays.asList(iam, ldap);
        AuthenticationOutcome accepted = runtime.authenticate(chain, request, false);
        Assertions.assertTrue(accepted.isSuccess());
        Assertions.assertEquals("corp_ldap", accepted.getIntegration().getName());
        Assertions.assertThrows(AuthenticationTransportPolicy.SecureTransportRequiredException.class,
                () -> runtime.authenticate(chain, request, false));
        AuthenticationOutcome refused = runtime.authenticate(chain, request, false);
        Assertions.assertEquals(AuthenticationFailureType.BAD_CREDENTIAL,
                refused.getAuthResult().getException().getFailureType());
        Mockito.verify(iamPlugin, Mockito.never()).authenticate(Mockito.any(), Mockito.any());
    }

    @Test
    void testAuthenticateStopsOnBadCredential() throws Exception {
        AuthenticationPluginManager pluginManager = new AuthenticationPluginManager();
        pluginManager.registerFactory(new ChainTestPluginFactory());
        AuthenticationIntegrationRuntime runtime = new AuthenticationIntegrationRuntime(pluginManager);

        AuthenticationIntegrationMeta first = meta("first", "chain_test",
                map("result", "BAD_CREDENTIAL"));
        AuthenticationIntegrationMeta second = meta("second", "chain_test",
                map("result", "SUCCESS"));

        runtime.activatePreparedAuthenticationIntegration(runtime.prepareAuthenticationIntegration(first));
        runtime.activatePreparedAuthenticationIntegration(runtime.prepareAuthenticationIntegration(second));

        AuthenticationRequest request = AuthenticationRequest.builder()
                .username("alice")
                .credentialType(CredentialType.CLEAR_TEXT_PASSWORD)
                .credential("secret".getBytes(StandardCharsets.UTF_8))
                .remoteHost("127.0.0.1")
                .clientType("mysql")
                .build();
        AuthenticationOutcome outcome = runtime.authenticate(Arrays.asList(first, second), request);

        Assertions.assertTrue(outcome.isFailure());
        Assertions.assertEquals("first", outcome.getIntegration().getName());
        Assertions.assertEquals(AuthenticationFailureType.BAD_CREDENTIAL,
                outcome.getAuthResult().getException().getFailureType());
    }

    @Test
    void testAuthenticatePreservesPluginGrantedRolesOnSuccess() throws Exception {
        AuthenticationPluginManager pluginManager = new AuthenticationPluginManager();
        pluginManager.registerFactory(new ChainTestPluginFactory());
        AuthenticationIntegrationRuntime runtime = new AuthenticationIntegrationRuntime(pluginManager);

        AuthenticationIntegrationMeta integration = meta("mapped", "chain_test",
                map("result", "SUCCESS", "granted_role", "plugin_reader"));
        runtime.activatePreparedAuthenticationIntegration(runtime.prepareAuthenticationIntegration(integration));

        AuthenticationRequest request = AuthenticationRequest.builder()
                .username("alice")
                .credentialType(CredentialType.CLEAR_TEXT_PASSWORD)
                .credential("secret".getBytes(StandardCharsets.UTF_8))
                .remoteHost("127.0.0.1")
                .clientType("mysql")
                .build();
        AuthenticationOutcome outcome = runtime.authenticate(Collections.singletonList(integration), request);

        Assertions.assertTrue(outcome.isSuccess());
        Assertions.assertEquals(Collections.singleton("plugin_reader"), outcome.getGrantedRoles());
    }

    @Test
    void testAuthenticateIgnoresInlineRoleMappingProperties() throws Exception {
        AuthenticationPluginManager pluginManager = new AuthenticationPluginManager();
        pluginManager.registerFactory(new ChainTestPluginFactory());
        AuthenticationIntegrationRuntime runtime = new AuthenticationIntegrationRuntime(pluginManager);

        AuthenticationIntegrationMeta integration = meta("inline", "chain_test", map(
                "result", "SUCCESS",
                "granted_role", "plugin_reader",
                "role_mapping.rule.oncall.condition", "has_group(\"oncall\") && has_scope(\"logs:write\")",
                "role_mapping.rule.oncall.roles", "mapped_reader"));
        runtime.activatePreparedAuthenticationIntegration(runtime.prepareAuthenticationIntegration(integration));

        AuthenticationOutcome outcome = runtime.authenticate(Collections.singletonList(integration), request());

        Assertions.assertTrue(outcome.isSuccess());
        Assertions.assertEquals(Collections.singleton("plugin_reader"), outcome.getGrantedRoles());
    }

    @Test
    void testAuthenticateMergesMetadataBackedRoleMappingRoles() throws Exception {
        AuthenticationPluginManager pluginManager = new AuthenticationPluginManager();
        pluginManager.registerFactory(new ChainTestPluginFactory());
        AuthenticationIntegrationRuntime runtime = new AuthenticationIntegrationRuntime(pluginManager);

        AuthenticationIntegrationMeta integration = meta("corp", "chain_test",
                map("result", "SUCCESS", "granted_role", "plugin_reader",
                        "expires_at_ms", "1700000000000"));
        runtime.activatePreparedAuthenticationIntegration(runtime.prepareAuthenticationIntegration(integration));

        Env env = Mockito.mock(Env.class);
        RoleMappingMgr roleMappingMgr = Mockito.mock(RoleMappingMgr.class);
        envMockedStatic.when(Env::getCurrentEnv).thenReturn(env);
        Mockito.when(env.getRoleMappingMgr()).thenReturn(roleMappingMgr);
        Mockito.when(roleMappingMgr.getRoleMappingByIntegration("corp")).thenReturn(new RoleMappingMeta(
                "corp_mapping",
                "corp",
                Collections.singletonList(new RoleMappingMeta.RuleMeta(
                        "has_group(\"oncall\") && has_scope(\"logs:write\")",
                        set("mapped_reader"))),
                null,
                CREATE_USER,
                1L,
                CREATE_USER,
                1L));

        AuthenticationOutcome outcome = runtime.authenticate(Collections.singletonList(integration), request());

        Assertions.assertTrue(outcome.isSuccess());
        Assertions.assertEquals(set("plugin_reader", "mapped_reader"), outcome.getGrantedRoles());
        Assertions.assertEquals(set("plugin_reader", "mapped_reader"), outcome.getAuthResult().getGrantedRoles());
        Assertions.assertTrue(outcome.getAuthResult().getCredentialExpiresAtMillis().isPresent());
        Assertions.assertEquals(1_700_000_000_000L,
                outcome.getAuthResult().getCredentialExpiresAtMillis().getAsLong());
    }

    @Test
    void testAuthenticateFailsWhenRoleMappingMetadataIsInvalid() throws Exception {
        AuthenticationPluginManager pluginManager = new AuthenticationPluginManager();
        pluginManager.registerFactory(new ChainTestPluginFactory());
        AuthenticationIntegrationRuntime runtime = new AuthenticationIntegrationRuntime(pluginManager);
        AuthenticationIntegrationMeta integration = meta("corp", "chain_test", map("result", "SUCCESS"));
        runtime.activatePreparedAuthenticationIntegration(runtime.prepareAuthenticationIntegration(integration));

        Env env = Mockito.mock(Env.class);
        RoleMappingMgr roleMappingMgr = Mockito.mock(RoleMappingMgr.class);
        envMockedStatic.when(Env::getCurrentEnv).thenReturn(env);
        Mockito.when(env.getRoleMappingMgr()).thenReturn(roleMappingMgr);
        Mockito.when(roleMappingMgr.getRoleMappingByIntegration("corp")).thenReturn(new RoleMappingMeta(
                "broken_mapping",
                "corp",
                Collections.singletonList(new RoleMappingMeta.RuleMeta("unknown_helper()", set("analyst"))),
                null,
                CREATE_USER,
                1L,
                CREATE_USER,
                1L));

        AuthenticationOutcome outcome = runtime.authenticate(Collections.singletonList(integration), request());

        Assertions.assertTrue(outcome.isFailure());
        Assertions.assertEquals(AuthenticationFailureType.MISCONFIGURED,
                outcome.getAuthResult().getException().getFailureType());
    }

    @Test
    void testRebuildKeepsPluginInstancesLazy() throws Exception {
        List<String> initializedMarkers = new ArrayList<>();
        AuthenticationPluginManager pluginManager = new AuthenticationPluginManager();
        pluginManager.registerFactory(new RecordingPluginFactory(initializedMarkers));
        AuthenticationIntegrationRuntime runtime = new AuthenticationIntegrationRuntime(pluginManager);
        AuthenticationIntegrationMeta meta = meta("broken", "recording", map("marker", "rebuild"));
        runtime.activatePreparedAuthenticationIntegration(runtime.prepareAuthenticationIntegration(meta));
        runtime.clearAuthenticationIntegrations();

        Assertions.assertEquals(List.of("rebuild"), initializedMarkers);
        Assertions.assertNull(runtime.getRuntimeState("broken"));
        Assertions.assertNull(runtime.getBrokenReason("broken"));
    }

    @Test
    void testAuthenticateRefreshesDirtyIntegrationUsingLatestMetadata() throws Exception {
        List<String> initializedMarkers = new ArrayList<>();
        AuthenticationPluginManager pluginManager = new AuthenticationPluginManager();
        pluginManager.registerFactory(new RecordingPluginFactory(initializedMarkers));
        AuthenticationIntegrationRuntime runtime = new AuthenticationIntegrationRuntime(pluginManager);

        AuthenticationIntegrationMeta oldMeta = meta("corp", "recording", map("marker", "old"));
        AuthenticationIntegrationMeta newMeta = meta("corp", "recording", map("marker", "new"));
        runtime.activatePreparedAuthenticationIntegration(runtime.prepareAuthenticationIntegration(oldMeta));
        runtime.markAuthenticationIntegrationDirty("corp");

        Env env = Mockito.mock(Env.class);
        AuthenticationIntegrationMgr mgr = Mockito.mock(AuthenticationIntegrationMgr.class);
        envMockedStatic.when(Env::getCurrentEnv).thenReturn(env);
        Mockito.when(env.getAuthenticationIntegrationMgr()).thenReturn(mgr);
        Mockito.when(mgr.getAuthenticationIntegration("corp")).thenReturn(newMeta);

        AuthenticationRequest request = AuthenticationRequest.builder()
                .username("alice")
                .credentialType(CredentialType.CLEAR_TEXT_PASSWORD)
                .credential("secret".getBytes(StandardCharsets.UTF_8))
                .remoteHost("127.0.0.1")
                .clientType("mysql")
                .build();

        AuthenticationOutcome outcome = runtime.authenticate(Arrays.asList(oldMeta), request);

        Assertions.assertTrue(outcome.isSuccess());
        Assertions.assertEquals(Arrays.asList("old", "new"), initializedMarkers);
        Assertions.assertEquals(AuthenticationIntegrationRuntime.RuntimeState.AVAILABLE,
                runtime.getRuntimeState("corp"));
    }

    @Test
    void testPrepareAuthenticationIntegrationLoadsPluginFactoriesFromMultipleRoots() throws Exception {
        org.apache.doris.common.Config.authentication_plugins_dir = "/tmp/auth-root-a, /tmp/auth-root-b";
        AuthenticationPluginManager pluginManager = Mockito.mock(AuthenticationPluginManager.class);
        AuthenticationPlugin plugin = Mockito.mock(AuthenticationPlugin.class);
        Mockito.when(pluginManager.hasFactory("multi-root")).thenReturn(false, true);
        Mockito.when(pluginManager.createPlugin(Mockito.any())).thenReturn(plugin);

        AuthenticationIntegrationRuntime runtime = new AuthenticationIntegrationRuntime(pluginManager);
        runtime.prepareAuthenticationIntegration(meta("corp", "multi-root", Collections.emptyMap()));

        @SuppressWarnings("unchecked")
        ArgumentCaptor<List<Path>> pluginRootsCaptor = ArgumentCaptor.forClass((Class) List.class);
        Mockito.verify(pluginManager).loadAll(pluginRootsCaptor.capture(), Mockito.any());
        Assertions.assertEquals(
                Arrays.asList(Paths.get("/tmp/auth-root-a"), Paths.get("/tmp/auth-root-b")),
                pluginRootsCaptor.getValue());
    }

    private class ReplayFixture implements AutoCloseable {
        private final AuthenticationPluginFactory factory = Mockito.mock(AuthenticationPluginFactory.class);
        private final AuthenticationPlugin first = Mockito.spy(new RecordingPlugin(new ArrayList<>()));
        private final AuthenticationPlugin second = Mockito.spy(new RecordingPlugin(new ArrayList<>()));
        private final AuthenticationPluginManager plugins = new AuthenticationPluginManager();
        private final AuthenticationIntegrationRuntime runtime = new AuthenticationIntegrationRuntime(plugins);
        private final Env env = Mockito.mock(Env.class, Mockito.CALLS_REAL_METHODS);
        private final ExecutorService executor = Executors.newFixedThreadPool(2);
        private final CountDownLatch started = new CountDownLatch(1);
        private final CountDownLatch resume = new CountDownLatch(1);
        private AuthenticationIntegrationMeta v1;
        private AuthenticationIntegrationMeta v2;

        private ReplayFixture() throws Exception {
            envMockedStatic.when(Env::getCurrentEnv).thenReturn(env);
            Deencapsulation.setField(env, "authenticationIntegrationMgr", new AuthenticationIntegrationMgr());
            Deencapsulation.setField(env, "authenticationIntegrationRuntime", runtime);
            Deencapsulation.setField(env, "roleMappingMgr", new RoleMappingMgr());
            Mockito.when(factory.name()).thenReturn("recording");
            Mockito.when(factory.create()).thenReturn(first, second);
            plugins.registerFactory(factory);
            v1 = meta("corp", "recording", Map.of("marker", "v1"));
            v2 = v1.withAlterProperties(Map.of("marker", "v2"), CREATE_USER);
            replay(OperationType.OP_CREATE_AUTHENTICATION_INTEGRATION, v1);
        }

        @Override
        public void close() {
            resume.countDown();
            executor.shutdownNow();
        }

        private void replay(short op, Writable data) {
            JournalEntity journal = new JournalEntity();
            journal.setOpCode(op);
            journal.setData(data);
            EditLog.loadJournal(env, 1L, journal);
        }

        private AuthenticationOutcome login() throws Exception {
            return runtime.authenticate(List.of(v1), request());
        }

        private Future<AuthenticationOutcome> startLogin() throws Exception {
            Future<AuthenticationOutcome> login = executor.submit(() -> {
                try (MockedStatic<Env> worker = Mockito.mockStatic(Env.class)) {
                    worker.when(Env::getCurrentEnv).thenReturn(env);
                    return login();
                }
            });
            Assertions.assertTrue(started.await(10, TimeUnit.SECONDS));
            return login;
        }

        private void pause() throws Exception {
            started.countDown();
            Assertions.assertTrue(resume.await(30, TimeUnit.SECONDS));
        }

        private Future<AuthenticationOutcome> pauseInitialization() throws Exception {
            Mockito.doAnswer(call -> {
                pause();
                return call.callRealMethod();
            }).when(first).initialize(Mockito.any(AuthenticationIntegration.class));
            return startLogin();
        }

    }

    @Test
    void testWarmCacheReplay() throws Exception {
        try (ReplayFixture fixture = new ReplayFixture()) {
            Assertions.assertEquals("v1", fixture.login().getPrincipal().orElseThrow().getAuthenticator());
            fixture.replay(OperationType.OP_CREATE_AUTHENTICATION_INTEGRATION, fixture.v1);
            fixture.replay(OperationType.OP_ALTER_AUTHENTICATION_INTEGRATION,
                    fixture.v1.withComment("updated", CREATE_USER));
            Assertions.assertEquals("updated", fixture.login().getIntegration().getComment().orElseThrow());
            Mockito.verify(fixture.factory).create();
            Mockito.verify(fixture.first, Mockito.never()).close();

            Mockito.doThrow(new IllegalStateException("close failed")).when(fixture.first).close();
            fixture.replay(OperationType.OP_ALTER_AUTHENTICATION_INTEGRATION, fixture.v2);
            Assertions.assertNull(fixture.runtime.getRuntimeState("corp"));
            Assertions.assertEquals("v2", fixture.login().getPrincipal().orElseThrow().getAuthenticator());
            Mockito.verify(fixture.first, Mockito.timeout(5000)).close();
            fixture.replay(OperationType.OP_DROP_AUTHENTICATION_INTEGRATION,
                    new DropAuthenticationIntegrationOperationLog("corp"));
            Assertions.assertNull(fixture.env.getAuthenticationIntegrationMgr().getAuthenticationIntegration("corp"));
            Assertions.assertNull(fixture.runtime.getRuntimeState("corp"));
            Mockito.verify(fixture.second, Mockito.timeout(5000)).close();
        }
    }

    @Test
    void testReplayDoesNotWaitForPluginInitialization() throws Exception {
        try (ReplayFixture fixture = new ReplayFixture()) {
            Future<AuthenticationOutcome> pending = fixture.pauseInitialization();
            AuthenticationIntegrationMeta comment = fixture.v1.withComment("updated", CREATE_USER);
            fixture.executor.submit(() -> fixture.replay(OperationType.OP_ALTER_AUTHENTICATION_INTEGRATION, comment))
                    .get(5, TimeUnit.SECONDS);
            fixture.replay(OperationType.OP_ALTER_AUTHENTICATION_INTEGRATION, fixture.v2);
            Assertions.assertEquals("v2", fixture.login().getPrincipal().orElseThrow().getAuthenticator());
            fixture.resume.countDown();
            Assertions.assertEquals("v2",
                    pending.get(10, TimeUnit.SECONDS).getPrincipal().orElseThrow().getAuthenticator());
            Mockito.verify(fixture.first, Mockito.timeout(5000)).close();
            Mockito.verify(fixture.factory, Mockito.times(2)).create();
        }
    }

    @Test
    void testDropDuringInitialization() throws Exception {
        try (ReplayFixture fixture = new ReplayFixture()) {
            Future<AuthenticationOutcome> pending = fixture.pauseInitialization();
            fixture.replay(OperationType.OP_DROP_AUTHENTICATION_INTEGRATION,
                    new DropAuthenticationIntegrationOperationLog("corp"));
            fixture.resume.countDown();
            Assertions.assertEquals(AuthenticationFailureType.MISCONFIGURED,
                    pending.get(10, TimeUnit.SECONDS).getAuthResult().getException().getFailureType());
            Mockito.verify(fixture.first, Mockito.timeout(5000)).close();
            Assertions.assertNull(fixture.runtime.getRuntimeState("corp"));
            Assertions.assertNull(fixture.runtime.getBrokenReason("corp"));
            fixture.replay(OperationType.OP_CREATE_AUTHENTICATION_INTEGRATION, fixture.v2);
            Assertions.assertEquals("v2", fixture.login().getPrincipal().orElseThrow().getAuthenticator());
        }
    }

    @Test
    void testReplayDefersCloseUntilLoginFinishes() throws Exception {
        try (ReplayFixture fixture = new ReplayFixture()) {
            AuthenticationIntegrationRuntime.PreparedAuthenticationIntegration prepared =
                    fixture.runtime.prepareAuthenticationIntegration(fixture.v1);
            fixture.runtime.activatePreparedAuthenticationIntegration(prepared);
            Mockito.doAnswer(call -> {
                fixture.pause();
                return true;
            }).when(fixture.first).supports(Mockito.any());
            Future<AuthenticationOutcome> pending = fixture.startLogin();
            // Reinstalling the same instance must preserve the active login's reference.
            fixture.runtime.activatePreparedAuthenticationIntegration(prepared);
            fixture.replay(OperationType.OP_ALTER_AUTHENTICATION_INTEGRATION, fixture.v2);
            Assertions.assertEquals("v2", fixture.login().getPrincipal().orElseThrow().getAuthenticator());
            Mockito.verify(fixture.first, Mockito.never()).close();
            fixture.resume.countDown();
            Assertions.assertEquals("v1",
                    pending.get(10, TimeUnit.SECONDS).getPrincipal().orElseThrow().getAuthenticator());
            Mockito.verify(fixture.first, Mockito.timeout(5000)).close();
        }
    }

    @Test
    void testBlockedCleanupLimitsReplacementsWithoutBlockingReplay() throws Exception {
        try (ReplayFixture fixture = new ReplayFixture()) {
            Mockito.when(fixture.factory.create()).thenAnswer(call -> {
                AuthenticationPlugin plugin = Mockito.mock(AuthenticationPlugin.class);
                Mockito.doAnswer(close -> {
                    fixture.pause();
                    return null;
                }).when(plugin).close();
                return plugin;
            });
            for (int i = 0; i < 8; i++) {
                fixture.runtime.requiresClearPassword(fixture.v1);
                fixture.replay(OperationType.OP_ALTER_AUTHENTICATION_INTEGRATION,
                        fixture.v1.withAlterProperties(Map.of("marker", "next" + i), CREATE_USER));
            }
            Assertions.assertTrue(fixture.started.await(5, TimeUnit.SECONDS));
            Assertions.assertEquals(AuthenticationFailureType.SOURCE_UNAVAILABLE,
                    fixture.login().getAuthResult().getException().getFailureType());
            AuthenticationIntegrationMeta other = meta("other", "recording", Map.of());
            fixture.replay(OperationType.OP_CREATE_AUTHENTICATION_INTEGRATION, other);
            fixture.runtime.requiresClearPassword(other);
            Mockito.verify(fixture.factory, Mockito.times(9)).create();
            fixture.resume.countDown();
        }
    }

    @Test
    void testImageClearsWarmRuntime() throws Exception {
        try (ReplayFixture fixture = new ReplayFixture()) {
            Assertions.assertEquals("v1", fixture.login().getPrincipal().orElseThrow().getAuthenticator());
            AuthenticationIntegrationMgr image = new AuthenticationIntegrationMgr();
            image.replayUpsertAuthenticationIntegration(fixture.v2, new AuthenticationIntegrationRuntime());
            ByteArrayOutputStream bytes = new ByteArrayOutputStream();
            try (DataOutputStream out = new DataOutputStream(bytes)) {
                image.write(out);
            }
            try (DataInputStream in = new DataInputStream(new ByteArrayInputStream(bytes.toByteArray()))) {
                Assertions.assertEquals(42L, fixture.env.loadAuthenticationIntegrations(in, 42L));
            }
            Mockito.verify(fixture.first, Mockito.timeout(5000)).close();
            Assertions.assertNull(fixture.runtime.getRuntimeState("corp"));
            Assertions.assertEquals("v2", fixture.login().getPrincipal().orElseThrow().getAuthenticator());
        }
    }

    private static AuthenticationIntegrationMeta meta(String name, String type, Map<String, String> properties)
            throws Exception {
        Map<String, String> createProperties = new LinkedHashMap<>();
        createProperties.put("type", type);
        createProperties.putAll(properties);
        return AuthenticationIntegrationMeta.fromCreateSql(name, createProperties, null, CREATE_USER);
    }

    private static Map<String, String> map(String... kvs) {
        Map<String, String> result = new LinkedHashMap<>();
        for (int i = 0; i < kvs.length; i += 2) {
            result.put(kvs[i], kvs[i + 1]);
        }
        return result;
    }

    private static Set<String> set(String... roles) {
        return new LinkedHashSet<>(Arrays.asList(roles));
    }

    private static AuthenticationRequest request() {
        return AuthenticationRequest.builder()
                .username("alice")
                .credentialType(CredentialType.CLEAR_TEXT_PASSWORD)
                .credential("secret".getBytes(StandardCharsets.UTF_8))
                .remoteHost("127.0.0.1")
                .clientType("mysql")
                .build();
    }

    private static class ChainTestPluginFactory implements AuthenticationPluginFactory {
        @Override
        public String name() {
            return "chain_test";
        }

        @Override
        public AuthenticationPlugin create() {
            return new ChainTestPlugin();
        }
    }

    private static class ChainTestPlugin implements AuthenticationPlugin {
        @Override
        public String name() {
            return "chain_test";
        }

        @Override
        public boolean supports(AuthenticationRequest request) {
            return true;
        }

        @Override
        public AuthenticationResult authenticate(AuthenticationRequest request, AuthenticationIntegration integration)
                throws AuthenticationException {
            String result = integration.getProperty("result", "SUCCESS");
            switch (result) {
                case "USER_NOT_FOUND":
                    return AuthenticationResult.failure(
                            AuthenticationFailureType.USER_NOT_FOUND, "User not found");
                case "BAD_CREDENTIAL":
                    return AuthenticationResult.failure(
                            AuthenticationFailureType.BAD_CREDENTIAL, "Bad credential");
                default:
                    BasicPrincipal principal = BasicPrincipal.builder()
                            .name(request.getUsername())
                            .authenticator(integration.getName())
                            .externalGroups(Collections.singleton("oncall"))
                            .multiValueAttributes(Collections.singletonMap(
                                    "scope", Collections.singleton("logs:write")))
                            .build();
                    String grantedRole = integration.getProperty("granted_role", "");
                    if (grantedRole.isEmpty()) {
                        return AuthenticationResult.success(principal);
                    }
                    String expiresAtMillis = integration.getProperty("expires_at_ms", "");
                    if (expiresAtMillis.isEmpty()) {
                        return AuthenticationResult.success(principal, Collections.singleton(grantedRole));
                    }
                    return AuthenticationResult.success(principal, Collections.singleton(grantedRole),
                            Long.parseLong(expiresAtMillis));
            }
        }
    }

    private static class RecordingPluginFactory implements AuthenticationPluginFactory {
        private final List<String> initializedMarkers;

        private RecordingPluginFactory(List<String> initializedMarkers) {
            this.initializedMarkers = initializedMarkers;
        }

        @Override
        public String name() {
            return "recording";
        }

        @Override
        public AuthenticationPlugin create() {
            return new RecordingPlugin(initializedMarkers);
        }
    }

    private static class RecordingPlugin implements AuthenticationPlugin {
        private final List<String> initializedMarkers;
        private String marker;

        private RecordingPlugin(List<String> initializedMarkers) {
            this.initializedMarkers = initializedMarkers;
        }

        @Override
        public void initialize(AuthenticationIntegration integration) {
            marker = integration.getProperty("marker", "missing");
            initializedMarkers.add(marker);
        }

        @Override
        public String name() {
            return "recording";
        }

        @Override
        public boolean supports(AuthenticationRequest request) {
            return true;
        }

        @Override
        public AuthenticationResult authenticate(AuthenticationRequest request, AuthenticationIntegration integration)
                throws AuthenticationException {
            return AuthenticationResult.success(BasicPrincipal.builder()
                    .name(request.getUsername())
                    .authenticator(marker)
                    .build());
        }
    }
}
