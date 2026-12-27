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
import org.apache.doris.common.io.Writable;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.journal.JournalEntity;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

class EditLogAuthenticationIntegrationReplayTest {
    private static final String USER = "'root'@'%'";
    private final AuthenticationPluginFactory factory = Mockito.mock(AuthenticationPluginFactory.class);
    private final AuthenticationPlugin first = Mockito.mock(AuthenticationPlugin.class);
    private final AuthenticationPlugin second = Mockito.mock(AuthenticationPlugin.class);
    private final AuthenticationPluginManager plugins = new AuthenticationPluginManager();
    private final AuthenticationIntegrationRuntime runtime = new AuthenticationIntegrationRuntime(plugins);
    private final Env env = Mockito.mock(Env.class, Mockito.CALLS_REAL_METHODS);
    private final ExecutorService executor = Executors.newFixedThreadPool(2);
    private final CountDownLatch started = new CountDownLatch(1);
    private final CountDownLatch resume = new CountDownLatch(1);
    private AuthenticationIntegrationMeta v1;
    private AuthenticationIntegrationMeta v2;
    private MockedStatic<Env> current;

    @BeforeEach
    void setUp() throws Exception {
        current = Mockito.mockStatic(Env.class);
        current.when(Env::getCurrentEnv).thenReturn(env);
        Deencapsulation.setField(env, "authenticationIntegrationMgr", new AuthenticationIntegrationMgr());
        Deencapsulation.setField(env, "authenticationIntegrationRuntime", runtime);
        Deencapsulation.setField(env, "roleMappingMgr", new RoleMappingMgr());
        Mockito.when(factory.name()).thenReturn("recording");
        Mockito.when(factory.create()).thenReturn(first, second);
        plugins.registerFactory(factory);
        recordMarker(first);
        recordMarker(second);
        v1 = AuthenticationIntegrationMeta.fromCreateSql(
                "corp", Map.of("type", "recording", "marker", "v1"), null, USER);
        v2 = v1.withAlterProperties(Map.of("marker", "v2"), USER);
        replay(OperationType.OP_CREATE_AUTHENTICATION_INTEGRATION, v1);
    }

    @AfterEach
    void tearDown() {
        resume.countDown();
        executor.shutdownNow();
        current.close();
    }

    // Report the configuration captured at initialization, just as LDAP retains its client.
    private void recordMarker(AuthenticationPlugin plugin) throws Exception {
        Mockito.when(plugin.supports(Mockito.any())).thenReturn(true);
        Mockito.doAnswer(call -> {
            AuthenticationIntegration config = call.getArgument(0);
            Mockito.when(plugin.authenticate(Mockito.any(), Mockito.any())).thenReturn(
                    AuthenticationResult.success(BasicPrincipal.builder().name("alice")
                            .authenticator(config.getProperty("marker", "missing")).build()));
            return null;
        }).when(plugin).initialize(Mockito.any(AuthenticationIntegration.class));
    }

    private void replay(short op, Writable data) {
        JournalEntity journal = new JournalEntity();
        journal.setOpCode(op);
        journal.setData(data);
        EditLog.loadJournal(env, 1L, journal);
    }

    private AuthenticationOutcome login() throws Exception {
        AuthenticationRequest request = AuthenticationRequest.builder().username("alice")
                .credentialType(CredentialType.CLEAR_TEXT_PASSWORD).credential(new byte[] {1}).build();
        return runtime.authenticate(List.of(v1), request);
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

    @Test
    void testWarmCacheReplay() throws Exception {
        Assertions.assertEquals("v1", login().getPrincipal().orElseThrow().getAuthenticator());
        replay(OperationType.OP_CREATE_AUTHENTICATION_INTEGRATION, v1);
        replay(OperationType.OP_ALTER_AUTHENTICATION_INTEGRATION, v1.withComment("updated", USER));
        Assertions.assertEquals("updated", login().getIntegration().getComment().orElseThrow());
        Mockito.verify(factory).create();
        Mockito.verify(first, Mockito.never()).close();

        Mockito.doThrow(new IllegalStateException("close failed")).when(first).close();
        replay(OperationType.OP_ALTER_AUTHENTICATION_INTEGRATION, v2);
        Assertions.assertNull(runtime.getRuntimeState("corp"));
        Assertions.assertEquals("v2", login().getPrincipal().orElseThrow().getAuthenticator());
        Mockito.verify(first, Mockito.timeout(5000)).close();
        replay(OperationType.OP_DROP_AUTHENTICATION_INTEGRATION, new DropAuthenticationIntegrationOperationLog("corp"));
        Assertions.assertNull(env.getAuthenticationIntegrationMgr().getAuthenticationIntegration("corp"));
        Assertions.assertNull(runtime.getRuntimeState("corp"));
        Mockito.verify(second, Mockito.timeout(5000)).close();
    }

    @Test
    void testReplayDoesNotWaitForPluginInitialization() throws Exception {
        Mockito.doAnswer(call -> {
            pause();
            return null;
        }).when(first).initialize(Mockito.any(AuthenticationIntegration.class));
        Future<AuthenticationOutcome> pending = startLogin();
        AuthenticationIntegrationMeta comment = v1.withComment("updated", USER);
        executor.submit(() -> replay(OperationType.OP_ALTER_AUTHENTICATION_INTEGRATION, comment))
                .get(5, TimeUnit.SECONDS);
        replay(OperationType.OP_ALTER_AUTHENTICATION_INTEGRATION, v2);
        Assertions.assertEquals("v2", login().getPrincipal().orElseThrow().getAuthenticator());
        resume.countDown();
        Assertions.assertEquals("v2",
                pending.get(10, TimeUnit.SECONDS).getPrincipal().orElseThrow().getAuthenticator());
        Mockito.verify(first, Mockito.timeout(5000)).close();
        Mockito.verify(factory, Mockito.times(2)).create();
    }

    @Test
    void testDropDuringInitialization() throws Exception {
        Mockito.doAnswer(call -> {
            pause();
            return null;
        }).when(first).initialize(Mockito.any(AuthenticationIntegration.class));
        Future<AuthenticationOutcome> pending = startLogin();
        replay(OperationType.OP_DROP_AUTHENTICATION_INTEGRATION, new DropAuthenticationIntegrationOperationLog("corp"));
        resume.countDown();
        Assertions.assertEquals(AuthenticationFailureType.MISCONFIGURED,
                pending.get(10, TimeUnit.SECONDS).getAuthResult().getException().getFailureType());
        Mockito.verify(first, Mockito.timeout(5000)).close();
        Assertions.assertNull(runtime.getRuntimeState("corp"));
        Assertions.assertNull(runtime.getBrokenReason("corp"));
        replay(OperationType.OP_CREATE_AUTHENTICATION_INTEGRATION, v2);
        Assertions.assertEquals("v2", login().getPrincipal().orElseThrow().getAuthenticator());
    }

    @Test
    void testReplayDefersCloseUntilLoginFinishes() throws Exception {
        AuthenticationIntegrationRuntime.PreparedAuthenticationIntegration prepared =
                runtime.prepareAuthenticationIntegration(v1);
        runtime.activatePreparedAuthenticationIntegration(prepared);
        Mockito.when(first.supports(Mockito.any())).thenAnswer(call -> {
            pause();
            return true;
        });
        Future<AuthenticationOutcome> pending = startLogin();
        // Reinstalling the same instance must preserve the active login's reference.
        runtime.activatePreparedAuthenticationIntegration(prepared);
        replay(OperationType.OP_ALTER_AUTHENTICATION_INTEGRATION, v2);
        Assertions.assertEquals("v2", login().getPrincipal().orElseThrow().getAuthenticator());
        Mockito.verify(first, Mockito.never()).close();
        resume.countDown();
        Assertions.assertEquals("v1",
                pending.get(10, TimeUnit.SECONDS).getPrincipal().orElseThrow().getAuthenticator());
        Mockito.verify(first, Mockito.timeout(5000)).close();
    }

    @Test
    void testImageClearsWarmRuntime() throws Exception {
        Assertions.assertEquals("v1", login().getPrincipal().orElseThrow().getAuthenticator());
        AuthenticationIntegrationMgr image = new AuthenticationIntegrationMgr();
        image.replayUpsertAuthenticationIntegration(v2, new AuthenticationIntegrationRuntime());
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (DataOutputStream out = new DataOutputStream(bytes)) {
            image.write(out);
        }
        try (DataInputStream in = new DataInputStream(new ByteArrayInputStream(bytes.toByteArray()))) {
            Assertions.assertEquals(42L, env.loadAuthenticationIntegrations(in, 42L));
        }
        Mockito.verify(first, Mockito.timeout(5000)).close();
        Assertions.assertNull(runtime.getRuntimeState("corp"));
        Assertions.assertEquals("v2", login().getPrincipal().orElseThrow().getAuthenticator());
    }
}
