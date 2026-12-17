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
import org.mockito.InOrder;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

public class EditLogAuthenticationIntegrationReplayTest {
    private static final String CREATE_USER = "creator";
    private static final String ALTER_USER = "modifier";

    @Test
    public void testReplayCreateAlterDropInvalidatesTargetEnvRuntime() throws Exception {
        Env env = Mockito.mock(Env.class);
        AuthenticationIntegrationMgr mgr = new AuthenticationIntegrationMgr();
        AuthenticationIntegrationRuntime runtime = Mockito.mock(AuthenticationIntegrationRuntime.class);
        Mockito.when(env.getAuthenticationIntegrationMgr()).thenReturn(mgr);
        Mockito.when(env.getAuthenticationIntegrationRuntime()).thenReturn(runtime);

        AuthenticationIntegrationMeta created = AuthenticationIntegrationMeta.fromCreateSql(
                "corp_ldap", map("type", "ldap", "ldap.server", "ldap://old"), null, CREATE_USER);
        AuthenticationIntegrationMeta commentOnly = created.withComment("updated comment", ALTER_USER);
        AuthenticationIntegrationMeta altered = commentOnly.withAlterProperties(
                map("ldap.server", "ldap://new"), ALTER_USER);

        JournalEntity createEntity = new JournalEntity();
        createEntity.setOpCode(OperationType.OP_CREATE_AUTHENTICATION_INTEGRATION);
        createEntity.setData(created);
        EditLog.loadJournal(env, 1L, createEntity);

        JournalEntity commentAlterEntity = new JournalEntity();
        commentAlterEntity.setOpCode(OperationType.OP_ALTER_AUTHENTICATION_INTEGRATION);
        commentAlterEntity.setData(commentOnly);
        EditLog.loadJournal(env, 2L, commentAlterEntity);
        Assertions.assertEquals("updated comment",
                mgr.getAuthenticationIntegration("corp_ldap").getComment());
        Assertions.assertEquals("ldap://old",
                mgr.getAuthenticationIntegration("corp_ldap").getProperties().get("ldap.server"));

        JournalEntity alterEntity = new JournalEntity();
        alterEntity.setOpCode(OperationType.OP_ALTER_AUTHENTICATION_INTEGRATION);
        alterEntity.setData(altered);
        EditLog.loadJournal(env, 3L, alterEntity);
        Assertions.assertEquals("ldap://new",
                mgr.getAuthenticationIntegration("corp_ldap").getProperties().get("ldap.server"));

        JournalEntity dropEntity = new JournalEntity();
        dropEntity.setOpCode(OperationType.OP_DROP_AUTHENTICATION_INTEGRATION);
        dropEntity.setData(new DropAuthenticationIntegrationOperationLog("corp_ldap"));
        EditLog.loadJournal(env, 4L, dropEntity);
        Assertions.assertNull(mgr.getAuthenticationIntegration("corp_ldap"));

        InOrder inOrder = Mockito.inOrder(runtime);
        inOrder.verify(runtime).replayUpsertAuthenticationIntegration(created);
        inOrder.verify(runtime).replayUpsertAuthenticationIntegration(altered);
        inOrder.verify(runtime).removeAuthenticationIntegration("corp_ldap");
        Mockito.verifyNoMoreInteractions(runtime);
    }

    @Test
    public void testLoadAuthenticationIntegrationsRebuildsRuntime() throws Exception {
        AuthenticationIntegrationMgr sourceMgr = new AuthenticationIntegrationMgr();
        AuthenticationIntegrationMeta meta = AuthenticationIntegrationMeta.fromCreateSql(
                "corp_ldap", map("type", "ldap", "ldap.server", "ldap://127.0.0.1:389"), null, CREATE_USER);
        sourceMgr.replayCreateAuthenticationIntegration(meta);

        ByteArrayOutputStream bos = new ByteArrayOutputStream();
        try (DataOutputStream dos = new DataOutputStream(bos)) {
            sourceMgr.write(dos);
        }

        Env env = Mockito.mock(Env.class, Mockito.CALLS_REAL_METHODS);
        AuthenticationIntegrationRuntime runtime = Mockito.mock(AuthenticationIntegrationRuntime.class);
        Deencapsulation.setField(env, "authenticationIntegrationRuntime", runtime);

        try (DataInputStream dis = new DataInputStream(new ByteArrayInputStream(bos.toByteArray()))) {
            long checksum = env.loadAuthenticationIntegrations(dis, 42L);
            Assertions.assertEquals(42L, checksum);
        }

        Mockito.verify(runtime).rebuildAuthenticationIntegrations();
        Assertions.assertEquals("ldap",
                env.getAuthenticationIntegrationMgr().getAuthenticationIntegration("corp_ldap").getType());
        Mockito.verifyNoMoreInteractions(runtime);
    }

    @Test
    public void testWarmCacheReplayPreservesCommentOnlyAlterAndEvictsOnConfigAlterAndDrop() throws Exception {
        List<String> initializedMarkers = new CopyOnWriteArrayList<>();
        List<String> closedMarkers = new CopyOnWriteArrayList<>();
        AuthenticationPluginManager pluginManager = new AuthenticationPluginManager();
        pluginManager.registerFactory(new RecordingPluginFactory(initializedMarkers, closedMarkers));
        AuthenticationIntegrationRuntime runtime = new AuthenticationIntegrationRuntime(pluginManager);
        AuthenticationIntegrationMgr mgr = new AuthenticationIntegrationMgr();

        Env env = Mockito.mock(Env.class);
        Mockito.when(env.getAuthenticationIntegrationMgr()).thenReturn(mgr);
        Mockito.when(env.getAuthenticationIntegrationRuntime()).thenReturn(runtime);
        Mockito.when(env.getRoleMappingMgr()).thenReturn(new RoleMappingMgr());

        try (MockedStatic<Env> envStatic = Mockito.mockStatic(Env.class)) {
            envStatic.when(Env::getCurrentEnv).thenReturn(env);

            AuthenticationIntegrationMeta created = AuthenticationIntegrationMeta.fromCreateSql(
                    "corp_rec", map("type", "recording", "marker", "v1"), "initial", CREATE_USER);
            EditLog.loadJournal(env, 1L, entity(OperationType.OP_CREATE_AUTHENTICATION_INTEGRATION, created));

            AuthenticationOutcome initialOutcome = runtime.authenticate(
                    Collections.singletonList(created), request());
            Assertions.assertTrue(initialOutcome.isSuccess());
            Assertions.assertEquals("v1", initialOutcome.getPrincipal().orElseThrow().getAuthenticator());
            Assertions.assertEquals(Collections.singletonList("v1"), initializedMarkers);
            Assertions.assertTrue(closedMarkers.isEmpty());
            Assertions.assertEquals(1, pluginManager.getCachedPluginCount());

            AuthenticationIntegrationMeta commentOnly = created.withComment("new comment", ALTER_USER);
            EditLog.loadJournal(env, 2L, entity(OperationType.OP_ALTER_AUTHENTICATION_INTEGRATION, commentOnly));
            Assertions.assertTrue(closedMarkers.isEmpty());
            Assertions.assertEquals(1, pluginManager.getCachedPluginCount());

            AuthenticationOutcome afterCommentOutcome = runtime.authenticate(
                    Collections.singletonList(created), request());
            Assertions.assertTrue(afterCommentOutcome.isSuccess());
            Assertions.assertEquals("v1", afterCommentOutcome.getPrincipal().orElseThrow().getAuthenticator());
            Assertions.assertEquals(Optional.of("new comment"),
                    afterCommentOutcome.getIntegration().getComment());
            Assertions.assertEquals(Collections.singletonList("v1"), initializedMarkers);
            Assertions.assertTrue(closedMarkers.isEmpty());

            AuthenticationIntegrationMeta altered = commentOnly.withAlterProperties(
                    map("marker", "v2"), ALTER_USER);
            EditLog.loadJournal(env, 3L, entity(OperationType.OP_ALTER_AUTHENTICATION_INTEGRATION, altered));
            Assertions.assertEquals(Collections.singletonList("v1"), closedMarkers);
            Assertions.assertEquals(0, pluginManager.getCachedPluginCount());

            AuthenticationOutcome afterAlterOutcome = runtime.authenticate(
                    Collections.singletonList(created), request());
            Assertions.assertTrue(afterAlterOutcome.isSuccess());
            Assertions.assertEquals("v2", afterAlterOutcome.getPrincipal().orElseThrow().getAuthenticator());
            Assertions.assertEquals(Arrays.asList("v1", "v2"), initializedMarkers);
            Assertions.assertEquals(1, pluginManager.getCachedPluginCount());

            EditLog.loadJournal(env, 4L, entity(
                    OperationType.OP_DROP_AUTHENTICATION_INTEGRATION,
                    new DropAuthenticationIntegrationOperationLog("corp_rec")));
            Assertions.assertEquals(Arrays.asList("v1", "v2"), closedMarkers);
            Assertions.assertEquals(0, pluginManager.getCachedPluginCount());
            Assertions.assertNull(runtime.getRuntimeState("corp_rec"));
        }
    }

    @Test
    public void testWarmCacheImageLoadEvictsOldPluginAndRebuildsLazily() throws Exception {
        List<String> initializedMarkers = new CopyOnWriteArrayList<>();
        List<String> closedMarkers = new CopyOnWriteArrayList<>();
        AuthenticationPluginManager pluginManager = new AuthenticationPluginManager();
        pluginManager.registerFactory(new RecordingPluginFactory(initializedMarkers, closedMarkers));
        AuthenticationIntegrationRuntime runtime = new AuthenticationIntegrationRuntime(pluginManager);
        AuthenticationIntegrationMgr initialMgr = new AuthenticationIntegrationMgr();

        Env env = Mockito.mock(Env.class, Mockito.CALLS_REAL_METHODS);
        Deencapsulation.setField(env, "authenticationIntegrationMgr", initialMgr);
        Deencapsulation.setField(env, "authenticationIntegrationRuntime", runtime);
        Deencapsulation.setField(env, "roleMappingMgr", new RoleMappingMgr());

        try (MockedStatic<Env> envStatic = Mockito.mockStatic(Env.class)) {
            envStatic.when(Env::getCurrentEnv).thenReturn(env);

            AuthenticationIntegrationMeta v1 = AuthenticationIntegrationMeta.fromCreateSql(
                    "corp_rec", map("type", "recording", "marker", "v1"), null, CREATE_USER);
            EditLog.loadJournal(env, 1L, entity(OperationType.OP_CREATE_AUTHENTICATION_INTEGRATION, v1));
            AuthenticationOutcome warmed = runtime.authenticate(Collections.singletonList(v1), request());
            Assertions.assertTrue(warmed.isSuccess());
            Assertions.assertEquals(Collections.singletonList("v1"), initializedMarkers);
            Assertions.assertEquals(1, pluginManager.getCachedPluginCount());

            AuthenticationIntegrationMgr snapshotMgr = new AuthenticationIntegrationMgr();
            AuthenticationIntegrationMeta v2 = v1.withAlterProperties(map("marker", "v2"), ALTER_USER);
            snapshotMgr.replayCreateAuthenticationIntegration(v2);

            ByteArrayOutputStream bos = new ByteArrayOutputStream();
            try (DataOutputStream dos = new DataOutputStream(bos)) {
                snapshotMgr.write(dos);
            }
            try (DataInputStream dis = new DataInputStream(new ByteArrayInputStream(bos.toByteArray()))) {
                long checksum = env.loadAuthenticationIntegrations(dis, 42L);
                Assertions.assertEquals(42L, checksum);
            }

            Assertions.assertEquals(Collections.singletonList("v1"), closedMarkers);
            Assertions.assertEquals(0, pluginManager.getCachedPluginCount());
            Assertions.assertEquals(Collections.singletonList("v1"), initializedMarkers);
            Assertions.assertNull(runtime.getRuntimeState("corp_rec"));

            AuthenticationOutcome reloaded = runtime.authenticate(Collections.singletonList(v1), request());
            Assertions.assertTrue(reloaded.isSuccess());
            Assertions.assertEquals("v2", reloaded.getPrincipal().orElseThrow().getAuthenticator());
            Assertions.assertEquals(Arrays.asList("v1", "v2"), initializedMarkers);
            Assertions.assertEquals(1, pluginManager.getCachedPluginCount());
        }
    }

    @Test
    public void testOverlappingLoginDoesNotRepopulateStalePluginAfterAlterReplay() throws Exception {
        List<String> initializedMarkers = new CopyOnWriteArrayList<>();
        List<String> closedMarkers = new CopyOnWriteArrayList<>();
        AuthenticationPluginManager pluginManager = new AuthenticationPluginManager();
        pluginManager.registerFactory(new RecordingPluginFactory(initializedMarkers, closedMarkers));
        AuthenticationIntegrationRuntime runtime = new AuthenticationIntegrationRuntime(pluginManager);

        CountDownLatch loginReadOldMeta = new CountDownLatch(1);
        CountDownLatch replayCompleted = new CountDownLatch(1);
        BlockingAfterReadMgr mgr = new BlockingAfterReadMgr("v1", loginReadOldMeta, replayCompleted);

        Env env = Mockito.mock(Env.class);
        Mockito.when(env.getAuthenticationIntegrationMgr()).thenReturn(mgr);
        Mockito.when(env.getAuthenticationIntegrationRuntime()).thenReturn(runtime);
        Mockito.when(env.getRoleMappingMgr()).thenReturn(new RoleMappingMgr());

        ExecutorService executor = Executors.newSingleThreadExecutor();
        try (MockedStatic<Env> envStatic = Mockito.mockStatic(Env.class)) {
            envStatic.when(Env::getCurrentEnv).thenReturn(env);

            AuthenticationIntegrationMeta created = AuthenticationIntegrationMeta.fromCreateSql(
                    "corp_rec", map("type", "recording", "marker", "v1"), null, CREATE_USER);
            EditLog.loadJournal(env, 1L, entity(OperationType.OP_CREATE_AUTHENTICATION_INTEGRATION, created));
            AuthenticationOutcome warmed = runtime.authenticate(Collections.singletonList(created), request());
            Assertions.assertTrue(warmed.isSuccess());
            Assertions.assertEquals(Collections.singletonList("v1"), initializedMarkers);

            mgr.armPauseOnNextMatch();
            Future<AuthenticationOutcome> future = executor.submit(() -> {
                try (MockedStatic<Env> workerEnv = Mockito.mockStatic(Env.class)) {
                    workerEnv.when(Env::getCurrentEnv).thenReturn(env);
                    return runtime.authenticate(Collections.singletonList(created), request());
                }
            });

            Assertions.assertTrue(loginReadOldMeta.await(5, TimeUnit.SECONDS),
                    "Timed out waiting for login thread to read stale metadata");

            AuthenticationIntegrationMeta altered = created.withAlterProperties(
                    map("marker", "v2"), ALTER_USER);
            EditLog.loadJournal(env, 2L, entity(OperationType.OP_ALTER_AUTHENTICATION_INTEGRATION, altered));
            Assertions.assertEquals(Collections.singletonList("v1"), closedMarkers);
            Assertions.assertEquals(0, pluginManager.getCachedPluginCount());

            replayCompleted.countDown();
            AuthenticationOutcome overlappingOutcome = future.get(5, TimeUnit.SECONDS);
            Assertions.assertTrue(overlappingOutcome.isSuccess());
            Assertions.assertEquals("v2",
                    overlappingOutcome.getPrincipal().orElseThrow().getAuthenticator());
            Assertions.assertEquals(Arrays.asList("v1", "v2"), initializedMarkers);
            Assertions.assertEquals(Collections.singletonList("v1"), closedMarkers);

            AuthenticationOutcome followUp = runtime.authenticate(Collections.singletonList(created), request());
            Assertions.assertTrue(followUp.isSuccess());
            Assertions.assertEquals("v2", followUp.getPrincipal().orElseThrow().getAuthenticator());
            Assertions.assertEquals(Arrays.asList("v1", "v2"), initializedMarkers);
            Assertions.assertEquals(1, pluginManager.getCachedPluginCount());
        } finally {
            replayCompleted.countDown();
            executor.shutdownNow();
        }
    }

    @Test
    public void testOverlappingLoginDoesNotRepopulatePluginAfterDropReplay() throws Exception {
        List<String> initializedMarkers = new CopyOnWriteArrayList<>();
        List<String> closedMarkers = new CopyOnWriteArrayList<>();
        AuthenticationPluginManager pluginManager = new AuthenticationPluginManager();
        pluginManager.registerFactory(new RecordingPluginFactory(initializedMarkers, closedMarkers));
        AuthenticationIntegrationRuntime runtime = new AuthenticationIntegrationRuntime(pluginManager);

        CountDownLatch loginReadOldMeta = new CountDownLatch(1);
        CountDownLatch replayCompleted = new CountDownLatch(1);
        BlockingAfterReadMgr mgr = new BlockingAfterReadMgr("v1", loginReadOldMeta, replayCompleted);

        Env env = Mockito.mock(Env.class);
        Mockito.when(env.getAuthenticationIntegrationMgr()).thenReturn(mgr);
        Mockito.when(env.getAuthenticationIntegrationRuntime()).thenReturn(runtime);
        Mockito.when(env.getRoleMappingMgr()).thenReturn(new RoleMappingMgr());

        ExecutorService executor = Executors.newSingleThreadExecutor();
        try (MockedStatic<Env> envStatic = Mockito.mockStatic(Env.class)) {
            envStatic.when(Env::getCurrentEnv).thenReturn(env);

            AuthenticationIntegrationMeta created = AuthenticationIntegrationMeta.fromCreateSql(
                    "corp_rec", map("type", "recording", "marker", "v1"), null, CREATE_USER);
            EditLog.loadJournal(env, 1L, entity(OperationType.OP_CREATE_AUTHENTICATION_INTEGRATION, created));
            AuthenticationOutcome warmed = runtime.authenticate(Collections.singletonList(created), request());
            Assertions.assertTrue(warmed.isSuccess());

            mgr.armPauseOnNextMatch();
            Future<AuthenticationOutcome> future = executor.submit(() -> {
                try (MockedStatic<Env> workerEnv = Mockito.mockStatic(Env.class)) {
                    workerEnv.when(Env::getCurrentEnv).thenReturn(env);
                    return runtime.authenticate(Collections.singletonList(created), request());
                }
            });

            Assertions.assertTrue(loginReadOldMeta.await(5, TimeUnit.SECONDS),
                    "Timed out waiting for login thread to read stale metadata");

            EditLog.loadJournal(env, 2L, entity(
                    OperationType.OP_DROP_AUTHENTICATION_INTEGRATION,
                    new DropAuthenticationIntegrationOperationLog("corp_rec")));
            Assertions.assertEquals(Collections.singletonList("v1"), closedMarkers);
            Assertions.assertEquals(0, pluginManager.getCachedPluginCount());

            replayCompleted.countDown();
            AuthenticationOutcome overlappingOutcome = future.get(5, TimeUnit.SECONDS);
            Assertions.assertTrue(overlappingOutcome.isFailure());
            Assertions.assertEquals(AuthenticationFailureType.MISCONFIGURED,
                    overlappingOutcome.getAuthResult().getException().getFailureType());
            Assertions.assertEquals(0, pluginManager.getCachedPluginCount());
            Assertions.assertEquals(Collections.singletonList("v1"), initializedMarkers);
            Assertions.assertNull(runtime.getRuntimeState("corp_rec"));
        } finally {
            replayCompleted.countDown();
            executor.shutdownNow();
        }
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
                .remoteHost("127.0.0.1")
                .clientType("mysql")
                .build();
    }

    private static Map<String, String> map(String... kvs) {
        Map<String, String> result = new LinkedHashMap<>();
        for (int i = 0; i < kvs.length; i += 2) {
            result.put(kvs[i], kvs[i + 1]);
        }
        return result;
    }

    private static class BlockingAfterReadMgr extends AuthenticationIntegrationMgr {
        private final String triggerMarker;
        private final CountDownLatch loginReadOldMeta;
        private final CountDownLatch replayCompleted;
        private final AtomicBoolean armed = new AtomicBoolean(false);

        private BlockingAfterReadMgr(String triggerMarker, CountDownLatch loginReadOldMeta,
                CountDownLatch replayCompleted) {
            this.triggerMarker = triggerMarker;
            this.loginReadOldMeta = loginReadOldMeta;
            this.replayCompleted = replayCompleted;
        }

        private void armPauseOnNextMatch() {
            armed.set(true);
        }

        @Override
        public AuthenticationIntegrationMeta getAuthenticationIntegration(String integrationName) {
            // Super releases readLock before returning so the replay thread can acquire writeLock cleanly.
            AuthenticationIntegrationMeta result = super.getAuthenticationIntegration(integrationName);
            if (result != null
                    && triggerMarker.equals(result.getProperties().get("marker"))
                    && armed.compareAndSet(true, false)) {
                loginReadOldMeta.countDown();
                try {
                    if (!replayCompleted.await(5, TimeUnit.SECONDS)) {
                        throw new AssertionError("Timed out waiting for replay completion");
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError("Interrupted while waiting for replay completion", e);
                }
            }
            return result;
        }
    }

    private static class RecordingPluginFactory implements AuthenticationPluginFactory {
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

    private static class RecordingPlugin implements AuthenticationPlugin {
        private final List<String> initializedMarkers;
        private final List<String> closedMarkers;
        private String marker;

        private RecordingPlugin(List<String> initializedMarkers, List<String> closedMarkers) {
            this.initializedMarkers = initializedMarkers;
            this.closedMarkers = closedMarkers;
        }

        @Override
        public void initialize(AuthenticationIntegration integration) {
            marker = integration.getProperty("marker", "missing");
            initializedMarkers.add(marker);
        }

        @Override
        public void close() {
            if (marker != null) {
                closedMarkers.add(marker);
            }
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
        public AuthenticationResult authenticate(
                AuthenticationRequest request, AuthenticationIntegration integration) {
            return AuthenticationResult.success(BasicPrincipal.builder()
                    .name(request.getUsername())
                    .authenticator(marker)
                    .build());
        }
    }
}
