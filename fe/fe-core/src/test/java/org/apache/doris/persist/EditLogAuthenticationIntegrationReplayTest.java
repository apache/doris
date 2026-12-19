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
import java.util.ArrayList;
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
import java.util.concurrent.atomic.AtomicInteger;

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
            Assertions.assertTrue(pluginManager.awaitPendingClosures(5, TimeUnit.SECONDS));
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
            Assertions.assertTrue(pluginManager.awaitPendingClosures(5, TimeUnit.SECONDS));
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

            Assertions.assertTrue(pluginManager.awaitPendingClosures(5, TimeUnit.SECONDS));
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
            Assertions.assertTrue(pluginManager.awaitPendingClosures(5, TimeUnit.SECONDS));
            Assertions.assertEquals(Collections.singletonList("v1"), closedMarkers);
            Assertions.assertEquals(0, pluginManager.getCachedPluginCount());

            replayCompleted.countDown();
            AuthenticationOutcome overlappingOutcome = future.get(5, TimeUnit.SECONDS);
            Assertions.assertTrue(overlappingOutcome.isSuccess());
            Assertions.assertEquals("v2",
                    overlappingOutcome.getPrincipal().orElseThrow().getAuthenticator());
            Assertions.assertEquals(Arrays.asList("v1", "v2"), initializedMarkers);
            Assertions.assertTrue(pluginManager.awaitPendingClosures(5, TimeUnit.SECONDS));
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
            Assertions.assertTrue(pluginManager.awaitPendingClosures(5, TimeUnit.SECONDS));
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

    @Test
    public void testReplayAndImageLoadIgnorePluginCloseRuntimeException() throws Exception {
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

            AuthenticationIntegrationMeta failV1 = AuthenticationIntegrationMeta.fromCreateSql(
                    "corp_fail", map("type", "recording", "marker", "v1", "fail_close", "true"),
                    null, CREATE_USER);
            EditLog.loadJournal(env, 1L, entity(OperationType.OP_CREATE_AUTHENTICATION_INTEGRATION, failV1));
            AuthenticationOutcome warmed = runtime.authenticate(Collections.singletonList(failV1), request());
            Assertions.assertTrue(warmed.isSuccess());
            Assertions.assertEquals(Collections.singletonList("v1"), initializedMarkers);

            AuthenticationIntegrationMeta failV2 = failV1.withAlterProperties(
                    map("marker", "v2", "fail_close", "true"), ALTER_USER);
            EditLog.loadJournal(env, 2L, entity(OperationType.OP_ALTER_AUTHENTICATION_INTEGRATION, failV2));
            Assertions.assertEquals("v2",
                    env.getAuthenticationIntegrationMgr().getAuthenticationIntegration("corp_fail")
                            .getProperties().get("marker"));
            Assertions.assertTrue(pluginManager.awaitPendingClosures(5, TimeUnit.SECONDS));
            Assertions.assertEquals(Collections.singletonList("v1"), closedMarkers);
            Assertions.assertEquals(0, pluginManager.getCachedPluginCount());

            AuthenticationOutcome reloaded = runtime.authenticate(Collections.singletonList(failV1), request());
            Assertions.assertTrue(reloaded.isSuccess());
            Assertions.assertEquals("v2", reloaded.getPrincipal().orElseThrow().getAuthenticator());

            EditLog.loadJournal(env, 3L, entity(
                    OperationType.OP_DROP_AUTHENTICATION_INTEGRATION,
                    new DropAuthenticationIntegrationOperationLog("corp_fail")));
            Assertions.assertNull(env.getAuthenticationIntegrationMgr().getAuthenticationIntegration("corp_fail"));
            Assertions.assertTrue(pluginManager.awaitPendingClosures(5, TimeUnit.SECONDS));
            Assertions.assertEquals(Arrays.asList("v1", "v2"), closedMarkers);
            Assertions.assertEquals(0, pluginManager.getCachedPluginCount());

            AuthenticationIntegrationMeta imgFail = AuthenticationIntegrationMeta.fromCreateSql(
                    "img_fail_name", map("type", "recording", "marker", "img_fail", "fail_close", "true"),
                    null, CREATE_USER);
            AuthenticationIntegrationMeta imgOk = AuthenticationIntegrationMeta.fromCreateSql(
                    "img_ok_name", map("type", "recording", "marker", "img_ok"),
                    null, CREATE_USER);
            EditLog.loadJournal(env, 4L, entity(OperationType.OP_CREATE_AUTHENTICATION_INTEGRATION, imgFail));
            EditLog.loadJournal(env, 5L, entity(OperationType.OP_CREATE_AUTHENTICATION_INTEGRATION, imgOk));
            Assertions.assertTrue(runtime.authenticate(Collections.singletonList(imgFail), request()).isSuccess());
            Assertions.assertTrue(runtime.authenticate(Collections.singletonList(imgOk), request()).isSuccess());
            Assertions.assertEquals(2, pluginManager.getCachedPluginCount());

            AuthenticationIntegrationMgr snapshotMgr = new AuthenticationIntegrationMgr();
            ByteArrayOutputStream bos = new ByteArrayOutputStream();
            try (DataOutputStream dos = new DataOutputStream(bos)) {
                snapshotMgr.write(dos);
            }
            try (DataInputStream dis = new DataInputStream(new ByteArrayInputStream(bos.toByteArray()))) {
                long checksum = env.loadAuthenticationIntegrations(dis, 42L);
                Assertions.assertEquals(42L, checksum);
            }

            Assertions.assertEquals(0, pluginManager.getCachedPluginCount());
            Assertions.assertTrue(pluginManager.awaitPendingClosures(5, TimeUnit.SECONDS));
            Assertions.assertTrue(closedMarkers.containsAll(Arrays.asList("img_fail", "img_ok")));
        }
    }

    @Test
    public void testAlterReplayPreservesPluginAlreadyInitializedFromReplayedMetadata() throws Exception {
        List<String> initializedMarkers = new CopyOnWriteArrayList<>();
        List<String> closedMarkers = new CopyOnWriteArrayList<>();
        List<RecordingPlugin> createdPlugins = new CopyOnWriteArrayList<>();
        AuthenticationPluginManager pluginManager = new AuthenticationPluginManager();
        pluginManager.registerFactory(new RecordingPluginFactory(initializedMarkers, closedMarkers, createdPlugins));
        AuthenticationIntegrationRuntime runtime = new AuthenticationIntegrationRuntime(pluginManager);
        AuthenticationIntegrationMgr mgr = new AuthenticationIntegrationMgr();

        Env env = Mockito.mock(Env.class);
        Mockito.when(env.getAuthenticationIntegrationMgr()).thenReturn(mgr);
        Mockito.when(env.getAuthenticationIntegrationRuntime()).thenReturn(runtime);
        Mockito.when(env.getRoleMappingMgr()).thenReturn(new RoleMappingMgr());

        try (MockedStatic<Env> envStatic = Mockito.mockStatic(Env.class)) {
            envStatic.when(Env::getCurrentEnv).thenReturn(env);

            AuthenticationIntegrationMeta v1 = AuthenticationIntegrationMeta.fromCreateSql(
                    "corp_rec", map("type", "recording", "marker", "v1"), null, CREATE_USER);
            EditLog.loadJournal(env, 1L, entity(OperationType.OP_CREATE_AUTHENTICATION_INTEGRATION, v1));
            Assertions.assertTrue(runtime.authenticate(Collections.singletonList(v1), request()).isSuccess());
            Assertions.assertEquals(1, createdPlugins.size());
            Assertions.assertEquals(1, createdPlugins.get(0).getAuthCount());

            // Simulate mgr updating metadata and releasing its lock before EditLog notifies runtime.
            AuthenticationIntegrationMeta v2 = v1.withAlterProperties(map("marker", "v2"), ALTER_USER);
            AuthenticationIntegrationMeta previous = mgr.replayAlterAuthenticationIntegration(v2);
            Assertions.assertNotNull(previous);

            // A concurrent login sees v2, initializes plugin_v2, and mutates live per-plugin state.
            AuthenticationOutcome concurrentOutcome = runtime.authenticate(Collections.singletonList(v1), request());
            Assertions.assertTrue(concurrentOutcome.isSuccess());
            Assertions.assertEquals("v2", concurrentOutcome.getPrincipal().orElseThrow().getAuthenticator());
            Assertions.assertTrue(pluginManager.awaitPendingClosures(5, TimeUnit.SECONDS));
            Assertions.assertEquals(Collections.singletonList("v1"), closedMarkers);
            Assertions.assertEquals(2, createdPlugins.size());
            Assertions.assertEquals(1, createdPlugins.get(1).getAuthCount());

            // Replay upsert for v2 must preserve the already-matching plugin_v2 instance and its state.
            runtime.replayUpsertAuthenticationIntegration(v2);
            Assertions.assertEquals(Collections.singletonList("v1"), closedMarkers);
            Assertions.assertEquals(1, pluginManager.getCachedPluginCount());
            Assertions.assertEquals(AuthenticationIntegrationRuntime.RuntimeState.AVAILABLE,
                    runtime.getRuntimeState("corp_rec"));

            AuthenticationOutcome followUp = runtime.authenticate(Collections.singletonList(v1), request());
            Assertions.assertTrue(followUp.isSuccess());
            Assertions.assertEquals("v2", followUp.getPrincipal().orElseThrow().getAuthenticator());
            Assertions.assertEquals(Arrays.asList("v1", "v2"), initializedMarkers);
            Assertions.assertEquals(2, createdPlugins.size());
            Assertions.assertEquals(2, createdPlugins.get(1).getAuthCount());
        }
    }

    @Test
    public void testSlowColdPluginInitDoesNotBlockWarmLoginOrUnrelatedReplay() throws Exception {
        List<String> initializedMarkers = new CopyOnWriteArrayList<>();
        List<String> closedMarkers = new CopyOnWriteArrayList<>();
        CountDownLatch slowInitEntered = new CountDownLatch(1);
        CountDownLatch releaseSlowInit = new CountDownLatch(1);
        AuthenticationPluginManager pluginManager = new AuthenticationPluginManager();
        pluginManager.registerFactory(new BlockingRecordingPluginFactory(
                initializedMarkers, closedMarkers, "a_v1", slowInitEntered, releaseSlowInit));
        AuthenticationIntegrationRuntime runtime = new AuthenticationIntegrationRuntime(pluginManager);
        AuthenticationIntegrationMgr mgr = new AuthenticationIntegrationMgr();

        Env env = Mockito.mock(Env.class);
        Mockito.when(env.getAuthenticationIntegrationMgr()).thenReturn(mgr);
        Mockito.when(env.getAuthenticationIntegrationRuntime()).thenReturn(runtime);
        Mockito.when(env.getRoleMappingMgr()).thenReturn(new RoleMappingMgr());

        ExecutorService executor = Executors.newSingleThreadExecutor();
        try (MockedStatic<Env> envStatic = Mockito.mockStatic(Env.class)) {
            envStatic.when(Env::getCurrentEnv).thenReturn(env);

            AuthenticationIntegrationMeta fastB = AuthenticationIntegrationMeta.fromCreateSql(
                    "fast_b", map("type", "recording-block", "marker", "b_v1"), null, CREATE_USER);
            AuthenticationIntegrationMeta slowA = AuthenticationIntegrationMeta.fromCreateSql(
                    "slow_a", map("type", "recording-block", "marker", "a_v1"), null, CREATE_USER);
            EditLog.loadJournal(env, 1L, entity(OperationType.OP_CREATE_AUTHENTICATION_INTEGRATION, fastB));
            EditLog.loadJournal(env, 2L, entity(OperationType.OP_CREATE_AUTHENTICATION_INTEGRATION, slowA));

            // Warm fast_b before starting cold init for slow_a.
            AuthenticationOutcome warmedB = runtime.authenticate(Collections.singletonList(fastB), request());
            Assertions.assertTrue(warmedB.isSuccess());
            Assertions.assertEquals("b_v1", warmedB.getPrincipal().orElseThrow().getAuthenticator());

            Future<AuthenticationOutcome> slowFuture = executor.submit(() -> {
                try (MockedStatic<Env> workerEnv = Mockito.mockStatic(Env.class)) {
                    workerEnv.when(Env::getCurrentEnv).thenReturn(env);
                    return runtime.authenticate(Collections.singletonList(slowA), request());
                }
            });

            Assertions.assertTrue(slowInitEntered.await(5, TimeUnit.SECONDS),
                    "Timed out waiting for slow_a initialize() to enter");

            // While slow_a is blocked in initialize(), warm login and EditLog replay for fast_b must not block.
            AuthenticationOutcome warmWhileBlocked = runtime.authenticate(
                    Collections.singletonList(fastB), request());
            Assertions.assertTrue(warmWhileBlocked.isSuccess());
            Assertions.assertEquals("b_v1", warmWhileBlocked.getPrincipal().orElseThrow().getAuthenticator());

            AuthenticationIntegrationMeta fastBV2 = fastB.withAlterProperties(map("marker", "b_v2"), ALTER_USER);
            EditLog.loadJournal(env, 3L, entity(OperationType.OP_ALTER_AUTHENTICATION_INTEGRATION, fastBV2));
            Assertions.assertTrue(pluginManager.awaitPendingClosures(5, TimeUnit.SECONDS));
            Assertions.assertTrue(closedMarkers.contains("b_v1"));

            EditLog.loadJournal(env, 4L, entity(
                    OperationType.OP_DROP_AUTHENTICATION_INTEGRATION,
                    new DropAuthenticationIntegrationOperationLog("fast_b")));

            releaseSlowInit.countDown();
            AuthenticationOutcome slowOutcome = slowFuture.get(5, TimeUnit.SECONDS);
            Assertions.assertTrue(slowOutcome.isSuccess());
            Assertions.assertEquals("a_v1", slowOutcome.getPrincipal().orElseThrow().getAuthenticator());
            Assertions.assertEquals(1, pluginManager.getCachedPluginCount());
            Assertions.assertTrue(pluginManager.awaitPendingClosures(5, TimeUnit.SECONDS));
            // Per-integration generation ensures unrelated ALTER/DROP on fast_b never restarts or closes slow_a.
            Assertions.assertEquals(1, Collections.frequency(initializedMarkers, "a_v1"));
            Assertions.assertFalse(closedMarkers.contains("a_v1"));
        } finally {
            releaseSlowInit.countDown();
            executor.shutdownNow();
        }
    }

    @Test
    public void testOldReaderCannotOverwriteNewPluginDuringAlterReplay() throws Exception {
        List<String> initializedMarkers = new CopyOnWriteArrayList<>();
        List<String> closedMarkers = new CopyOnWriteArrayList<>();
        List<RecordingPlugin> createdPlugins = new CopyOnWriteArrayList<>();
        CountDownLatch v1InitEntered = new CountDownLatch(1);
        CountDownLatch releaseV1Init = new CountDownLatch(1);
        AuthenticationPluginManager pluginManager = new AuthenticationPluginManager();
        pluginManager.registerFactory(new BlockingRecordingPluginFactory(
                initializedMarkers, closedMarkers, "v1", v1InitEntered, releaseV1Init, createdPlugins));
        AuthenticationIntegrationRuntime runtime = new AuthenticationIntegrationRuntime(pluginManager);
        AuthenticationIntegrationMgr mgr = new AuthenticationIntegrationMgr();

        Env env = Mockito.mock(Env.class);
        Mockito.when(env.getAuthenticationIntegrationMgr()).thenReturn(mgr);
        Mockito.when(env.getAuthenticationIntegrationRuntime()).thenReturn(runtime);
        Mockito.when(env.getRoleMappingMgr()).thenReturn(new RoleMappingMgr());

        ExecutorService executor = Executors.newSingleThreadExecutor();
        try (MockedStatic<Env> envStatic = Mockito.mockStatic(Env.class)) {
            envStatic.when(Env::getCurrentEnv).thenReturn(env);

            AuthenticationIntegrationMeta v1 = AuthenticationIntegrationMeta.fromCreateSql(
                    "corp_rec", map("type", "recording-block", "marker", "v1"), null, CREATE_USER);
            EditLog.loadJournal(env, 1L, entity(OperationType.OP_CREATE_AUTHENTICATION_INTEGRATION, v1));

            // Old reader begins cold v1 initialization and pauses inside initialize() before publication.
            Future<AuthenticationOutcome> oldReaderFuture = executor.submit(() -> {
                try (MockedStatic<Env> workerEnv = Mockito.mockStatic(Env.class)) {
                    workerEnv.when(Env::getCurrentEnv).thenReturn(env);
                    return runtime.authenticate(Collections.singletonList(v1), request());
                }
            });
            Assertions.assertTrue(v1InitEntered.await(5, TimeUnit.SECONDS),
                    "Timed out waiting for cold v1 initialize() to enter");

            // Replay ALTER v1 -> v2 while v1 is still inside initialize(), then install and use plugin_v2.
            AuthenticationIntegrationMeta v2 = v1.withAlterProperties(map("marker", "v2"), ALTER_USER);
            EditLog.loadJournal(env, 2L, entity(OperationType.OP_ALTER_AUTHENTICATION_INTEGRATION, v2));

            AuthenticationOutcome newReaderOutcome = runtime.authenticate(Collections.singletonList(v1), request());
            Assertions.assertTrue(newReaderOutcome.isSuccess());
            Assertions.assertEquals("v2", newReaderOutcome.getPrincipal().orElseThrow().getAuthenticator());
            Assertions.assertEquals(2, createdPlugins.size());
            RecordingPlugin v2Plugin = createdPlugins.get(1);
            Assertions.assertEquals(1, v2Plugin.getAuthCount());

            // Release v1: publication guard must reject v1, preserve plugin_v2, and retry onto the same v2 instance.
            releaseV1Init.countDown();
            AuthenticationOutcome oldReaderOutcome = oldReaderFuture.get(5, TimeUnit.SECONDS);
            Assertions.assertTrue(oldReaderOutcome.isSuccess());
            Assertions.assertEquals("v2", oldReaderOutcome.getPrincipal().orElseThrow().getAuthenticator());
            Assertions.assertTrue(pluginManager.awaitPendingClosures(5, TimeUnit.SECONDS));
            Assertions.assertEquals(Arrays.asList("v2", "v1"), initializedMarkers);
            Assertions.assertEquals(Collections.singletonList("v1"), closedMarkers);
            Assertions.assertEquals(2, createdPlugins.size());
            Assertions.assertEquals(2, v2Plugin.getAuthCount());
        } finally {
            releaseV1Init.countDown();
            executor.shutdownNow();
        }
    }

    @Test
    public void testSlowPluginCloseDoesNotBlockJournalReplay() throws Exception {
        List<String> initializedMarkers = new CopyOnWriteArrayList<>();
        List<String> closedMarkers = new CopyOnWriteArrayList<>();
        CountDownLatch closeEntered = new CountDownLatch(1);
        CountDownLatch releaseClose = new CountDownLatch(1);
        AtomicBoolean closedDuringAuth = new AtomicBoolean(false);
        AuthenticationPluginManager pluginManager = new AuthenticationPluginManager();
        pluginManager.registerFactory(new ControllableRecordingPluginFactory(
                initializedMarkers, closedMarkers, null, null, closeEntered, releaseClose, closedDuringAuth));
        AuthenticationIntegrationRuntime runtime = new AuthenticationIntegrationRuntime(pluginManager);
        AuthenticationIntegrationMgr mgr = new AuthenticationIntegrationMgr();

        Env env = Mockito.mock(Env.class);
        Mockito.when(env.getAuthenticationIntegrationMgr()).thenReturn(mgr);
        Mockito.when(env.getAuthenticationIntegrationRuntime()).thenReturn(runtime);
        Mockito.when(env.getRoleMappingMgr()).thenReturn(new RoleMappingMgr());

        try (MockedStatic<Env> envStatic = Mockito.mockStatic(Env.class)) {
            envStatic.when(Env::getCurrentEnv).thenReturn(env);

            AuthenticationIntegrationMeta v1 = AuthenticationIntegrationMeta.fromCreateSql(
                    "corp_slow_close", map("type", "recording-ctrl", "marker", "v1"), null, CREATE_USER);
            EditLog.loadJournal(env, 1L, entity(OperationType.OP_CREATE_AUTHENTICATION_INTEGRATION, v1));
            Assertions.assertTrue(runtime.authenticate(Collections.singletonList(v1), request()).isSuccess());

            // Both ALTER and DROP replay must return immediately while v1's slow close() runs on a background thread.
            AuthenticationIntegrationMeta v2 = v1.withAlterProperties(map("marker", "v2"), ALTER_USER);
            EditLog.loadJournal(env, 2L, entity(OperationType.OP_ALTER_AUTHENTICATION_INTEGRATION, v2));
            Assertions.assertEquals(0, pluginManager.getCachedPluginCount());
            Assertions.assertTrue(closeEntered.await(5, TimeUnit.SECONDS),
                    "Timed out waiting for async close() to begin");
            Assertions.assertTrue(closedMarkers.isEmpty());

            EditLog.loadJournal(env, 3L, entity(
                    OperationType.OP_DROP_AUTHENTICATION_INTEGRATION,
                    new DropAuthenticationIntegrationOperationLog("corp_slow_close")));
            Assertions.assertNull(mgr.getAuthenticationIntegration("corp_slow_close"));

            releaseClose.countDown();
            Assertions.assertTrue(pluginManager.awaitPendingClosures(5, TimeUnit.SECONDS));
            Assertions.assertEquals(Collections.singletonList("v1"), closedMarkers);
        } finally {
            releaseClose.countDown();
        }
    }

    @Test
    public void testActiveLoginCompletesBeforeRetiredPluginCloses() throws Exception {
        List<String> initializedMarkers = new CopyOnWriteArrayList<>();
        List<String> closedMarkers = new CopyOnWriteArrayList<>();
        CountDownLatch authEntered = new CountDownLatch(1);
        CountDownLatch releaseAuth = new CountDownLatch(1);
        AtomicBoolean closedDuringAuth = new AtomicBoolean(false);
        AuthenticationPluginManager pluginManager = new AuthenticationPluginManager();
        pluginManager.registerFactory(new ControllableRecordingPluginFactory(
                initializedMarkers, closedMarkers, authEntered, releaseAuth, null, null, closedDuringAuth));
        AuthenticationIntegrationRuntime runtime = new AuthenticationIntegrationRuntime(pluginManager);
        AuthenticationIntegrationMgr mgr = new AuthenticationIntegrationMgr();

        Env env = Mockito.mock(Env.class);
        Mockito.when(env.getAuthenticationIntegrationMgr()).thenReturn(mgr);
        Mockito.when(env.getAuthenticationIntegrationRuntime()).thenReturn(runtime);
        Mockito.when(env.getRoleMappingMgr()).thenReturn(new RoleMappingMgr());

        ExecutorService executor = Executors.newSingleThreadExecutor();
        try (MockedStatic<Env> envStatic = Mockito.mockStatic(Env.class)) {
            envStatic.when(Env::getCurrentEnv).thenReturn(env);

            AuthenticationIntegrationMeta v1 = AuthenticationIntegrationMeta.fromCreateSql(
                    "corp_lease", map("type", "recording-ctrl", "marker", "v1"), null, CREATE_USER);
            EditLog.loadJournal(env, 1L, entity(OperationType.OP_CREATE_AUTHENTICATION_INTEGRATION, v1));

            Future<AuthenticationOutcome> activeLogin = executor.submit(() -> {
                try (MockedStatic<Env> workerEnv = Mockito.mockStatic(Env.class)) {
                    workerEnv.when(Env::getCurrentEnv).thenReturn(env);
                    return runtime.authenticate(Collections.singletonList(v1), request());
                }
            });
            Assertions.assertTrue(authEntered.await(5, TimeUnit.SECONDS),
                    "Timed out waiting for authenticate() to enter");

            // Replay detaches v1 from cache immediately, yet keeps v1 open until the in-flight login releases its lease.
            AuthenticationIntegrationMeta v2 = v1.withAlterProperties(map("marker", "v2"), ALTER_USER);
            EditLog.loadJournal(env, 2L, entity(OperationType.OP_ALTER_AUTHENTICATION_INTEGRATION, v2));
            Assertions.assertEquals(0, pluginManager.getCachedPluginCount());
            Assertions.assertTrue(closedMarkers.isEmpty());

            releaseAuth.countDown();
            AuthenticationOutcome outcome = activeLogin.get(5, TimeUnit.SECONDS);
            Assertions.assertTrue(outcome.isSuccess());
            Assertions.assertEquals("v1", outcome.getPrincipal().orElseThrow().getAuthenticator());
            Assertions.assertFalse(closedDuringAuth.get());

            Assertions.assertTrue(pluginManager.awaitPendingClosures(5, TimeUnit.SECONDS));
            Assertions.assertEquals(Collections.singletonList("v1"), closedMarkers);
        } finally {
            releaseAuth.countDown();
            executor.shutdownNow();
        }
    }

    @Test
    public void testConcurrentColdLoginsShareSingleInitialization() throws Exception {
        List<String> initializedMarkers = new CopyOnWriteArrayList<>();
        List<String> closedMarkers = new CopyOnWriteArrayList<>();
        List<RecordingPlugin> createdPlugins = new CopyOnWriteArrayList<>();
        CountDownLatch slowInitEntered = new CountDownLatch(1);
        CountDownLatch releaseSlowInit = new CountDownLatch(1);
        AuthenticationPluginManager pluginManager = new AuthenticationPluginManager();
        pluginManager.registerFactory(new BlockingRecordingPluginFactory(
                initializedMarkers, closedMarkers, "v1", slowInitEntered, releaseSlowInit, createdPlugins));
        AuthenticationIntegrationRuntime runtime = new AuthenticationIntegrationRuntime(pluginManager);
        AuthenticationIntegrationMgr mgr = new AuthenticationIntegrationMgr();

        Env env = Mockito.mock(Env.class);
        Mockito.when(env.getAuthenticationIntegrationMgr()).thenReturn(mgr);
        Mockito.when(env.getAuthenticationIntegrationRuntime()).thenReturn(runtime);
        Mockito.when(env.getRoleMappingMgr()).thenReturn(new RoleMappingMgr());

        ExecutorService executor = Executors.newFixedThreadPool(3);
        try (MockedStatic<Env> envStatic = Mockito.mockStatic(Env.class)) {
            envStatic.when(Env::getCurrentEnv).thenReturn(env);

            AuthenticationIntegrationMeta v1 = AuthenticationIntegrationMeta.fromCreateSql(
                    "corp_cold", map("type", "recording-block", "marker", "v1"), null, CREATE_USER);
            EditLog.loadJournal(env, 1L, entity(OperationType.OP_CREATE_AUTHENTICATION_INTEGRATION, v1));

            Future<AuthenticationOutcome> first = executor.submit(() -> {
                try (MockedStatic<Env> workerEnv = Mockito.mockStatic(Env.class)) {
                    workerEnv.when(Env::getCurrentEnv).thenReturn(env);
                    return runtime.authenticate(Collections.singletonList(v1), request());
                }
            });
            Assertions.assertTrue(slowInitEntered.await(5, TimeUnit.SECONDS),
                    "Timed out waiting for cold initialize() to enter");

            List<Future<AuthenticationOutcome>> peers = new ArrayList<>();
            for (int i = 0; i < 2; i++) {
                peers.add(executor.submit(() -> {
                    try (MockedStatic<Env> workerEnv = Mockito.mockStatic(Env.class)) {
                        workerEnv.when(Env::getCurrentEnv).thenReturn(env);
                        return runtime.authenticate(Collections.singletonList(v1), request());
                    }
                }));
            }
            Assertions.assertTrue(pluginManager.awaitInFlightWaiters(2, 5, TimeUnit.SECONDS),
                    "Timed out waiting for concurrent peers to join single-flight wait");

            releaseSlowInit.countDown();
            Assertions.assertTrue(first.get(5, TimeUnit.SECONDS).isSuccess());
            for (Future<AuthenticationOutcome> peer : peers) {
                Assertions.assertTrue(peer.get(5, TimeUnit.SECONDS).isSuccess());
            }

            Assertions.assertEquals(Collections.singletonList("v1"), initializedMarkers);
            Assertions.assertEquals(1, createdPlugins.size());
            Assertions.assertEquals(3, createdPlugins.get(0).getAuthCount());
            Assertions.assertTrue(closedMarkers.isEmpty());
        } finally {
            releaseSlowInit.countDown();
            executor.shutdownNow();
        }
    }

    @Test
    public void testSameValueAlterPreservesPluginOnBothMasterAndFollower() throws Exception {
        List<String> initializedMarkers = new CopyOnWriteArrayList<>();
        List<String> closedMarkers = new CopyOnWriteArrayList<>();
        List<RecordingPlugin> createdPlugins = new CopyOnWriteArrayList<>();
        AuthenticationPluginManager pluginManager = new AuthenticationPluginManager();
        pluginManager.registerFactory(new RecordingPluginFactory(initializedMarkers, closedMarkers, createdPlugins));
        AuthenticationIntegrationRuntime runtime = new AuthenticationIntegrationRuntime(pluginManager);
        AuthenticationIntegrationMgr mgr = new AuthenticationIntegrationMgr();

        Env env = Mockito.mock(Env.class);
        Mockito.when(env.getAuthenticationIntegrationMgr()).thenReturn(mgr);
        Mockito.when(env.getAuthenticationIntegrationRuntime()).thenReturn(runtime);
        Mockito.when(env.getRoleMappingMgr()).thenReturn(new RoleMappingMgr());

        try (MockedStatic<Env> envStatic = Mockito.mockStatic(Env.class)) {
            envStatic.when(Env::getCurrentEnv).thenReturn(env);

            AuthenticationIntegrationMeta v1 = AuthenticationIntegrationMeta.fromCreateSql(
                    "corp_noop", map("type", "recording", "marker", "v1"), null, CREATE_USER);
            EditLog.loadJournal(env, 1L, entity(OperationType.OP_CREATE_AUTHENTICATION_INTEGRATION, v1));
            Assertions.assertTrue(runtime.authenticate(Collections.singletonList(v1), request()).isSuccess());
            Assertions.assertEquals(1, createdPlugins.size());
            Assertions.assertEquals(1, createdPlugins.get(0).getAuthCount());

            AuthenticationIntegrationMeta sameValueAlter = v1.withAlterProperties(map("marker", "v1"), ALTER_USER);
            EditLog.loadJournal(env, 2L, entity(OperationType.OP_ALTER_AUTHENTICATION_INTEGRATION, sameValueAlter));
            Assertions.assertTrue(closedMarkers.isEmpty());
            Assertions.assertEquals(1, pluginManager.getCachedPluginCount());

            Assertions.assertTrue(runtime.authenticate(Collections.singletonList(v1), request()).isSuccess());
            Assertions.assertEquals(1, createdPlugins.size());
            Assertions.assertEquals(2, createdPlugins.get(0).getAuthCount());
        }
    }

    @Test
    public void testDropReclaimsGenerationTokenAndFencesStaleReaderAfterRecreate() throws Exception {
        List<String> initializedMarkers = new CopyOnWriteArrayList<>();
        List<String> closedMarkers = new CopyOnWriteArrayList<>();
        AuthenticationPluginManager pluginManager = new AuthenticationPluginManager();
        pluginManager.registerFactory(new RecordingPluginFactory(initializedMarkers, closedMarkers));
        AuthenticationIntegrationRuntime runtime = new AuthenticationIntegrationRuntime(pluginManager);

        CountDownLatch oldReaderPaused = new CountDownLatch(1);
        CountDownLatch recreateCompleted = new CountDownLatch(1);
        BlockingAfterReadMgr mgr = new BlockingAfterReadMgr("v1", oldReaderPaused, recreateCompleted);

        Env env = Mockito.mock(Env.class);
        Mockito.when(env.getAuthenticationIntegrationMgr()).thenReturn(mgr);
        Mockito.when(env.getAuthenticationIntegrationRuntime()).thenReturn(runtime);
        Mockito.when(env.getRoleMappingMgr()).thenReturn(new RoleMappingMgr());

        ExecutorService executor = Executors.newSingleThreadExecutor();
        try (MockedStatic<Env> envStatic = Mockito.mockStatic(Env.class)) {
            envStatic.when(Env::getCurrentEnv).thenReturn(env);

            // Dropping an uninitialized integration removes metadata without retaining any runtime token map state.
            AuthenticationIntegrationMeta ephemeral = AuthenticationIntegrationMeta.fromCreateSql(
                    "corp_ephemeral", map("type", "recording", "marker", "unused"), null, CREATE_USER);
            EditLog.loadJournal(env, 1L, entity(OperationType.OP_CREATE_AUTHENTICATION_INTEGRATION, ephemeral));
            EditLog.loadJournal(env, 2L, entity(
                    OperationType.OP_DROP_AUTHENTICATION_INTEGRATION,
                    new DropAuthenticationIntegrationOperationLog("corp_ephemeral")));
            Assertions.assertNull(mgr.getAuthenticationIntegration("corp_ephemeral"));

            // Warm corp_rec with v1, pause an old reader, DROP, then recreate with v2.
            AuthenticationIntegrationMeta v1 = AuthenticationIntegrationMeta.fromCreateSql(
                    "corp_rec", map("type", "recording", "marker", "v1"), null, CREATE_USER);
            EditLog.loadJournal(env, 3L, entity(OperationType.OP_CREATE_AUTHENTICATION_INTEGRATION, v1));
            Assertions.assertTrue(runtime.authenticate(Collections.singletonList(v1), request()).isSuccess());

            mgr.armPauseOnNextMatch();
            Future<AuthenticationOutcome> oldReaderFuture = executor.submit(() -> {
                try (MockedStatic<Env> workerEnv = Mockito.mockStatic(Env.class)) {
                    workerEnv.when(Env::getCurrentEnv).thenReturn(env);
                    return runtime.authenticate(Collections.singletonList(v1), request());
                }
            });
            Assertions.assertTrue(oldReaderPaused.await(5, TimeUnit.SECONDS),
                    "Timed out waiting for stale reader to pause");

            EditLog.loadJournal(env, 4L, entity(
                    OperationType.OP_DROP_AUTHENTICATION_INTEGRATION,
                    new DropAuthenticationIntegrationOperationLog("corp_rec")));
            Assertions.assertNull(mgr.getAuthenticationIntegration("corp_rec"));
            Assertions.assertTrue(pluginManager.awaitPendingClosures(5, TimeUnit.SECONDS));

            AuthenticationIntegrationMeta v2 = AuthenticationIntegrationMeta.fromCreateSql(
                    "corp_rec", map("type", "recording", "marker", "v2"), null, CREATE_USER);
            EditLog.loadJournal(env, 5L, entity(OperationType.OP_CREATE_AUTHENTICATION_INTEGRATION, v2));

            recreateCompleted.countDown();
            AuthenticationOutcome outcome = oldReaderFuture.get(5, TimeUnit.SECONDS);
            Assertions.assertTrue(outcome.isSuccess());
            Assertions.assertEquals("v2", outcome.getPrincipal().orElseThrow().getAuthenticator());
            Assertions.assertEquals(Arrays.asList("v1", "v2"), initializedMarkers);
            Assertions.assertEquals(Collections.singletonList("v1"), closedMarkers);
        } finally {
            recreateCompleted.countDown();
            executor.shutdownNow();
        }
    }

    @Test
    public void testMasterCreatedAndImageLoadedInitSurvivesUnrelatedDrop() throws Exception {
        List<String> initializedMarkers = new CopyOnWriteArrayList<>();
        List<String> closedMarkers = new CopyOnWriteArrayList<>();
        CountDownLatch slowInitEntered = new CountDownLatch(1);
        CountDownLatch releaseSlowInit = new CountDownLatch(1);
        CountDownLatch imgInitEntered = new CountDownLatch(1);
        CountDownLatch releaseImgInit = new CountDownLatch(1);
        AuthenticationPluginManager pluginManager = new AuthenticationPluginManager();
        pluginManager.registerFactory(new BlockingRecordingPluginFactory(
                initializedMarkers, closedMarkers, "master_v1", slowInitEntered, releaseSlowInit));
        AuthenticationIntegrationRuntime runtime = new AuthenticationIntegrationRuntime(pluginManager);
        AuthenticationIntegrationMgr initialMgr = new AuthenticationIntegrationMgr();

        Env env = Mockito.mock(Env.class, Mockito.CALLS_REAL_METHODS);
        Deencapsulation.setField(env, "authenticationIntegrationMgr", initialMgr);
        Deencapsulation.setField(env, "authenticationIntegrationRuntime", runtime);
        Deencapsulation.setField(env, "roleMappingMgr", new RoleMappingMgr());
        Deencapsulation.setField(env, "editLog", Mockito.mock(EditLog.class));

        ExecutorService executor = Executors.newSingleThreadExecutor();
        try (MockedStatic<Env> envStatic = Mockito.mockStatic(Env.class)) {
            envStatic.when(Env::getCurrentEnv).thenReturn(env);

            // Master-created integrations carry unique runtime tokens from birth and survive unrelated DROP.
            initialMgr.createAuthenticationIntegration(
                    "slow_a", false, map("type", "recording-block", "marker", "master_v1"), null, CREATE_USER);
            initialMgr.createAuthenticationIntegration(
                    "fast_b", false, map("type", "recording-block", "marker", "b_v1"), null, CREATE_USER);
            AuthenticationIntegrationMeta slowA = initialMgr.getAuthenticationIntegration("slow_a");

            Future<AuthenticationOutcome> masterInitFuture = executor.submit(() -> {
                try (MockedStatic<Env> workerEnv = Mockito.mockStatic(Env.class)) {
                    workerEnv.when(Env::getCurrentEnv).thenReturn(env);
                    return runtime.authenticate(Collections.singletonList(slowA), request());
                }
            });
            Assertions.assertTrue(slowInitEntered.await(5, TimeUnit.SECONDS),
                    "Timed out waiting for master-created slow_a initialize() to enter");

            EditLog.loadJournal(env, 1L, entity(
                    OperationType.OP_DROP_AUTHENTICATION_INTEGRATION,
                    new DropAuthenticationIntegrationOperationLog("fast_b")));
            releaseSlowInit.countDown();
            AuthenticationOutcome masterOutcome = masterInitFuture.get(5, TimeUnit.SECONDS);
            Assertions.assertTrue(masterOutcome.isSuccess());
            Assertions.assertEquals("master_v1", masterOutcome.getPrincipal().orElseThrow().getAuthenticator());
            Assertions.assertEquals(1, Collections.frequency(initializedMarkers, "master_v1"));
            Assertions.assertFalse(closedMarkers.contains("master_v1"));

            // Image-loaded integrations also receive fresh runtime tokens and survive unrelated DROP.
            AuthenticationIntegrationMgr snapshotMgr = new AuthenticationIntegrationMgr();
            snapshotMgr.replayCreateAuthenticationIntegration(AuthenticationIntegrationMeta.fromCreateSql(
                    "slow_img", map("type", "recording-block", "marker", "image_v1"), null, CREATE_USER));
            snapshotMgr.replayCreateAuthenticationIntegration(AuthenticationIntegrationMeta.fromCreateSql(
                    "drop_img", map("type", "recording-block", "marker", "d_v1"), null, CREATE_USER));

            ByteArrayOutputStream bos = new ByteArrayOutputStream();
            try (DataOutputStream dos = new DataOutputStream(bos)) {
                snapshotMgr.write(dos);
            }
            try (DataInputStream dis = new DataInputStream(new ByteArrayInputStream(bos.toByteArray()))) {
                env.loadAuthenticationIntegrations(dis, 42L);
            }
            Assertions.assertTrue(pluginManager.awaitPendingClosures(5, TimeUnit.SECONDS));
            Assertions.assertTrue(closedMarkers.contains("master_v1"));

            pluginManager.registerFactory(new BlockingRecordingPluginFactory(
                    initializedMarkers, closedMarkers, "image_v1", imgInitEntered, releaseImgInit));
            AuthenticationIntegrationMeta slowImg =
                    env.getAuthenticationIntegrationMgr().getAuthenticationIntegration("slow_img");

            Future<AuthenticationOutcome> imgInitFuture = executor.submit(() -> {
                try (MockedStatic<Env> workerEnv = Mockito.mockStatic(Env.class)) {
                    workerEnv.when(Env::getCurrentEnv).thenReturn(env);
                    return runtime.authenticate(Collections.singletonList(slowImg), request());
                }
            });
            Assertions.assertTrue(imgInitEntered.await(5, TimeUnit.SECONDS),
                    "Timed out waiting for image-loaded slow_img initialize() to enter");

            EditLog.loadJournal(env, 2L, entity(
                    OperationType.OP_DROP_AUTHENTICATION_INTEGRATION,
                    new DropAuthenticationIntegrationOperationLog("drop_img")));
            releaseImgInit.countDown();
            AuthenticationOutcome imgOutcome = imgInitFuture.get(5, TimeUnit.SECONDS);
            Assertions.assertTrue(imgOutcome.isSuccess());
            Assertions.assertEquals("image_v1", imgOutcome.getPrincipal().orElseThrow().getAuthenticator());
            Assertions.assertEquals(1, Collections.frequency(initializedMarkers, "image_v1"));
            Assertions.assertFalse(closedMarkers.contains("image_v1"));
        } finally {
            releaseSlowInit.countDown();
            releaseImgInit.countDown();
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
        private final List<RecordingPlugin> createdPlugins;

        private RecordingPluginFactory(List<String> initializedMarkers, List<String> closedMarkers) {
            this(initializedMarkers, closedMarkers, null);
        }

        private RecordingPluginFactory(List<String> initializedMarkers, List<String> closedMarkers,
                List<RecordingPlugin> createdPlugins) {
            this.initializedMarkers = initializedMarkers;
            this.closedMarkers = closedMarkers;
            this.createdPlugins = createdPlugins;
        }

        @Override
        public String name() {
            return "recording";
        }

        @Override
        public AuthenticationPlugin create() {
            RecordingPlugin plugin = new RecordingPlugin(initializedMarkers, closedMarkers);
            if (createdPlugins != null) {
                createdPlugins.add(plugin);
            }
            return plugin;
        }
    }

    private static class RecordingPlugin implements AuthenticationPlugin {
        private final List<String> initializedMarkers;
        private final List<String> closedMarkers;
        private final AtomicInteger authCount = new AtomicInteger(0);
        private String marker;
        private boolean failClose;

        private RecordingPlugin(List<String> initializedMarkers, List<String> closedMarkers) {
            this.initializedMarkers = initializedMarkers;
            this.closedMarkers = closedMarkers;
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
            authCount.incrementAndGet();
            return AuthenticationResult.success(BasicPrincipal.builder()
                    .name(request.getUsername())
                    .authenticator(marker)
                    .build());
        }

        private int getAuthCount() {
            return authCount.get();
        }
    }

    private static class BlockingRecordingPluginFactory implements AuthenticationPluginFactory {
        private final List<String> initializedMarkers;
        private final List<String> closedMarkers;
        private final String blockingMarker;
        private final CountDownLatch slowInitEntered;
        private final CountDownLatch releaseSlowInit;
        private final List<RecordingPlugin> createdPlugins;

        private BlockingRecordingPluginFactory(List<String> initializedMarkers, List<String> closedMarkers,
                String blockingMarker, CountDownLatch slowInitEntered, CountDownLatch releaseSlowInit) {
            this(initializedMarkers, closedMarkers, blockingMarker, slowInitEntered, releaseSlowInit, null);
        }

        private BlockingRecordingPluginFactory(List<String> initializedMarkers, List<String> closedMarkers,
                String blockingMarker, CountDownLatch slowInitEntered, CountDownLatch releaseSlowInit,
                List<RecordingPlugin> createdPlugins) {
            this.initializedMarkers = initializedMarkers;
            this.closedMarkers = closedMarkers;
            this.blockingMarker = blockingMarker;
            this.slowInitEntered = slowInitEntered;
            this.releaseSlowInit = releaseSlowInit;
            this.createdPlugins = createdPlugins;
        }

        @Override
        public String name() {
            return "recording-block";
        }

        @Override
        public AuthenticationPlugin create() {
            BlockingRecordingPlugin plugin = new BlockingRecordingPlugin(
                    initializedMarkers, closedMarkers, blockingMarker, slowInitEntered, releaseSlowInit);
            if (createdPlugins != null) {
                createdPlugins.add(plugin);
            }
            return plugin;
        }
    }

    private static class BlockingRecordingPlugin extends RecordingPlugin {
        private final String blockingMarker;
        private final CountDownLatch slowInitEntered;
        private final CountDownLatch releaseSlowInit;

        private BlockingRecordingPlugin(List<String> initializedMarkers, List<String> closedMarkers,
                String blockingMarker, CountDownLatch slowInitEntered, CountDownLatch releaseSlowInit) {
            super(initializedMarkers, closedMarkers);
            this.blockingMarker = blockingMarker;
            this.slowInitEntered = slowInitEntered;
            this.releaseSlowInit = releaseSlowInit;
        }

        @Override
        public void initialize(AuthenticationIntegration integration) {
            String targetMarker = integration.getProperty("marker", "missing");
            if (blockingMarker.equals(targetMarker)) {
                slowInitEntered.countDown();
                try {
                    if (!releaseSlowInit.await(5, TimeUnit.SECONDS)) {
                        throw new AssertionError("Timed out waiting to release slow plugin init");
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError("Interrupted while waiting to release slow plugin init", e);
                }
            }
            super.initialize(integration);
        }

        @Override
        public String name() {
            return "recording-block";
        }
    }

    private static class ControllableRecordingPluginFactory implements AuthenticationPluginFactory {
        private final List<String> initializedMarkers;
        private final List<String> closedMarkers;
        private final CountDownLatch authEntered;
        private final CountDownLatch releaseAuth;
        private final CountDownLatch closeEntered;
        private final CountDownLatch releaseClose;
        private final AtomicBoolean closedDuringAuth;

        private ControllableRecordingPluginFactory(List<String> initializedMarkers, List<String> closedMarkers,
                CountDownLatch authEntered, CountDownLatch releaseAuth, CountDownLatch closeEntered,
                CountDownLatch releaseClose, AtomicBoolean closedDuringAuth) {
            this.initializedMarkers = initializedMarkers;
            this.closedMarkers = closedMarkers;
            this.authEntered = authEntered;
            this.releaseAuth = releaseAuth;
            this.closeEntered = closeEntered;
            this.releaseClose = releaseClose;
            this.closedDuringAuth = closedDuringAuth;
        }

        @Override
        public String name() {
            return "recording-ctrl";
        }

        @Override
        public AuthenticationPlugin create() {
            return new ControllableRecordingPlugin(initializedMarkers, closedMarkers, authEntered, releaseAuth,
                    closeEntered, releaseClose, closedDuringAuth);
        }
    }

    private static class ControllableRecordingPlugin extends RecordingPlugin {
        private final CountDownLatch authEntered;
        private final CountDownLatch releaseAuth;
        private final CountDownLatch closeEntered;
        private final CountDownLatch releaseClose;
        private final AtomicBoolean closedDuringAuth;
        private final AtomicBoolean closed = new AtomicBoolean(false);

        private ControllableRecordingPlugin(List<String> initializedMarkers, List<String> closedMarkers,
                CountDownLatch authEntered, CountDownLatch releaseAuth, CountDownLatch closeEntered,
                CountDownLatch releaseClose, AtomicBoolean closedDuringAuth) {
            super(initializedMarkers, closedMarkers);
            this.authEntered = authEntered;
            this.releaseAuth = releaseAuth;
            this.closeEntered = closeEntered;
            this.releaseClose = releaseClose;
            this.closedDuringAuth = closedDuringAuth;
        }

        @Override
        public AuthenticationResult authenticate(
                AuthenticationRequest request, AuthenticationIntegration integration) {
            if (authEntered != null && releaseAuth != null) {
                authEntered.countDown();
                try {
                    if (!releaseAuth.await(5, TimeUnit.SECONDS)) {
                        throw new AssertionError("Timed out waiting to release authenticate()");
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError("Interrupted during authenticate()", e);
                }
            }
            if (closed.get() && closedDuringAuth != null) {
                closedDuringAuth.set(true);
            }
            return super.authenticate(request, integration);
        }

        @Override
        public void close() {
            if (closeEntered != null && releaseClose != null) {
                closeEntered.countDown();
                try {
                    if (!releaseClose.await(5, TimeUnit.SECONDS)) {
                        throw new AssertionError("Timed out waiting to release close()");
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError("Interrupted during close()", e);
                }
            }
            closed.set(true);
            super.close();
        }

        @Override
        public String name() {
            return "recording-ctrl";
        }
    }
}
