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

package org.apache.doris.rpc;

import org.apache.doris.catalog.Env;
import org.apache.doris.common.Config;
import org.apache.doris.ha.FrontendNodeType;
import org.apache.doris.persist.HbPackage;
import org.apache.doris.persist.gson.GsonUtils;
import org.apache.doris.system.Backend;
import org.apache.doris.system.Frontend;
import org.apache.doris.system.FrontendHbResponse;

import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.SettableFuture;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.io.IOException;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

class FrontendRpcKeyRegistrationTest {
    @ParameterizedTest
    @ValueSource(ints = {10, 180, Integer.MAX_VALUE})
    void startupDeadlineAllowsConfiguredHeartbeatRounds(int intervalSeconds) throws Exception {
        int previous = Config.heartbeat_interval_second;
        Config.heartbeat_interval_second = intervalSeconds;
        Env env = Mockito.mock(Env.class);
        InternalRpcRequestSigner signer = Mockito.mock(InternalRpcRequestSigner.class);
        try (MockedStatic<Env> envs = Mockito.mockStatic(Env.class);
                MockedStatic<InternalRpcRequestSigner> signers = Mockito.mockStatic(InternalRpcRequestSigner.class);
                MockedStatic<FrontendRpcKeyRegistration> registration = Mockito.mockStatic(
                        FrontendRpcKeyRegistration.class)) {
            registration.when(FrontendRpcKeyRegistration::awaitPublication).thenCallRealMethod();
            envs.when(Env::getCurrentEnv).thenReturn(env);
            signers.when(InternalRpcRequestSigner::getInstance).thenReturn(signer);
            registration.when(() -> FrontendRpcKeyRegistration.awaitPublication(Mockito.any(), Mockito.any(),
                    Mockito.any(), Mockito.anyLong())).thenAnswer(invocation -> {
                        long timeoutMs = invocation.getArgument(3);
                        Assertions.assertTrue(timeoutMs >= (long) intervalSeconds * 2000 + 120_000,
                                "Startup must allow publication and worker recovery across heartbeat rounds");
                        return null;
                    });
            FrontendRpcKeyRegistration.awaitPublication();
        } finally {
            Config.heartbeat_interval_second = previous;
        }
    }

    private static Backend worker() {
        Backend backend = Mockito.mock(Backend.class);
        Mockito.when(backend.getBrpcPort()).thenReturn(8060);
        return backend;
    }

    @Test
    void anUninitializedDeadBackendHasNoEndpointToProbe() throws Exception {
        Backend backend = Mockito.mock(Backend.class);
        FrontendRpcKeyRegistration.awaitPublication(() -> List.of(backend),
                ignored -> {
                    throw new AssertionError("An uninitialized endpoint must not be contacted");
                }, () -> true, 0);
    }

    @Test
    void probesAreIssuedTogetherAndCancelledAtTheDeadline() {
        Backend first = worker();
        Backend second = worker();
        Mockito.when(first.isAlive()).thenReturn(true);
        Mockito.when(second.isAlive()).thenReturn(true);
        SettableFuture<Boolean> a = SettableFuture.create();
        SettableFuture<Boolean> b = SettableFuture.create();
        AtomicInteger probes = new AtomicInteger();
        Assertions.assertThrows(IOException.class, () -> FrontendRpcKeyRegistration.awaitPublication(
                () -> List.of(first, second), backend -> {
                    probes.incrementAndGet();
                    return backend == first ? a : b;
                }, () -> false, 30));
        Assertions.assertEquals(2, probes.get());
        Assertions.assertTrue(a.isCancelled());
        Assertions.assertTrue(b.isCancelled());
    }

    @Test
    void waitsUntilAReachableWorkerRegistersTheKey() throws Exception {
        Backend backend = worker();
        AtomicInteger probes = new AtomicInteger();
        FrontendRpcKeyRegistration.awaitPublication(() -> List.of(backend),
                ignored -> Futures.immediateFuture(probes.incrementAndGet() >= 2), () -> true, 1000);
        Assertions.assertEquals(2, probes.get());
    }

    @Test
    void unregisteredWorkersCannotOpenQueryListeners() {
        Backend backend = worker();
        Assertions.assertThrows(IOException.class, () -> FrontendRpcKeyRegistration.awaitPublication(
                () -> List.of(backend), ignored -> Futures.immediateFuture(false), () -> true, 0));
    }

    @Test
    void unreachableBrpcDoesNotPreventHeartbeatAcknowledgedStartup() throws Exception {
        Backend backend = worker();
        Mockito.when(backend.isAlive()).thenReturn(true);
        FrontendRpcKeyRegistration.awaitPublication(() -> List.of(backend),
                ignored -> Futures.immediateFuture(null), () -> true, 0);
    }

    @Test
    void unreachableAliveWorkerDoesNotBypassPublicationOrExplicitRejection() {
        Backend unreachable = worker();
        Mockito.when(unreachable.isAlive()).thenReturn(true);
        Assertions.assertThrows(IOException.class, () -> FrontendRpcKeyRegistration.awaitPublication(
                () -> List.of(unreachable), ignored -> Futures.immediateFuture(null), () -> false, 0));
        Backend unregistered = worker();
        Assertions.assertThrows(IOException.class, () -> FrontendRpcKeyRegistration.awaitPublication(
                () -> List.of(unreachable, unregistered),
                backend -> Futures.immediateFuture(backend == unreachable ? null : false), () -> true, 0));
    }

    @Test
    void unreachableDeadWorkersDoNotPreventRecovery() throws Exception {
        Backend backend = worker();
        FrontendRpcKeyRegistration.awaitPublication(() -> List.of(backend),
                ignored -> Futures.immediateFuture(null), () -> true, 0);
    }

    @Test
    void unacknowledgedStartupCannotStartWithOnlyDeadWorkers() {
        Assertions.assertThrows(IOException.class, () -> FrontendRpcKeyRegistration.awaitPublication(
                () -> List.of(worker()), ignored -> Futures.immediateFuture(null), () -> false, 0));
    }

    @Test
    void emptyClustersStillWaitForTheJournalAcknowledgment() throws Exception {
        AtomicInteger heartbeats = new AtomicInteger();
        FrontendRpcKeyRegistration.awaitPublication(List::of, ignored -> Futures.immediateFuture(true),
                () -> heartbeats.incrementAndGet() >= 2, 1000);
        Assertions.assertEquals(2, heartbeats.get());
    }

    private static FrontendHbResponse replayed(FrontendHbResponse response) {
        HbPackage heartbeats = new HbPackage();
        heartbeats.addHbResponse(response);
        HbPackage restored = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(heartbeats), HbPackage.class);
        return (FrontendHbResponse) restored.getHbResults().get(0);
    }

    @Test
    void acknowledgmentMustSurviveJournalReplayAndReachStartupProgress() {
        Env env = Mockito.mock(Env.class);
        try (MockedStatic<Env> envs = Mockito.mockStatic(Env.class)) {
            envs.when(Env::getCurrentEnv).thenReturn(env);
            Mockito.when(env.getNodeName()).thenReturn("local");
            Assertions.assertFalse(FrontendRpcKeyRegistration.isHeartbeatPublished(123));
            Frontend local = new Frontend(FrontendNodeType.FOLLOWER, "local", "frontend.example", 9010);
            Mockito.when(env.getFeByName("local")).thenReturn(local);
            Assertions.assertFalse(FrontendRpcKeyRegistration.isHeartbeatPublished(1));
            Assertions.assertFalse(FrontendRpcKeyRegistration.isHeartbeatPublished(123));
            local.handleHbResponse(replayed(new FrontendHbResponse("local", 9030, 9020, 8070,
                    122, 100, "test", 1, List.of(), 122, "")), true);
            Assertions.assertFalse(FrontendRpcKeyRegistration.isHeartbeatPublished(123));
            // Replay must retain the acknowledgment even though process UUID is not journaled.
            local.handleHbResponse(replayed(new FrontendHbResponse("local", 9030, 9020, 8070,
                    123, 101, "test", 1, List.of(), 123, "")), true);
            Assertions.assertTrue(FrontendRpcKeyRegistration.isHeartbeatPublished(123));
        }
    }

    @Test
    void legacyOrRegisteredWorkersAndEmptyClustersCanStart() throws Exception {
        Backend backend = worker();
        FrontendRpcKeyRegistration.awaitPublication(() -> List.of(backend),
                ignored -> Futures.immediateFuture(true), () -> true, 0);
        FrontendRpcKeyRegistration.awaitPublication(List::of,
                ignored -> Futures.immediateFuture(false), () -> true, 0);
    }
}
