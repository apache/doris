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

package org.apache.doris.system;

import org.apache.doris.catalog.Env;
import org.apache.doris.common.ClientPool;
import org.apache.doris.common.Config;
import org.apache.doris.common.FeConstants;
import org.apache.doris.common.GenericPool;
import org.apache.doris.common.ThreadPoolManager;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.ha.BDBHA;
import org.apache.doris.ha.FrontendNodeType;
import org.apache.doris.persist.HbPackage;
import org.apache.doris.persist.gson.GsonUtils;
import org.apache.doris.rpc.InternalRpcRequestSigner;
import org.apache.doris.system.HeartbeatMgr.FrontendHeartbeatHandler;
import org.apache.doris.system.HeartbeatResponse.HbStatus;
import org.apache.doris.system.SystemInfoService.HostInfo;
import org.apache.doris.thrift.FrontendService;
import org.apache.doris.thrift.HeartbeatService;
import org.apache.doris.thrift.TBackendInfo;
import org.apache.doris.thrift.TFrontendInfo;
import org.apache.doris.thrift.TFrontendPingFrontendResult;
import org.apache.doris.thrift.TFrontendPingFrontendStatusCode;
import org.apache.doris.thrift.THeartbeatResult;
import org.apache.doris.thrift.TMasterInfo;
import org.apache.doris.thrift.TNetworkAddress;
import org.apache.doris.thrift.TStatus;
import org.apache.doris.thrift.TStatusCode;

import com.google.common.collect.ImmutableMap;
import org.apache.thrift.transport.TTransportException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.RejectedExecutionHandler;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

class InternalRpcHeartbeatPublicationTest {
    private final Env env = Mockito.mock(Env.class, Mockito.RETURNS_DEEP_STUBS);
    @SuppressWarnings("unchecked")
    private final GenericPool<FrontendService.Client> frontendPool = Mockito.mock(GenericPool.class);
    @SuppressWarnings("unchecked")
    private final GenericPool<HeartbeatService.Client> backendPool = Mockito.mock(GenericPool.class);
    private final FrontendService.Client frontendClient = Mockito.mock(FrontendService.Client.class);
    private final HeartbeatService.Client backendClient = Mockito.mock(HeartbeatService.Client.class);
    private GenericPool<FrontendService.Client> originalFrontendPool;
    private GenericPool<HeartbeatService.Client> originalBackendPool;
    private MockedStatic<Env> mockedEnv;

    @BeforeEach
    void setUp() throws Exception {
        originalFrontendPool = ClientPool.frontendHeartbeatPool;
        originalBackendPool = ClientPool.backendHeartbeatPool;
        ClientPool.frontendHeartbeatPool = frontendPool;
        ClientPool.backendHeartbeatPool = backendPool;
        mockedEnv = Mockito.mockStatic(Env.class);
        mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
        Mockito.when(env.getHaProtocol()).thenReturn(Mockito.mock(BDBHA.class));
        Mockito.when(env.getSelfNode()).thenReturn(new HostInfo("frontend.example", 9010));
        Mockito.when(env.isReady()).thenReturn(true);
        Mockito.when(env.isMaster()).thenReturn(true);
        Mockito.when(env.withFrontendRpcAuthorityLock(Mockito.any())).thenAnswer(
                invocation -> ((Supplier<?>) invocation.getArgument(0)).get());
        Mockito.when(frontendPool.borrowObject(Mockito.any(TNetworkAddress.class))).thenReturn(frontendClient);
        Mockito.when(backendPool.borrowObject(Mockito.any(TNetworkAddress.class), Mockito.anyString()))
                .thenReturn(backendClient);
    }

    @AfterEach
    void tearDown() {
        ClientPool.frontendHeartbeatPool = originalFrontendPool;
        ClientPool.backendHeartbeatPool = originalBackendPool;
        mockedEnv.close();
    }

    private static Frontend peer(String host, String key) {
        Frontend peer = new Frontend(FrontendNodeType.FOLLOWER, "peer", host, 9011);
        peer.handleHbResponse(new FrontendHbResponse("peer", 9031, 9021, 8071,
                1, 100, "test", 1, List.of(), 1, "").withRpcPublicKey(key), true);
        return peer;
    }

    private static TFrontendPingFrontendResult pingResult(String key) {
        return new TFrontendPingFrontendResult().setStatus(TFrontendPingFrontendStatusCode.OK)
                .setQueryPort(9031).setRpcPort(9021).setArrowFlightSqlPort(8071)
                .setVersion("test").setRpcPublicKey(key).setNodeName("peer").setEditLogPort(9011);
    }

    @Test
    void colocatedPeerPublishesItsOwnKeyFromItsKnownRpcEndpoint() throws Exception {
        Frontend peer = peer("frontend.example", "old key");
        Mockito.when(frontendClient.ping(Mockito.any())).thenReturn(pingResult("peer key"));
        FrontendHbResponse response = (FrontendHbResponse) new FrontendHeartbeatHandler(peer, 7, "token").call();
        Assertions.assertEquals(HbStatus.OK, response.getStatus());
        Assertions.assertEquals("peer key", response.getRpcPublicKey());
        Mockito.verify(frontendPool).borrowObject(new TNetworkAddress("frontend.example", 9021));
        peer.handleHbResponse(response, true);
        Assertions.assertEquals("peer key", peer.getRpcPublicKey());
    }

    @Test
    void replacedIdentityDiscardsDelayedHeartbeatAndSurvivesCheckpointSerialization() throws Exception {
        Frontend member = peer("peer.example", "old key");
        FrontendHeartbeatHandler stale = new FrontendHeartbeatHandler(member, 7, "token");
        member.handleHbResponse(new FrontendHbResponse("peer", 9031, 9022, 8071,
                2, 200, "test", 2, List.of(), 2, "").withRpcPublicKey("new key"), true);
        Mockito.when(frontendClient.ping(Mockito.any())).thenReturn(pingResult("old key").setProcessUUID(1));
        FrontendHbResponse delayed = (FrontendHbResponse) stale.call();
        Assertions.assertFalse(member.handleHbResponse(delayed, false));
        Assertions.assertEquals("new key", member.getRpcPublicKey());
        Frontend checkpoint = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(member), Frontend.class);
        Assertions.assertEquals(9022, checkpoint.getRpcPort());
        Assertions.assertEquals(2, checkpoint.getProcessUUID());
        Assertions.assertEquals("new key", checkpoint.getRpcPublicKey());
    }

    @Test
    void collectsFrontendRepliesWithOneDurableCommitAndSkipsRepeatedDeadPeers() {
        HeartbeatMgr manager = Mockito.mock(HeartbeatMgr.class);
        List<Future<HeartbeatResponse>> replies = new ArrayList<>();
        List<Frontend> members = new ArrayList<>();
        for (int index = 0; index < 3; index++) {
            String name = "member" + index;
            Frontend member = new Frontend(FrontendNodeType.FOLLOWER, name, "frontend.example", 9011 + index);
            Mockito.when(env.getFeByName(name)).thenReturn(member);
            members.add(member);
            replies.add(CompletableFuture.completedFuture(new FrontendHbResponse(name, 9031, 9021 + index, 8071,
                    1, 100, "test", 1, List.of(), 1, "").withRpcPublicKey("current key" + index)
                    .forIdentity(member, member.getRpcIdentityVersion())));
        }
        Frontend dead = new Frontend(FrontendNodeType.OBSERVER, "dead", "frontend.example", 9019);
        Mockito.when(env.getFeByName("dead")).thenReturn(dead);
        FrontendHbResponse failure = new FrontendHbResponse("dead", "unreachable").forIdentity(dead, 0);
        replies.add(CompletableFuture.completedFuture(failure));
        Deencapsulation.invoke(manager, "collectHeartbeatResponses", replies, new HbPackage());
        ArgumentCaptor<HbPackage> committed = ArgumentCaptor.forClass(HbPackage.class);
        Mockito.verify(env.getEditLog()).logHeartbeat(committed.capture());
        Assertions.assertEquals(3, committed.getValue().getHbResults().size());
        for (int index = 0; index < members.size(); index++) {
            Assertions.assertEquals("current key" + index, members.get(index).getRpcPublicKey());
        }
        List<Future<HeartbeatResponse>> repeated = new ArrayList<>();
        repeated.add(CompletableFuture.completedFuture(failure));
        Deencapsulation.invoke(manager, "collectHeartbeatResponses", repeated, new HbPackage());
        Mockito.verify(env.getEditLog(), Mockito.times(1)).logHeartbeat(Mockito.any());
    }

    @Test
    void unreachableColocatedPeerDoesNotPublishTheLocalKey() throws Exception {
        Mockito.when(frontendClient.ping(Mockito.any())).thenThrow(new TTransportException("unavailable"));
        FrontendHbResponse response = (FrontendHbResponse) new FrontendHeartbeatHandler(
                peer("frontend.example", "old key"), 7, "token").call();
        Assertions.assertEquals(HbStatus.BAD, response.getStatus());
        Assertions.assertNull(response.getRpcPublicKey());
        Mockito.verify(frontendPool).invalidateObject(new TNetworkAddress("frontend.example", 9021), frontendClient);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void unresolvedColocatedEndpointCannotBorrowTheLocalSocket(boolean localPort) throws Exception {
        Frontend peer = new Frontend(FrontendNodeType.FOLLOWER, "peer", "frontend.example", 9011);
        if (localPort) {
            peer.handleHbResponse(new FrontendHbResponse("peer", 9031, Config.rpc_port, 8071,
                    1, 100, "test", 1, List.of(), 1, ""), true);
        }
        Mockito.when(frontendClient.ping(Mockito.any())).thenReturn(pingResult("local key"));
        FrontendHbResponse response = (FrontendHbResponse) new FrontendHeartbeatHandler(peer, 7, "token").call();
        Assertions.assertEquals(HbStatus.BAD, response.getStatus());
        Assertions.assertNull(response.getRpcPublicKey());
        Mockito.verifyNoInteractions(frontendPool);
    }

    @Test
    void unknownPeerRpcPortUsesBootstrapPort() throws Exception {
        Frontend peer = new Frontend(FrontendNodeType.FOLLOWER, "peer", "peer.example", 9010);
        Mockito.when(frontendClient.ping(Mockito.any())).thenReturn(pingResult("peer key").setEditLogPort(9010));
        Assertions.assertEquals("peer key", ((FrontendHbResponse)
                new FrontendHeartbeatHandler(peer, 7, "token").call()).getRpcPublicKey());
        Mockito.verify(frontendPool).borrowObject(new TNetworkAddress("peer.example", Config.rpc_port));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void replayedRemoteRpcPortCanBeRediscoveredAfterConfigurationRestart(boolean failureOnBorrow) throws Exception {
        int previousPort = Config.rpc_port;
        try {
            Config.rpc_port = 9022;
            Frontend peer = new Frontend(FrontendNodeType.FOLLOWER, "peer", "peer.example", 9010);
            Mockito.when(env.getFrontends(null)).thenReturn(List.of(peer));
            HbPackage journal = new HbPackage();
            journal.addHbResponse(new FrontendHbResponse("peer", 9031, 9021, 8071,
                    10, 100, "test", 1, List.of(), 1, "").withRpcPublicKey("persisted key"));
            HbPackage replayed = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(journal), HbPackage.class);
            peer.handleHbResponse((FrontendHbResponse) replayed.getHbResults().get(0), true);
            Assertions.assertEquals(9021, peer.getRpcPort());
            TNetworkAddress stale = new TNetworkAddress("peer.example", 9021);
            TNetworkAddress current = new TNetworkAddress("peer.example", 9022);
            FrontendService.Client currentClient = Mockito.mock(FrontendService.Client.class);
            Mockito.when(frontendPool.borrowObject(current)).thenReturn(currentClient);
            Mockito.when(currentClient.ping(Mockito.any())).thenReturn(pingResult("current key").setRpcPort(9022).setEditLogPort(9010));
            if (failureOnBorrow) {
                Mockito.when(frontendPool.borrowObject(stale)).thenThrow(new TTransportException("closed port"));
            } else {
                Mockito.when(frontendClient.ping(Mockito.any())).thenThrow(new TTransportException("closed socket"));
            }
            FrontendHbResponse response = (FrontendHbResponse) new FrontendHeartbeatHandler(peer, 7, "token").call();
            Assertions.assertEquals(HbStatus.OK, response.getStatus());
            Assertions.assertEquals("current key", response.getRpcPublicKey());
            peer.handleHbResponse(response, true);
            Assertions.assertEquals(9022, peer.getRpcPort());
            Assertions.assertEquals(HbStatus.OK, new FrontendHeartbeatHandler(peer, 7, "token").call().getStatus());
            Mockito.verify(frontendPool, Mockito.times(1)).borrowObject(stale);
            Mockito.verify(frontendPool, Mockito.times(2)).borrowObject(current);
            Mockito.verify(frontendPool).invalidateObject(stale, failureOnBorrow ? null : frontendClient);
        } finally {
            Config.rpc_port = previousPort;
        }
    }

    @Test
    void unavailableRemoteEndpointsFailAfterOneDiscoveryAttempt() throws Exception {
        int previousPort = Config.rpc_port;
        try {
            Config.rpc_port = 9022;
            Mockito.when(frontendPool.borrowObject(Mockito.any(TNetworkAddress.class)))
                    .thenThrow(new TTransportException("closed port"));
            Frontend peer = peer("peer.example", "old key");
            Mockito.when(env.getFrontends(null)).thenReturn(List.of(peer));
            FrontendHbResponse response = (FrontendHbResponse) new FrontendHeartbeatHandler(
                    peer, 7, "token").call();
            Assertions.assertEquals(HbStatus.BAD, response.getStatus());
            Assertions.assertNull(response.getRpcPublicKey());
            Mockito.verify(frontendPool).borrowObject(new TNetworkAddress("peer.example", 9021));
            Mockito.verify(frontendPool).borrowObject(new TNetworkAddress("peer.example", 9022));
            Mockito.verify(frontendPool, Mockito.times(2)).borrowObject(Mockito.any(TNetworkAddress.class));
            Mockito.verify(frontendPool).invalidateObject(new TNetworkAddress("peer.example", 9021), null);
            Mockito.verify(frontendPool).invalidateObject(new TNetworkAddress("peer.example", 9022), null);
        } finally {
            Config.rpc_port = previousPort;
        }
    }

    @Test
    void multipleRemoteMembershipsCannotRediscoverEachOtherAsOnePeer() throws Exception {
        Frontend peer = peer("shared.example", "peer key");
        Frontend other = new Frontend(FrontendNodeType.FOLLOWER, "other", "shared.example", 9012);
        other.handleHbResponse(new FrontendHbResponse("other", 9032, Config.rpc_port, 8072,
                1, 100, "test", 1, List.of(), 1, "").withRpcPublicKey("other key"), true);
        Mockito.when(env.getFrontends(null)).thenReturn(List.of(peer, other));
        FrontendService.Client otherClient = Mockito.mock(FrontendService.Client.class);
        Mockito.when(frontendPool.borrowObject(new TNetworkAddress("shared.example", Config.rpc_port)))
                .thenReturn(otherClient);
        Mockito.when(otherClient.ping(Mockito.any())).thenReturn(pingResult("other key").setRpcPort(Config.rpc_port));
        Mockito.when(frontendClient.ping(Mockito.any())).thenThrow(new TTransportException("closed socket"));
        FrontendHbResponse response = (FrontendHbResponse) new FrontendHeartbeatHandler(peer, 7, "token").call();
        Assertions.assertEquals(HbStatus.BAD, response.getStatus());
        Assertions.assertNull(response.getRpcPublicKey());
        // The configured endpoint could belong to the other FE on that remote host.
        Mockito.verify(frontendPool, Mockito.times(1)).borrowObject(Mockito.any(TNetworkAddress.class));
    }

    @Test
    void rejectedRemotePingDoesNotTryAnotherEndpoint() throws Exception {
        Mockito.when(frontendClient.ping(Mockito.any())).thenReturn(new TFrontendPingFrontendResult()
                .setStatus(TFrontendPingFrontendStatusCode.FAILED).setMsg("wrong cluster"));
        FrontendHbResponse response = (FrontendHbResponse) new FrontendHeartbeatHandler(
                peer("peer.example", "old key"), 7, "token").call();
        Assertions.assertEquals(HbStatus.BAD, response.getStatus());
        Mockito.verify(frontendPool, Mockito.times(1)).borrowObject(Mockito.any(TNetworkAddress.class));
    }

    @Test
    void fullLocalIdentityStillUsesLocalSignerWithoutRpc() {
        Frontend local = new Frontend(FrontendNodeType.FOLLOWER, "local", "frontend.example", 9010);
        InternalRpcRequestSigner signer = Mockito.mock(InternalRpcRequestSigner.class);
        try (MockedStatic<InternalRpcRequestSigner> signers = Mockito.mockStatic(InternalRpcRequestSigner.class)) {
            signers.when(InternalRpcRequestSigner::getInstance).thenReturn(signer);
            Mockito.when(signer.getPublicKey()).thenReturn("local key");
            Assertions.assertEquals("local key", ((FrontendHbResponse)
                    new FrontendHeartbeatHandler(local, 7, "token").call()).getRpcPublicKey());
            Mockito.verifyNoInteractions(frontendPool);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void lateFrontendPublicationProducesANewerAuthoritySnapshot(boolean previouslyKnown) throws Exception {
        exerciseRecoveryRound(previouslyKnown);
    }

    @Test
    void saturatedSingleThreadPoolStillPingsEveryFrontendEachRound() throws Exception {
        ThreadPoolExecutor frontendExecutor = new ThreadPoolExecutor(1, 1, 0, TimeUnit.MILLISECONDS,
                new ArrayBlockingQueue<>(1), new ThreadPoolExecutor.AbortPolicy());
        try {
            for (int round = 0; round < 2; round++) {
                List<FutureTask<HeartbeatResponse>> deferred = new ArrayList<>();
                AtomicInteger pings = new AtomicInteger();
                for (int peer = 0; peer < 3; peer++) {
                    deferred.add(new FutureTask<>(() -> {
                        pings.incrementAndGet();
                        return null;
                    }));
                }
                HeartbeatMgr.dispatchDeferredFrontendHeartbeats(frontendExecutor, deferred);
                for (FutureTask<HeartbeatResponse> response : deferred) {
                    response.get(5, TimeUnit.SECONDS);
                }
                Assertions.assertEquals(3, pings.get(), "Every peer must receive a real ping each round");
            }
        } finally {
            frontendExecutor.shutdownNow();
            Assertions.assertTrue(frontendExecutor.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void saturatedFrontendAdmissionPreservesParallelSlowPings() throws Exception {
        CountDownLatch admissionRejected = new CountDownLatch(1);
        ThreadPoolExecutor frontendExecutor = new ThreadPoolExecutor(2, 2, 0, TimeUnit.MILLISECONDS,
                new ArrayBlockingQueue<>(1), new ThreadPoolExecutor.AbortPolicy()) {
            @Override
            public void execute(Runnable command) {
                try {
                    super.execute(command);
                } catch (RejectedExecutionException e) {
                    admissionRejected.countDown();
                    throw e;
                }
            }
        };
        var dispatcher = java.util.concurrent.Executors.newSingleThreadExecutor();
        CountDownLatch prefixStarted = new CountDownLatch(2);
        CountDownLatch releasePrefix = new CountDownLatch(1);
        CountDownLatch slowStarted = new CountDownLatch(2);
        CountDownLatch releaseSlow = new CountDownLatch(1);
        try {
            for (int i = 0; i < 2; i++) {
                frontendExecutor.execute(() -> {
                    prefixStarted.countDown();
                    try {
                        releasePrefix.await();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                });
            }
            Assertions.assertTrue(prefixStarted.await(5, TimeUnit.SECONDS));
            frontendExecutor.execute(() -> { });
            List<FutureTask<HeartbeatResponse>> deferred = new ArrayList<>();
            for (int i = 0; i < 2; i++) {
                deferred.add(new FutureTask<>(() -> {
                    slowStarted.countDown();
                    releaseSlow.await();
                    return null;
                }));
            }
            Future<?> admitted = dispatcher.submit(() ->
                    HeartbeatMgr.dispatchDeferredFrontendHeartbeats(frontendExecutor, deferred));
            Assertions.assertTrue(admissionRejected.await(5, TimeUnit.SECONDS));
            releasePrefix.countDown();
            // Inline fallback starts the first slow ping on the dispatcher and prevents admitting the second.
            Assertions.assertTrue(slowStarted.await(5, TimeUnit.SECONDS),
                    "Both slow FEs must run concurrently once the prefix releases the FE workers");
            releaseSlow.countDown();
            admitted.get(5, TimeUnit.SECONDS);
            for (FutureTask<HeartbeatResponse> response : deferred) {
                response.get(5, TimeUnit.SECONDS);
            }
        } finally {
            releasePrefix.countDown();
            releaseSlow.countDown();
            dispatcher.shutdownNow();
            frontendExecutor.shutdownNow();
            Assertions.assertTrue(dispatcher.awaitTermination(5, TimeUnit.SECONDS));
            Assertions.assertTrue(frontendExecutor.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @SuppressWarnings("unchecked")
    private void exerciseRecoveryRound(boolean previouslyKnown) throws Exception {
        Frontend peer = peer("peer.example", previouslyKnown ? "old key" : null);
        var frontends = new ConcurrentHashMap<String, Frontend>();
        frontends.put(peer.getNodeName(), peer);
        Deencapsulation.setField(env, "frontends", frontends);
        Mockito.when(env.getFrontendInfos()).thenCallRealMethod();
        Mockito.when(env.getFrontends(null)).thenReturn(List.of(peer));
        Mockito.when(env.getFeByName(peer.getNodeName())).thenReturn(peer);
        Mockito.when(env.getTokenManager().acquireToken()).thenReturn("test token");
        Mockito.when(env.getBrokerMgr().getBrokerListMap()).thenReturn(Map.of());
        Mockito.when(frontendClient.ping(Mockito.any())).thenReturn(pingResult("current key"));
        Backend backend = new Backend(1L, "backend.example", 9050);
        Backend second = new Backend(2L, "second-backend.example", 9050);
        SystemInfoService nodes = Mockito.mock(SystemInfoService.class);
        Mockito.when(nodes.getAllBackendsByAllCluster()).thenReturn(ImmutableMap.of(1L, backend, 2L, second));
        Mockito.when(nodes.getBackend(1L)).thenReturn(backend);
        Mockito.when(nodes.getBackend(2L)).thenReturn(second);
        List<TMasterInfo> requests = new ArrayList<>();
        List<TMasterInfo> envelopes = new ArrayList<>();
        List<List<TFrontendInfo>> memberships = new ArrayList<>();
        Mockito.when(backendClient.heartbeat(Mockito.any())).thenAnswer(invocation -> {
            TMasterInfo sent = invocation.getArgument(0);
            envelopes.add(sent);
            memberships.add(sent.getFrontendInfos());
            requests.add(sent.deepCopy());
            return new THeartbeatResult(new TStatus(TStatusCode.OK), new TBackendInfo()
                    .setBePort(9060).setHttpPort(8040).setBrpcPort(8060).setBeStartTime(1));
        });
        ThreadPoolExecutor executor = Mockito.mock(ThreadPoolExecutor.class);
        ThreadPoolExecutor frontendExecutor = Mockito.mock(ThreadPoolExecutor.class);
        Mockito.doAnswer(invocation -> {
            Assertions.assertEquals(2, requests.size(), "Worker dispatch must precede any frontend admission");
            ((Runnable) invocation.getArgument(0)).run();
            return null;
        }).when(frontendExecutor).execute(Mockito.any(Runnable.class));
        Mockito.when(executor.submit(Mockito.any(Callable.class))).thenAnswer(invocation ->
                CompletableFuture.completedFuture(((Callable<?>) invocation.getArgument(0)).call()));
        Field masterField = HeartbeatMgr.class.getDeclaredField("masterInfo");
        masterField.setAccessible(true);
        AtomicReference<TMasterInfo> master = (AtomicReference<TMasterInfo>) masterField.get(null);
        TMasterInfo previousMaster = master.get();
        boolean previousUnitTest = FeConstants.runningUnitTest;
        boolean previousFqdn = Config.enable_fqdn_mode;
        try (MockedStatic<ThreadPoolManager> pools = Mockito.mockStatic(ThreadPoolManager.class)) {
            pools.when(() -> ThreadPoolManager.newDaemonFixedThreadPool(
                    Mockito.anyInt(), Mockito.anyInt(), Mockito.anyString(), Mockito.anyBoolean()))
                    .thenReturn(executor);
            pools.when(() -> ThreadPoolManager.newDaemonFixedThreadPool(Mockito.anyInt(), Mockito.anyInt(),
                    Mockito.eq("frontend-heartbeat-pool"), Mockito.anyBoolean(),
                    Mockito.any(RejectedExecutionHandler.class))).thenReturn(frontendExecutor);
            FeConstants.runningUnitTest = false;
            Config.enable_fqdn_mode = false;
            master.set(new TMasterInfo(new TNetworkAddress("frontend.example", 9020), 7, 1).setToken("token"));
            HeartbeatMgr mgr = new HeartbeatMgr(nodes, false);
            Deencapsulation.setField(mgr, "lastChangelogTtlRefreshMs", System.currentTimeMillis());
            mgr.runAfterCatalogReady();
            Assertions.assertTrue(backend.isAlive());
            Assertions.assertTrue(second.isAlive());
            Assertions.assertSame(memberships.get(0), memberships.get(1),
                    "The same immutable authority must be shared across worker envelopes");
            Assertions.assertNotSame(envelopes.get(0), envelopes.get(1));
            Assertions.assertEquals(java.util.Set.of(1L, 2L), requests.stream()
                    .map(TMasterInfo::getBackendId).collect(java.util.stream.Collectors.toSet()));
            Assertions.assertEquals("current key", peer.getRpcPublicKey());
            Assertions.assertEquals(previouslyKnown ? "old key" : null,
                    requests.get(0).getFrontendInfos().get(0).getRpcPublicKey());
            Assertions.assertEquals(HbStatus.OK, mgr.publishRpcAuthority(backend).getStatus());
            TMasterInfo current = requests.get(2);
            Assertions.assertEquals("current key", current.getFrontendInfos().get(0).getRpcPublicKey());
            Assertions.assertTrue(current.getRpcAuthorityVersion() > requests.get(0).getRpcAuthorityVersion());
            ArgumentCaptor<HbPackage> journal = ArgumentCaptor.forClass(HbPackage.class);
            Mockito.verify(env.getEditLog(), Mockito.times(2)).logHeartbeat(journal.capture());
            Assertions.assertInstanceOf(FrontendHbResponse.class, journal.getAllValues().get(0).getHbResults().get(0));
            Assertions.assertInstanceOf(BackendHbResponse.class, journal.getAllValues().get(1).getHbResults().get(0));
        } finally {
            master.set(previousMaster);
            FeConstants.runningUnitTest = previousUnitTest;
            Config.enable_fqdn_mode = previousFqdn;
        }
    }
}
