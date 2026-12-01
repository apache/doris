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
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.atomic.AtomicReference;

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
        Mockito.when(env.getSelfNode()).thenReturn(new HostInfo("frontend.example", 9010));
        Mockito.when(env.isReady()).thenReturn(true);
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
                .setVersion("test").setRpcPublicKey(key);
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
        Mockito.when(frontendClient.ping(Mockito.any())).thenReturn(pingResult("peer key"));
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
            Mockito.when(currentClient.ping(Mockito.any())).thenReturn(pingResult("current key").setRpcPort(9022));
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
    @SuppressWarnings("unchecked")
    void recoveringBackendReceivesCurrentPeerKeyBeforeBecomingAvailable(boolean previouslyKnown) throws Exception {
        Frontend peer = peer("peer.example", previouslyKnown ? "old key" : null);
        // Exercise the actual snapshot builder and response handlers instead of supplying a key list.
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
        Assertions.assertFalse(backend.isAlive());
        SystemInfoService nodes = Mockito.mock(SystemInfoService.class);
        Mockito.when(nodes.getAllBackendsByAllCluster()).thenReturn(ImmutableMap.of(1L, backend));
        Mockito.when(nodes.getBackend(1L)).thenReturn(backend);
        List<TMasterInfo> requests = new ArrayList<>();
        Mockito.when(backendClient.heartbeat(Mockito.any())).thenAnswer(invocation -> {
            Assertions.assertFalse(backend.isAlive(), "Publication must precede scheduling eligibility");
            requests.add(((TMasterInfo) invocation.getArgument(0)).deepCopy());
            return new THeartbeatResult(new TStatus(TStatusCode.OK), new TBackendInfo()
                    .setBePort(9060).setHttpPort(8040).setBrpcPort(8060).setBeStartTime(1));
        });
        ThreadPoolExecutor executor = Mockito.mock(ThreadPoolExecutor.class);
        Mockito.when(executor.submit(Mockito.any(Callable.class))).thenAnswer(invocation ->
                CompletableFuture.completedFuture(((Callable<?>) invocation.getArgument(0)).call()));
        Field masterField = HeartbeatMgr.class.getDeclaredField("masterInfo");
        masterField.setAccessible(true);
        AtomicReference<TMasterInfo> master = (AtomicReference<TMasterInfo>) masterField.get(null);
        TMasterInfo previousMaster = master.get();
        boolean previousUnitTest = FeConstants.runningUnitTest;
        boolean previousFqdn = Config.enable_fqdn_mode;
        try (MockedStatic<Config> config = Mockito.mockStatic(Config.class);
                MockedStatic<ThreadPoolManager> pools = Mockito.mockStatic(ThreadPoolManager.class)) {
            config.when(Config::isCloudMode).thenReturn(false);
            pools.when(() -> ThreadPoolManager.newDaemonFixedThreadPool(
                    Mockito.anyInt(), Mockito.anyInt(), Mockito.anyString(), Mockito.anyBoolean()))
                    .thenReturn(executor);
            FeConstants.runningUnitTest = false;
            Config.enable_fqdn_mode = false;
            master.set(new TMasterInfo(new TNetworkAddress("frontend.example", 9020), 7, 1).setToken("token"));
            HeartbeatMgr mgr = new HeartbeatMgr(nodes, false);
            Deencapsulation.setField(mgr, "lastChangelogTtlRefreshMs", System.currentTimeMillis());
            mgr.runAfterCatalogReady();
            Assertions.assertTrue(backend.isAlive());
            Assertions.assertEquals("current key", peer.getRpcPublicKey());
            Assertions.assertEquals(1, requests.size());
            Assertions.assertEquals("current key", requests.get(0).getFrontendInfos().get(0).getRpcPublicKey(),
                    "The first successful recovery heartbeat must carry the newly learned authority");
            ArgumentCaptor<HbPackage> journal = ArgumentCaptor.forClass(HbPackage.class);
            Mockito.verify(env.getEditLog()).logHeartbeat(journal.capture());
            Assertions.assertEquals(2, journal.getValue().getHbResults().size());
            FrontendHbResponse published = (FrontendHbResponse) journal.getValue().getHbResults().get(0);
            Assertions.assertEquals("current key", published.getRpcPublicKey());
            Assertions.assertInstanceOf(BackendHbResponse.class, journal.getValue().getHbResults().get(1));
        } finally {
            master.set(previousMaster);
            FeConstants.runningUnitTest = previousUnitTest;
            Config.enable_fqdn_mode = previousFqdn;
        }
    }
}
