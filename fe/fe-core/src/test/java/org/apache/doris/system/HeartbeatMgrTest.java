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
import org.apache.doris.catalog.FsBroker;
import org.apache.doris.cloud.proto.Cloud.ClusterStatus;
import org.apache.doris.common.ClientPool;
import org.apache.doris.common.Config;
import org.apache.doris.common.DNSCache;
import org.apache.doris.common.GenericPool;
import org.apache.doris.common.ThreadPoolManager;
import org.apache.doris.ha.FrontendNodeType;
import org.apache.doris.rpc.BackendServiceProxy;
import org.apache.doris.system.HeartbeatMgr.BrokerHeartbeatHandler;
import org.apache.doris.system.HeartbeatMgr.FrontendHeartbeatHandler;
import org.apache.doris.system.HeartbeatResponse.HbStatus;
import org.apache.doris.system.SystemInfoService.HostInfo;
import org.apache.doris.thrift.BackendService;
import org.apache.doris.thrift.FrontendService;
import org.apache.doris.thrift.TBrokerOperationStatus;
import org.apache.doris.thrift.TBrokerOperationStatusCode;
import org.apache.doris.thrift.TBrokerPingBrokerRequest;
import org.apache.doris.thrift.TFrontendPingFrontendRequest;
import org.apache.doris.thrift.TFrontendPingFrontendResult;
import org.apache.doris.thrift.TFrontendPingFrontendStatusCode;
import org.apache.doris.thrift.TMasterInfo;
import org.apache.doris.thrift.TNetworkAddress;
import org.apache.doris.thrift.TPaloBrokerService;

import mockit.Delegate;
import mockit.Expectations;
import mockit.Mock;
import mockit.MockUp;
import mockit.Mocked;
import org.apache.thrift.TException;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

public class HeartbeatMgrTest {

    @Mocked
    private Env env;

    @Before
    public void setUp() {
        new Expectations() {
            {
                env.getSelfNode();
                minTimes = 0;
                result = new HostInfo("192.168.1.3", 9010); // not self

                env.isReady();
                minTimes = 0;
                result = true;

                Env.getCurrentEnv();
                minTimes = 0;
                result = env;
            }
        };

    }

    @Test
    public void testFrontendHbHandler(@Mocked FrontendService.Client client) throws TException {
        new MockUp<GenericPool<FrontendService.Client>>() {
            @Mock
            public FrontendService.Client borrowObject(TNetworkAddress address) throws Exception {
                return client;
            }

            @Mock
            public void returnObject(TNetworkAddress address, FrontendService.Client object) {
                return;
            }

            @Mock
            public void invalidateObject(TNetworkAddress address, FrontendService.Client object) {
                return;
            }
        };

        TFrontendPingFrontendRequest normalRequest = new TFrontendPingFrontendRequest(12345, "abcd");
        TFrontendPingFrontendResult normalResult = new TFrontendPingFrontendResult();
        normalResult.setStatus(TFrontendPingFrontendStatusCode.OK);
        normalResult.setMsg("success");
        normalResult.setReplayedJournalId(191224);
        normalResult.setQueryPort(9131);
        normalResult.setRpcPort(9121);
        normalResult.setArrowFlightSqlPort(9141);
        normalResult.setVersion("test");

        TFrontendPingFrontendRequest badRequest = new TFrontendPingFrontendRequest(12345, "abcde");
        TFrontendPingFrontendResult badResult = new TFrontendPingFrontendResult();
        badResult.setStatus(TFrontendPingFrontendStatusCode.FAILED);
        badResult.setMsg("not ready");

        new Expectations() {
            {
                client.ping(normalRequest);
                minTimes = 0;
                result = normalResult;

                client.ping(badRequest);
                minTimes = 0;
                result = badResult;
            }
        };

        Frontend fe = new Frontend(FrontendNodeType.FOLLOWER, "test", "192.168.1.1", 9010);
        FrontendHeartbeatHandler handler = new FrontendHeartbeatHandler(fe, 12345, "abcd");
        HeartbeatResponse response = handler.call();

        Assert.assertTrue(response instanceof FrontendHbResponse);
        FrontendHbResponse hbResponse = (FrontendHbResponse) response;
        Assert.assertEquals(191224, hbResponse.getReplayedJournalId());
        Assert.assertEquals(9131, hbResponse.getQueryPort());
        Assert.assertEquals(9121, hbResponse.getRpcPort());
        Assert.assertEquals(9141, hbResponse.getArrowFlightSqlPort());
        Assert.assertEquals(HbStatus.OK, hbResponse.getStatus());
        Assert.assertEquals("test", hbResponse.getVersion());

        Frontend fe2 = new Frontend(FrontendNodeType.FOLLOWER, "test2", "192.168.1.2", 9010);
        handler = new FrontendHeartbeatHandler(fe2, 12345, "abcde");
        response = handler.call();

        Assert.assertTrue(response instanceof FrontendHbResponse);
        hbResponse = (FrontendHbResponse) response;
        Assert.assertEquals(0, hbResponse.getReplayedJournalId());
        Assert.assertEquals(0, hbResponse.getQueryPort());
        Assert.assertEquals(0, hbResponse.getRpcPort());
        Assert.assertEquals(0, hbResponse.getArrowFlightSqlPort());
        Assert.assertEquals(HbStatus.BAD, hbResponse.getStatus());
        Assert.assertEquals("not ready", hbResponse.getMsg());
    }

    @Test
    public void testBrokerHbHandler(@Mocked TPaloBrokerService.Client client) throws Exception {
        TBrokerOperationStatus status = new TBrokerOperationStatus();
        status.setStatusCode(TBrokerOperationStatusCode.OK);

        new MockUp<GenericPool<TPaloBrokerService.Client>>() {
            @Mock
            public TPaloBrokerService.Client borrowObject(TNetworkAddress address) throws Exception {
                return client;
            }

            @Mock
            public void returnObject(TNetworkAddress address, TPaloBrokerService.Client object) {
                return;
            }

            @Mock
            public void invalidateObject(TNetworkAddress address, TPaloBrokerService.Client object) {
                return;
            }
        };

        new Expectations() {
            {
                client.ping((TBrokerPingBrokerRequest) any);
                minTimes = 0;
                result = status;
            }
        };

        FsBroker broker = new FsBroker("192.168.1.1", 8111);
        BrokerHeartbeatHandler handler = new BrokerHeartbeatHandler("hdfs", broker, "abc");
        HeartbeatResponse response = handler.call();

        Assert.assertTrue(response instanceof BrokerHbResponse);
        BrokerHbResponse hbResponse = (BrokerHbResponse) response;
        Assert.assertEquals(HbStatus.OK, hbResponse.getStatus());
    }

    @Test
    public void testNonNormalCloudClusterAbortWindow() throws Exception {
        SystemInfoService nodeMgr = Mockito.mock(SystemInfoService.class);
        Backend backend = Mockito.mock(Backend.class);
        Mockito.when(nodeMgr.getBackend(1L)).thenReturn(backend);
        Mockito.when(backend.getHost()).thenReturn("127.0.0.1");
        ThreadPoolExecutor executor = Mockito.mock(ThreadPoolExecutor.class);
        BackendHbResponse response = new BackendHbResponse(1L, "127.0.0.1", 0, "heartbeat failed");
        Method handleHbResponse = HeartbeatMgr.class.getDeclaredMethod(
                "handleHbResponse", HeartbeatResponse.class, boolean.class);
        handleHbResponse.setAccessible(true);
        long timeoutMs = Config.abort_txn_after_lost_heartbeat_time_second * 1000L;

        try (MockedStatic<Config> config = Mockito.mockStatic(Config.class);
                MockedStatic<ThreadPoolManager> threadPools = Mockito.mockStatic(ThreadPoolManager.class)) {
            config.when(Config::isCloudMode).thenReturn(true);
            threadPools.when(() -> ThreadPoolManager.newDaemonFixedThreadPool(
                    Mockito.anyInt(), Mockito.anyInt(), Mockito.anyString(), Mockito.anyBoolean()))
                    .thenReturn(executor);
            HeartbeatMgr mgr = new HeartbeatMgr(nodeMgr, false);
            for (ClusterStatus status : new ClusterStatus[] {ClusterStatus.UNKNOWN, ClusterStatus.SUSPENDED,
                    ClusterStatus.TO_RESUME, ClusterStatus.MANUAL_SHUTDOWN}) {
                Mockito.clearInvocations(executor);
                Mockito.when(backend.getCloudClusterStatus()).thenReturn(status.name());

                Mockito.when(backend.getLastUpdateMs()).thenReturn(System.currentTimeMillis() - timeoutMs / 2);
                handleHbResponse.invoke(mgr, response, false);
                Mockito.verify(executor, Mockito.never()).submit(Mockito.any(Runnable.class));

                Mockito.when(backend.getLastUpdateMs()).thenReturn(System.currentTimeMillis() - timeoutMs * 3 / 2);
                handleHbResponse.invoke(mgr, response, false);
                Mockito.verify(executor, Mockito.times(1)).submit(Mockito.any(Runnable.class));
                handleHbResponse.invoke(mgr, response, true);
                Mockito.verify(executor, Mockito.times(1)).submit(Mockito.any(Runnable.class));

                Mockito.when(backend.getLastUpdateMs()).thenReturn(System.currentTimeMillis() - timeoutMs * 3);
                handleHbResponse.invoke(mgr, response, false);
                Mockito.verify(executor, Mockito.times(1)).submit(Mockito.any(Runnable.class));
            }

            Mockito.clearInvocations(executor);
            Mockito.when(backend.getCloudClusterStatus()).thenReturn(ClusterStatus.NORMAL.name());
            handleHbResponse.invoke(mgr, response, false);
            Mockito.verify(executor, Mockito.times(1)).submit(Mockito.any(Runnable.class));

            config.when(Config::isCloudMode).thenReturn(false);
            Mockito.when(backend.getCloudClusterStatus()).thenReturn(ClusterStatus.SUSPENDED.name());
            handleHbResponse.invoke(mgr, response, false);
            Mockito.verify(executor, Mockito.times(2)).submit(Mockito.any(Runnable.class));

            Mockito.when(backend.getLastUpdateMs()).thenReturn(0L);
            handleHbResponse.invoke(mgr, response, false);
            Mockito.verify(executor, Mockito.times(2)).submit(Mockito.any(Runnable.class));
        }
    }

    @Test
    public void testSetMasterHttpPort() throws Exception {
        int originalHttpPort = Config.http_port;
        int originalHttpsPort = Config.https_port;
        boolean originalEnableHttps = Config.enable_https;

        try {
            HeartbeatMgr mgr = new HeartbeatMgr(null, false);
            Field masterInfoField = HeartbeatMgr.class.getDeclaredField("masterInfo");
            masterInfoField.setAccessible(true);

            // enable_https=false: must send http_port to BEs
            Config.enable_https = false;
            Config.http_port = 8030;
            Config.https_port = 8050;
            mgr.setMaster(1, "token", 1L);
            AtomicReference<TMasterInfo> masterInfo =
                    (AtomicReference<TMasterInfo>) masterInfoField.get(null);
            Assert.assertEquals(8030, masterInfo.get().getHttpPort());

            // enable_https=true: must send https_port to BEs so small_file_mgr can connect
            Config.enable_https = true;
            mgr.setMaster(1, "token", 1L);
            masterInfo = (AtomicReference<TMasterInfo>) masterInfoField.get(null);
            Assert.assertEquals(8050, masterInfo.get().getHttpPort());
        } finally {
            Config.http_port = originalHttpPort;
            Config.https_port = originalHttpsPort;
            Config.enable_https = originalEnableHttps;
        }
    }

    @SuppressWarnings("unchecked")
    @Test
    public void testRestartRefreshesServingEnvOnly() throws Exception {
        boolean originalFqdnMode = Config.enable_fqdn_mode;
        GenericPool<BackendService.Client> originalPool = ClientPool.backendPool;
        Config.enable_fqdn_mode = true;
        ClientPool.backendPool = Mockito.mock(GenericPool.class);
        try (MockedStatic<BackendServiceProxy> proxies = Mockito.mockStatic(BackendServiceProxy.class)) {
            DNSCache dnsCache = Mockito.mock(DNSCache.class);
            AtomicBoolean checkpoint = new AtomicBoolean(true);
            new Expectations() {
                {
                    env.getDnsCache();
                    minTimes = 0;
                    result = dnsCache;

                    Env.isCheckpointThread();
                    minTimes = 0;
                    result = new Delegate() {
                        boolean isCheckpointThread() {
                            return checkpoint.get();
                        }
                    };
                }
            };
            SystemInfoService nodeMgr = Mockito.mock(SystemInfoService.class);
            Backend backend = new Backend(1L, "be-0.be.test", 9050);
            backend.setAlive(true);
            backend.setBePort(9060);
            backend.setLastStartTime(1000L);
            Mockito.when(nodeMgr.getBackend(1L)).thenReturn(backend);
            HeartbeatMgr mgr = new HeartbeatMgr(nodeMgr, false);
            Method handle = HeartbeatMgr.class.getDeclaredMethod(
                    "handleHbResponse", HeartbeatResponse.class, boolean.class);
            handle.setAccessible(true);

            // A checkpoint replays the metadata change without touching live connections.
            handle.invoke(mgr, aliveResponse(2000L), true);
            Assert.assertEquals(2000L, backend.getLastStartTime());
            Mockito.verifyNoInteractions(dnsCache, ClientPool.backendPool);
            proxies.verifyNoInteractions();

            // A serving master can see a new process on retry without ever marking the BE dead.
            checkpoint.set(false);
            handle.invoke(mgr, aliveResponse(3000L), false);
            handle.invoke(mgr, aliveResponse(3000L), false);
            Mockito.verify(ClientPool.backendPool).clearPool(new TNetworkAddress(backend.getHost(), 9060));
            Mockito.verify(dnsCache).refreshAsync(backend.getHost());

            // A serving follower must still refresh on liveness changes and restart.
            handle.invoke(mgr, new BackendHbResponse(1L, backend.getHost(), 0, "heartbeat failed"), true);
            Assert.assertFalse(backend.isAlive());
            handle.invoke(mgr, aliveResponse(4000L), true);
            Mockito.verify(dnsCache, Mockito.times(3)).refreshAsync(backend.getHost());
            proxies.verifyNoInteractions();
        } finally {
            Config.enable_fqdn_mode = originalFqdnMode;
            ClientPool.backendPool = originalPool;
        }
    }

    @SuppressWarnings("unchecked")
    @Test
    public void testRestartOnAnotherPortClearsAgentClientsOfTheOldPort() throws Exception {
        GenericPool<BackendService.Client> originalPool = ClientPool.backendPool;
        ClientPool.backendPool = Mockito.mock(GenericPool.class);
        try {
            SystemInfoService nodeMgr = Mockito.mock(SystemInfoService.class);
            Backend backend = new Backend(1L, "be-0.be.test", 9050);
            backend.setAlive(true);
            backend.setBePort(9060);
            backend.setLastStartTime(1000L);
            Mockito.when(nodeMgr.getBackend(1L)).thenReturn(backend);
            HeartbeatMgr mgr = new HeartbeatMgr(nodeMgr, false);
            Method handle = HeartbeatMgr.class.getDeclaredMethod(
                    "handleHbResponse", HeartbeatResponse.class, boolean.class);
            handle.setAccessible(true);
            new Expectations() {
                {
                    Env.isCheckpointThread();
                    minTimes = 0;
                    result = false;
                }
            };

            // The retry reaches a new process that serves Thrift on another port.
            handle.invoke(mgr, aliveResponse(9070, 2000L), false);
            Assert.assertEquals(9070, backend.getBePort());
            Mockito.verify(ClientPool.backendPool).clearPool(new TNetworkAddress(backend.getHost(), 9060));
            Mockito.verify(ClientPool.backendPool, Mockito.never())
                    .clearPool(new TNetworkAddress(backend.getHost(), 9070));
        } finally {
            ClientPool.backendPool = originalPool;
        }
    }

    private static BackendHbResponse aliveResponse(long beStartTime) {
        return aliveResponse(9060, beStartTime);
    }

    private static BackendHbResponse aliveResponse(int bePort, long beStartTime) {
        return new BackendHbResponse(1L, bePort, 8040, 8060, System.currentTimeMillis(), beStartTime,
                "test", "mix", 0, 0, false, 8050, 0);
    }
}
