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
import org.apache.doris.common.DNSCache;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.metric.AutoMappedMetric;
import org.apache.doris.metric.LongCounterMetric;
import org.apache.doris.metric.MetricRepo;
import org.apache.doris.proto.InternalService;
import org.apache.doris.proto.Types;
import org.apache.doris.thrift.TNetworkAddress;

import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.protobuf.ByteString;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.lang.reflect.Constructor;
import java.net.UnknownHostException;
import java.util.Map;

/**
 * Unit tests for BackendServiceProxy to verify DNS cache integration
 * and IP address change handling.
 */
public class BackendServiceProxyTest {
    private BackendServiceProxy proxy;
    private DNSCache mockDnsCache;
    private Env mockEnv;
    private MockedStatic<Env> envMockedStatic;
    private boolean originalFqdnMode;
    private int originalProxyNum;

    @BeforeEach
    public void setUp() {
        // Save original config values
        originalFqdnMode = Config.enable_fqdn_mode;
        originalProxyNum = Config.backend_proxy_num;

        // Set test config
        Config.enable_fqdn_mode = true;
        Config.backend_proxy_num = 1;

        // Create mock DNS cache
        mockDnsCache = Mockito.mock(DNSCache.class);

        // Create mock Env
        mockEnv = Mockito.mock(Env.class);
        Mockito.when(mockEnv.getDnsCache()).thenReturn(mockDnsCache);

        // Mock static Env.getCurrentEnv()
        envMockedStatic = Mockito.mockStatic(Env.class);
        envMockedStatic.when(Env::getCurrentEnv).thenReturn(mockEnv);

        // Create proxy instance
        proxy = new BackendServiceProxy();
    }

    @AfterEach
    public void tearDown() {
        // Restore original config
        Config.enable_fqdn_mode = originalFqdnMode;
        Config.backend_proxy_num = originalProxyNum;

        // Close mocked static
        if (envMockedStatic != null) {
            envMockedStatic.close();
        }
    }

    /**
     * Test that when DNS cache returns a valid IP, the client is created successfully
     * and uses the resolved IP address.
     */
    @Test
    public void testGetProxyWithValidIp() throws Exception {
        String hostname = "backend-host.example.com";
        String resolvedIp = "10.0.0.1";
        int port = 9060;

        TNetworkAddress address = new TNetworkAddress(hostname, port);

        // Mock DNS cache to return valid IP
        Mockito.when(mockDnsCache.get(hostname)).thenReturn(resolvedIp);

        // Get proxy - should create client successfully
        BackendServiceClient client = Deencapsulation.invoke(proxy, "getProxy", address);

        // Verify client was created
        Assertions.assertNotNull(client);

        // Verify DNS cache was called
        Mockito.verify(mockDnsCache, Mockito.times(1)).get(hostname);

        // Verify the client is stored in serviceMap
        Map<TNetworkAddress, Object> serviceMap = Deencapsulation.getField(proxy, "serviceMap");
        Assertions.assertEquals(1, serviceMap.size());
        Assertions.assertTrue(serviceMap.containsKey(address));
    }

    /**
     * Test that when DNS cache returns empty string (DNS resolution failed)
     * and FQDN mode is enabled, UnknownHostException is thrown.
     */
    @Test
    public void testGetProxyWithDnsResolutionFailure() {
        String hostname = "non-existent-host.example.com";
        int port = 9060;

        TNetworkAddress address = new TNetworkAddress(hostname, port);

        // Mock DNS cache to return empty string (resolution failed)
        Mockito.when(mockDnsCache.get(hostname)).thenReturn("");

        // Should throw UnknownHostException
        try {
            Deencapsulation.invoke(proxy, "getProxy", address);
            Assertions.fail("Expected UnknownHostException to be thrown");
        } catch (Exception e) {
            Assertions.assertTrue(e instanceof UnknownHostException, "Expected UnknownHostException");
            Assertions.assertTrue(e.getMessage().contains(hostname), "Exception message should contain hostname");
            Assertions.assertTrue(e.getMessage().contains("DNS cache returned empty IP address"), "Exception message should mention DNS cache");
        }

        // Verify DNS cache was called
        Mockito.verify(mockDnsCache, Mockito.times(1)).get(hostname);
    }

    /**
     * Test that when DNS cache returns empty string but FQDN mode is disabled,
     * client creation proceeds with hostname (fallback behavior).
     */
    @Test
    public void testGetProxyWithDnsFailureAndFqdnModeDisabled() throws Exception {
        Config.enable_fqdn_mode = false;

        String hostname = "backend-host.example.com";
        int port = 9060;

        TNetworkAddress address = new TNetworkAddress(hostname, port);

        // Mock DNS cache to return empty string
        Mockito.when(mockDnsCache.get(hostname)).thenReturn("");

        // Should create client with hostname as fallback
        BackendServiceClient client = Deencapsulation.invoke(proxy, "getProxy", address);

        // Verify client was created
        Assertions.assertNotNull(client);

        // Verify DNS cache was called
        Mockito.verify(mockDnsCache, Mockito.times(1)).get(hostname);
    }

    /**
     * Test that when IP address changes, the old client is shutdown and
     * a new client is created with the new IP.
     */
    @Test
    public void testGetProxyWithIpChange() throws Exception {
        String hostname = "backend-host.example.com";
        String oldIp = "10.0.0.1";
        String newIp = "10.0.0.2";
        int port = 9060;

        TNetworkAddress address = new TNetworkAddress(hostname, port);

        // First call - create client with old IP
        Mockito.when(mockDnsCache.get(hostname)).thenReturn(oldIp);
        BackendServiceClient client1 = Deencapsulation.invoke(proxy, "getProxy", address);
        Assertions.assertNotNull(client1);

        // Verify serviceMap contains the client
        Map<TNetworkAddress, Object> serviceMap = Deencapsulation.getField(proxy, "serviceMap");
        Assertions.assertEquals(1, serviceMap.size());

        // Second call - IP changed
        Mockito.when(mockDnsCache.get(hostname)).thenReturn(newIp);
        BackendServiceClient client2 = Deencapsulation.invoke(proxy, "getProxy", address);

        // Verify a new client was created
        Assertions.assertNotNull(client2);

        // Verify DNS cache was called twice
        Mockito.verify(mockDnsCache, Mockito.times(2)).get(hostname);

        // Verify serviceMap still has one entry but with new client
        Assertions.assertEquals(1, serviceMap.size());

        // Note: We cannot easily verify client1.shutdown() was called because
        // the client is created as a real object, not a mock. In a real test
        // environment, you would verify the channel state or use dependency injection.
    }

    /**
     * Test that when the same IP is returned, the existing client is reused
     * (no new client is created).
     */
    @Test
    public void testGetProxyReusesClientWithSameIp() throws Exception {
        String hostname = "backend-host.example.com";
        String resolvedIp = "10.0.0.1";
        int port = 9060;

        TNetworkAddress address = new TNetworkAddress(hostname, port);

        // Mock DNS cache to return same IP
        Mockito.when(mockDnsCache.get(hostname)).thenReturn(resolvedIp);

        // First call
        BackendServiceClient client1 = Deencapsulation.invoke(proxy, "getProxy", address);
        Assertions.assertNotNull(client1);

        // Second call with same IP
        BackendServiceClient client2 = Deencapsulation.invoke(proxy, "getProxy", address);

        // Should reuse the same client
        Assertions.assertSame(client1, client2, "Client should be reused when IP hasn't changed");

        // DNS cache should be called twice (once per getProxy call)
        Mockito.verify(mockDnsCache, Mockito.times(2)).get(hostname);
    }

    /**
     * Test that removeProxy properly removes and shuts down the client.
     */
    @Test
    public void testRemoveProxy() throws Exception {
        String hostname = "backend-host.example.com";
        String resolvedIp = "10.0.0.1";
        int port = 9060;

        TNetworkAddress address = new TNetworkAddress(hostname, port);

        // Mock DNS cache
        Mockito.when(mockDnsCache.get(hostname)).thenReturn(resolvedIp);

        // Create client
        BackendServiceClient client = Deencapsulation.invoke(proxy, "getProxy", address);
        Assertions.assertNotNull(client);

        // Verify serviceMap contains the client
        Map<TNetworkAddress, Object> serviceMap = Deencapsulation.getField(proxy, "serviceMap");
        Assertions.assertEquals(1, serviceMap.size());

        // Remove proxy
        proxy.removeProxy(address);

        // Verify serviceMap is now empty
        Assertions.assertEquals(0, serviceMap.size());

        // Note: In a real test, you would verify client.shutdown() was called
        // This would require mocking the client creation process
    }

    /**
     * Test that multiple different backends can coexist in the serviceMap.
     */
    @Test
    public void testMultipleBackends() throws Exception {
        String hostname1 = "backend1.example.com";
        String hostname2 = "backend2.example.com";
        String ip1 = "10.0.0.1";
        String ip2 = "10.0.0.2";
        int port = 9060;

        TNetworkAddress address1 = new TNetworkAddress(hostname1, port);
        TNetworkAddress address2 = new TNetworkAddress(hostname2, port);

        // Mock DNS cache for both hostnames
        Mockito.when(mockDnsCache.get(hostname1)).thenReturn(ip1);
        Mockito.when(mockDnsCache.get(hostname2)).thenReturn(ip2);

        // Create clients for both backends
        BackendServiceClient client1 = Deencapsulation.invoke(proxy, "getProxy", address1);
        BackendServiceClient client2 = Deencapsulation.invoke(proxy, "getProxy", address2);

        Assertions.assertNotNull(client1);
        Assertions.assertNotNull(client2);

        // Verify serviceMap contains both clients
        Map<TNetworkAddress, Object> serviceMap = Deencapsulation.getField(proxy, "serviceMap");
        Assertions.assertEquals(2, serviceMap.size());
        Assertions.assertTrue(serviceMap.containsKey(address1));
        Assertions.assertTrue(serviceMap.containsKey(address2));
    }

    @Test
    public void testSyncTabletMeta() throws Exception {
        String hostname = "backend-host.example.com";
        String resolvedIp = "10.0.0.1";
        int port = 9060;
        TNetworkAddress address = new TNetworkAddress(hostname, port);
        InternalService.PSyncTabletMetaRequest request = InternalService.PSyncTabletMetaRequest.newBuilder()
                .addTabletIds(10001L)
                .build();

        BackendServiceClient client = Mockito.mock(BackendServiceClient.class);
        Mockito.when(client.isNormalState()).thenReturn(true);
        ListenableFuture<InternalService.PSyncTabletMetaResponse> expectedFuture = Futures.immediateFuture(
                InternalService.PSyncTabletMetaResponse.newBuilder()
                        .setSyncedTablets(1)
                        .build());
        Mockito.when(client.syncTabletMeta(request)).thenReturn(expectedFuture);
        Mockito.when(mockDnsCache.get(hostname)).thenReturn(resolvedIp);

        Map<TNetworkAddress, Object> serviceMap = Deencapsulation.getField(proxy, "serviceMap");
        serviceMap.put(address, newBackendServiceClientExtIp(resolvedIp, client));

        ListenableFuture<InternalService.PSyncTabletMetaResponse> actualFuture = proxy.syncTabletMeta(address, request);

        Assertions.assertSame(expectedFuture, actualFuture);
        Mockito.verify(client).syncTabletMeta(request);
    }

    @Test
    public void testSyncTabletMetaThrowsRpcException() {
        String hostname = "non-existent-host.example.com";
        TNetworkAddress address = new TNetworkAddress(hostname, 9060);
        InternalService.PSyncTabletMetaRequest request = InternalService.PSyncTabletMetaRequest.newBuilder()
                .addTabletIds(10001L)
                .build();
        Mockito.when(mockDnsCache.get(hostname)).thenReturn("");

        RpcException exception = Assertions.assertThrows(RpcException.class, () -> proxy.syncTabletMeta(address, request));
        Assertions.assertTrue(exception.getMessage().contains(hostname));
    }

    @Test
    void signsEveryExecutableLocalEntryAtDispatch() throws Exception {
        TNetworkAddress address = new TNetworkAddress("backend.example", 8060);
        BackendServiceClient client = installStubClient(address);
        Mockito.when(mockEnv.getToken()).thenReturn("unit-test-cluster-secret");
        AutoMappedMetric<LongCounterMetric> savedCount = MetricRepo.BE_COUNTER_QUERY_RPC_ALL;
        AutoMappedMetric<LongCounterMetric> savedSize = MetricRepo.BE_COUNTER_QUERY_RPC_SIZE;
        MetricRepo.BE_COUNTER_QUERY_RPC_ALL = new AutoMappedMetric<>(name -> Mockito.mock(LongCounterMetric.class));
        MetricRepo.BE_COUNTER_QUERY_RPC_SIZE = new AutoMappedMetric<>(name -> Mockito.mock(LongCounterMetric.class));
        try {
            InternalService.PExecPlanFragmentRequest plan = InternalService.PExecPlanFragmentRequest.newBuilder()
                    .setRequest(ByteString.copyFromUtf8("plan bytes")).setCompact(true)
                    .setVersion(InternalService.PFragmentRequestVersion.VERSION_3).build();
            proxy.execPlanFragmentsAsync(address, plan, false);
            proxy.execPlanFragmentsAsync(address, plan, true);
            ArgumentCaptor<InternalService.PExecPlanFragmentRequest> plans =
                    ArgumentCaptor.forClass(InternalService.PExecPlanFragmentRequest.class);
            Mockito.verify(client).execPlanFragmentAsync(plans.capture());
            assertAuthentication("exec_plan_fragment", plans.getValue().getFrontendAuth(), plan.getRequest(), "1:3");
            Mockito.verify(client).execPlanFragmentPrepareAsync(plans.capture());
            assertAuthentication("exec_plan_fragment_prepare", plans.getValue().getFrontendAuth(),
                    plan.getRequest(), "1:3");

            InternalService.PExecPlanFragmentStartRequest start =
                    InternalService.PExecPlanFragmentStartRequest.newBuilder()
                            .setQueryId(Types.PUniqueId.newBuilder().setHi(12).setLo(34)).build();
            proxy.execPlanFragmentStartAsync(address, start);
            ArgumentCaptor<InternalService.PExecPlanFragmentStartRequest> starts =
                    ArgumentCaptor.forClass(InternalService.PExecPlanFragmentStartRequest.class);
            Mockito.verify(client).execPlanFragmentStartAsync(starts.capture());
            assertAuthentication("exec_plan_fragment_start", starts.getValue().getFrontendAuth(),
                    ByteString.EMPTY, "12:34");

            InternalService.PJdbcTestConnectionRequest jdbc = InternalService.PJdbcTestConnectionRequest.newBuilder()
                    .setJdbcTable(ByteString.copyFromUtf8("driver descriptor")).setJdbcTableType(1)
                    .setQueryStr("SELECT 1 FROM DUAL").build();
            proxy.testJdbcConnection(address, jdbc);
            ArgumentCaptor<InternalService.PJdbcTestConnectionRequest> tests =
                    ArgumentCaptor.forClass(InternalService.PJdbcTestConnectionRequest.class);
            Mockito.verify(client).testJdbcConnection(tests.capture());
            assertAuthentication("test_jdbc_connection", tests.getValue().getFrontendAuth(),
                    jdbc.getJdbcTable(), "1");

            proxy.groupCommitInsert(address, InternalService.PGroupCommitInsertRequest.newBuilder()
                    .setExecPlanFragmentRequest(plan).build());
            ArgumentCaptor<InternalService.PGroupCommitInsertRequest> groups =
                    ArgumentCaptor.forClass(InternalService.PGroupCommitInsertRequest.class);
            Mockito.verify(client).groupCommitInsert(groups.capture());
            assertAuthentication("group_commit_insert",
                    groups.getValue().getExecPlanFragmentRequest().getFrontendAuth(), plan.getRequest(), "1:3");
        } finally {
            MetricRepo.BE_COUNTER_QUERY_RPC_ALL = savedCount;
            MetricRepo.BE_COUNTER_QUERY_RPC_SIZE = savedSize;
        }
    }

    @Test
    void remoteExecutionNeverGetsLocalClusterAuthorization() throws Exception {
        proxy = new BackendServiceProxy(false);
        TNetworkAddress address = new TNetworkAddress("remote-backend.example", 8060);
        BackendServiceClient client = installStubClient(address);
        InternalService.PFrontendRequestAuth staleAuth = InternalService.PFrontendRequestAuth.newBuilder()
                .setTimestampMs(1).setSignature(ByteString.copyFromUtf8("stale local authentication")).build();
        AutoMappedMetric<LongCounterMetric> savedCount = MetricRepo.BE_COUNTER_QUERY_RPC_ALL;
        AutoMappedMetric<LongCounterMetric> savedSize = MetricRepo.BE_COUNTER_QUERY_RPC_SIZE;
        MetricRepo.BE_COUNTER_QUERY_RPC_ALL = new AutoMappedMetric<>(name -> Mockito.mock(LongCounterMetric.class));
        MetricRepo.BE_COUNTER_QUERY_RPC_SIZE = new AutoMappedMetric<>(name -> Mockito.mock(LongCounterMetric.class));
        try {
            proxy.execPlanFragmentsAsync(address, InternalService.PExecPlanFragmentRequest.newBuilder()
                    .setRequest(ByteString.copyFromUtf8("remote plan")).setFrontendAuth(staleAuth).build(), false);
            ArgumentCaptor<InternalService.PExecPlanFragmentRequest> plans =
                    ArgumentCaptor.forClass(InternalService.PExecPlanFragmentRequest.class);
            Mockito.verify(client).execPlanFragmentAsync(plans.capture());
            Assertions.assertFalse(plans.getValue().hasFrontendAuth());
            proxy.execPlanFragmentStartAsync(address, InternalService.PExecPlanFragmentStartRequest.newBuilder()
                    .setQueryId(Types.PUniqueId.newBuilder().setHi(1).setLo(2)).setFrontendAuth(staleAuth).build());
            ArgumentCaptor<InternalService.PExecPlanFragmentStartRequest> starts =
                    ArgumentCaptor.forClass(InternalService.PExecPlanFragmentStartRequest.class);
            Mockito.verify(client).execPlanFragmentStartAsync(starts.capture());
            Assertions.assertFalse(starts.getValue().hasFrontendAuth());
            Mockito.verify(mockEnv, Mockito.never()).getToken();
        } finally {
            MetricRepo.BE_COUNTER_QUERY_RPC_ALL = savedCount;
            MetricRepo.BE_COUNTER_QUERY_RPC_SIZE = savedSize;
        }
    }

    private BackendServiceClient installStubClient(TNetworkAddress address) throws Exception {
        String realIp = "192.0.2.1";
        Mockito.when(mockDnsCache.get(address.hostname)).thenReturn(realIp);
        BackendServiceClient client = Mockito.mock(BackendServiceClient.class);
        Mockito.when(client.isNormalState()).thenReturn(true);
        Map<TNetworkAddress, Object> clients = Deencapsulation.getField(proxy, "serviceMap");
        clients.put(address, newBackendServiceClientExtIp(realIp, client));
        return client;
    }

    private void assertAuthentication(String method, InternalService.PFrontendRequestAuth auth,
            ByteString payload, String metadata) {
        Assertions.assertTrue(auth.getTimestampMs() > 0);
        Assertions.assertTrue(Math.abs(System.currentTimeMillis() - auth.getTimestampMs()) < 300000);
        Assertions.assertEquals(FrontendRequestAuth.sign(method, payload, metadata,
                "unit-test-cluster-secret", auth.getTimestampMs()), auth);
    }

    private Object newBackendServiceClientExtIp(String realIp, BackendServiceClient client) throws Exception {
        Class<?> clazz = Class.forName("org.apache.doris.rpc.BackendServiceProxy$BackendServiceClientExtIp");
        Constructor<?> constructor = clazz.getDeclaredConstructor(BackendServiceProxy.class,
                String.class, BackendServiceClient.class);
        constructor.setAccessible(true);
        return constructor.newInstance(proxy, realIp, client);
    }
}
