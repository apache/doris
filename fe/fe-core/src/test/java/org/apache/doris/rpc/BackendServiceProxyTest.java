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
import org.apache.doris.metric.MetricRepo;
import org.apache.doris.proto.InternalService;
import org.apache.doris.thrift.TNetworkAddress;

import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.protobuf.ByteString;
import io.grpc.ManagedChannel;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.lang.reflect.Constructor;
import java.net.UnknownHostException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Future;
import java.util.concurrent.locks.ReentrantLock;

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

    @BeforeAll
    public static void initMetrics() {
        MetricRepo.init();
    }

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

        // Creation rechecks the cached address after acquiring the shard lock.
        Mockito.verify(mockDnsCache, Mockito.times(2)).get(hostname);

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

        // No channel creation on a failed lookup.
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

        // Creation rechecks the cached address after acquiring the shard lock.
        Mockito.verify(mockDnsCache, Mockito.times(2)).get(hostname);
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

        // Both creations recheck the IP under the shard lock.
        Mockito.verify(mockDnsCache, Mockito.times(4)).get(hostname);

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

        // Cache hits need just one read. Only creation rechecks the address.
        Mockito.verify(mockDnsCache, Mockito.times(3)).get(hostname);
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
        // The RPC failed, so the BE may have come back under a new IP: its name is looked up again.
        Mockito.verify(mockDnsCache, Mockito.times(1)).refreshAsync(hostname);

        // Note: In a real test, you would verify client.shutdown() was called
        // This would require mocking the client creation process
    }

    @Test
    public void testRemoveChannelsPreservesReplacementInEveryShard() throws Exception {
        String host = "be-0.be.test";
        TNetworkAddress stale = new TNetworkAddress(host, 8060);
        TNetworkAddress fresh = new TNetworkAddress(host, 8061);
        TNetworkAddress other = new TNetworkAddress("be-1.be.test", 8060);
        BackendServiceProxy[] shards = {BackendServiceProxy.getInstance(), BackendServiceProxy.getInstance(false)};
        try {
            Mockito.when(mockDnsCache.get(host)).thenReturn("10.0.0.1");
            Mockito.when(mockDnsCache.get(other.hostname)).thenReturn("10.0.0.1");
            List<ManagedChannel> oldChannels = new ArrayList<>();
            for (BackendServiceProxy shard : shards) {
                BackendServiceClient client = Deencapsulation.invoke(shard, "getProxy", stale);
                oldChannels.add(Deencapsulation.getField(client, "channel"));
                Deencapsulation.invoke(shard, "getProxy", other);
            }
            // DNS is published before the listener runs. A concurrent query already uses the new IP.
            Mockito.when(mockDnsCache.get(host)).thenReturn("10.0.0.2");
            for (BackendServiceProxy shard : shards) {
                Deencapsulation.invoke(shard, "getProxy", fresh);
            }
            BackendServiceProxy.removeChannels(host, "10.0.0.1");
            for (ManagedChannel channel : oldChannels) {
                Assertions.assertTrue(channel.isShutdown());
            }
            for (BackendServiceProxy shard : shards) {
                Map<TNetworkAddress, Object> serviceMap = Deencapsulation.getField(shard, "serviceMap");
                Assertions.assertFalse(serviceMap.containsKey(stale));
                Assertions.assertTrue(serviceMap.containsKey(fresh));
                Assertions.assertTrue(serviceMap.containsKey(other));
            }
        } finally {
            BackendServiceProxy.removeChannels(host, "10.0.0.1");
            BackendServiceProxy.removeChannels(host, "10.0.0.2");
            BackendServiceProxy.removeChannels(other.hostname, "10.0.0.1");
        }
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
    public void testRemoveProxyConditionalMatchesClientIdentity() throws Exception {
        String hostname = "backend-host.example.com";
        String sameIp = "10.0.0.1";
        TNetworkAddress address = new TNetworkAddress(hostname, 9060);
        Mockito.when(mockDnsCache.get(hostname)).thenReturn(sameIp);

        BackendServiceClient c1 = Mockito.mock(BackendServiceClient.class);
        BackendServiceClient c2 = Mockito.mock(BackendServiceClient.class);
        Mockito.when(c1.isNormalState()).thenReturn(true);
        Mockito.when(c2.isNormalState()).thenReturn(true);

        Map<TNetworkAddress, Object> serviceMap = Deencapsulation.getField(proxy, "serviceMap");
        serviceMap.put(address, newBackendServiceClientExtIp(sameIp, c1));

        proxy.removeProxy(address, c2);
        proxy.removeProxy(address, null);
        Assertions.assertSame(c1, Deencapsulation.invoke(proxy, "getProxy", address));
        Mockito.verify(c1, Mockito.never()).shutdown();
        Mockito.verify(c2, Mockito.never()).shutdown();
        Mockito.verify(mockDnsCache, Mockito.never()).refreshAsync(hostname);

        serviceMap.put(address, newBackendServiceClientExtIp(sameIp, c2));
        proxy.removeProxy(address, c1);
        Assertions.assertSame(c2, Deencapsulation.invoke(proxy, "getProxy", address));
        Mockito.verify(c1, Mockito.never()).shutdown();
        Mockito.verify(c2, Mockito.never()).shutdown();
        Mockito.verify(mockDnsCache, Mockito.never()).refreshAsync(hostname);

        ReentrantLock lock = Deencapsulation.getField(proxy, "lock");
        Mockito.doAnswer(invocation -> {
            Assertions.assertFalse(lock.isHeldByCurrentThread());
            Mockito.verify(mockDnsCache, Mockito.times(1)).refreshAsync(hostname);
            return null;
        }).when(c2).shutdown();

        proxy.removeProxy(address, c2);
        proxy.removeProxy(address, c2);
        Assertions.assertTrue(serviceMap.isEmpty());
        Mockito.verify(c2, Mockito.times(1)).shutdown();
        Mockito.verify(mockDnsCache, Mockito.times(1)).refreshAsync(hostname);
    }

    @Test
    public void testExecPlanFragmentFuturesBindSendingClient() throws Exception {
        String hostname = "backend-host.example.com";
        String resolvedIp = "10.0.0.1";
        TNetworkAddress address = new TNetworkAddress(hostname, 9060);
        Mockito.when(mockDnsCache.get(hostname)).thenReturn(resolvedIp);

        BackendServiceClient client = Mockito.mock(BackendServiceClient.class);
        Mockito.when(client.isNormalState()).thenReturn(true);
        InternalService.PExecPlanFragmentResult expected = InternalService.PExecPlanFragmentResult.getDefaultInstance();
        Mockito.when(client.execPlanFragmentAsync(Mockito.any()))
                .thenReturn(CompletableFuture.completedFuture(expected));
        Mockito.when(client.execPlanFragmentPrepareAsync(Mockito.any()))
                .thenReturn(CompletableFuture.completedFuture(expected));
        Mockito.when(client.execPlanFragmentStartAsync(Mockito.any()))
                .thenReturn(CompletableFuture.completedFuture(expected));

        Map<TNetworkAddress, Object> serviceMap = Deencapsulation.getField(proxy, "serviceMap");
        serviceMap.put(address, newBackendServiceClientExtIp(resolvedIp, client));

        Future<InternalService.PExecPlanFragmentResult> singlePhase =
                proxy.execPlanFragmentsAsync(address, ByteString.EMPTY, false);
        Future<InternalService.PExecPlanFragmentResult> prepare =
                proxy.execPlanFragmentsAsync(address, ByteString.EMPTY, true);
        Future<InternalService.PExecPlanFragmentResult> start = proxy.execPlanFragmentStartAsync(
                address, InternalService.PExecPlanFragmentStartRequest.getDefaultInstance());

        Assertions.assertSame(client, BackendServiceProxy.getRpcClient(singlePhase));
        Assertions.assertSame(client, BackendServiceProxy.getRpcClient(prepare));
        Assertions.assertSame(client, BackendServiceProxy.getRpcClient(start));
        Assertions.assertSame(expected, singlePhase.get());
        Assertions.assertSame(expected, prepare.get());
        Assertions.assertSame(expected, start.get());
        Assertions.assertNull(BackendServiceProxy.getRpcClient(CompletableFuture.completedFuture(expected)));
        Assertions.assertNull(BackendServiceProxy.getRpcClient(null));
    }

    private Object newBackendServiceClientExtIp(String realIp, BackendServiceClient client) throws Exception {
        Class<?> clazz = Class.forName("org.apache.doris.rpc.BackendServiceProxy$BackendServiceClientExtIp");
        Constructor<?> constructor = clazz.getDeclaredConstructor(BackendServiceProxy.class,
                String.class, BackendServiceClient.class);
        constructor.setAccessible(true);
        return constructor.newInstance(proxy, realIp, client);
    }
}
