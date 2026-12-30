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

package org.apache.doris.common;

import org.apache.doris.common.util.NetUtils;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.net.UnknownHostException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Unit tests for DNSCache to verify DNS caching and refresh functionality.
 */
public class DNSCacheTest {
    private DNSCache dnsCache;
    private MockedStatic<NetUtils> netUtilsMockedStatic;
    private boolean originalFqdnMode;

    @BeforeEach
    public void setUp() {
        // Save original config
        originalFqdnMode = Config.enable_fqdn_mode;

        // Create DNS cache instance
        dnsCache = new DNSCache();

        // Mock NetUtils static methods
        netUtilsMockedStatic = Mockito.mockStatic(NetUtils.class);
    }

    @AfterEach
    public void tearDown() {
        // Restore original config
        Config.enable_fqdn_mode = originalFqdnMode;

        // Close mocked static
        if (netUtilsMockedStatic != null) {
            netUtilsMockedStatic.close();
        }
    }

    /**
     * Test that get() successfully resolves a hostname and caches the result.
     */
    @Test
    public void testGetResolvesAndCachesHostname() throws UnknownHostException {
        String hostname = "backend.example.com";
        String expectedIp = "10.0.0.1";

        // Mock NetUtils to return expected IP
        netUtilsMockedStatic.when(() -> NetUtils.getIpByHost(hostname, 0))
                .thenReturn(expectedIp);

        // First call - should resolve and cache
        String ip1 = dnsCache.get(hostname);
        Assertions.assertEquals(expectedIp, ip1);

        // Second call - should return cached value without calling NetUtils again
        String ip2 = dnsCache.get(hostname);
        Assertions.assertEquals(expectedIp, ip2);

        // Verify NetUtils.getIpByHost was called only once (cached on subsequent calls)
        netUtilsMockedStatic.verify(() -> NetUtils.getIpByHost(hostname, 0), Mockito.times(1));
    }

    /**
     * Test that when DNS resolution fails, get() returns an empty string.
     */
    @Test
    public void testGetReturnsEmptyStringOnResolutionFailure() throws UnknownHostException {
        String hostname = "non-existent.example.com";

        // Mock NetUtils to throw UnknownHostException
        netUtilsMockedStatic.when(() -> NetUtils.getIpByHost(hostname, 0))
                .thenThrow(new UnknownHostException("Host not found"));

        // Should return empty string instead of throwing exception
        String ip = dnsCache.get(hostname);
        Assertions.assertEquals("", ip);

        // Verify the result is cached (subsequent calls don't resolve again)
        String ip2 = dnsCache.get(hostname);
        Assertions.assertEquals("", ip2);

        // Should only attempt resolution once
        netUtilsMockedStatic.verify(() -> NetUtils.getIpByHost(hostname, 0), Mockito.times(1));
    }

    /**
     * Test that multiple different hostnames can be cached simultaneously.
     */
    @Test
    public void testMultipleHostnamesCached() throws UnknownHostException {
        String hostname1 = "backend1.example.com";
        String hostname2 = "backend2.example.com";
        String ip1 = "10.0.0.1";
        String ip2 = "10.0.0.2";

        // Mock NetUtils for both hostnames
        netUtilsMockedStatic.when(() -> NetUtils.getIpByHost(hostname1, 0))
                .thenReturn(ip1);
        netUtilsMockedStatic.when(() -> NetUtils.getIpByHost(hostname2, 0))
                .thenReturn(ip2);

        // Get both hostnames
        String result1 = dnsCache.get(hostname1);
        String result2 = dnsCache.get(hostname2);

        // Verify both are cached correctly
        Assertions.assertEquals(ip1, result1);
        Assertions.assertEquals(ip2, result2);

        // Verify each was resolved once
        netUtilsMockedStatic.verify(() -> NetUtils.getIpByHost(hostname1, 0), Mockito.times(1));
        netUtilsMockedStatic.verify(() -> NetUtils.getIpByHost(hostname2, 0), Mockito.times(1));
    }

    /**
     * Test that localhost resolves to 127.0.0.1 (using real DNS resolution).
     */
    @Test
    public void testLocalhostResolution() {
        // Don't mock NetUtils for this test - use real resolution
        netUtilsMockedStatic.close();
        netUtilsMockedStatic = null;

        DNSCache realDnsCache = new DNSCache();

        String ip = realDnsCache.get("localhost");

        // localhost should resolve to 127.0.0.1 or ::1
        Assertions.assertTrue(ip.equals("127.0.0.1") || ip.contains(":"), "localhost should resolve to an IP");
    }

    /**
     * Test that the cache can handle IP addresses as input (should return the IP as-is).
     * Note: This depends on the implementation of NetUtils.getIpByHost.
     */
    @Test
    public void testIpAddressInput() throws UnknownHostException {
        String ipAddress = "10.0.0.1";

        // Mock NetUtils to return the IP as-is
        netUtilsMockedStatic.when(() -> NetUtils.getIpByHost(ipAddress, 0))
                .thenReturn(ipAddress);

        String result = dnsCache.get(ipAddress);

        Assertions.assertEquals(ipAddress, result);
    }

    /**
     * Test that start() only schedules refresh task when enable_fqdn_mode is true.
     * Note: This is a behavior test and doesn't verify actual scheduling,
     * just that start() completes without errors.
     */
    @Test
    public void testStartWithFqdnModeEnabled() {
        Config.enable_fqdn_mode = true;

        DNSCache cache = new DNSCache();

        // Should not throw any exception
        cache.start();

        // Verify it completes successfully
        Assertions.assertNotNull(cache);
    }

    /**
     * Test that start() does not schedule refresh when enable_fqdn_mode is false.
     */
    @Test
    public void testStartWithFqdnModeDisabled() {
        Config.enable_fqdn_mode = false;

        DNSCache cache = new DNSCache();

        // Should not throw any exception
        cache.start();

        // Verify it completes successfully
        Assertions.assertNotNull(cache);
    }

    /**
     * Test thread safety - multiple threads accessing cache concurrently.
     */
    @Test
    public void testConcurrentAccess() throws InterruptedException, UnknownHostException {
        String hostname = "backend.example.com";
        String expectedIp = "10.0.0.1";

        netUtilsMockedStatic.when(() -> NetUtils.getIpByHost(hostname, 0))
                .thenReturn(expectedIp);

        // Pre-populate the cache by calling get() once before concurrent access
        // This ensures the cache is initialized and subsequent calls will hit the cache
        String initialIp = dnsCache.get(hostname);
        Assertions.assertEquals(expectedIp, initialIp);

        int threadCount = 10;
        Thread[] threads = new Thread[threadCount];

        // Create multiple threads that access the cache concurrently
        for (int i = 0; i < threadCount; i++) {
            threads[i] = new Thread(() -> {
                String ip = dnsCache.get(hostname);
                Assertions.assertEquals(expectedIp, ip);
            });
        }

        // Start all threads
        for (Thread thread : threads) {
            thread.start();
        }

        // Wait for all threads to complete
        for (Thread thread : threads) {
            thread.join();
        }

        // Despite concurrent access, NetUtils.getIpByHost should be called only once
        // (during the initial pre-population) due to caching
        netUtilsMockedStatic.verify(() -> NetUtils.getIpByHost(hostname, 0), Mockito.times(1));
    }

    /**
     * Test that concurrent access with race condition still resolves correctly.
     * This test uses localhost to avoid mock issues in multi-threaded scenarios.
     */
    @Test
    public void testConcurrentAccessWithRealDns() throws InterruptedException {
        // Don't mock NetUtils for this test - use real resolution
        netUtilsMockedStatic.close();
        netUtilsMockedStatic = null;

        DNSCache realDnsCache = new DNSCache();
        String hostname = "localhost";

        int threadCount = 20;
        Thread[] threads = new Thread[threadCount];
        String[] results = new String[threadCount];

        // Create multiple threads that try to resolve the same hostname concurrently
        for (int i = 0; i < threadCount; i++) {
            final int index = i;
            threads[i] = new Thread(() -> {
                results[index] = realDnsCache.get(hostname);
            });
        }

        // Start all threads
        for (Thread thread : threads) {
            thread.start();
        }

        // Wait for all threads to complete
        for (Thread thread : threads) {
            thread.join();
        }

        // All threads should get the same result
        String expectedResult = results[0];
        Assertions.assertNotNull(expectedResult, "Result should not be null");
        Assertions.assertFalse(expectedResult.isEmpty(), "Result should not be empty");

        for (int i = 1; i < threadCount; i++) {
            Assertions.assertEquals(expectedResult, results[i], "All threads should get the same result");
        }
    }

    /**
     * Test that refresh() keeps the cached IP when DNS resolution fails.
     * The refresh method should log a warning and continue using the cached value.
     */
    @Test
    public void testRefreshKeepsCachedIpOnResolutionFailure() throws Exception {
        String hostname = "backend.example.com";
        String cachedIp = "10.0.0.1";

        // First, mock successful resolution to populate the cache
        netUtilsMockedStatic.when(() -> NetUtils.getIpByHost(hostname, 0))
                .thenReturn(cachedIp);

        // Populate the cache
        String ip = dnsCache.get(hostname);
        Assertions.assertEquals(cachedIp, ip);

        // Now mock resolution failure
        netUtilsMockedStatic.when(() -> NetUtils.getIpByHost(hostname, 0))
                .thenThrow(new UnknownHostException("Host not found"));

        // Call refresh() using reflection since it's private
        Method refreshMethod = DNSCache.class.getDeclaredMethod("refresh");
        refreshMethod.setAccessible(true);
        refreshMethod.invoke(dnsCache);

        // The cached IP should remain unchanged after refresh failure
        String ipAfterRefresh = dnsCache.get(hostname);
        Assertions.assertEquals(cachedIp, ipAfterRefresh, "Cached IP should remain unchanged after refresh failure");
    }

    /**
     * Test that refresh() updates the cached IP when DNS resolution succeeds with a new IP.
     */
    @Test
    public void testRefreshUpdatesCachedIpOnSuccess() throws Exception {
        String hostname = "backend.example.com";
        String originalIp = "10.0.0.1";
        String newIp = "10.0.0.2";

        // First, mock successful resolution to populate the cache
        netUtilsMockedStatic.when(() -> NetUtils.getIpByHost(hostname, 0))
                .thenReturn(originalIp);

        // Populate the cache
        String ip = dnsCache.get(hostname);
        Assertions.assertEquals(originalIp, ip);

        // Now mock resolution with new IP
        netUtilsMockedStatic.when(() -> NetUtils.getIpByHost(hostname, 0))
                .thenReturn(newIp);

        // Call refresh() using reflection since it's private
        Method refreshMethod = DNSCache.class.getDeclaredMethod("refresh");
        refreshMethod.setAccessible(true);
        refreshMethod.invoke(dnsCache);

        // The cached IP should be updated to the new IP
        String ipAfterRefresh = dnsCache.get(hostname);
        Assertions.assertEquals(newIp, ipAfterRefresh, "Cached IP should be updated after successful refresh");
    }

    /**
     * A recreated Pod keeps its hostname and gets a new IP: refreshNow() picks the new IP up at once and tells
     * the listeners which IP went away.
     */
    @Test
    public void testRefreshNowPicksUpNewIpAndNotifiesListeners() {
        String hostname = "be-0.be.test";
        netUtilsMockedStatic.when(() -> NetUtils.getIpByHost(hostname, 0)).thenReturn("10.0.0.1");
        Assertions.assertEquals("10.0.0.1", dnsCache.get(hostname));
        List<String> changes = new ArrayList<>();
        dnsCache.addAddressChangeListener((host, oldIp, newIp) -> changes.add(host + " " + oldIp + " " + newIp));

        netUtilsMockedStatic.when(() -> NetUtils.getIpByHost(hostname, 0)).thenReturn("10.0.0.2");
        Assertions.assertEquals("10.0.0.1", dnsCache.get(hostname), "get() serves the cached IP until a refresh");
        Assertions.assertEquals("10.0.0.2", dnsCache.refreshNow(hostname));
        Assertions.assertEquals("10.0.0.2", dnsCache.get(hostname));
        Assertions.assertEquals(Collections.singletonList("be-0.be.test 10.0.0.1 10.0.0.2"), changes);
    }

    /**
     * Failing requests may all ask for a lookup; one per host per interval goes to DNS.
     */
    @Test
    public void testRefreshNowIsRateLimitedPerHost() throws Exception {
        String hostname = "be-0.be.test";
        netUtilsMockedStatic.when(() -> NetUtils.getIpByHost(hostname, 0)).thenReturn("10.0.0.1");
        dnsCache.get(hostname);
        dnsCache.refreshNow(hostname);
        dnsCache.refreshNow(hostname);
        netUtilsMockedStatic.verify(() -> NetUtils.getIpByHost(hostname, 0), Mockito.times(2));

        // Once the interval has passed, the host is looked up again.
        Field field = DNSCache.class.getDeclaredField("lastOnDemandRefreshNanos");
        field.setAccessible(true);
        @SuppressWarnings("unchecked")
        Map<String, Long> lastOnDemandRefreshNanos = (Map<String, Long>) field.get(dnsCache);
        lastOnDemandRefreshNanos.put(hostname,
                System.nanoTime() - TimeUnit.MILLISECONDS.toNanos(2 * DNSCache.MIN_ON_DEMAND_REFRESH_INTERVAL_MS));
        dnsCache.refreshNow(hostname);
        netUtilsMockedStatic.verify(() -> NetUtils.getIpByHost(hostname, 0), Mockito.times(3));
    }

    /**
     * While a Pod is recreated its name does not resolve for a moment: keep the cached IP and tell nobody.
     */
    @Test
    public void testRefreshNowKeepsCachedIpOnResolutionFailure() {
        String hostname = "be-0.be.test";
        netUtilsMockedStatic.when(() -> NetUtils.getIpByHost(hostname, 0)).thenReturn("10.0.0.1");
        dnsCache.get(hostname);
        List<String> changes = new ArrayList<>();
        dnsCache.addAddressChangeListener((host, oldIp, newIp) -> changes.add(newIp));

        netUtilsMockedStatic.when(() -> NetUtils.getIpByHost(hostname, 0))
                .thenThrow(new UnknownHostException("NXDOMAIN"));
        Assertions.assertEquals("10.0.0.1", dnsCache.refreshNow(hostname));
        Assertions.assertTrue(changes.isEmpty());
    }

    /**
     * The periodic refresh tells the listeners about a new IP too; an unchanged IP is no news.
     */
    @Test
    public void testPeriodicRefreshNotifiesListenersOfChangedIpsOnly() throws Exception {
        netUtilsMockedStatic.when(() -> NetUtils.getIpByHost("be-0.be.test", 0)).thenReturn("10.0.0.1");
        netUtilsMockedStatic.when(() -> NetUtils.getIpByHost("be-1.be.test", 0)).thenReturn("10.0.0.3");
        dnsCache.get("be-0.be.test");
        dnsCache.get("be-1.be.test");
        List<String> changes = new ArrayList<>();
        dnsCache.addAddressChangeListener((host, oldIp, newIp) -> changes.add(host + " " + oldIp + " " + newIp));

        netUtilsMockedStatic.when(() -> NetUtils.getIpByHost("be-0.be.test", 0)).thenReturn("10.0.0.2");
        Method refreshMethod = DNSCache.class.getDeclaredMethod("refresh");
        refreshMethod.setAccessible(true);
        refreshMethod.invoke(dnsCache);
        Assertions.assertEquals(Collections.singletonList("be-0.be.test 10.0.0.1 10.0.0.2"), changes);
    }

    /**
     * A heartbeat shares the queued lookup of its host and waits for it at most its bound; the lookup still runs.
     */
    @Test
    public void testQueuedLookupIsSharedAndWaitedForAtMostTheBound() throws Exception {
        String host = "be-0.be.test";
        ScheduledThreadPoolExecutor executor = Mockito.mock(ScheduledThreadPoolExecutor.class);
        try (MockedStatic<ThreadPoolManager> pools = Mockito.mockStatic(ThreadPoolManager.class)) {
            pools.when(() -> ThreadPoolManager.newDaemonScheduledThreadPool(1, "dns_cache_pool", true))
                    .thenReturn(executor);
            DNSCache cache = new DNSCache();
            netUtilsMockedStatic.when(() -> NetUtils.getIpByHost(host, 0)).thenReturn("10.0.0.2");
            CompletableFuture<Void> lookup = cache.refreshAsync(host);
            Assertions.assertSame(lookup, cache.refreshAsync(host));
            ArgumentCaptor<Runnable> queued = ArgumentCaptor.forClass(Runnable.class);
            Mockito.verify(executor).execute(queued.capture());

            // The worker is busy with other hosts: the heartbeat gives up after its wait, without a lookup of its own.
            long start = System.nanoTime();
            cache.refreshAndWait(host, 50);
            Assertions.assertTrue(System.nanoTime() - start >= TimeUnit.MILLISECONDS.toNanos(50));
            Assertions.assertFalse(lookup.isDone());
            Mockito.verify(executor, Mockito.times(1)).execute(Mockito.any());
            netUtilsMockedStatic.verify(() -> NetUtils.getIpByHost(host, 0), Mockito.never());

            queued.getValue().run();
            Assertions.assertTrue(lookup.isDone());
            Assertions.assertEquals("10.0.0.2", cache.get(host));
            // A finished lookup is unlisted, so the next request queues a new one.
            Assertions.assertNotSame(lookup, cache.refreshAsync(host));
            Mockito.verify(executor, Mockito.times(2)).execute(Mockito.any());
        }
    }

    /**
     * A resolver that answers at once gives the heartbeat the new IP within the same call.
     */
    @Test
    public void testRefreshAndWaitReturnsOnceTheLookupIsDone() throws Exception {
        String host = "be-0.be.test";
        ScheduledThreadPoolExecutor executor = Mockito.mock(ScheduledThreadPoolExecutor.class);
        Mockito.doAnswer(invocation -> {
            ((Runnable) invocation.getArgument(0)).run();
            return null;
        }).when(executor).execute(Mockito.any());
        try (MockedStatic<ThreadPoolManager> pools = Mockito.mockStatic(ThreadPoolManager.class)) {
            pools.when(() -> ThreadPoolManager.newDaemonScheduledThreadPool(1, "dns_cache_pool", true))
                    .thenReturn(executor);
            DNSCache cache = new DNSCache();
            netUtilsMockedStatic.when(() -> NetUtils.getIpByHost(host, 0)).thenReturn("10.0.0.1", "10.0.0.2");
            Assertions.assertEquals("10.0.0.1", cache.get(host));
            long start = System.nanoTime();
            cache.refreshAndWait(host, 60_000);
            Assertions.assertTrue(System.nanoTime() - start < TimeUnit.SECONDS.toNanos(30));
            Assertions.assertEquals("10.0.0.2", cache.get(host));
        }
    }

    /**
     * Another lookup holds the host's lock, as a periodic refresh does while the resolver hangs. The heartbeat's wait
     * still ends at its bound, and its lookup completes once the lock is free.
     */
    @SuppressWarnings("unchecked")
    @Test
    public void testRefreshAndWaitIsBoundedWhileTheHostIsLocked() throws Exception {
        // The lookup runs on the cache's own thread, which the static mock of this thread does not reach: use real DNS.
        netUtilsMockedStatic.close();
        netUtilsMockedStatic = null;
        DNSCache realDnsCache = new DNSCache();
        String host = "localhost";
        String realIp = realDnsCache.get(host);
        Field field = DNSCache.class.getDeclaredField("updateLocks");
        field.setAccessible(true);
        Object hostLock = ((Map<String, Object>) field.get(realDnsCache)).get(host);
        CountDownLatch locked = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        Thread holder = new Thread(() -> {
            synchronized (hostLock) {
                locked.countDown();
                try {
                    release.await(30, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        });
        holder.start();
        try {
            Assertions.assertTrue(locked.await(30, TimeUnit.SECONDS));
            long start = System.nanoTime();
            realDnsCache.refreshAndWait(host, 100);
            long waited = System.nanoTime() - start;
            Assertions.assertTrue(waited >= TimeUnit.MILLISECONDS.toNanos(100));
            // Waiting for the lock would have taken until the holder gives up, 30 seconds.
            Assertions.assertTrue(waited < TimeUnit.SECONDS.toNanos(10), "waited " + waited + " ns");
            CompletableFuture<Void> lookup = realDnsCache.refreshAsync(host);
            Assertions.assertFalse(lookup.isDone());
            release.countDown();
            lookup.get(30, TimeUnit.SECONDS);
            Assertions.assertEquals(realIp, realDnsCache.get(host));
        } finally {
            release.countDown();
            holder.join(30_000);
        }
    }

    /**
     * refreshAsync() looks the host up on the cache's own thread and returns at once.
     */
    @Test
    public void testRefreshAsyncLooksUpOnTheCacheThread() throws Exception {
        // The lookup runs on another thread, which the static mock of this thread does not reach: use real DNS.
        netUtilsMockedStatic.close();
        netUtilsMockedStatic = null;
        DNSCache realDnsCache = new DNSCache();
        String realIp = realDnsCache.get("localhost");
        Field field = DNSCache.class.getDeclaredField("cache");
        field.setAccessible(true);
        @SuppressWarnings("unchecked")
        Map<String, String> cache = (Map<String, String>) field.get(realDnsCache);
        cache.put("localhost", "192.0.2.1"); // a stale IP (TEST-NET-1)
        CountDownLatch changed = new CountDownLatch(1);
        AtomicReference<String> change = new AtomicReference<>();
        realDnsCache.addAddressChangeListener((host, oldIp, newIp) -> {
            change.set(host + " " + oldIp + " " + newIp);
            changed.countDown();
        });

        realDnsCache.refreshAsync("localhost");
        Assertions.assertTrue(changed.await(30, TimeUnit.SECONDS));
        Assertions.assertEquals("localhost 192.0.2.1 " + realIp, change.get());
        Assertions.assertEquals(realIp, realDnsCache.get("localhost"));
    }
}
