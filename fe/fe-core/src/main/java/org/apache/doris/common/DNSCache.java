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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Throwables;
import org.apache.commons.validator.routines.InetAddressValidator;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * DNSCache is a class that caches DNS lookups and periodically refreshes them.
 * It uses a ConcurrentHashMap to store the hostname to IP address mappings and a ScheduledExecutorService
 * to periodically refresh these mappings.
 *
 * <p>Callers that see a host stop answering can also ask for a lookup right away (refreshAsync, or refreshAndWait
 * with a bounded wait):
 * a BE Pod recreated in Kubernetes keeps its host name but gets a new IP, and the periodic refresh would leave
 * every connection dialing the old IP for up to a minute.
 *
 * <p>Lookups bypass the JVM's own lookup cache, which keeps an answer for 30 seconds and a failure for 10, and
 * leave that cache alone, except that a host whose IP changed is dropped from it: other FE connections that dial
 * the host by name, such as agent Thrift clients, then resolve it again instead of reusing the old IP.
 */
public class DNSCache {
    private static final Logger LOG = LogManager.getLogger(DNSCache.class);

    // Failing requests can ask for a lookup on every call; one lookup per host per second is enough to see a new IP.
    static final long MIN_ON_DEMAND_REFRESH_INTERVAL_MS = 1000;

    // FE cannot shorten the JVM's cache times: the JVM fixes them at the first lookup of the process, which Log4j
    // makes while DorisFE is loaded, before any FE code runs. So lookups go to the JVM's name service directly.
    // Null without --add-opens=java.base/java.net=ALL-UNNAMED, which start_fe.sh adds.
    private static final JvmNameService JVM_NAME_SERVICE = JvmNameService.open();

    /** Told about a host whose cached IP changed, after the cache holds the new IP. */
    public interface AddressChangeListener {
        void onAddressChanged(String hostname, String oldIp, String newIp);
    }

    private final ConcurrentHashMap<String, String> cache = new ConcurrentHashMap<>();
    // hostname -> System.nanoTime() of its last on-demand lookup. A monotonic clock: after the wall clock is stepped
    // back, now - last would stay negative and hold every on-demand lookup of the host until the clock caught up.
    private final ConcurrentHashMap<String, Long> lastOnDemandRefreshNanos = new ConcurrentHashMap<>();
    // hostname -> lock that orders the lookups and cache updates of that host
    private final ConcurrentHashMap<String, Object> updateLocks = new ConcurrentHashMap<>();
    // hostname -> its queued or running on-demand lookup, which later requests share instead of queuing another
    private final ConcurrentHashMap<String, CompletableFuture<Void>> pendingRefreshes = new ConcurrentHashMap<>();
    private final List<AddressChangeListener> listeners = new CopyOnWriteArrayList<>();
    private final ScheduledExecutorService executor = ThreadPoolManager.newDaemonScheduledThreadPool(1,
            "dns_cache_pool", true);

    /**
     * Check if the enable_fqdn_mode configuration is set.
     * If it is, it schedules a task to refresh the DNS cache every 60 seconds,
     * starting after an initial delay of 120 seconds.
     */
    public void start() {
        if (Config.enable_fqdn_mode) {
            executor.scheduleAtFixedRate(this::refresh, 120, 60, java.util.concurrent.TimeUnit.SECONDS);
        }
    }

    public void addAddressChangeListener(AddressChangeListener listener) {
        listeners.add(listener);
    }

    /**
     * The get method retrieves the IP address for a given hostname from the cache.
     * If the hostname is not in the cache, it resolves the hostname to an IP address and stores it in the cache.
     *
     * @param hostname The hostname for which to get the IP address.
     * @return The IP address for the given hostname.
     */
    public String get(String hostname) {
        String ip = cache.get(hostname);
        if (ip != null) {
            return ip;
        }
        // A first lookup can race a refresh triggered by follower replay.
        synchronized (updateLocks.computeIfAbsent(hostname, host -> new Object())) {
            return cache.computeIfAbsent(hostname, this::resolveHostname);
        }
    }

    /**
     * Look the hostname up on the calling thread, then return the cached IP. A failed lookup keeps the cached IP, as
     * the periodic refresh does, and at most one on-demand lookup of a host runs per
     * {@link #MIN_ON_DEMAND_REFRESH_INTERVAL_MS}. Tests use it so that their static mocks apply; production callers
     * use {@link #refreshAsync(String)} or {@link #refreshAndWait(String, long)}, which never block on the resolver.
     */
    @VisibleForTesting
    String refreshNow(String hostname) {
        update(hostname, true);
        return get(hostname);
    }

    /**
     * Look the hostname up on the cache's own thread instead of waiting for the periodic refresh, and return at once.
     * While a lookup of the host is queued or running, later calls share it. A failed lookup keeps the cached IP, and
     * at most one on-demand lookup of a host runs per {@link #MIN_ON_DEMAND_REFRESH_INTERVAL_MS}.
     *
     * @return the lookup, completed once the cache holds its result
     */
    public CompletableFuture<Void> refreshAsync(String hostname) {
        CompletableFuture<Void> lookup = new CompletableFuture<>();
        CompletableFuture<Void> pending = pendingRefreshes.putIfAbsent(hostname, lookup);
        if (pending != null) {
            return pending;
        }
        executor.execute(() -> {
            try {
                update(hostname, true);
            } finally {
                // Unlist the lookup before completing it, so that a caller woken by it can queue a new one.
                pendingRefreshes.remove(hostname, lookup);
                lookup.complete(null);
            }
        });
        return lookup;
    }

    /**
     * {@link #refreshAsync(String)}, then wait for the lookup at most maxWaitMs. A heartbeat uses this: a resolver
     * that does not answer, or another lookup holding the host's lock, must not hold the heartbeat round, which waits
     * for every handler before journaling. When the wait times out the lookup goes on, and later calls see its result.
     */
    public void refreshAndWait(String hostname, long maxWaitMs) {
        try {
            refreshAsync(hostname).get(maxWaitMs, TimeUnit.MILLISECONDS);
        } catch (TimeoutException e) {
            LOG.info("DNS lookup of {} did not finish within {} ms, keep using the cached IP", hostname, maxWaitMs);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (ExecutionException e) {
            // refreshAsync() completes the lookup normally, also when update() throws.
            throw new IllegalStateException(e);
        }
    }

    /**
     * The JVM's name service and its lookup cache, members of java.net.InetAddress in JDK 17, the version start_fe.sh
     * requires. A lookup here neither reads nor fills the cache, so its failure does not become the cached answer
     * of other code that resolves the host, as InetAddress.getByName would make it for 10 seconds.
     */
    private static final class JvmNameService {
        private final Object nameService;
        private final Method lookupAllHostAddr;
        private final Map<String, ?> lookupCache;

        private JvmNameService(Object nameService, Method lookupAllHostAddr, Map<String, ?> lookupCache) {
            this.nameService = nameService;
            this.lookupAllHostAddr = lookupAllHostAddr;
            this.lookupCache = lookupCache;
        }

        @SuppressWarnings("unchecked")
        static JvmNameService open() {
            try {
                Field nameServiceField = InetAddress.class.getDeclaredField("nameService");
                nameServiceField.setAccessible(true);
                Method lookup = Class.forName("java.net.InetAddress$NameService")
                        .getDeclaredMethod("lookupAllHostAddr", String.class);
                lookup.setAccessible(true);
                Field cacheField = InetAddress.class.getDeclaredField("cache");
                cacheField.setAccessible(true);
                return new JvmNameService(nameServiceField.get(null), lookup, (Map<String, ?>) cacheField.get(null));
            } catch (ReflectiveOperationException | RuntimeException e) {
                LOG.warn("DNSCache cannot bypass the JVM's own DNS cache; a host's new IP can be seen up to 30 seconds "
                        + "late. Start FE with --add-opens=java.base/java.net=ALL-UNNAMED, as start_fe.sh does", e);
                return null;
            }
        }

        // The first address, as InetAddress.getByName picks it from the same name service.
        String lookUp(String hostname) throws UnknownHostException {
            try {
                return ((InetAddress[]) lookupAllHostAddr.invoke(nameService, hostname))[0].getHostAddress();
            } catch (InvocationTargetException e) {
                Throwables.throwIfInstanceOf(e.getCause(), UnknownHostException.class);
                Throwables.throwIfUnchecked(e.getCause());
                throw new IllegalStateException(e.getCause());
            } catch (IllegalAccessException e) {
                // open() made the method accessible.
                throw new IllegalStateException(e);
            }
        }

        void forget(String hostname) {
            lookupCache.remove(hostname);
        }
    }

    private static String lookUp(String hostname) throws UnknownHostException {
        // An IP literal, such as the host of a BE added by IP, needs no lookup: InetAddress.getByName parses it without
        // the name service and without its cache. The name service may not know it: with -Djdk.net.hosts.file, a line
        // "10.0.0.1 be-0.example" resolves be-0.example but not 10.0.0.1.
        if (JVM_NAME_SERVICE == null || InetAddressValidator.getInstance().isValid(hostname)) {
            return NetUtils.getIpByHost(hostname, 0);
        }
        return JVM_NAME_SERVICE.lookUp(hostname);
    }

    /**
     * The resolveHostname method resolves a hostname to an IP address.
     * If the hostname cannot be resolved, it returns an empty string.
     *
     * @param hostname The hostname to resolve.
     * @return The IP address for the given hostname, or an empty string if the hostname cannot be resolved.
     */
    private String resolveHostname(String hostname) {
        String cachedIp = cache.get(hostname);
        try {
            String ip = lookUp(hostname);
            if (ip == null || ip.isEmpty()) {
                if (cachedIp != null && !cachedIp.isEmpty()) {
                    LOG.warn("Failed to resolve hostname {}, use cached ip: {}", hostname, cachedIp);
                    return cachedIp;
                } else {
                    LOG.warn("Failed to resolve hostname {}, no cached ip available", hostname);
                    return "";
                }
            }
            return ip;
        } catch (UnknownHostException e) {
            if (cachedIp != null && !cachedIp.isEmpty()) {
                LOG.warn("Failed to resolve hostname {}, use cached ip: {}", hostname, cachedIp);
                return cachedIp;
            } else {
                LOG.warn("Failed to resolve hostname {}, no cached ip available", hostname);
                return "";
            }
        }
    }

    /**
     * Resolve the hostname and store the result. When the IP of a host that had one changes, tell the listeners,
     * so that connections to the old IP are dropped. Updates of one host are ordered, so that a slow lookup that
     * finishes late cannot put back an IP that a newer lookup already replaced.
     */
    private void update(String hostname, boolean onDemand) {
        synchronized (updateLocks.computeIfAbsent(hostname, host -> new Object())) {
            if (onDemand) {
                long now = System.nanoTime();
                Long last = lastOnDemandRefreshNanos.get(hostname);
                if (last != null && now - last < TimeUnit.MILLISECONDS.toNanos(MIN_ON_DEMAND_REFRESH_INTERVAL_MS)) {
                    return;
                }
                lastOnDemandRefreshNanos.put(hostname, now);
            }
            String newIp = resolveHostname(hostname);
            String oldIp = cache.put(hostname, newIp);
            // Deliver transitions in order. The listener only starts shutdown and never waits for RPCs.
            notifyAddressChange(hostname, oldIp, newIp);
        }
    }

    private void notifyAddressChange(String hostname, String oldIp, String newIp) {
        if (newIp.equals(oldIp) || (oldIp == null && newIp.isEmpty())) {
            return;
        }
        LOG.info("IP for hostname {} has changed from {} to {}", hostname, oldIp, newIp);
        if (oldIp == null || oldIp.isEmpty()) {
            // Nothing can be connected to a host that never resolved.
            return;
        }
        if (JVM_NAME_SERVICE != null) {
            // The JVM may still hold the old IP for this name for up to 30 seconds.
            JVM_NAME_SERVICE.forget(hostname);
        }
        for (AddressChangeListener listener : listeners) {
            try {
                listener.onAddressChanged(hostname, oldIp, newIp);
            } catch (RuntimeException e) {
                LOG.warn("Failed to handle the new IP {} of hostname {}", newIp, hostname, e);
            }
        }
    }

    /**
     * The refresh method periodically refreshes the DNS cache.
     * It iterates over each hostname in the cache, resolves the hostname to an IP address,
     * and compares it with the current IP address in the cache.
     * If they are different, it updates the cache with the new IP address and logs the change.
     */
    private void refresh() {
        for (String hostname : cache.keySet()) {
            update(hostname, false);
        }
    }
}
