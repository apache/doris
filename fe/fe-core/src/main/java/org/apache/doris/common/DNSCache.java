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

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.lang.reflect.Field;
import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ScheduledExecutorService;

/**
 * DNSCache is a class that caches DNS lookups and periodically refreshes them.
 * It uses a ConcurrentHashMap to store the hostname to IP address mappings and a ScheduledExecutorService
 * to periodically refresh these mappings.
 *
 * <p>Callers that see a host stop answering can also ask for a lookup right away (refreshNow / refreshAsync):
 * a BE Pod recreated in Kubernetes keeps its host name but gets a new IP, and the periodic refresh would leave
 * every connection dialing the old IP for up to a minute.
 */
public class DNSCache {
    private static final Logger LOG = LogManager.getLogger(DNSCache.class);

    // Failing requests can ask for a lookup on every call; one lookup per host per second is enough to see a new IP.
    static final long MIN_ON_DEMAND_REFRESH_INTERVAL_MS = 1000;

    // The JVM's own cache of host name lookups. Its TTL (networkaddress.cache.ttl) is fixed at the first lookup of
    // the process, which Log4j makes while DorisFE is loaded, before any FE code runs: it is the JDK default of 30
    // seconds whatever FE sets afterwards. This class is the cache for its hosts, so its lookups skip the JVM's;
    // otherwise a lookup made because a host moved would return the IP the JVM saw up to 30 seconds earlier.
    private static final Map<String, ?> JVM_LOOKUP_CACHE = openJvmLookupCache();

    /** Told about a host whose cached IP changed, after the cache holds the new IP. */
    public interface AddressChangeListener {
        void onAddressChanged(String hostname, String oldIp, String newIp);
    }

    private final ConcurrentHashMap<String, String> cache = new ConcurrentHashMap<>();
    // hostname -> when the last on-demand lookup of it was claimed
    private final ConcurrentHashMap<String, Long> lastOnDemandRefreshMs = new ConcurrentHashMap<>();
    // hostname -> lock that orders the lookups and cache updates of that host
    private final ConcurrentHashMap<String, Object> updateLocks = new ConcurrentHashMap<>();
    private final Set<String> pendingRefreshes = ConcurrentHashMap.newKeySet();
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
     * Look the hostname up now instead of waiting for the periodic refresh, and return the cached IP afterwards.
     * A failed lookup keeps the cached IP, as the periodic refresh does. At most one on-demand lookup of a host
     * runs per {@link #MIN_ON_DEMAND_REFRESH_INTERVAL_MS}; other calls in that window just return the cached IP.
     * The lookup blocks the caller, so RPC paths use {@link #refreshAsync(String)}.
     */
    public String refreshNow(String hostname) {
        update(hostname, true);
        return get(hostname);
    }

    /** Same as {@link #refreshNow(String)}, but the lookup runs on the cache's own thread. */
    public void refreshAsync(String hostname) {
        // Keep one job per host, including while the resolver is blocked.
        if (pendingRefreshes.add(hostname)) {
            executor.execute(() -> {
                try {
                    update(hostname, true);
                } finally {
                    pendingRefreshes.remove(hostname);
                }
            });
        }
    }

    @SuppressWarnings("unchecked")
    private static Map<String, ?> openJvmLookupCache() {
        try {
            Field field = InetAddress.class.getDeclaredField("cache");
            field.setAccessible(true);
            return (Map<String, ?>) field.get(null);
        } catch (ReflectiveOperationException | RuntimeException e) {
            // The default fe.conf starts the JVM with --add-opens=java.base/java.net=ALL-UNNAMED, which allows this.
            LOG.warn("DNSCache cannot skip the JVM's own DNS cache; a host's new IP can be seen up to 30 seconds late",
                    e);
            return null;
        }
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
        if (JVM_LOOKUP_CACHE != null) {
            JVM_LOOKUP_CACHE.remove(hostname);
        }
        try {
            String ip = NetUtils.getIpByHost(hostname, 0);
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
                long now = System.currentTimeMillis();
                Long last = lastOnDemandRefreshMs.get(hostname);
                if (last != null && now - last < MIN_ON_DEMAND_REFRESH_INTERVAL_MS) {
                    return;
                }
                lastOnDemandRefreshMs.put(hostname, now);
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
