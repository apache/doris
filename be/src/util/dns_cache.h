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

#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <functional>
#include <iostream>
#include <mutex>
#include <shared_mutex>
#include <string>
#include <thread>
#include <unordered_map>
#include <unordered_set>

#include "common/status.h"

namespace doris {

// Same as
// fe/fe-core/src/main/java/org/apache/doris/common/DNSCache.java
class DNSCache {
public:
    // (hostname, out_ip, is_ipv6) -> Status
    using Resolver = std::function<Status(const std::string&, std::string&, bool)>;

    DNSCache();

    // Test-only constructor: uses a custom resolver and does NOT start the
    // background refresh thread. Call refresh_pending_for_test() to run the
    // lookups queued by refresh_async().
    explicit DNSCache(Resolver resolver);

    ~DNSCache();

    // get ip by hostname
    Status get(const std::string& hostname, std::string* ip);

    // Ask the refresh thread to look hostname up again now instead of at its next periodic round,
    // and return at once: callers may run on bthreads, which must not block on getaddrinfo.
    // Callers use it when a connection to the cached IP stops working; a backend Pod recreated
    // in Kubernetes keeps its hostname but gets a new IP. At most one such lookup per hostname
    // is queued per kMinOnDemandRefreshInterval. A failed lookup keeps the cached IP. Only a
    // cached hostname is looked up: one that is not cached yet is resolved by its next get().
    void refresh_async(const std::string& hostname);

    static constexpr std::chrono::milliseconds kMinOnDemandRefreshInterval {1000};

private:
    // Resolve hostname to IP address.
    // If resolution fails, falls back to cached IP if available.
    // Returns the resolved IP, or cached IP on failure, or empty string if no cache available.
    std::string _resolve_hostname(const std::string& hostname);

    // One lookup through the resolver (the test one, or getaddrinfo), no caching.
    Status _lookup(const std::string& hostname, std::string* ip);

    // update the ip of hostname in cache
    Status _update(const std::string& hostname);

    // one refresh cycle: update every cached hostname
    void _refresh_once();

    // look up every cached hostname queued by refresh_async(); only a successful lookup changes
    // the cache, and it only updates the IP of a cached hostname. Also drops the refresh_async()
    // times that no longer limit anything.
    void _refresh_pending();

    // a function for refresh daemon thread
    // update cache at fix internal
    void _refresh_cache();

    // ── test helpers (accessible via friend class DNSCacheTest) ──────────────
    size_t size_for_test() const {
        std::shared_lock<std::shared_mutex> lock(mutex);
        return cache.size();
    }

    // Run the lookups queued by refresh_async() synchronously.
    void refresh_pending_for_test() { _refresh_pending(); }

    size_t pending_refresh_size_for_test() {
        std::lock_guard<std::mutex> lk(_cv_mutex);
        return _pending_refresh.size();
    }

    friend class DNSCacheTest;

private:
    Resolver _resolver; // null → use global hostname_to_ip
    // hostname -> ip
    std::unordered_map<std::string, std::string> cache;
    mutable std::shared_mutex mutex;
    std::thread refresh_thread;
    // Protects stop_refresh, _pending_refresh and _last_on_demand_refresh, and signals
    // _refresh_cache to wake early on destroy or for an on-demand lookup.
    std::mutex _cv_mutex;
    // hostnames queued by refresh_async()
    std::unordered_set<std::string> _pending_refresh;
    // hostname -> when refresh_async() last queued it. _refresh_pending(), which runs at least once
    // per refresh period, drops the times older than kMinOnDemandRefreshInterval.
    std::unordered_map<std::string, std::chrono::steady_clock::time_point> _last_on_demand_refresh;
    std::condition_variable _cv;
    std::atomic<bool> stop_refresh {false};
};

} // end of namespace doris
