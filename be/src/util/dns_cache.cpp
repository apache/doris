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

#include "util/dns_cache.h"

#include <algorithm>
#include <iterator>

#include "common/config.h"
#include "service/backend_options.h"
#include "util/network_util.h"

namespace doris {

DNSCache::DNSCache() {
    refresh_thread = std::thread(&DNSCache::_refresh_cache, this);
}

DNSCache::DNSCache(Resolver resolver) : _resolver(std::move(resolver)) {}

DNSCache::~DNSCache() {
    {
        std::lock_guard<std::mutex> lk(_cv_mutex);
        stop_refresh = true;
    }
    _cv.notify_all();
    if (refresh_thread.joinable()) {
        refresh_thread.join();
    }
}

Status DNSCache::get(const std::string& hostname, std::string* ip) {
    {
        std::shared_lock<std::shared_mutex> lock(mutex);
        auto it = cache.find(hostname);
        if (it != cache.end()) {
            *ip = it->second;
            return Status::OK();
        }
    }
    // Update if not found
    RETURN_IF_ERROR(_update(hostname));
    {
        std::shared_lock<std::shared_mutex> lock(mutex);
        *ip = cache[hostname];
        return Status::OK();
    }
}

void DNSCache::refresh_async(const std::string& hostname) {
    if (is_valid_ip(hostname)) {
        return;
    }
    auto now = std::chrono::steady_clock::now();
    {
        std::lock_guard<std::mutex> lk(_cv_mutex);
        auto [it, inserted] = _last_on_demand_refresh.try_emplace(hostname, now);
        if (!inserted) {
            if (now - it->second < kMinOnDemandRefreshInterval) {
                return;
            }
            it->second = now;
        }
        _pending_refresh.insert(hostname);
    }
    _cv.notify_all();
}

Status DNSCache::_lookup(const std::string& hostname, std::string* ip) {
    return _resolver ? _resolver(hostname, *ip, BackendOptions::is_bind_ipv6())
                     : hostname_to_ip(hostname, *ip, BackendOptions::is_bind_ipv6());
}

// Resolve hostname to IP address, similar to Java's DNSCache.resolveHostname.
// If resolution fails, falls back to cached IP if available.
// Returns the resolved IP, or cached IP on failure, or empty string if no cache available.
std::string DNSCache::_resolve_hostname(const std::string& hostname) {
    // Get cached IP first (if any)
    std::string cached_ip;
    {
        std::shared_lock<std::shared_mutex> lock(mutex);
        auto it = cache.find(hostname);
        if (it != cache.end()) {
            cached_ip = it->second;
        }
    }

    // Try to resolve hostname
    std::string resolved_ip;
    Status status = _lookup(hostname, &resolved_ip);

    if (!status.ok() || resolved_ip.empty()) {
        // Resolution failed
        if (!cached_ip.empty()) {
            LOG(WARNING) << "Failed to resolve hostname " << hostname
                         << ", use cached ip: " << cached_ip;
            return cached_ip;
        } else {
            LOG(WARNING) << "Failed to resolve hostname " << hostname << ", no cached ip available";
            return "";
        }
    }

    return resolved_ip;
}

Status DNSCache::_update(const std::string& hostname) {
    std::string real_ip = _resolve_hostname(hostname);
    if (real_ip.empty()) {
        return Status::InternalError("Failed to resolve hostname {} and no cached ip available",
                                     hostname);
    }

    std::unique_lock<std::shared_mutex> lock(mutex);
    auto it = cache.find(hostname);
    if (it == cache.end() || it->second != real_ip) {
        cache[hostname] = real_ip;
        LOG(INFO) << "update hostname " << hostname << "'s ip to " << real_ip;
    }
    return Status::OK();
}

void DNSCache::_refresh_once() {
    std::unordered_set<std::string> keys;
    {
        std::shared_lock<std::shared_mutex> lock(mutex);
        std::ranges::transform(cache, std::inserter(keys, keys.end()),
                               [](const auto& pair) { return pair.first; });
    }
    for (const auto& key : keys) {
        Status st = _update(key);
        if (!st.ok()) {
            LOG(WARNING) << "Failed to update DNS cache for hostname " << key << ": "
                         << st.to_string();
        }
    }
}

void DNSCache::_refresh_pending() {
    std::unordered_set<std::string> hostnames;
    {
        std::lock_guard<std::mutex> lk(_cv_mutex);
        hostnames.swap(_pending_refresh);
        // A time older than the interval limits nothing: refresh_async() queues its host as if it
        // had no time. Drop such times, or the map keeps every hostname that ever failed. Example:
        // be-3 fails a call once and is then scaled in; without this, its time would stay for the
        // life of the process.
        auto now = std::chrono::steady_clock::now();
        std::erase_if(_last_on_demand_refresh, [now](const auto& entry) {
            return now - entry.second >= kMinOnDemandRefreshInterval;
        });
    }
    for (const auto& hostname : hostnames) {
        if (stop_refresh.load(std::memory_order_acquire)) {
            break;
        }
        {
            std::shared_lock<std::shared_mutex> lock(mutex);
            if (!cache.contains(hostname)) {
                // Never resolved here. Its next get() resolves it on the caller's thread; publishing
                // a lookup made here as well could overwrite that newer answer with an older one.
                continue;
            }
        }
        std::string ip;
        if (!_lookup(hostname, &ip).ok() || ip.empty()) {
            // The name of a recreated Pod is missing for a moment: keep the cached IP.
            continue;
        }
        // Store the fresh IP the way _update() does. Nothing removes a host from the cache, so it
        // is still cached. A get() that missed the cache before the host was added can still store
        // its own lookup after this one, as it can after the periodic refresh: the last store wins,
        // and if that is a stale IP, the next call that fails on it queues another lookup.
        std::unique_lock<std::shared_mutex> lock(mutex);
        auto it = cache.find(hostname);
        DORIS_CHECK(it != cache.end());
        if (it->second != ip) {
            it->second = ip;
            LOG(INFO) << "update hostname " << hostname << "'s ip to " << ip;
        }
    }
}

void DNSCache::_refresh_cache() {
    auto next_deadline = [] {
        // set_config can roll back the proposed interval if persistence fails.
        std::lock_guard<std::mutex> lock(*config::get_mutable_string_config_lock());
        return std::chrono::steady_clock::now() +
               std::chrono::seconds(config::dns_cache_refresh_interval_seconds);
    };
    auto next_refresh = next_deadline();
    while (!stop_refresh) {
        {
            std::unique_lock<std::mutex> lk(_cv_mutex);
            // Wake up for the next periodic refresh, for a hostname queued by refresh_async(),
            // or when the destructor signals stop.
            _cv.wait_until(lk, next_refresh,
                           [this] { return stop_refresh.load() || !_pending_refresh.empty(); });
        }
        if (stop_refresh) {
            break;
        }
        _refresh_pending();
        if (std::chrono::steady_clock::now() >= next_refresh) {
            _refresh_once();
            next_refresh = next_deadline();
        }
    }
}

} // end of namespace doris
