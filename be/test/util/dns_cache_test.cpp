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

#include <gtest/gtest-message.h>
#include <gtest/gtest-test-part.h>

#include <chrono>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <string>
#include <thread>

#include "gtest/gtest_pred_impl.h"

namespace doris {

class DNSCacheTest : public testing::Test {
public:
    DNSCacheTest() = default;
    ~DNSCacheTest() override = default;

protected:
    // Build a resolver whose failure behaviour can be flipped at runtime.
    static DNSCache::Resolver make_resolver(const bool* should_fail,
                                            const std::string& ip = "1.2.3.4") {
        return [should_fail, ip](const std::string&, std::string& out, bool) -> Status {
            if (*should_fail) {
                return Status::InternalError("mock failure");
            }
            out = ip;
            return Status::OK();
        };
    }

    // Build a resolver that counts its invocations.
    static DNSCache::Resolver make_counting_resolver(const bool* should_fail, int* calls,
                                                     const std::string& ip = "1.2.3.4") {
        return [should_fail, calls, ip](const std::string&, std::string& out, bool) -> Status {
            ++(*calls);
            if (*should_fail) {
                return Status::InternalError("mock failure");
            }
            out = ip;
            return Status::OK();
        };
    }
};

// ── on-demand refresh ────────────────────────────────────────────────────────

// A recreated Pod keeps its hostname and gets a new IP: refresh_async() picks the new IP up
// without waiting for the periodic refresh.
TEST_F(DNSCacheTest, refresh_async_picks_up_new_ip) {
    std::string current_ip = "10.0.0.1";
    DNSCache cache([&current_ip](const std::string&, std::string& out, bool) {
        out = current_ip;
        return Status::OK();
    });
    std::string ip;
    ASSERT_TRUE(cache.get("be-0.be.test", &ip).ok());
    ASSERT_EQ("10.0.0.1", ip);

    current_ip = "10.0.0.2";
    ASSERT_TRUE(cache.get("be-0.be.test", &ip).ok());
    EXPECT_EQ("10.0.0.1", ip) << "get() serves the cached IP until something refreshes it";

    cache.refresh_async("be-0.be.test");
    EXPECT_EQ(1U, cache.pending_refresh_size_for_test());
    cache.refresh_pending_for_test();
    EXPECT_EQ(0U, cache.pending_refresh_size_for_test());
    ASSERT_TRUE(cache.get("be-0.be.test", &ip).ok());
    EXPECT_EQ("10.0.0.2", ip);
}

// Every failing request may ask for a lookup; one per hostname per interval is queued.
TEST_F(DNSCacheTest, refresh_async_is_rate_limited_per_host) {
    int resolver_calls = 0;
    bool should_fail = false;
    DNSCache cache(make_counting_resolver(&should_fail, &resolver_calls));
    std::string ip;
    ASSERT_TRUE(cache.get("host-a.test", &ip).ok());
    ASSERT_TRUE(cache.get("host-b.test", &ip).ok());
    ASSERT_EQ(2, resolver_calls);

    cache.refresh_async("host-a.test");
    cache.refresh_async("host-a.test");
    cache.refresh_async("host-b.test");
    EXPECT_EQ(2U, cache.pending_refresh_size_for_test());
    cache.refresh_pending_for_test();
    EXPECT_EQ(4, resolver_calls) << "one lookup per host";

    // Still inside the interval: nothing is queued.
    cache.refresh_async("host-a.test");
    EXPECT_EQ(0U, cache.pending_refresh_size_for_test());

    // Once the interval has passed, the host can be queued again.
    {
        std::lock_guard<std::mutex> lk(cache._cv_mutex);
        cache._last_on_demand_refresh["host-a.test"] -= 2 * DNSCache::kMinOnDemandRefreshInterval;
    }
    cache.refresh_async("host-a.test");
    EXPECT_EQ(1U, cache.pending_refresh_size_for_test());
    cache.refresh_pending_for_test();
    EXPECT_EQ(5, resolver_calls);
}

// An IP literal has nothing to look up.
TEST_F(DNSCacheTest, refresh_async_ignores_ip_literals) {
    int resolver_calls = 0;
    bool should_fail = false;
    DNSCache cache(make_counting_resolver(&should_fail, &resolver_calls));
    cache.refresh_async("10.0.0.1");
    cache.refresh_async("::1");
    EXPECT_EQ(0U, cache.pending_refresh_size_for_test());
    EXPECT_EQ(0, resolver_calls);
}

// While a Pod is recreated its name does not resolve for a moment. An on-demand lookup in that
// window keeps the cached IP.
TEST_F(DNSCacheTest, refresh_async_failure_keeps_ip) {
    bool should_fail = false;
    DNSCache cache(make_resolver(&should_fail));
    std::string ip;
    ASSERT_TRUE(cache.get("be-0.be.test", &ip).ok());

    should_fail = true;
    cache.refresh_async("be-0.be.test");
    cache.refresh_pending_for_test();
    ASSERT_TRUE(cache.get("be-0.be.test", &ip).ok());
    EXPECT_EQ("1.2.3.4", ip);
    EXPECT_EQ(1U, cache.size_for_test());
}

// An on-demand lookup only updates a cached hostname. One that is not cached is resolved by its
// next get() on the caller's thread; publishing a lookup made here too could put back an older
// answer than get()'s.
TEST_F(DNSCacheTest, refresh_async_skips_hosts_that_are_not_cached) {
    int resolver_calls = 0;
    bool should_fail = false;
    DNSCache cache(make_counting_resolver(&should_fail, &resolver_calls));
    cache.refresh_async("never-resolved.test");
    EXPECT_EQ(1U, cache.pending_refresh_size_for_test());
    cache.refresh_pending_for_test();
    EXPECT_EQ(0, resolver_calls) << "no lookup for a host that is not cached";
    EXPECT_EQ(0U, cache.size_for_test()) << "the host is not added";
}

// refresh_async() keeps a host's time only to rate-limit it, and a time older than the interval
// limits nothing. The refresh thread drops such times, so that the map does not keep every host
// that ever failed, such as a peer that was then scaled in.
TEST_F(DNSCacheTest, refresh_async_times_expire_after_the_interval) {
    bool should_fail = false;
    DNSCache cache(make_resolver(&should_fail));
    std::string ip;
    ASSERT_TRUE(cache.get("retired.test", &ip).ok());
    ASSERT_TRUE(cache.get("live.test", &ip).ok());
    cache.refresh_async("retired.test");
    cache.refresh_async("live.test");
    cache.refresh_pending_for_test();
    {
        std::lock_guard<std::mutex> lk(cache._cv_mutex);
        EXPECT_EQ(2U, cache._last_on_demand_refresh.size())
                << "a time inside the interval still limits its host";
        cache._last_on_demand_refresh["retired.test"] -= 2 * DNSCache::kMinOnDemandRefreshInterval;
    }

    cache.refresh_pending_for_test();
    {
        std::lock_guard<std::mutex> lk(cache._cv_mutex);
        EXPECT_FALSE(cache._last_on_demand_refresh.contains("retired.test"));
        EXPECT_TRUE(cache._last_on_demand_refresh.contains("live.test"));
    }

    // Dropping the time changes nothing else: the host's next failure is queued again.
    cache.refresh_async("retired.test");
    EXPECT_EQ(1U, cache.pending_refresh_size_for_test());
}

// The background thread serves a queued hostname right away instead of at its next periodic
// round (60 seconds by default).
TEST_F(DNSCacheTest, refresh_thread_serves_queued_host_promptly) {
    DNSCache cache;
    std::string ip;
    ASSERT_TRUE(cache.get("localhost", &ip).ok());
    const std::string real_ip = ip;
    {
        std::unique_lock<std::shared_mutex> lock(cache.mutex);
        cache.cache["localhost"] = "192.0.2.1"; // a stale IP (TEST-NET-1)
    }
    cache.refresh_async("localhost");
    auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(30);
    while (std::chrono::steady_clock::now() < deadline) {
        ASSERT_TRUE(cache.get("localhost", &ip).ok());
        if (ip == real_ip) {
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    EXPECT_EQ(real_ip, ip);
}

// The refresh thread waits for its next period on a condition variable: the destructor wakes it
// instead of waiting for the period (60 seconds by default) to end.
TEST_F(DNSCacheTest, destructor_wakes_refresh_thread) {
    auto cache = std::make_unique<DNSCache>();
    std::string ip;
    ASSERT_TRUE(cache->get("localhost", &ip).ok());
    const std::string real_ip = ip;
    {
        std::unique_lock<std::shared_mutex> lock(cache->mutex);
        cache->cache["localhost"] = "192.0.2.1"; // a stale IP (TEST-NET-1)
    }
    // Once the thread has served this lookup, it goes back to waiting for its next period.
    cache->refresh_async("localhost");
    auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(30);
    do {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
        ASSERT_TRUE(cache->get("localhost", &ip).ok());
    } while (ip != real_ip && std::chrono::steady_clock::now() < deadline);
    ASSERT_EQ(real_ip, ip);
    // Let it reach the wait. A destructor that ran earlier would stop the thread before it waits,
    // and this test would pass without the wake-up.
    std::this_thread::sleep_for(std::chrono::milliseconds(100));

    auto start = std::chrono::steady_clock::now();
    cache.reset();
    EXPECT_LT(std::chrono::steady_clock::now() - start, std::chrono::seconds(30));
}

} // end of namespace doris
