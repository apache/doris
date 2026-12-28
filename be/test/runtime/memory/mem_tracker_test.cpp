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

#include <gtest/gtest-message.h>
#include <gtest/gtest-test-part.h>

#include <atomic>
#include <barrier>
#include <future>
#include <memory>

#include "gtest/gtest_pred_impl.h"
#include "runtime/memory/mem_tracker_limiter.h"

namespace doris {

TEST(MemTrackerTest, SingleTrackerNoLimit) {
    auto t = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::GLOBAL, "UT");
    EXPECT_FALSE(t->limit() >= 0);
    t->consume(10);
    EXPECT_EQ(t->consumption(), 10);
    t->consume(10);
    EXPECT_EQ(t->consumption(), 20);
    t->release(15);
    EXPECT_EQ(t->consumption(), 5);
    t->release(5);
}

TEST(MemTrackerTest, SingleTrackerWithLimit) {
    auto t = std::make_unique<MemTrackerLimiter>(MemTrackerLimiter::Type::GLOBAL, "limit tracker",
                                                 11);
    t->consume(10);
    EXPECT_EQ(t->consumption(), 10);
    t->consume(10);
    EXPECT_EQ(t->consumption(), 20);
    t->release(15);
    EXPECT_EQ(t->consumption(), 5);
    t->release(5);
}

TEST(MemTrackerTest, ReserveReclaimsOnlyAsNeededAndSkipsRecursiveCalls) {
    struct Cache final : MemTrackerLimiter::Reclaimable {
        explicit Cache(MemTrackerLimiter& owner) : tracker(owner) {}
        void release_idle() override {
            // A nested allocation cannot re-enter the cache that is freeing memory.
            if (++calls == 1) {
                EXPECT_FALSE(tracker.try_reserve(1));
                tracker.release(16);
            }
        }
        MemTrackerLimiter& tracker;
        int calls = 0;
    };

    auto tracker = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "reserve", 32);
    auto first = std::make_shared<Cache>(*tracker);
    auto second = std::make_shared<Cache>(*tracker);
    tracker->register_cache(first);
    tracker->register_cache(second);
    tracker->consume(32);
    ASSERT_TRUE(tracker->try_reserve(16));
    EXPECT_EQ(first->calls, 1);
    EXPECT_EQ(second->calls, 0);
    EXPECT_EQ(tracker->consumption(), 32);
    EXPECT_EQ(tracker->reserved_consumption(), 16);
    tracker->shrink_reserved(16);
    tracker->release(16);
    std::weak_ptr<Cache> weak = second;
    second.reset();
    EXPECT_TRUE(weak.expired());
    EXPECT_FALSE(tracker->try_reserve(17));
    EXPECT_EQ(tracker->reserved_consumption(), 0);
    tracker->release(16);
}

TEST(MemTrackerTest, ConcurrentReservationsCanUseTwoSeparateRefunds) {
    struct Cache final : MemTrackerLimiter::Reclaimable {
        Cache(MemTrackerLimiter& owner, std::barrier<>* gate) : tracker(owner), sync(gate) {}
        void release_idle() override {
            // Both reservations see the first cache full and race for its one refund.
            if (sync) {
                sync->arrive_and_wait();
            }
            if (!released.exchange(true)) {
                tracker.release(16);
            }
            if (sync) {
                sync->arrive_and_wait();
            }
        }
        MemTrackerLimiter& tracker;
        std::barrier<>* sync;
        std::atomic<bool> released = false;
    };
    auto tracker = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "peers", 32);
    std::barrier gate(2);
    auto first = std::make_shared<Cache>(*tracker, &gate);
    auto second = std::make_shared<Cache>(*tracker, nullptr);
    tracker->register_cache(first);
    tracker->register_cache(second);
    tracker->consume(32);
    auto other = std::async(std::launch::async, [&] { return tracker->try_reserve(16); });
    EXPECT_TRUE(tracker->try_reserve(16));
    EXPECT_TRUE(other.get());
    EXPECT_TRUE(second->released.load());
    EXPECT_EQ(tracker->consumption(), 32);
    EXPECT_EQ(tracker->reserved_consumption(), 32);
    tracker->shrink_reserved(tracker->reserved_consumption());
    tracker->release(tracker->consumption());
}

} // end namespace doris
