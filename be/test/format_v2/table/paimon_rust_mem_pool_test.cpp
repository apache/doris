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

#include "format_v2/table/paimon_rust_mem_pool.h"

#include <gtest/gtest.h>

#include <atomic>
#include <barrier>
#include <limits>
#include <thread>

#include "runtime/memory/mem_tracker_limiter.h"

extern "C" {
#include "paimon_rust/paimon.h"
}

namespace doris::format::paimon {

TEST(PaimonRustMemPoolTest, DynamicLimitAndBalancedRelease) {
    auto tracker = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "pool-ut", 64);
    PaimonRustMemPool pool(tracker);
    EXPECT_EQ(PaimonRustMemPool::try_reserve(&pool, 64), 0);
    EXPECT_EQ(PaimonRustMemPool::try_reserve(&pool, 128), 1);
    EXPECT_EQ(tracker->consumption(), 64);
    PaimonRustMemPool::release(&pool, 64);
    tracker->set_limit(1024);
    EXPECT_EQ(PaimonRustMemPool::try_reserve(&pool, 128), 0);
    tracker->set_limit(64);
    EXPECT_EQ(PaimonRustMemPool::try_reserve(&pool, 1), 1);
    PaimonRustMemPool::release(&pool, 128);
    EXPECT_EQ(tracker->consumption(), 0);
}

TEST(PaimonRustMemPoolTest, IndependentPoolsShareConcurrentAdmission) {
    auto tracker = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "pool-ut", 100);
    PaimonRustMemPool first(tracker);
    PaimonRustMemPool second(tracker);
    std::barrier start(3);
    std::atomic<int> admitted {0};
    auto reserve = [&](PaimonRustMemPool* pool) {
        start.arrive_and_wait();
        if (PaimonRustMemPool::try_reserve(pool, 60) == 0) {
            ++admitted;
        }
    };
    std::thread first_thread(reserve, &first);
    std::thread second_thread(reserve, &second);
    start.arrive_and_wait();
    first_thread.join();
    second_thread.join();
    EXPECT_EQ(admitted.load(), 1);
    EXPECT_EQ(tracker->consumption(), 60);
    PaimonRustMemPool::release(&first, 60);
    EXPECT_EQ(PaimonRustMemPool::try_reserve(&second, 60), 0);
    PaimonRustMemPool::release(&second, 60);
    EXPECT_EQ(tracker->consumption(), 0);
}

TEST(PaimonRustMemPoolTest, PoolRetainsTrackerUntilRelease) {
    auto tracker = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "pool-ut", 100);
    std::weak_ptr<MemTrackerLimiter> weak = tracker;
    auto pool = std::unique_ptr<PaimonRustMemPool>(new PaimonRustMemPool(tracker));
    EXPECT_EQ(PaimonRustMemPool::try_reserve(pool.get(), 60), 0);
    tracker.reset();
    EXPECT_FALSE(weak.expired());
    PaimonRustMemPool::release(pool.get(), 60);
    EXPECT_EQ(weak.lock()->consumption(), 0);
    pool.reset();
    EXPECT_TRUE(weak.expired());
}

TEST(PaimonRustMemPoolTest, ContextRetainsTrackerAndCopiesCallbackTable) {
    auto tracker = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "pool-ut", 100);
    std::weak_ptr<MemTrackerLimiter> weak = tracker;
    paimon_resource_context* context = nullptr;
    ASSERT_TRUE(PaimonRustMemPool::create_resource_context(tracker, &context).ok());
    tracker.reset();
    EXPECT_FALSE(weak.expired());
    paimon_resource_metrics metrics {};
    EXPECT_EQ(paimon_resource_context_metrics(context, &metrics), nullptr);
    EXPECT_EQ(metrics.reserved_memory_bytes, 0);
    paimon_resource_context_free(context);
    EXPECT_TRUE(weak.expired());
}

TEST(PaimonRustMemPoolTest, UnrepresentableReservationIsRejected) {
    auto tracker = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "pool-ut", -1);
    PaimonRustMemPool pool(tracker);
    EXPECT_EQ(PaimonRustMemPool::try_reserve(&pool, std::numeric_limits<size_t>::max()), 1);
    EXPECT_EQ(tracker->consumption(), 0);
    EXPECT_EQ(PaimonRustMemPool::try_reserve(&pool, 0), 0);
    PaimonRustMemPool::release(&pool, 0);
}

} // namespace doris::format::paimon
