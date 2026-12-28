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

#include "load/routine_load/kafka_share_consumer_pool.h"

#include <gen_cpp/BackendService_types.h>
#include <gtest/gtest.h>

#include <chrono>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "load/routine_load/kafka_share_consumer.h"
#include "load/stream_load/stream_load_context.h"
#include "util/time.h"

namespace doris {

class PooledShareConsumer : public KafkaShareConsumer {
public:
    explicit PooledShareConsumer(std::function<void()> on_close = [] {})
            : _on_close(std::move(on_close)) {}
    ~PooledShareConsumer() override { _on_close(); }

    bool match(const KafkaLoadInfo& info) const override { return same_job; }

    bool fetched_while_idle() override {
        if (fetches_while_idle) {
            hold_locks();
        }
        return holds_locks();
    }

    bool same_job = true;
    bool fetches_while_idle = false;

    void hold_locks() {
        reserve_records(1);
        _records.emplace_back(0, 100);
    }

private:
    std::function<void()> _on_close;
};

class KafkaShareConsumerPoolTest : public testing::Test {
public:
    // A new reader cannot start with this property, so get() succeeds only by reusing one.
    KafkaShareConsumerPoolTest() : _info(TKafkaLoadInfo()) {
        _info.properties["not.a.kafka.property"] = "1";
    }

protected:
    bool reuses_reader() {
        std::shared_ptr<KafkaShareConsumer> consumer;
        return _pool.get(_info, &consumer).ok();
    }

    std::thread put_later(std::shared_ptr<KafkaShareConsumer> consumer) {
        return std::thread([this, consumer = std::move(consumer)]() mutable {
            std::this_thread::sleep_for(std::chrono::milliseconds(20));
            _pool.put(std::move(consumer));
        });
    }

    KafkaLoadInfo _info;
    KafkaShareConsumerPool _pool;
};

TEST_F(KafkaShareConsumerPoolTest, NoThreadWithoutShareTasks) {
    EXPECT_FALSE(reuses_reader());
    EXPECT_EQ(_pool._cleaner, nullptr);
    _pool.put(std::make_shared<PooledShareConsumer>());
    EXPECT_NE(_pool._cleaner, nullptr);
}

TEST_F(KafkaShareConsumerPoolTest, ReusesOnlyFreshIdleReaders) {
    _pool.put(std::make_shared<PooledShareConsumer>());
    EXPECT_TRUE(reuses_reader());

    // An idle reader may already hold records whose lock has expired.
    _pool.put(std::make_shared<PooledShareConsumer>());
    _pool._entries.front().expire_at_ms = MonotonicMillis();
    EXPECT_FALSE(reuses_reader());
}

TEST_F(KafkaShareConsumerPoolTest, WaitsForReaderThatIsComingBack) {
    auto reader = std::make_shared<PooledShareConsumer>();
    _pool.expect_back(reader.get());
    auto running = put_later(std::move(reader));
    EXPECT_TRUE(reuses_reader());
    running.join();
    EXPECT_TRUE(_pool._returning.empty());
}

TEST_F(KafkaShareConsumerPoolTest, DoesNotWaitForUnusableReaders) {
    const int64_t start = MonotonicMillis();
    auto other_job = std::make_shared<PooledShareConsumer>();
    other_job->same_job = false;
    _pool.expect_back(other_job.get());
    EXPECT_FALSE(reuses_reader());

    auto failed = std::make_shared<PooledShareConsumer>();
    failed->retire();
    _pool.expect_back(failed.get());
    auto running = put_later(std::move(failed));
    EXPECT_FALSE(reuses_reader());
    running.join();
    EXPECT_LT(MonotonicMillis() - start, KafkaShareConsumerPool::MAX_RETURN_MS);
}

TEST_F(KafkaShareConsumerPoolTest, StopsWaitingForSlowReader) {
    auto slow = std::make_shared<PooledShareConsumer>();
    _pool.expect_back(slow.get());
    EXPECT_FALSE(reuses_reader());
    _pool.put(std::move(slow));
    EXPECT_TRUE(reuses_reader());
}

TEST_F(KafkaShareConsumerPoolTest, KeepsFailedReaderUntilItsLocksExpire) {
    bool closed = false;
    auto failed = std::make_shared<PooledShareConsumer>([&] { closed = true; });
    failed->hold_locks();
    _pool.put(std::move(failed));
    EXPECT_FALSE(reuses_reader());
    EXPECT_GT(_pool._entries.front().expire_at_ms,
              MonotonicMillis() + KafkaShareConsumerPool::IDLE_KEEP_MS);

    _pool.close_expired();
    EXPECT_FALSE(closed);
    _pool._entries.front().expire_at_ms = MonotonicMillis();
    _pool.close_expired();
    EXPECT_TRUE(closed);
}

TEST_F(KafkaShareConsumerPoolTest, IdleReadersDoNotPassRecordsOn) {
    std::vector<std::string> closed;
    auto add = [&](const std::string& name, bool fetches) {
        auto reader = std::make_shared<PooledShareConsumer>([&, name] { closed.push_back(name); });
        reader->fetches_while_idle = fetches;
        _pool.put(std::move(reader));
        _pool._entries.back().expire_at_ms = MonotonicMillis();
    };
    add("holder", true);
    add("empty", false);
    // A failed task without records must not leave a fetching reader behind either.
    _pool._entries.front().consumer->retire();
    _pool.close_expired();
    EXPECT_EQ(closed, std::vector<std::string> {"empty"});
    ASSERT_EQ(_pool._entries.size(), 1);
    EXPECT_TRUE(_pool._entries.front().consumer->holds_locks());
    _pool._entries.front().expire_at_ms = MonotonicMillis();
    _pool.close_expired();
    EXPECT_EQ(closed, (std::vector<std::string> {"empty", "holder"}));

    // At shutdown the readers that hold records are closed last.
    closed.clear();
    add("holder", true);
    add("empty", false);
    _pool.stop();
    EXPECT_EQ(closed, (std::vector<std::string> {"empty", "holder"}));
}

TEST_F(KafkaShareConsumerPoolTest, ClosesReadersWithoutHoldingTheLock) {
    int closed = 0;
    auto close_can_lock = [&] {
        std::unique_lock<std::mutex> l(_pool._lock, std::try_to_lock);
        EXPECT_TRUE(l.owns_lock());
        ++closed;
    };
    auto retired = std::make_shared<PooledShareConsumer>(close_can_lock);
    retired->retire();
    _pool.put(std::move(retired));
    _pool.close_expired();
    EXPECT_EQ(closed, 1);

    _pool.put(std::make_shared<PooledShareConsumer>(close_can_lock));
    _pool.stop();
    EXPECT_EQ(closed, 2);
}

} // namespace doris
