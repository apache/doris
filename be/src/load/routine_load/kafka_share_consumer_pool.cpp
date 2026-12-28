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

#include <algorithm>
#include <chrono>
#include <iterator>
#include <utility>

#include "common/logging.h"
#include "load/routine_load/kafka_share_consumer.h"
#include "util/thread.h"
#include "util/time.h"

namespace doris {

Status KafkaShareConsumerPool::get(const KafkaLoadInfo& info,
                                   std::shared_ptr<KafkaShareConsumer>* consumer) {
    {
        std::unique_lock l(_lock);
        _returned.wait_for(l, std::chrono::milliseconds(MAX_RETURN_MS), [&] {
            *consumer = take_idle(info);
            return *consumer != nullptr ||
                   std::ranges::none_of(_returning, [&](const auto* c) { return c->match(info); });
        });
        if (*consumer != nullptr) {
            return Status::OK();
        }
    }
    auto created = std::make_shared<KafkaShareConsumer>();
    RETURN_IF_ERROR(created->init(info));
    *consumer = std::move(created);
    return Status::OK();
}

std::shared_ptr<KafkaShareConsumer> KafkaShareConsumerPool::take_idle(const KafkaLoadInfo& info) {
    const int64_t now = MonotonicMillis();
    for (auto it = _entries.begin(); it != _entries.end(); ++it) {
        if (it->expire_at_ms > now && it->consumer->reusable() && it->consumer->match(info)) {
            auto consumer = std::move(it->consumer);
            _entries.erase(it);
            return consumer;
        }
    }
    return nullptr;
}

void KafkaShareConsumerPool::expect_back(const KafkaShareConsumer* consumer) {
    std::scoped_lock l(_lock);
    _returning.push_back(consumer);
}

void KafkaShareConsumerPool::put(std::shared_ptr<KafkaShareConsumer> consumer) {
    int64_t keep_ms = 0;
    if (consumer->reusable()) {
        keep_ms = IDLE_KEEP_MS;
    } else if (consumer->holds_locks()) {
        keep_ms = LOCK_KEEP_MS;
    }
    std::scoped_lock l(_lock);
    std::erase(_returning, consumer.get());
    _entries.push_back(
            {.consumer = std::move(consumer), .expire_at_ms = MonotonicMillis() + keep_ms});
    _returned.notify_all();
    if (_cleaner == nullptr) {
        WARN_IF_ERROR(Thread::create(
                              "RoutineLoad", "clean_kafka_share_consumer",
                              [this] {
                                  while (!_stop_latch.wait_for(std::chrono::seconds(1))) {
                                      close_expired();
                                  }
                              },
                              &_cleaner),
                      "failed to start the Kafka share consumer cleaner");
    }
}

void KafkaShareConsumerPool::close_expired() {
    std::list<Entry> expired;
    {
        std::scoped_lock l(_lock);
        const int64_t now = MonotonicMillis();
        for (auto it = _entries.begin(); it != _entries.end();) {
            auto next = std::next(it);
            if (it->expire_at_ms <= now) {
                expired.splice(expired.end(), _entries, it);
            }
            it = next;
        }
    }
    // Closing a reader waits for Kafka, so the lock is not held here.
    for (auto& entry : expired) {
        // Closing a reader that locked records hands them to the next idle reader. Five idle readers
        // in a row would use up all deliveries of a record that nobody tried to load.
        if (!entry.consumer->holds_locks() && entry.consumer->fetched_while_idle()) {
            put(std::move(entry.consumer));
        }
        entry.consumer.reset();
    }
}

void KafkaShareConsumerPool::stop() {
    _stop_latch.count_down();
    if (_cleaner) {
        _cleaner->join();
        _cleaner.reset();
    }
    std::list<Entry> remaining;
    {
        std::scoped_lock l(_lock);
        remaining.swap(_entries);
    }
    for (auto& entry : remaining) {
        if (!entry.consumer->holds_locks() && !entry.consumer->fetched_while_idle()) {
            entry.consumer.reset();
        }
    }
    // Readers that hold records are closed last, when no idle reader is left to take them.
}

} // namespace doris
