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

#include <condition_variable>
#include <cstdint>
#include <list>
#include <memory>
#include <mutex>
#include <vector>

#include "common/status.h"
#include "util/countdown_latch.h"

namespace doris {

class KafkaLoadInfo;
class KafkaShareConsumer;
class Thread;

// Keeps Kafka share readers between tasks. Standard Kafka readers never enter this pool.
class KafkaShareConsumerPool {
public:
    // Long enough for the next task to arrive. Kept short because an idle reader still fetches, and
    // each record it locks spends one of the few deliveries Kafka allows.
    static constexpr int64_t IDLE_KEEP_MS = 5 * 1000;
    // Kafka's default record lock. FE waits as long before it retries a failed share task.
    static constexpr int64_t LOCK_KEEP_MS = 30 * 1000;
    // get() waits this long for a reader that is coming back. A new one needs seconds to join.
    static constexpr int64_t MAX_RETURN_MS = 1000;

    KafkaShareConsumerPool() : _stop_latch(1) {}
    ~KafkaShareConsumerPool() { stop(); }

    Status get(const KafkaLoadInfo& info, std::shared_ptr<KafkaShareConsumer>* consumer);
    // Call before the commit. FE can send the next task before this reader is back in the pool.
    void expect_back(const KafkaShareConsumer* consumer);
    // Keeps a reusable reader for the next task. A reader with a failed batch is kept unused until
    // its record locks expire: releasing them at once lets other readers use up all deliveries in
    // seconds. Any other reader is closed.
    void put(std::shared_ptr<KafkaShareConsumer> consumer);
    void stop();

private:
    struct Entry {
        std::shared_ptr<KafkaShareConsumer> consumer;
        int64_t expire_at_ms;
    };

    std::shared_ptr<KafkaShareConsumer> take_idle(const KafkaLoadInfo& info);
    void close_expired();

    std::mutex _lock;
    std::list<Entry> _entries;
    std::vector<const KafkaShareConsumer*> _returning;
    std::condition_variable _returned;
    CountDownLatch _stop_latch;
    // Started by the first share task, so clusters without share jobs do not run it.
    std::shared_ptr<Thread> _cleaner;
};

} // namespace doris
