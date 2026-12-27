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

#include <gen_cpp/PlanNodes_types.h>
#include <librdkafka/rdkafka.h>

#include <map>
#include <memory>
#include <string>
#include <utility>

#include "common/status.h"
#include "core/custom_allocator.h"

namespace doris {

class KafkaLoadInfo;
class MemTrackerLimiter;
class StreamLoadContext;

namespace io {
class StreamLoadPipe;
} // namespace io

// Reads one batch at a time from a Kafka share group. Used by one task at a time.
class KafkaShareConsumer {
public:
    // A task cannot see that its job was paused. A longer wait would let it lock records that it
    // can no longer commit.
    static constexpr int64_t MAX_WAIT_MS = 30 * 1000;

    KafkaShareConsumer();
    virtual ~KafkaShareConsumer();

    KafkaShareConsumer(const KafkaShareConsumer&) = delete;
    KafkaShareConsumer& operator=(const KafkaShareConsumer&) = delete;

    Status init(const KafkaLoadInfo& info);
    virtual bool match(const KafkaLoadInfo& info) const;
    virtual Status consume(StreamLoadContext* ctx);
    // Call once Doris has committed: ACCEPT the loaded records and RELEASE the rest.
    Status acknowledge_committed();
    // After an empty poll librdkafka keeps fetching. Returns true if that has locked records.
    virtual bool fetched_while_idle();

    // Call after a failed task: FE waits before the retry, so this reader would only sit idle.
    void retire() { _healthy = false; }

    bool reusable() const { return _healthy && _records.empty(); }
    // True after a failed load. Kafka keeps the records locked for this reader until the lock expires.
    bool holds_locks() const { return !_records.empty(); }
    int max_delivery_count() const { return _max_delivery_count; }

protected:
    virtual Status acknowledge_record(int32_t partition, int64_t offset, bool accept);
    virtual Status commit_acknowledgements();

private:
    Status poll(int64_t timeout_ms, rd_kafka_messages_t** batch);
    Status append_message(io::StreamLoadPipe* pipe, TFileFormatType::type format,
                          const rd_kafka_message_t& message);
    void reserve_records(size_t count);

    std::shared_ptr<MemTrackerLimiter> _mem_tracker;
    rd_kafka_share_t* _consumer = nullptr;
    DorisVector<std::pair<int32_t, int64_t>> _records;
    size_t _processed = 0;
    int _max_delivery_count = 0;
    bool _healthy = true;
    std::string _brokers;
    std::string _topic;
    std::map<std::string, std::string> _properties;
};

} // namespace doris
