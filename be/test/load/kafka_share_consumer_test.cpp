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

#include "load/routine_load/kafka_share_consumer.h"

#include <gtest/gtest.h>

#include <string>
#include <thread>
#include <tuple>
#include <vector>

#include "io/fs/stream_load_pipe.h"
#include "runtime/thread_context.h"

namespace doris {

using Acknowledgements = std::vector<std::tuple<int32_t, int64_t, bool>>;

class RecordingShareConsumer : public KafkaShareConsumer {
public:
    Acknowledgements acknowledgements;
    int64_t fail_offset = -1;
    bool fail_commit = false;
    int commits = 0;

    void hold(std::vector<std::pair<int32_t, int64_t>> records, size_t processed) {
        reserve_records(records.size());
        _records.assign(records.begin(), records.end());
        _processed = processed;
    }

protected:
    Status acknowledge_record(int32_t partition, int64_t offset, bool accept) override {
        if (offset == fail_offset) {
            return Status::InternalError("expired acquisition");
        }
        acknowledgements.emplace_back(partition, offset, accept);
        return Status::OK();
    }
    Status commit_acknowledgements() override {
        ++commits;
        return fail_commit ? Status::InternalError("lost acknowledgement response") : Status::OK();
    }
};

TEST(KafkaShareConsumerTest, CommitAcceptsOnlyLoadedRecords) {
    RecordingShareConsumer consumer;
    // Offset 101 was loaded before 100, so completing 101 must not accept 100 as well.
    consumer.hold({{0, 101}, {1, 50}, {0, 100}}, 2);
    consumer._max_delivery_count = 3;
    EXPECT_FALSE(consumer.reusable());
    ASSERT_TRUE(consumer.acknowledge_committed().ok());
    EXPECT_EQ(consumer.acknowledgements,
              (Acknowledgements {{0, 101, true}, {1, 50, true}, {0, 100, false}}));
    EXPECT_EQ(consumer.commits, 1);
    // Otherwise an unrelated failure of the next task would pause the job.
    EXPECT_EQ(consumer.max_delivery_count(), 0);
    EXPECT_TRUE(consumer.reusable());
}

TEST(KafkaShareConsumerTest, FailedLoadKeepsLocksWithoutAcknowledging) {
    RecordingShareConsumer consumer;
    consumer.hold({{0, 100}, {0, 101}}, 1);
    EXPECT_TRUE(consumer.holds_locks());
    EXPECT_FALSE(consumer.reusable());
    EXPECT_TRUE(consumer.acknowledgements.empty());
}

TEST(KafkaShareConsumerTest, FailedAcknowledgementCannotBeReused) {
    RecordingShareConsumer consumer;
    consumer.hold({{0, 100}}, 1);
    consumer.fail_commit = true;
    EXPECT_FALSE(consumer.acknowledge_committed().ok());
    EXPECT_FALSE(consumer.reusable());
    EXPECT_FALSE(consumer.holds_locks());
}

TEST(KafkaShareConsumerTest, ExpiredRecordDoesNotHoldBackOthers) {
    RecordingShareConsumer consumer;
    consumer.hold({{0, 100}, {1, 50}, {2, 75}}, 2);
    consumer.fail_offset = 100;
    EXPECT_FALSE(consumer.acknowledge_committed().ok());
    EXPECT_EQ(consumer.acknowledgements, (Acknowledgements {{1, 50, true}, {2, 75, false}}));
    EXPECT_EQ(consumer.commits, 1);
    EXPECT_FALSE(consumer.reusable());
}

TEST(KafkaShareConsumerTest, EmptyBatchDoesNotCommitAcknowledgements) {
    RecordingShareConsumer consumer;
    EXPECT_TRUE(consumer.acknowledge_committed().ok());
    EXPECT_EQ(consumer.commits, 0);
    EXPECT_TRUE(consumer.reusable());
}

TEST(KafkaShareConsumerTest, EmptyMessageDoesNotEndJsonBatch) {
    RecordingShareConsumer consumer;
    io::StreamLoadPipe pipe;
    for (std::string payload : {R"({"id":1})", "", R"({"id":2})"}) {
        rd_kafka_message_t message {};
        message.payload = payload.data();
        message.len = payload.size();
        ASSERT_TRUE(consumer.append_message(&pipe, TFileFormatType::FORMAT_JSON, message).ok());
    }
    ASSERT_TRUE(pipe.finish().ok());
    EXPECT_EQ(consumer._processed, 3);
    for (std::string expected : {R"({"id":1})", R"({"id":2})", ""}) {
        DorisUniqueBufferPtr<uint8_t> data;
        size_t length = 0;
        ASSERT_TRUE(pipe.read_one_message(&data, &length).ok());
        EXPECT_EQ(std::string(reinterpret_cast<char*>(data.get()), length), expected);
    }
}

TEST(KafkaShareConsumerTest, RecordErrorIsNotLoaded) {
    RecordingShareConsumer consumer;
    io::StreamLoadPipe pipe;
    rd_kafka_message_t message {};
    message.err = RD_KAFKA_RESP_ERR__BAD_MSG;
    EXPECT_FALSE(consumer.append_message(&pipe, TFileFormatType::FORMAT_JSON, message).ok());
    EXPECT_EQ(consumer._processed, 0);
}

TEST(KafkaShareConsumerTest, BufferMemoryFollowsConsumerAcrossThreads) {
    auto consumer = std::make_unique<RecordingShareConsumer>();
    auto tracker = consumer->_mem_tracker;
    std::thread worker([&] {
        consumer->reserve_records(1024);
        EXPECT_EQ(tracker->consumption(),
                  consumer->_records.capacity() * sizeof(std::pair<int32_t, int64_t>));
        consumer->reserve_records(4096);
        EXPECT_EQ(tracker->consumption(),
                  consumer->_records.capacity() * sizeof(std::pair<int32_t, int64_t>));
    });
    worker.join();
    EXPECT_GT(tracker->consumption(), 0);
    auto caller_tracker =
            MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::OTHER, "ShareTestCaller");
    std::thread cleanup([&] {
        SCOPED_ATTACH_TASK(caller_tracker);
        consumer->reserve_records(8192);
        consumer.reset();
        EXPECT_EQ(thread_context()->thread_mem_tracker_mgr->limiter_mem_tracker(),
                  caller_tracker.get());
    });
    cleanup.join();
    EXPECT_EQ(tracker->consumption(), 0);
    EXPECT_EQ(caller_tracker->consumption(), 0);
}

} // namespace doris
