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

#include "exec/operator/exchange_sink_operator.h"

#include <gtest/gtest.h>

#include <atomic>
#include <memory>
#include <thread>
#include <vector>

#include "common/config.h"
#include "core/block/block.h"
#include "core/data_type/data_type_number.h"
#include "exec/exchange/vdata_stream_recvr.h"
#include "exec/operator/operator_helper.h"
#include "runtime/memory/mem_tracker.h"
#include "testutil/column_helper.h"
#include "testutil/mock/mock_data_stream_sender.h"
#include "testutil/mock/mock_descriptors.h"
namespace doris {

template <typename T>
class ScopedConfigValue {
public:
    ScopedConfigValue(T& target, T value) : _target(target), _old(target) { _target = value; }
    ~ScopedConfigValue() { _target = _old; }

private:
    T& _target;
    T _old;
};

TUniqueId create_TUniqueId(int64_t hi, int64_t lo) {
    TUniqueId t {};
    t.hi = hi;
    t.lo = lo;
    return t;
}

TUniqueId fragment_instance_id = create_TUniqueId(2, 2);

struct MockExchangeLocalState : public ExchangeSinkLocalState {
    MockExchangeLocalState(ExchangeSinkOperatorX* parent, RuntimeState* state)
            : ExchangeSinkLocalState(parent, state) {}

    void _create_channels() override {
        for (auto c : mock_channel) {
            channels.push_back(c);
        }
    }
    std::vector<std::shared_ptr<MockChannel>> mock_channel;
};

struct MockExchangeSinkOperatorX : public ExchangeSinkOperatorX {
    MockExchangeSinkOperatorX(OperatorContext& ctx,
                              TPartitionType::type partition_type = TPartitionType::UNPARTITIONED)
            : ExchangeSinkOperatorX(
                      &ctx.state,
                      MockRowDescriptor {{std::make_shared<DataTypeInt32>()}, &ctx.pool}, 0,
                      TDataStreamSink {}, {}, {}) {
        _part_type = partition_type;
    }

    void _init_sink_buffer() override {
        std::vector<InstanceLoId> ins_ids {fragment_instance_id.lo};
        _sink_buffer = _create_buffer(_state, ins_ids);
    }
};

struct ChannelInfo {
    bool is_local;
    TUniqueId fragment_instance_id;
};

auto create_exchange_sink(std::vector<ChannelInfo> channel_info,
                          TPartitionType::type partition_type = TPartitionType::UNPARTITIONED) {
    std::shared_ptr<OperatorContext> ctx = std::make_shared<OperatorContext>();

    ctx->state._fragment_instance_id = fragment_instance_id;

    std::shared_ptr<MockExchangeSinkOperatorX> op =
            std::make_shared<MockExchangeSinkOperatorX>(*ctx, partition_type);
    EXPECT_TRUE(op->prepare(&ctx->state));

    auto local_state = std::make_unique<MockExchangeLocalState>(op.get(), &ctx->state);

    std::vector<std::shared_ptr<MockChannel>> mock_channel;
    for (auto info : channel_info) {
        mock_channel.push_back(std::make_shared<MockChannel>(
                local_state.get(), info.fragment_instance_id, info.is_local));
    }
    local_state->mock_channel = mock_channel;

    LocalSinkStateInfo info {.task_idx = 0,
                             .parent_profile = &ctx->profile,
                             .sender_id = 0,
                             .shared_state = nullptr,
                             .shared_state_map = {},
                             .tsink = TDataSink {}};
    EXPECT_TRUE(local_state->init(&ctx->state, info).ok());
    ctx->state.emplace_sink_local_state(0, std::move(local_state));

    // open local state
    auto* sink_local_state = ctx->state.get_sink_local_state();
    EXPECT_TRUE(sink_local_state->open(&ctx->state).ok());

    return std::make_tuple(op, ctx, mock_channel);
}

auto test_for_no_partitioned(std::vector<ChannelInfo> channel_info) {
    auto [op, ctx, mock_channel] = create_exchange_sink(channel_info);

    {
        //execute sink
        bool eos = true;
        Block block = ColumnHelper::create_block<DataTypeInt32>({1, 2, 3});
        auto st = op->sink(&ctx->state, &block, eos);
        EXPECT_TRUE(st.ok()) << st.msg();
    }

    {
        for (auto c : mock_channel) {
            auto block = c->get_block();
            EXPECT_TRUE(ColumnHelper::block_equal(
                    ColumnHelper::create_block<DataTypeInt32>({1, 2, 3}), block));
        }
        EXPECT_EQ(mock_channel.size(), channel_info.size());
        for (int i = 0; i < mock_channel.size(); i++) {
            auto c = mock_channel[i];
            EXPECT_EQ(channel_info[i].is_local, c->is_local());
        }
    }
}

// Two queues are necessary. With one queue, the sender has no alternative.
// Use real channels and receivers. Only the receiver lookup uses a test double.
struct RandomLocalSink {
    struct LocalChannel final : Channel {
        using Channel::Channel;
        Status _find_local_recvr(RuntimeState*) override { return Status::OK(); }
    };

    Status init() {
        RETURN_IF_ERROR(op.prepare(&ctx.state));
        auto state = std::make_unique<MockExchangeLocalState>(&op, &ctx.state);
        local = state.get();
        for (int id : {1, 2}) {
            const auto instance = create_TUniqueId(1, id);
            auto channel = std::make_shared<LocalChannel>(local, TNetworkAddress {}, instance, 0);
            channel->_is_local = true;
            // The receiver measures bytes. One INT row fills a queue with a one-byte limit.
            constexpr size_t queue_limit_bytes = 1;
            channel->_local_recvr = std::make_shared<VDataStreamRecvr>(
                    nullptr,
                    ctx.profile.AddHighWaterMarkCounter("ReceiverMemory", TUnit::BYTES, "", 1),
                    &ctx.state, instance, 0, 1, false, &ctx.profile, queue_limit_bytes);
            local->channels.push_back(channel);
        }
        local->_working_channels_count = 2;
        LocalSinkStateInfo info {.task_idx = 0,
                                 .parent_profile = &ctx.profile,
                                 .sender_id = 0,
                                 .shared_state = nullptr,
                                 .shared_state_map = {},
                                 .tsink = TDataSink {}};
        RETURN_IF_ERROR(local->init(&ctx.state, info));
        ctx.state.emplace_sink_local_state(0, std::move(state));
        RETURN_IF_ERROR(local->open(&ctx.state));

        // init() changes the channel order. Name the first queue A and the second queue B.
        a = local->channels[0]->_local_recvr;
        b = local->channels[1]->_local_recvr;
        return Status::OK();
    }

    Status send(int value, bool eos = false) {
        auto block = ColumnHelper::create_block<DataTypeInt32>({value});
        return op.sink(&ctx.state, &block, eos);
    }

    // Check the complete block. An extra row or a different value must fail this check.
    static void read(const std::shared_ptr<VDataStreamRecvr>& receiver, int expected) {
        Block block;
        bool eos = false;
        ASSERT_TRUE(receiver->get_next(&block, &eos).ok());
        ASSERT_FALSE(eos);
        EXPECT_TRUE(ColumnHelper::block_equal(ColumnHelper::create_block<DataTypeInt32>({expected}),
                                              block));
    }

    static void check_eos(const std::shared_ptr<VDataStreamRecvr>& receiver) {
        Block block;
        bool eos = false;
        ASSERT_TRUE(receiver->get_next(&block, &eos).ok());
        EXPECT_TRUE(eos);
        EXPECT_TRUE(block.empty());
        EXPECT_EQ(0, receiver->_mem_tracker->consumption());
    }

    OperatorContext ctx;
    MockExchangeSinkOperatorX op {ctx, TPartitionType::RANDOM};
    MockExchangeLocalState* local = nullptr;
    std::shared_ptr<VDataStreamRecvr> a;
    std::shared_ptr<VDataStreamRecvr> b;
};

TEST(ExchangeSinkOperatorTest, RandomOneFullLocalQueueDoesNotBlock) {
    RandomLocalSink sink;
    ASSERT_TRUE(sink.init().ok());

    // Leave the only row in A. B can still accept the next block.
    ASSERT_TRUE(sink.send(1).ok());
    ASSERT_FALSE(sink.a->get_local_channel_dependency(0)->ready());
    ASSERT_TRUE(sink.b->get_local_channel_dependency(0)->ready());

    // PipelineTask checks each dependency before it reads the next block.
    // The old code stopped at A. No second row is necessary to detect the stall.
    const auto dependencies = sink.local->dependencies();
    ASSERT_FALSE(dependencies.empty());
    for (auto* dep : dependencies) {
        ASSERT_FALSE(dep->is_blocked([] {})) << "Queue B is writable";
    }
    ASSERT_NO_FATAL_FAILURE(RandomLocalSink::read(sink.a, 1));
    sink.a->close();
    sink.b->close();
}

TEST(ExchangeSinkOperatorTest, RandomSkipsFullQueueForFinalBlock) {
    RandomLocalSink sink;
    ASSERT_TRUE(sink.init().ok());

    // A is the first choice. Another sender fills A before this sender has its block.
    auto other = ColumnHelper::create_block<DataTypeInt32>({1});
    sink.a->add_block(&other, 0, true);
    ASSERT_FALSE(sink.a->get_local_channel_dependency(0)->ready());
    ASSERT_FALSE(sink.local->finishdependency()->ready());

    // Send the last row to B. Both queues must receive EOS after their data.
    ASSERT_TRUE(sink.send(2, true).ok());
    EXPECT_TRUE(sink.local->finishdependency()->ready());
    EXPECT_EQ(1, sink.local->local_sent_rows()->value());
    ASSERT_NO_FATAL_FAILURE(RandomLocalSink::read(sink.a, 1));
    ASSERT_NO_FATAL_FAILURE(RandomLocalSink::read(sink.b, 2));
    ASSERT_NO_FATAL_FAILURE(RandomLocalSink::check_eos(sink.a));
    ASSERT_NO_FATAL_FAILURE(RandomLocalSink::check_eos(sink.b));
    sink.a->close();
    sink.b->close();
}

TEST(ExchangeSinkOperatorTest, RandomReusesSlowQueueCallback) {
    RandomLocalSink sink;
    ASSERT_TRUE(sink.init().ok());
    ASSERT_TRUE(sink.send(1).ok());
    ASSERT_TRUE(sink.send(2).ok());

    // Both queues are full. Read only B. Its callback must wake the sender.
    auto slow = sink.a->get_local_channel_dependency(0);
    auto* write = sink.local->dependencies().front();
    int wakeups = 0;
    ASSERT_TRUE(write->is_blocked([&] { ++wakeups; }));
    ASSERT_NO_FATAL_FAILURE(RandomLocalSink::read(sink.b, 2));
    ASSERT_EQ(1, wakeups);
    ASSERT_TRUE(write->ready());

    // One more row fills B again. A still has the first callback.
    // A second wait must not add a second callback to A.
    ASSERT_TRUE(sink.send(3).ok());
    ASSERT_TRUE(write->is_blocked([&] { ++wakeups; }));
    EXPECT_EQ(1, slow->_callbacks.size());

    // Cancellation wakes the sender. Later notifications must not wake it again.
    write->set_always_ready();
    EXPECT_EQ(2, wakeups);
    ASSERT_NO_FATAL_FAILURE(RandomLocalSink::read(sink.a, 1));
    ASSERT_NO_FATAL_FAILURE(RandomLocalSink::read(sink.b, 3));
    EXPECT_EQ(2, wakeups);
    sink.a->close();
    sink.b->close();
}

TEST(ExchangeSinkOperatorTest, RandomInFlightBlockUsesLastWritableQueue) {
    RandomLocalSink sink;
    ASSERT_TRUE(sink.init().ok());
    ASSERT_TRUE(sink.send(1).ok());
    auto* write = sink.local->dependencies().front();
    ASSERT_TRUE(write->ready());

    // A is full. B permits this sender to read row 3.
    // Another sender puts row 2 in B before this sender can send row 3.
    auto other = ColumnHelper::create_block<DataTypeInt32>({2});
    sink.b->add_block(&other, 0, true);
    ASSERT_TRUE(sink.send(3).ok());

    // B must contain both rows. The sender must wait until B releases both blocks.
    ASSERT_FALSE(write->ready());
    ASSERT_NO_FATAL_FAILURE(RandomLocalSink::read(sink.b, 2));
    EXPECT_FALSE(write->ready());
    ASSERT_NO_FATAL_FAILURE(RandomLocalSink::read(sink.b, 3));
    EXPECT_TRUE(write->ready());
    ASSERT_NO_FATAL_FAILURE(RandomLocalSink::read(sink.a, 1));
    sink.a->close();
    sink.b->close();
}

TEST(ExchangeSinkOperatorTest, RandomReceiverClosesBeforeLastBlock) {
    RandomLocalSink sink;
    ASSERT_TRUE(sink.init().ok());

    // A closes before it accepts the only row. B must receive that row once and then EOS.
    sink.a->close();
    ASSERT_TRUE(sink.send(1, true).ok());
    EXPECT_TRUE(sink.local->finishdependency()->ready());
    EXPECT_EQ(1, sink.local->local_sent_rows()->value());
    ASSERT_NO_FATAL_FAILURE(RandomLocalSink::read(sink.b, 1));
    ASSERT_NO_FATAL_FAILURE(RandomLocalSink::check_eos(sink.b));
    sink.b->close();
}

TEST(ExchangeSinkOperatorTest, RandomConcurrentDrainWakesOnce) {
    RandomLocalSink sink;
    ASSERT_TRUE(sink.init().ok());
    ASSERT_TRUE(sink.send(1).ok());
    ASSERT_TRUE(sink.send(2).ok());

    // One row in each queue blocks the sender. Either queue can become writable first.
    // The two callbacks must produce only one wakeup for this wait.
    auto* write = sink.local->dependencies().front();
    std::atomic<int> wakeups = 0;
    ASSERT_TRUE(write->is_blocked([&] { ++wakeups; }));
    std::thread drain([&] { RandomLocalSink::read(sink.a, 1); });
    RandomLocalSink::read(sink.b, 2);
    drain.join();
    EXPECT_EQ(1, wakeups.load());
    EXPECT_TRUE(write->ready());
    sink.a->close();
    sink.b->close();
}

TEST(ExchangeSinkOperatorTest, test_remote_and_local) {
    test_for_no_partitioned({{.is_local = true, .fragment_instance_id = create_TUniqueId(1, 1)},
                             {.is_local = true, .fragment_instance_id = create_TUniqueId(1, 2)},
                             {.is_local = true, .fragment_instance_id = create_TUniqueId(1, 3)},
                             {.is_local = false, .fragment_instance_id = create_TUniqueId(1, 4)},
                             {.is_local = false, .fragment_instance_id = create_TUniqueId(1, 5)}});
}

TEST(ExchangeSinkOperatorTest, test_all_local) {
    test_for_no_partitioned({{.is_local = true, .fragment_instance_id = create_TUniqueId(1, 1)},
                             {.is_local = true, .fragment_instance_id = create_TUniqueId(1, 2)},
                             {.is_local = true, .fragment_instance_id = create_TUniqueId(1, 3)},
                             {.is_local = true, .fragment_instance_id = create_TUniqueId(1, 4)},
                             {.is_local = true, .fragment_instance_id = create_TUniqueId(1, 5)}});
}

TEST(ExchangeSinkOperatorTest, test_all_remote) {
    test_for_no_partitioned({{.is_local = false, .fragment_instance_id = create_TUniqueId(1, 1)},
                             {.is_local = false, .fragment_instance_id = create_TUniqueId(1, 2)},
                             {.is_local = false, .fragment_instance_id = create_TUniqueId(1, 3)},
                             {.is_local = false, .fragment_instance_id = create_TUniqueId(1, 4)},
                             {.is_local = false, .fragment_instance_id = create_TUniqueId(1, 5)}});
}

TEST(ExchangeSinkOperatorTest, shared_writer_scaling_state_is_synchronized) {
    auto [op, ctx, mock_channel] = create_exchange_sink(
            {{.is_local = true, .fragment_instance_id = create_TUniqueId(1, 1)}});
    constexpr size_t thread_count = 8;
    constexpr size_t updates_per_thread = 100;
    std::vector<std::thread> threads;
    threads.reserve(thread_count);
    for (size_t i = 0; i < thread_count; ++i) {
        threads.emplace_back([&] {
            for (size_t update = 0; update < updates_per_thread; ++update) {
                op->update_writer_scaling_for_test(1, 1);
            }
        });
    }
    for (auto& thread : threads) {
        thread.join();
    }

    auto [data_processed, writer_count] = op->writer_scaling_state_for_test();
    EXPECT_EQ(data_processed, thread_count * updates_per_thread);
    EXPECT_EQ(writer_count, 1);
}

TEST(ExchangeSinkOperatorTest, all_local_external_sink_counts_bytes_before_move) {
    ScopedConfigValue<int64_t> threshold_guard(
            config::table_sink_non_partition_write_scaling_data_processed_threshold, 1);
    auto [op, ctx, mock_channel] = create_exchange_sink(
            {{.is_local = true, .fragment_instance_id = create_TUniqueId(1, 1)},
             {.is_local = true, .fragment_instance_id = create_TUniqueId(1, 2)}},
            TPartitionType::EXTERNAL_TABLE_SINK_UNPARTITIONED);
    Block block = ColumnHelper::create_block<DataTypeInt32>({1, 2, 3});
    const auto block_bytes = block.bytes();

    auto st = op->sink(&ctx->state, &block, false);

    ASSERT_TRUE(st.ok()) << st.msg();
    auto [data_processed, writer_count] = op->writer_scaling_state_for_test();
    EXPECT_EQ(data_processed, block_bytes);
    EXPECT_EQ(writer_count, 2);
}

TEST(ExchangeSinkOperatorTest, test_some_api) {
    auto [op, ctx, mock_channel] = create_exchange_sink(
            {{.is_local = true, .fragment_instance_id = create_TUniqueId(1, 1)},
             {.is_local = true, .fragment_instance_id = create_TUniqueId(1, 2)},
             {.is_local = false, .fragment_instance_id = create_TUniqueId(1, 3)},
             {.is_local = false, .fragment_instance_id = create_TUniqueId(1, 4)},
             {.is_local = false, .fragment_instance_id = create_TUniqueId(1, 5)}});

    auto* sink_local_state = ctx->state.get_sink_local_state();
    auto* exchange_sink_local_state = dynamic_cast<MockExchangeLocalState*>(sink_local_state);
    EXPECT_TRUE(exchange_sink_local_state != nullptr);

    exchange_sink_local_state->_working_channels_count = 5;

    EXPECT_EQ(exchange_sink_local_state->_working_channels_count, 5);

    EXPECT_FALSE(exchange_sink_local_state->_finish_dependency->ready());

    exchange_sink_local_state->on_channel_finished(1);
    EXPECT_EQ(exchange_sink_local_state->_working_channels_count, 4);

    exchange_sink_local_state->on_channel_finished(2);
    EXPECT_EQ(exchange_sink_local_state->_working_channels_count, 3);

    exchange_sink_local_state->on_channel_finished(3);
    EXPECT_EQ(exchange_sink_local_state->_working_channels_count, 2);

    exchange_sink_local_state->on_channel_finished(4);
    EXPECT_EQ(exchange_sink_local_state->_working_channels_count, 1);

    exchange_sink_local_state->on_channel_finished(5);
    EXPECT_EQ(exchange_sink_local_state->_working_channels_count, 0);

    EXPECT_TRUE(exchange_sink_local_state->_finish_dependency->ready());
}

} // namespace doris
