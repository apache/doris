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

#include "exec/exchange/vdata_stream_recvr.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <functional>
#include <memory>
#include <mutex>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

#include "common/be_mock_util.h"
#include "common/config.h"
#include "common/status.h"
#include "core/column/column_complex.h"
#include "core/column/column_string.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_quantilestate.h"
#include "core/data_type/data_type_string.h"
#include "core/value/quantile_state.h"
#include "exec/exchange/vdata_stream_mgr.h"
#include "exec/operator/multi_cast_data_streamer.h"
#include "exec/pipeline/dependency.h"
#include "runtime/memory/mem_tracker.h"
#include "runtime/memory/mem_tracker_limiter.h"
#include "runtime/thread_context.h"
#include "testutil/column_helper.h"
#include "testutil/mock/mock_runtime_state.h"
#include "testutil/test_config.h"
#include "util/barrier.h"
#include "util/countdown_latch.h"
#include "util/defer_op.h"

namespace doris {

struct MockVDataStreamRecvr : public VDataStreamRecvr {
    MockVDataStreamRecvr(RuntimeState* state, RuntimeProfile::HighWaterMarkCounter* counter,
                         RuntimeProfile* profile, int num_senders, bool is_merging)
            : VDataStreamRecvr(nullptr, counter, state, TUniqueId(), 0, num_senders, is_merging,
                               profile, 1) {};

    bool exceeds_limit(size_t block_byte_size) override {
        if (always_exceeds_limit) {
            return true;
        }
        return VDataStreamRecvr::exceeds_limit(block_byte_size);
    }
    bool always_exceeds_limit = false;
};

class DataStreamRecvrTest : public testing::Test {
public:
    DataStreamRecvrTest() = default;
    ~DataStreamRecvrTest() override = default;
    void SetUp() override {}

    void create_recvr(int num_senders, bool is_merging) {
        _mock_counter =
                std::make_unique<RuntimeProfile::HighWaterMarkCounter>(TUnit::UNIT, 0, "test");
        _mock_state = std::make_unique<MockRuntimeState>();
        _mock_profile = std::make_unique<RuntimeProfile>("test");
        recvr = std::make_shared<MockVDataStreamRecvr>(_mock_state.get(), _mock_counter.get(),
                                                       _mock_profile.get(), num_senders,
                                                       is_merging);
    }

    void check_multi_sender_exchange(const std::array<bool, 3>& remote);
    void check_decode_failure(bool merging, std::unique_ptr<PBlock> block);
    void check_merger_backpressure(std::unique_ptr<PBlock> block);
    void check_callbacks(const int& callbacks);

    std::shared_ptr<MockVDataStreamRecvr> recvr;

    std::unique_ptr<RuntimeProfile::HighWaterMarkCounter> _mock_counter;

    std::unique_ptr<MockRuntimeState> _mock_state;

    std::unique_ptr<RuntimeProfile> _mock_profile;
};

TEST_F(DataStreamRecvrTest, TestCreateSenderQueue) {
    {
        create_recvr(3, false);
        EXPECT_EQ(recvr->sender_queues().size(), 1);
        EXPECT_EQ(recvr->sender_queues().back()->_num_remaining_senders, 3);
    }

    {
        create_recvr(3, true);
        EXPECT_EQ(recvr->sender_queues().size(), 3);
        for (auto& queue : recvr->sender_queues()) {
            EXPECT_EQ(queue->_num_remaining_senders, 1);
        }
    }
}

TEST_F(DataStreamRecvrTest, CpuTimeCounterNamesAreMarked) {
    create_recvr(1, false);

    EXPECT_NE(_mock_profile->get_counter("MaxFindRecvrCpuTime(NS)"), nullptr);
    EXPECT_EQ(_mock_profile->get_counter("MaxFindRecvrTime(NS)"), nullptr);
    EXPECT_EQ(_mock_profile->get_counter("MaxFindRecvrTime(NS) (Cpu Time)"), nullptr);

    std::stringstream ss;
    _mock_profile->pretty_print(&ss);
    const auto profile_text = ss.str();
    EXPECT_NE(profile_text.find("- MaxFindRecvrCpuTime(NS):"), std::string::npos);
    EXPECT_EQ(profile_text.find("- MaxFindRecvrTime(NS):"), std::string::npos);
    EXPECT_EQ(profile_text.find("- MaxFindRecvrTime(NS) (Cpu Time):"), std::string::npos);

    recvr->close();
}

TEST_F(DataStreamRecvrTest, TestSender) {
    create_recvr(3, false);
    EXPECT_EQ(recvr->sender_queues().size(), 1);
    EXPECT_EQ(recvr->sender_queues().back()->_num_remaining_senders, 3);

    auto* sender = recvr->sender_queues().back();

    auto sink_dep = sender->_local_channel_dependency;
    auto source_dep = std::make_shared<Dependency>(0, 0, "test", false);
    sender->set_dependency(source_dep);

    EXPECT_EQ(sink_dep->ready(), true);
    EXPECT_EQ(source_dep->ready(), false);

    EXPECT_EQ(sender->_num_remaining_senders, 3);
    EXPECT_EQ(sender->_block_queue.size(), 0);

    {
        auto block = ColumnHelper::create_block<DataTypeInt32>({1, 2, 3, 4, 5});
        sender->add_block(&block, false);
    }

    EXPECT_EQ(sink_dep->ready(), false);

    {
        EXPECT_EQ(sender->_block_queue.size(), 1);
        Block block;
        bool eos = false;
        auto st = sender->get_batch(&block, &eos);
        EXPECT_TRUE(st) << st.msg();
        EXPECT_TRUE(ColumnHelper::block_equal(
                block, ColumnHelper::create_block<DataTypeInt32>({1, 2, 3, 4, 5})));
        EXPECT_FALSE(eos);
    }

    {
        sender->decrement_senders(1);
        EXPECT_EQ(sender->_num_remaining_senders, 2);
        sender->decrement_senders(2);
        EXPECT_EQ(sender->_num_remaining_senders, 1);
        sender->decrement_senders(3);
        EXPECT_EQ(sender->_num_remaining_senders, 0);

        EXPECT_EQ(sender->_block_queue.size(), 0);
        auto block = ColumnHelper::create_block<DataTypeInt32>({1, 2, 3, 4, 5});
        sender->add_block(&block, false);
        EXPECT_EQ(sender->_block_queue.size(), 0);
    }

    {
        EXPECT_EQ(sender->_block_queue.size(), 0);
        Block block;
        bool eos = false;
        auto st = sender->get_batch(&block, &eos);
        EXPECT_TRUE(st) << st.msg();
        EXPECT_TRUE(eos);
    }

    sender->close();
}

TEST_F(DataStreamRecvrTest, TestSenderClose) {
    create_recvr(3, false);
    EXPECT_EQ(recvr->sender_queues().size(), 1);
    EXPECT_EQ(recvr->sender_queues().back()->_num_remaining_senders, 3);

    auto* sender = recvr->sender_queues().back();

    auto sink_dep = sender->_local_channel_dependency;
    sender->close();
}

TEST_F(DataStreamRecvrTest, TestRandomSender) {
    check_multi_sender_exchange({false, false, false});
}

TEST_F(DataStreamRecvrTest, TestRandomCloseSender) {
    create_recvr(3, false);
    EXPECT_EQ(recvr->sender_queues().size(), 1);
    EXPECT_EQ(recvr->sender_queues().back()->_num_remaining_senders, 3);

    auto* sender = recvr->sender_queues().back();

    auto sink_dep = sender->_local_channel_dependency;
    auto source_dep = std::make_shared<Dependency>(0, 0, "test", false);
    sender->set_dependency(source_dep);

    EXPECT_EQ(sink_dep->ready(), true);
    EXPECT_EQ(source_dep->ready(), false);

    auto input_func = [&](int id) {
        mock_random_sleep();
        int input_block = 0;
        while (true) {
            if (sink_dep->ready()) {
                auto block = ColumnHelper::create_block<DataTypeInt32>({1, 2, 3, 4, 5});
                sender->add_block(&block, false);
                input_block++;
                if (input_block == 100) {
                    sender->decrement_senders(id);
                    break;
                }
            }
        }
        std::cout << "input func : " << id << " end " << std::endl;
    };

    auto outout_func = [&]() {
        mock_random_sleep();
        try {
            while (true) {
                if (source_dep->ready()) {
                    Block block;
                    bool eos = false;
                    auto st = sender->get_batch(&block, &eos);

                    if (!st.ok()) {
                        std::cout << "get_batch error: " << st.msg() << std::endl;
                        break;
                    }
                    if (eos) {
                        break;
                    }
                }
            }
        } catch (std::exception& e) {
            std::cout << "exception: " << e.what() << std::endl;
        }
        std::cout << "output func end" << std::endl;
    };

    auto close_func = [&]() {
        try {
            mock_random_sleep();
            std::cout << "close_func start" << std::endl;
            recvr->close();
            std::cout << "close_func end" << std::endl;
        } catch (const std::exception& e) {
            std::cout << "close exception: " << e.what() << std::endl;
        }
    };

    std::vector<std::thread> threads;
    threads.emplace_back(input_func, 1);
    threads.emplace_back(input_func, 2);
    threads.emplace_back(input_func, 3);
    threads.emplace_back(outout_func);
    threads.emplace_back(close_func);

    for (auto& t : threads) {
        if (t.joinable()) {
            try {
                t.join();
            } catch (const std::system_error& e) {
                std::cout << "Thread join error: " << e.what() << std::endl;
            }
        }
    }
}

class MockClosure : public google::protobuf::Closure {
public:
    MockClosure() = default;

    ~MockClosure() override = default;

    void Run() override { _cb(); }
    std::function<void()> _cb;
};

void to_pblock(Block& block, PBlock* pblock) {
    size_t uncompressed_bytes = 0;
    size_t compressed_bytes = 0;
    int64_t compressed_time = 0;
    EXPECT_TRUE(block.serialize(BeExecVersionManager::get_newest_version(), pblock,
                                &uncompressed_bytes, &compressed_bytes, &compressed_time,
                                segment_v2::CompressionTypePB::NO_COMPRESSION));
}

void run_concurrent_remote_add_and_drain(VDataStreamRecvr::SenderQueue* sender,
                                         MockVDataStreamRecvr* recvr, bool use_cancel) {
    constexpr int num_threads = 4;
    constexpr int blocks_per_thread = 200;
    constexpr int num_blocks = num_threads * blocks_per_thread;
    constexpr int min_delayed_callbacks_before_drain = 16;

    recvr->always_exceeds_limit = true;

    std::atomic_bool start {false};
    std::atomic_int add_attempts {0};
    std::atomic_int delayed_callbacks {0};
    std::atomic_int callbacks_run {0};
    std::mutex closures_lock;
    std::vector<std::shared_ptr<MockClosure>> closures;
    closures.reserve(num_blocks);

    auto add_func = [&](int be_number) {
        while (!start.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }

        for (int packet_seq = 0; packet_seq < blocks_per_thread; ++packet_seq) {
            add_attempts.fetch_add(1, std::memory_order_relaxed);

            auto block = ColumnHelper::create_block<DataTypeInt32>({1, 2, 3, 4, 5});
            auto pblock = std::make_unique<PBlock>();
            to_pblock(block, pblock.get());

            auto closure = std::make_shared<MockClosure>();
            closure->_cb = [&]() { callbacks_run.fetch_add(1, std::memory_order_relaxed); };
            {
                std::lock_guard<std::mutex> lock(closures_lock);
                closures.push_back(closure);
            }

            google::protobuf::Closure* done = closure.get();
            auto st = sender->add_block(std::move(pblock), be_number, packet_seq, &done, 0, 0);
            EXPECT_TRUE(st) << st.msg();
            if (done != nullptr) {
                done->Run();
            } else {
                delayed_callbacks.fetch_add(1, std::memory_order_relaxed);
            }
        }
    };

    auto drain_func = [&]() {
        while (!start.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }
        while (delayed_callbacks.load(std::memory_order_relaxed) <
                       min_delayed_callbacks_before_drain &&
               add_attempts.load(std::memory_order_relaxed) < num_blocks) {
            std::this_thread::yield();
        }

        if (use_cancel) {
            sender->cancel(Status::Cancelled("test cancel"));
        } else {
            sender->close();
        }
    };

    std::vector<std::thread> threads;
    for (int i = 0; i < num_threads; ++i) {
        threads.emplace_back(add_func, i + 1);
    }
    threads.emplace_back(drain_func);

    start.store(true, std::memory_order_release);
    for (auto& thread : threads) {
        thread.join();
    }

    EXPECT_EQ(callbacks_run.load(std::memory_order_relaxed), num_blocks);
    EXPECT_EQ(sender->_block_queue.size(), 0);
}

TEST_F(DataStreamRecvrTest, TestRemoteCancelConcurrentWithAddBlock) {
    create_recvr(4, false);
    ASSERT_EQ(recvr->sender_queues().size(), 1);

    auto* sender = recvr->sender_queues().back();
    run_concurrent_remote_add_and_drain(sender, recvr.get(), true);

    Block block;
    bool eos = false;
    auto st = sender->get_batch(&block, &eos);
    EXPECT_FALSE(st.ok());
}

TEST_F(DataStreamRecvrTest, TestRemoteCloseConcurrentWithAddBlock) {
    create_recvr(4, false);
    ASSERT_EQ(recvr->sender_queues().size(), 1);

    auto* sender = recvr->sender_queues().back();
    run_concurrent_remote_add_and_drain(sender, recvr.get(), false);

    Block block;
    bool eos = false;
    auto st = sender->get_batch(&block, &eos);
    EXPECT_FALSE(st.ok());
}

static std::unique_ptr<PBlock> vdata_stream_recvr_string_pblock() {
    auto values = ColumnString::create();
    const std::string payload(65536, 'x');
    values->insert_data(payload.data(), payload.size());
    Block block;
    block.insert({std::move(values), std::make_shared<DataTypeString>(), "s"});
    auto result = std::make_unique<PBlock>();
    to_pblock(block, result.get());
    return result;
}

static std::unique_ptr<PBlock> quantile_pblock() {
    auto values = ColumnQuantileState::create();
    auto& state = values->get_data().emplace_back();
    for (int i = 0; i < 4096; ++i) {
        state.add_value(i);
    }
    Block block;
    block.insert({std::move(values), std::make_shared<DataTypeQuantileState>(), "q"});
    auto result = std::make_unique<PBlock>();
    to_pblock(block, result.get());
    return result;
}

void DataStreamRecvrTest::check_decode_failure(bool merging, std::unique_ptr<PBlock> block) {
    create_recvr(1, merging);
    recvr->always_exceeds_limit = true;
    auto* sender = recvr->sender_queues().front();
    int calls = 0;
    MockClosure closure;
    closure._cb = [&] { ++calls; };
    google::protobuf::Closure* done = &closure;
    ASSERT_TRUE(sender->add_block(std::move(block), 1, 1, merging ? nullptr : &done, 0, 0).ok());
    if (!merging) {
        ASSERT_EQ(nullptr, done);
    }
    auto limiter = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "decode");
    limiter->set_limit(1024);
    Status status;
    std::thread reader([&] {
        SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(limiter);
        Block output;
        bool eos = false;
        status = merging ? recvr->create_merger({}, {}, {}, 1, -1, 0)
                         : recvr->get_next(&output, &eos);
        EXPECT_TRUE(output.empty());
    });
    reader.join();
    EXPECT_EQ(ErrorCode::MEM_LIMIT_EXCEEDED, status.code()) << status;
    EXPECT_EQ(0, recvr->_mem_tracker->consumption());
    EXPECT_EQ(0, sender->_queue_mem_tracker->consumption());
    EXPECT_EQ(0, _mock_counter->current_value());
    EXPECT_EQ(merging ? 0 : 1, calls);
    recvr->close();
    EXPECT_EQ(merging ? 0 : 1, calls);
}

TEST_F(DataStreamRecvrTest, DecodeFailureReleasesQueueAndPreservesError) {
    check_decode_failure(false, vdata_stream_recvr_string_pblock());
    check_decode_failure(true, vdata_stream_recvr_string_pblock());
}

TEST_F(DataStreamRecvrTest, QuantileDecodeFailureReleasesQueue) {
    check_decode_failure(false, quantile_pblock());
    check_decode_failure(true, quantile_pblock());
}

void DataStreamRecvrTest::check_callbacks(const int& callbacks) {
    bool eos = false;
    for (int i = 1; i <= 2; ++i) {
        Block output;
        ASSERT_TRUE(recvr->get_next(&output, &eos).ok());
        EXPECT_EQ(i, callbacks);
    }
    EXPECT_EQ(0, recvr->_mem_tracker->consumption());
}

void DataStreamRecvrTest::check_merger_backpressure(std::unique_ptr<PBlock> block) {
    create_recvr(1, true);
    auto* sender = recvr->sender_queues().front();
    int callbacks = 0;
    MockClosure closure;
    closure._cb = [&] { ++callbacks; };
    Defer close([&] { recvr->close(); });
    auto next = std::make_unique<PBlock>(*block);
    ASSERT_TRUE(sender->add_block(std::move(block), 1, 1, nullptr, 0, 0).ok());
    // prepare() fetches and decodes the first remote block before get_next().
    ASSERT_TRUE(recvr->create_merger({}, {}, {}, 1, -1, 0).ok());
    bool eos = false;
    {
        Block output;
        ASSERT_TRUE(recvr->get_next(&output, &eos).ok());
        ASSERT_EQ(1, output.rows());
    }
    EXPECT_EQ(0, recvr->_mem_tracker->consumption());

    auto last = std::make_unique<PBlock>(*next);
    test::set_config(config::exchg_node_buffer_size_bytes, next->ByteSizeLong());
    google::protobuf::Closure* done = &closure;
    ASSERT_TRUE(sender->add_block(std::move(next), 1, 2, &done, 0, 0).ok());
    ASSERT_EQ(&closure, done);
    done->Run();
    ASSERT_TRUE(sender->add_block(std::move(last), 1, 3, &done, 0, 0).ok());
    EXPECT_EQ(nullptr, done);
    check_callbacks(callbacks);
}

DORIS_TEST_CONFIG(DataStreamRecvrTest, MergerBackpressureCountsOnlyQueuedBytes) {
    config::mem_tracker_consume_min_size_bytes = 1;
}

TEST_F(DataStreamRecvrTest, MergerBackpressureCountsOnlyQueuedBytes) {
    check_merger_backpressure(vdata_stream_recvr_string_pblock());
}

DORIS_TEST_CONFIG(DataStreamRecvrTest, QuantileMergerBackpressureCountsOnlyQueuedBytes) {
    config::mem_tracker_consume_min_size_bytes = 1;
}

TEST_F(DataStreamRecvrTest, QuantileMergerBackpressureCountsOnlyQueuedBytes) {
    check_merger_backpressure(quantile_pblock());
}

TEST_F(DataStreamRecvrTest, TestRemoteSender) {
    create_recvr(3, false);
    EXPECT_EQ(recvr->sender_queues().size(), 1);
    EXPECT_EQ(recvr->sender_queues().back()->_num_remaining_senders, 3);

    auto* sender = recvr->sender_queues().back();

    auto sink_dep = sender->_local_channel_dependency;
    auto source_dep = std::make_shared<Dependency>(0, 0, "test", false);
    sender->set_dependency(source_dep);

    EXPECT_EQ(sink_dep->ready(), true);
    EXPECT_EQ(source_dep->ready(), false);

    EXPECT_EQ(sender->_num_remaining_senders, 3);
    EXPECT_EQ(sender->_block_queue.size(), 0);

    {
        auto block = ColumnHelper::create_block<DataTypeInt32>({1, 2, 3, 4, 5});
        auto pblock = std::make_unique<PBlock>();
        to_pblock(block, pblock.get());
        MockClosure closure;
        closure._cb = [&]() { std::cout << "cb" << std::endl; };
        google::protobuf::Closure* done = &closure;
        auto st = sender->add_block(std::move(pblock), 1, 1, &done, 0, 0);
        if (done != nullptr) {
            done->Run();
        }
    }
    sender->close();
}

TEST_F(DataStreamRecvrTest, TestRemoteMemLimitSender) {
    create_recvr(3, false);
    EXPECT_EQ(recvr->sender_queues().size(), 1);
    EXPECT_EQ(recvr->sender_queues().back()->_num_remaining_senders, 3);

    auto* sender = recvr->sender_queues().back();

    auto sink_dep = sender->_local_channel_dependency;
    auto source_dep = std::make_shared<Dependency>(0, 0, "test", false);
    sender->set_dependency(source_dep);

    EXPECT_EQ(sink_dep->ready(), true);
    EXPECT_EQ(source_dep->ready(), false);

    EXPECT_EQ(sender->_num_remaining_senders, 3);
    EXPECT_EQ(sender->_block_queue.size(), 0);

    test::set_config(config::exchg_node_buffer_size_bytes, 1);

    {
        auto block = ColumnHelper::create_block<DataTypeInt32>({1, 2, 3, 4, 5});
        auto pblock = std::make_unique<PBlock>();
        to_pblock(block, pblock.get());
        MockClosure closure;
        bool flag = false;
        closure._cb = [&]() {
            std::cout << "cb" << std::endl;
            EXPECT_TRUE(flag);
        };
        google::protobuf::Closure* done = &closure;
        auto st = sender->add_block(std::move(pblock), 1, 1, &done, 0, 0);
        EXPECT_EQ(done, nullptr);
        flag = true;

        {
            Block block;
            bool eos = false;
            auto st = sender->get_batch(&block, &eos);
        }
    }
    sender->close();
}

void DataStreamRecvrTest::check_multi_sender_exchange(const std::array<bool, 3>& remote) {
    constexpr int sender_count = 3;
    constexpr int blocks_per_sender = 100;
    create_recvr(sender_count, false);
    ASSERT_EQ(1, recvr->sender_queues().size());
    auto* sender = recvr->sender_queues().front();
    ASSERT_EQ(sender_count, sender->_num_remaining_senders);
    auto sink_dep = sender->_local_channel_dependency;
    auto source_dep = std::make_shared<Dependency>(0, 0, "test", false);
    sender->set_dependency(source_dep);
    EXPECT_TRUE(sink_dep->ready());
    EXPECT_FALSE(source_dep->ready());

    // The fixture's tiny queue blocks the local dependency after the first block. Start all
    // senders together, then check that backpressure before letting the consumer drain it.
    recvr->always_exceeds_limit = true;
    Barrier start(sender_count + 1);
    CountDownLatch first_block(1);
    struct SenderAck {
        std::atomic_bool ready {true};
        MockClosure closure;
    };
    std::array<SenderAck, sender_count> acks;
    std::atomic<int> callbacks {0};
    std::vector<std::jthread> inputs;
    for (int i = 0; i < sender_count; ++i) {
        auto& ack = acks[i];
        ack.closure._cb = [&ack, &callbacks] {
            ++callbacks;
            ack.ready.store(true);
        };
        inputs.emplace_back([&, i] {
            auto& ack = acks[i];
            start.wait();
            for (int seq = 0; seq < blocks_per_sender; ++seq) {
                while (!sink_dep->ready() || !ack.ready.load()) {
                    std::this_thread::yield();
                }
                auto block = ColumnHelper::create_block<DataTypeInt32>({1, 2, 3, 4, 5});
                if (remote[i]) {
                    auto pblock = std::make_unique<PBlock>();
                    to_pblock(block, pblock.get());
                    google::protobuf::Closure* done = &ack.closure;
                    ack.ready.store(false);
                    auto status = sender->add_block(std::move(pblock), i + 1, seq, &done, 0, 0);
                    EXPECT_TRUE(status.ok()) << status;
                    EXPECT_EQ(nullptr, done);
                    if (done != nullptr) {
                        done->Run();
                    }
                } else {
                    sender->add_block(&block, false);
                }
                if (seq == 0) {
                    first_block.count_down();
                }
            }
            sender->decrement_senders(i + 1);
        });
    }

    start.wait();
    first_block.wait();
    EXPECT_FALSE(sink_dep->ready());
    EXPECT_TRUE(source_dep->ready());
    int blocks = 0;
    bool eos = false;
    while (!eos) {
        while (!source_dep->ready()) {
            std::this_thread::yield();
        }
        Block block;
        auto status = sender->get_batch(&block, &eos);
        EXPECT_TRUE(status.ok()) << status;
        blocks += !block.empty();
    }
    inputs.clear();
    EXPECT_EQ(sender_count * blocks_per_sender, blocks);
    EXPECT_EQ(std::ranges::count(remote, true) * blocks_per_sender, callbacks.load());
}

TEST_F(DataStreamRecvrTest, TestRemoteMultiSender) {
    check_multi_sender_exchange({true, true, true});
}

TEST_F(DataStreamRecvrTest, TestRemoteLocalMultiSender) {
    check_multi_sender_exchange({true, false, true});
}

struct MockVDataStreamMgr : public VDataStreamMgr {
    ~MockVDataStreamMgr() override = default;
    Status find_recvr(const TUniqueId& fragment_instance_id, PlanNodeId node_id,
                      std::shared_ptr<VDataStreamRecvr>* res) override {
        *res = recvr;
        return Status::OK();
    }

    std::shared_ptr<VDataStreamRecvr> recvr;
};

TEST_F(DataStreamRecvrTest, transmit_block) {
    create_recvr(1, true);
    recvr->always_exceeds_limit = true;

    MockVDataStreamMgr mgr;
    mgr.recvr = recvr;

    MockClosure closure;
    closure._cb = [&]() { std::cout << "cb" << std::endl; };
    google::protobuf::Closure* done = &closure;

    PTransmitDataParams request;
    {
        auto* pblock = request.add_blocks();
        auto block = ColumnHelper::create_block<DataTypeInt32>({1, 2, 3, 4, 5});
        to_pblock(block, pblock);
    }

    {
        auto* pblock = request.add_blocks();
        auto block = ColumnHelper::create_block<DataTypeInt32>({1, 2, 3, 4, 5});
        to_pblock(block, pblock);
    }

    {
        auto st = mgr.transmit_block(&request, &done, 1000);
        EXPECT_TRUE(st) << st.msg();
    }
    recvr->close();
}

} // namespace doris
