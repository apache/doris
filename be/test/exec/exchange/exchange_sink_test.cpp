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

#include "exec/exchange/exchange_sink_test.h"

#include <gen_cpp/DataSinks_types.h>
#include <gtest/gtest.h>

#include <cstdint>
#include <cstring>
#include <memory>
#include <new>
#include <optional>
#include <string>

#include "common/config.h"
#include "exec/exchange/vdata_stream_mgr.h"
#include "exec/operator/exchange_sink_buffer.h"
#include "exec/pipeline/dependency.h"
#include "runtime/exec_env.h"
#include "service/backend_options.h"
#include "testutil/mock/mock_descriptors.h"
#include "util/brpc_client_cache.h"
#include "util/defer_op.h"

namespace doris {

TEST_F(ExchangeSinkTest, test_normal_end) {
    {
        auto state = std::make_shared<MockRuntimeState>();
        auto buffer = create_buffer(state);

        auto sink1 = create_sink(state, buffer);
        auto sink2 = create_sink(state, buffer);
        auto sink3 = create_sink(state, buffer);

        EXPECT_EQ(sink1.add_block(dest_ins_id_1, true), Status::OK());
        EXPECT_EQ(sink1.add_block(dest_ins_id_2, true), Status::OK());
        EXPECT_EQ(sink1.add_block(dest_ins_id_3, true), Status::OK());

        EXPECT_EQ(sink2.add_block(dest_ins_id_1, true), Status::OK());
        EXPECT_EQ(sink2.add_block(dest_ins_id_2, true), Status::OK());
        EXPECT_EQ(sink2.add_block(dest_ins_id_3, true), Status::OK());

        EXPECT_EQ(sink3.add_block(dest_ins_id_1, true), Status::OK());
        EXPECT_EQ(sink3.add_block(dest_ins_id_2, true), Status::OK());
        EXPECT_EQ(sink3.add_block(dest_ins_id_3, true), Status::OK());

        for (const auto& [id, instance] : buffer->_rpc_instances) {
            EXPECT_EQ(instance->running_sink_count, 3) << "id : " << id;
        }

        for (const auto& [id, instance] : buffer->_rpc_instances) {
            EXPECT_EQ(instance->rpc_channel_is_turn_off, false) << "id : " << id;
        }

        pop_block(dest_ins_id_1, PopState::accept);
        pop_block(dest_ins_id_1, PopState::accept);
        pop_block(dest_ins_id_1, PopState::accept);

        pop_block(dest_ins_id_2, PopState::accept);
        pop_block(dest_ins_id_2, PopState::accept);
        pop_block(dest_ins_id_2, PopState::accept);

        pop_block(dest_ins_id_3, PopState::accept);
        pop_block(dest_ins_id_3, PopState::accept);
        pop_block(dest_ins_id_3, PopState::accept);

        for (const auto& [id, instance] : buffer->_rpc_instances) {
            EXPECT_EQ(instance->running_sink_count, 0) << "id : " << id;
        }

        for (const auto& [id, instance] : buffer->_rpc_instances) {
            EXPECT_EQ(instance->rpc_channel_is_turn_off, true) << "id : " << id;
        }
        clear_all_done();
    }
}

TEST_F(ExchangeSinkTest, test_eof_end) {
    {
        auto state = std::make_shared<MockRuntimeState>();
        auto buffer = create_buffer(state);

        auto sink1 = create_sink(state, buffer);
        auto sink2 = create_sink(state, buffer);
        auto sink3 = create_sink(state, buffer);

        EXPECT_EQ(sink1.add_block(dest_ins_id_1, false), Status::OK());
        EXPECT_EQ(sink1.add_block(dest_ins_id_2, false), Status::OK());
        EXPECT_EQ(sink1.add_block(dest_ins_id_3, false), Status::OK());

        EXPECT_EQ(sink2.add_block(dest_ins_id_1, true), Status::OK());
        EXPECT_EQ(sink2.add_block(dest_ins_id_2, true), Status::OK());
        EXPECT_EQ(sink2.add_block(dest_ins_id_3, true), Status::OK());

        EXPECT_EQ(sink3.add_block(dest_ins_id_1, false), Status::OK());
        EXPECT_EQ(sink3.add_block(dest_ins_id_2, true), Status::OK());
        EXPECT_EQ(sink3.add_block(dest_ins_id_3, false), Status::OK());

        for (const auto& [id, instance] : buffer->_rpc_instances) {
            EXPECT_EQ(instance->running_sink_count, 3) << "id : " << id;
        }

        for (const auto& [id, instance] : buffer->_rpc_instances) {
            EXPECT_EQ(instance->rpc_channel_is_turn_off, false) << "id : " << id;
        }

        pop_block(dest_ins_id_1, PopState::eof);
        EXPECT_EQ(buffer->_rpc_instances[dest_ins_id_1]->rpc_channel_is_turn_off, true);
        EXPECT_TRUE(buffer->_rpc_instances[dest_ins_id_1]->package_queue.empty());

        pop_block(dest_ins_id_2, PopState::accept);
        pop_block(dest_ins_id_2, PopState::accept);
        pop_block(dest_ins_id_2, PopState::accept);

        pop_block(dest_ins_id_3, PopState::accept);
        pop_block(dest_ins_id_3, PopState::accept);
        pop_block(dest_ins_id_3, PopState::accept);

        EXPECT_EQ(buffer->_rpc_instances[dest_ins_id_1]->rpc_channel_is_turn_off, true);
        EXPECT_EQ(buffer->_rpc_instances[dest_ins_id_2]->rpc_channel_is_turn_off, false)
                << "not all eos";
        EXPECT_EQ(buffer->_rpc_instances[dest_ins_id_3]->rpc_channel_is_turn_off, false)
                << " not all eos";

        EXPECT_TRUE(sink1.add_block(dest_ins_id_1, true).is<ErrorCode::END_OF_FILE>());
        EXPECT_EQ(sink1.add_block(dest_ins_id_2, true), Status::OK());
        EXPECT_EQ(sink1.add_block(dest_ins_id_3, true), Status::OK());
        pop_block(dest_ins_id_2, PopState::accept);
        pop_block(dest_ins_id_3, PopState::accept);

        EXPECT_EQ(buffer->_rpc_instances[dest_ins_id_1]->rpc_channel_is_turn_off, true);
        EXPECT_EQ(buffer->_rpc_instances[dest_ins_id_2]->rpc_channel_is_turn_off, true);
        EXPECT_EQ(buffer->_rpc_instances[dest_ins_id_3]->rpc_channel_is_turn_off, false);
        EXPECT_EQ(buffer->_rpc_instances[dest_ins_id_3]->running_sink_count, 1);

        clear_all_done();
    }
}

TEST_F(ExchangeSinkTest, test_error_end) {
    {
        auto state = std::make_shared<MockRuntimeState>();
        auto buffer = create_buffer(state);

        auto sink1 = create_sink(state, buffer);
        auto sink2 = create_sink(state, buffer);
        auto sink3 = create_sink(state, buffer);

        EXPECT_EQ(sink1.add_block(dest_ins_id_1, false), Status::OK());
        EXPECT_EQ(sink1.add_block(dest_ins_id_2, false), Status::OK());
        EXPECT_EQ(sink1.add_block(dest_ins_id_3, false), Status::OK());

        EXPECT_EQ(sink2.add_block(dest_ins_id_1, false), Status::OK());
        EXPECT_EQ(sink2.add_block(dest_ins_id_2, false), Status::OK());
        EXPECT_EQ(sink2.add_block(dest_ins_id_3, false), Status::OK());

        EXPECT_EQ(sink3.add_block(dest_ins_id_1, false), Status::OK());
        EXPECT_EQ(sink3.add_block(dest_ins_id_2, false), Status::OK());
        EXPECT_EQ(sink3.add_block(dest_ins_id_3, false), Status::OK());

        for (const auto& [id, instance] : buffer->_rpc_instances) {
            EXPECT_EQ(instance->running_sink_count, 3) << "id : " << id;
        }

        for (const auto& [id, instance] : buffer->_rpc_instances) {
            EXPECT_EQ(instance->rpc_channel_is_turn_off, false) << "id : " << id;
        }

        pop_block(dest_ins_id_2, PopState::error);

        auto orgin_queue_1_size = done_map[dest_ins_id_1].size();
        auto orgin_queue_2_size = done_map[dest_ins_id_2].size();
        auto orgin_queue_3_size = done_map[dest_ins_id_3].size();

        EXPECT_EQ(sink1.add_block(dest_ins_id_1, false), Status::OK());
        EXPECT_EQ(sink1.add_block(dest_ins_id_2, false), Status::OK());
        EXPECT_EQ(sink1.add_block(dest_ins_id_3, false), Status::OK());

        EXPECT_EQ(sink2.add_block(dest_ins_id_1, false), Status::OK());
        EXPECT_EQ(sink2.add_block(dest_ins_id_2, false), Status::OK());
        EXPECT_EQ(sink2.add_block(dest_ins_id_3, false), Status::OK());

        EXPECT_EQ(sink3.add_block(dest_ins_id_1, false), Status::OK());
        EXPECT_EQ(sink3.add_block(dest_ins_id_2, false), Status::OK());
        EXPECT_EQ(sink3.add_block(dest_ins_id_3, false), Status::OK());

        EXPECT_EQ(orgin_queue_1_size, done_map[dest_ins_id_1].size());
        EXPECT_EQ(orgin_queue_2_size, done_map[dest_ins_id_2].size());
        EXPECT_EQ(orgin_queue_3_size, done_map[dest_ins_id_3].size());

        clear_all_done();
    }
}

TEST_F(ExchangeSinkTest, test_queue_size) {
    {
        auto state = std::make_shared<MockRuntimeState>();
        auto buffer = create_buffer(state);

        auto sink1 = create_sink(state, buffer);

        EXPECT_EQ(sink1.add_block(dest_ins_id_1, false), Status::OK());
        EXPECT_EQ(sink1.add_block(dest_ins_id_1, false), Status::OK());
        EXPECT_EQ(sink1.add_block(dest_ins_id_1, false), Status::OK());

        EXPECT_EQ(sink1.add_block(dest_ins_id_2, false), Status::OK());
        EXPECT_EQ(sink1.add_block(dest_ins_id_2, false), Status::OK());
        EXPECT_EQ(sink1.add_block(dest_ins_id_2, false), Status::OK());

        EXPECT_EQ(sink1.add_block(dest_ins_id_3, false), Status::OK());
        EXPECT_EQ(sink1.add_block(dest_ins_id_3, false), Status::OK());
        EXPECT_EQ(sink1.add_block(dest_ins_id_3, false), Status::OK());

        std::cout << "queue size : " << buffer->_total_queue_size << "\n";

        EXPECT_EQ(buffer->_total_queue_size, 6);

        std::cout << "each queue size : \n" << buffer->debug_each_instance_queue_size() << "\n";

        pop_block(dest_ins_id_2, PopState::eof);

        std::cout << "queue size : " << buffer->_total_queue_size << "\n";

        EXPECT_EQ(buffer->_total_queue_size, 4);

        std::cout << "each queue size : \n" << buffer->debug_each_instance_queue_size() << "\n";

        EXPECT_EQ(buffer->_rpc_instances[dest_ins_id_1]->rpc_channel_is_turn_off, false);
        EXPECT_EQ(buffer->_rpc_instances[dest_ins_id_2]->rpc_channel_is_turn_off, true);
        EXPECT_EQ(buffer->_rpc_instances[dest_ins_id_3]->rpc_channel_is_turn_off, false);
        clear_all_done();
    }
}

TEST_F(ExchangeSinkTest, receiver_registers_between_sender_initializations) {
    VDataStreamMgr mgr;
    std::optional<BrpcClientCache<PBackendService_Stub>> cache;
    auto* env = ExecEnv::GetInstance();
    auto* old_mgr = env->vstream_mgr();
    auto* old_cache = env->brpc_internal_client_cache();
    const auto old_host = BackendOptions::get_localhost();
    const auto endpoint = "127.0.0.1:" + std::to_string(config::brpc_port);
    const bool cached = old_cache && old_cache->exist(endpoint);
    Defer restore([&] {
        env->set_stream_mgr(old_mgr);
        if (old_cache && !cached) {
            old_cache->erase("127.0.0.1", config::brpc_port);
        }
        env->_internal_client_cache = old_cache;
        BackendOptions::set_localhost(old_host);
    });
    env->set_stream_mgr(&mgr);
    if (!old_cache) {
        env->_internal_client_cache = &cache.emplace();
    }
    BackendOptions::set_localhost("127.0.0.1");

    MockRuntimeState states[2];
    RuntimeProfile ready_profile("ready"), late_profile("late");
    auto make_receiver = [&](const TUniqueId& id, RuntimeProfile& profile) {
        auto* memory = profile.AddHighWaterMarkCounter("MemoryUsage", TUnit::BYTES, "", 1);
        return mgr.create_recvr(&states[0], memory, id, 1, 2, &profile, false, 2048);
    };
    auto ready = make_receiver(dest_fragment_ins_id_1, ready_profile);
    Defer close_ready([&] { ready->close(); });

    std::vector<TPlanFragmentDestination> dests(2);
    dests[0].fragment_instance_id = dest_fragment_ins_id_1;
    dests[1].fragment_instance_id = dest_fragment_ins_id_2;
    for (auto& dest : dests) {
        dest.brpc_server.hostname = BackendOptions::get_localhost();
        dest.brpc_server.port = config::brpc_port;
    }
    TDataStreamSink stream_sink;
    stream_sink.dest_node_id = 1;
    stream_sink.output_partition.type = TPartitionType::RANDOM;
    MockRowDescriptor row_desc;
    std::vector<TUniqueId> ids {create_TUniqueId(3, 3), create_TUniqueId(3, 4)};
    ExchangeSinkOperatorX op(&states[0], row_desc, 0, stream_sink, dests, ids);
    ASSERT_TRUE(op.prepare(&states[0]).ok());
    ExchangeSinkLocalState first(&op, &states[0]), second(&op, &states[1]);
    auto init_sender = [&](ExchangeSinkLocalState& sink, int idx) {
        states[idx]._fragment_instance_id = ids[idx];
        states[idx].set_be_number(idx);
        LocalSinkStateInfo info {.task_idx = idx,
                                 .parent_profile = states[idx].runtime_profile(),
                                 .sender_id = idx,
                                 .shared_state = nullptr,
                                 .shared_state_map = {},
                                 .tsink = TDataSink {}};
        return sink.init(&states[idx], info);
    };
    ASSERT_TRUE(init_sender(first, 0).ok());
    // A second prepare RPC registers the missing receiver before the next sender starts.
    auto late = make_receiver(dest_fragment_ins_id_2, late_profile);
    Defer close_late([&] { late->close(); });
    ASSERT_TRUE(init_sender(second, 1).ok());
    ASSERT_NE(first._sink_buffer, nullptr);
    ASSERT_EQ(first._sink_buffer, second._sink_buffer);

    Defer drain([] { clear_all_done(); });
    for (auto* sink : {&first, &second}) {
        ASSERT_EQ(sink->local_channel_ids.size(), 1);
        EXPECT_EQ(sink->channels[sink->local_channel_ids.front()]->_local_recvr, ready);
        ASSERT_NE(sink->_queue_dependency, nullptr);
        EXPECT_EQ(sink->dependencies(), std::vector<Dependency*> {sink->_queue_dependency.get()});
        ASSERT_TRUE(sink->open(sink->state()).ok());
        for (auto& channel : sink->channels) {
            ASSERT_TRUE(channel->close(sink->state()).ok());
        }
    }

    // Deliver the captured RPCs to the real receiver and complete the shared buffer.
    for (int i = 0; i < 2; ++i) {
        auto& pending = done_map[dest_ins_id_2];
        ASSERT_EQ(pending.size(), 1);
        auto* request = pending.front()->request_.get();
        ASSERT_TRUE(request->eos());
        ASSERT_TRUE(mgr.transmit_block(request, nullptr, 0).ok());
        pop_block(dest_ins_id_2, PopState::accept);
    }
    EXPECT_EQ(ready->sender_queues()[0]->_num_remaining_senders, 0);
    EXPECT_EQ(late->sender_queues()[0]->_num_remaining_senders, 0);
    EXPECT_TRUE(first.finishdependency()->ready());
    EXPECT_TRUE(second.finishdependency()->ready());
}

TEST_F(ExchangeSinkTest, test_channel_initializes_be_number_before_open) {
    auto state = std::make_shared<MockRuntimeState>();
    auto sink = ExchangeSinkLocalState::create_shared(state.get());

    for (uint8_t pattern : {uint8_t {0x5A}, uint8_t {0xA5}}) {
        alignas(Channel) unsigned char storage[sizeof(Channel)];
        std::memset(storage, pattern, sizeof(storage));
        auto* channel = ::new (static_cast<void*>(storage))
                Channel(sink.get(), TNetworkAddress {}, dest_fragment_ins_id_1, 0);
        EXPECT_EQ(channel->_be_number, 0);
        EXPECT_NE(channel->debug_string().find("_be_number: 0"), std::string::npos);
        channel->~Channel();
    }
}

} // namespace doris
