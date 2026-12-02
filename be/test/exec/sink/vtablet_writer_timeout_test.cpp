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

#include <gtest/gtest.h>

#include <algorithm>
#include <cstdint>
#include <memory>
#include <utility>
#include <vector>

#include "core/data_type/data_type_number.h"
#include "exec/operator/operator_helper.h"
#include "exec/sink/load_stream_stub.h"
#include "exec/sink/sink_test_utils.h"
#include "exec/sink/vtablet_finder.h"
#include "exec/sink/writer/vtablet_writer.h"
#include "exec/sink/writer/vtablet_writer_v2.h"
#include "runtime/exec_env.h"
#include "testutil/column_helper.h"
#include "util/brpc_client_cache.h"

namespace doris {
namespace {

// Replace only the transport: the writers still build the real request and controller.
class TimeoutCapturingChannel : public FailureDetectChannel {
public:
    ~TimeoutCapturingChannel() override { complete(); }

    void CallMethod(const google::protobuf::MethodDescriptor* method,
                    google::protobuf::RpcController* controller,
                    const google::protobuf::Message* request, google::protobuf::Message* response,
                    google::protobuf::Closure* done) override {
        if (method->name() == "tablet_writer_add_block") {
            const auto* add = static_cast<const PTabletWriterAddBlockRequest*>(request);
            EXPECT_FALSE(add->eos());
            EXPECT_EQ(1, add->tablet_ids_size());
            rpc_timeout_ms = static_cast<brpc::Controller*>(controller)->timeout_ms();
            ++add_block_calls;
            Status::OK().to_protobuf(
                    static_cast<PTabletWriterAddBlockResult*>(response)->mutable_status());
        } else if (method->name() == "open_load_stream") {
            idle_timeout_ms =
                    static_cast<const POpenLoadStreamRequest*>(request)->idle_timeout_ms();
            ++open_stream_calls;
            // Let the real stream-open error path close the locally created BRPC stream.
            controller->SetFailed("captured stream timeout without a remote backend");
        } else {
            EXPECT_EQ("tablet_writer_cancel", method->name());
        }
        if (done != nullptr) {
            _completions.push_back(done);
        }
    }

    void complete() {
        for (auto* completion : _completions) {
            completion->Run();
        }
        _completions.clear();
    }

    int64_t rpc_timeout_ms = -1;
    int64_t idle_timeout_ms = -1;
    int add_block_calls = 0;
    int open_stream_calls = 0;

private:
    std::vector<google::protobuf::Closure*> _completions;
};

class TabletWriterTimeoutTest : public testing::TestWithParam<std::pair<int32_t, int64_t>> {
protected:
    void SetUp() override {
        auto* env = ExecEnv::GetInstance();
        _previous_internal = std::exchange(env->_internal_client_cache, &_cache);
        _previous_streaming = std::exchange(env->_streaming_client_cache, &_cache);
        auto stub = std::make_shared<PBackendService_Stub>(&transport);
        _cache._stub_map.emplace("127.0.0.1:54321", StubEntry<PBackendService_Stub> {
                                                            .real_ip = "127.0.0.1", .stub = stub});
        TNodeInfo node;
        node.__set_id(1);
        node.__set_host("127.0.0.1");
        node.__set_async_internal_port(54321);
        nodes.add_nodes({node});
        ctx.state._query_options.__set_execution_timeout(GetParam().first);
        ctx.state._query_options.__set_be_exec_version(BeExecVersionManager::get_newest_version());
        sink_test_utils::build_desc_tbl_and_schema(ctx, schema, tuple_id, index_id, false);
    }

    void TearDown() override {
        transport.complete();
        ExecEnv::GetInstance()->_internal_client_cache = _previous_internal;
        ExecEnv::GetInstance()->_streaming_client_cache = _previous_streaming;
    }

    TimeoutCapturingChannel transport;
    BrpcClientCache<PBackendService_Stub> _cache;
    BrpcClientCache<PBackendService_Stub>* _previous_internal = nullptr;
    BrpcClientCache<PBackendService_Stub>* _previous_streaming = nullptr;
    OperatorContext ctx;
    DorisNodesInfo nodes;
    TOlapTableSchemaParam schema;
    TTupleId tuple_id = 0;
    int64_t index_id = 0;
};

TEST_P(TabletWriterTimeoutTest, NonEosSendUsesWideExecutionBudget) {
    TDataSink sink;
    sink.__set_olap_table_sink(TOlapTableSink());
    VExprContextSPtrs output_exprs;
    VTabletWriter writer(sink, output_exprs, nullptr, nullptr);
    writer._nodes_info = &nodes;
    writer._output_tuple_desc = ctx.state.desc_tbl().get_tuple_descriptor(tuple_id);
    writer._tablet_finder = std::make_unique<OlapTabletFinder>(
            nullptr, OlapTabletFinder::FindTabletMode::FIND_TABLET_EVERY_ROW);
    IndexChannel index(&writer, index_id, nullptr);
    VNodeChannel channel(&writer, &index, 1);
    ASSERT_TRUE(channel.init(&ctx.state).ok());
    EXPECT_EQ(GetParam().second, channel._rpc_timeout_ms);

    auto block = MutableBlock::create_unique(ColumnHelper::create_block<DataTypeInt32>({1}));
    auto request = std::make_shared<PTabletWriterAddBlockRequest>(*channel._cur_add_block_request);
    request->add_tablet_ids(100);
    channel._pending_batches_bytes = block->allocated_bytes();
    channel._pending_batches_num = 1;
    channel._pending_blocks.emplace(std::move(block), request);
    ASSERT_TRUE(channel._send_block_callback->try_set_in_flight());
    const auto elapsed_before_ms = channel._timeout_watch.elapsed_time() / NANOS_PER_MILLIS;
    channel.try_send_pending_block(&ctx.state);
    const auto elapsed_after_ms = channel._timeout_watch.elapsed_time() / NANOS_PER_MILLIS;

    EXPECT_FALSE(channel._cancelled) << channel._cancel_msg;
    EXPECT_EQ(1, transport.add_block_calls);
    EXPECT_GT(transport.rpc_timeout_ms, 0);
    // BRPC 1.4 accepts int64_t but caps each RPC at INT32_MAX milliseconds.
    // The writer must retain the full execution budget before applying that per-RPC cap.
    EXPECT_GE(transport.rpc_timeout_ms,
              std::min<int64_t>(2147483647, GetParam().second - elapsed_after_ms));
    EXPECT_LE(transport.rpc_timeout_ms,
              std::min<int64_t>(2147483647, GetParam().second - elapsed_before_ms));
    transport.complete();
}

TEST_P(TabletWriterTimeoutTest, StreamOpenPreservesWideTimeout) {
    TDataSink sink;
    sink.__set_olap_table_sink(TOlapTableSink());
    VExprContextSPtrs output_exprs;
    VTabletWriterV2 writer(sink, output_exprs, nullptr, nullptr);
    writer._state = &ctx.state;
    writer._nodes_info = &nodes;
    writer._total_streams = 1;
    writer._schema = std::make_shared<OlapTableSchemaParam>();
    ASSERT_TRUE(writer._schema->init(schema).ok());
    LoadStreamStubs streams(1, UniqueId(1, 2), 1, std::make_shared<IndexToTabletSchema>(),
                            std::make_shared<IndexToEnableMoW>());

    auto status = writer._open_streams_to_backend(1, streams);

    EXPECT_FALSE(status.ok()); // The capturing transport deliberately fails without a server.
    EXPECT_EQ(1, transport.open_stream_calls);
    EXPECT_EQ(GetParam().second, transport.idle_timeout_ms);
}

INSTANTIATE_TEST_SUITE_P(ExecutionTimeout, TabletWriterTimeoutTest,
                         testing::Values(std::pair<int32_t, int64_t> {60, 60000},
                                         std::pair<int32_t, int64_t> {2147483, 2147483000LL},
                                         std::pair<int32_t, int64_t> {2147484, 2147484000LL},
                                         std::pair<int32_t, int64_t> {2147483647,
                                                                      2147483647000LL}));

} // namespace
} // namespace doris
