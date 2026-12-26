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

#include <brpc/closure_guard.h>
#include <brpc/controller.h>
#include <bthread/bthread.h>
#include <bthread/types.h>
#include <butil/errno.h>
#include <butil/iobuf.h>
#include <gen_cpp/Data_types.h>
#include <gen_cpp/Metrics_types.h>
#include <gen_cpp/PaloInternalService_types.h>
#include <gen_cpp/internal_service.pb.h>
#include <gtest/gtest.h>

#include <chrono>
#include <cstdint>
#include <future>
#include <memory>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "common/config.h"
#include "common/status.h"
#include "core/assert_cast.h"
#include "core/block/block.h"
#include "core/column/column.h"
#include "core/column/column_complex.h"
#include "core/column/column_nullable.h"
#include "core/column/column_string.h"
#include "core/column/column_struct.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_quantilestate.h"
#include "core/data_type/data_type_string.h"
#include "core/data_type/data_type_struct.h"
#include "core/value/quantile_state.h"
#include "cpp/sync_point.h"
#include "exec/pipeline/dependency.h"
#include "exec/sink/writer/varrow_flight_result_writer.h"
#include "exprs/vexpr_context.h"
#include "exprs/vslot_ref.h"
#include "runtime/memory/mem_tracker.h"
#include "runtime/memory/mem_tracker_limiter.h"
#include "runtime/runtime_profile.h"
#include "runtime/thread_context.h"
#include "testutil/column_helper.h"
#include "testutil/mock/mock_runtime_state.h"
#include "testutil/test_config.h"
#include "util/defer_op.h"

namespace doris {

class MockClosure : public google::protobuf::Closure {
public:
    MockClosure() {}
    MockClosure(std::function<void()> cb) : _cb(cb) {}
    void Run() override { _cb(); }

    std::function<void()> _cb;
};
class ArrowResultBlockBufferTest : public ::testing::Test {
public:
    ArrowResultBlockBufferTest() = default;
    ~ArrowResultBlockBufferTest() = default;
};

class MockGetArrowResultBatchCtx : public GetArrowResultBatchCtx {
public:
    ENABLE_FACTORY_CREATOR(MockGetArrowResultBatchCtx)
    MockGetArrowResultBatchCtx(std::function<void()> fail_cb, std::function<void()> close_cb,
                               std::function<void()> data_cb, PFetchArrowDataResult* result,
                               google::protobuf::Closure* done)
            : GetArrowResultBatchCtx(result, done),
              _fail_cb(fail_cb),
              _close_cb(close_cb),
              _data_cb(data_cb) {}
    ~MockGetArrowResultBatchCtx() override = default;

    void on_failure(const Status& status) override { _fail_cb(); }
    void on_close(int64_t packet_seq, int64_t returned_rows = 0) override { _close_cb(); }
    Status on_data(const std::shared_ptr<Block>& t_result, int64_t packet_seq,
                   ResultBlockBufferBase* buffer) override {
        _data_cb();
        return GetArrowResultBatchCtx::on_data(t_result, packet_seq, buffer);
    }

private:
    std::function<void()> _fail_cb;
    std::function<void()> _close_cb;
    std::function<void()> _data_cb;
};

TEST_F(ArrowResultBlockBufferTest, TestArrowResultBlockBuffer) {
    MockRuntimeState state;
    state._batch_size = 1;
    int buffer_size = 16;
    auto dep = Dependency::create_shared(0, 0, "Test", true);
    auto ins_id = TUniqueId();
    bool fail = false;
    bool close = false;
    bool data = false;
    std::shared_ptr<arrow::Schema> schema;
    ArrowFlightResultBlockBuffer buffer(TUniqueId(), &state, schema, buffer_size);
    buffer.set_dependency(ins_id, dep);
    PFetchArrowDataResult presult;

    MockClosure done([&]() -> void { std::cout << "cb" << std::endl; });
    std::shared_ptr<GetArrowResultBatchCtx> ctx = MockGetArrowResultBatchCtx::create_shared(
            [&]() -> void { fail = true; }, [&]() -> void { close = true; },
            [&]() -> void { data = true; }, &presult, &done);

    {
        auto num_rows = 2;
        auto in_block = std::make_shared<Block>(ColumnHelper::create_block<DataTypeInt64>({1, 2}));
        EXPECT_TRUE(buffer.add_batch(&state, in_block).ok());
        EXPECT_EQ(buffer._instance_rows[ins_id], num_rows);
        EXPECT_EQ(buffer._instance_rows_in_queue.back()[ins_id], num_rows);
        EXPECT_TRUE(buffer._waiting_rpc.empty());
        EXPECT_EQ(buffer._packet_num, 0);
        EXPECT_EQ(buffer._result_batch_queue.size(), 1);
        EXPECT_FALSE(dep->ready());

        in_block = std::make_shared<Block>(ColumnHelper::create_block<DataTypeInt64>({1, 2}));
        EXPECT_TRUE(buffer.add_batch(&state, in_block).ok());
        EXPECT_EQ(buffer._instance_rows[ins_id], num_rows * 2);
        EXPECT_EQ(buffer._instance_rows_in_queue.back()[ins_id], num_rows * 2);
        EXPECT_TRUE(buffer._waiting_rpc.empty());
        EXPECT_EQ(buffer._packet_num, 0);
        EXPECT_EQ(buffer._result_batch_queue.size(), 1);
        EXPECT_FALSE(dep->ready());
    }
    {
        EXPECT_TRUE(buffer.get_batch(ctx).ok());
        EXPECT_EQ(buffer._instance_rows[ins_id], 0);
        EXPECT_TRUE(buffer._instance_rows_in_queue.empty());
        EXPECT_TRUE(buffer._waiting_rpc.empty());
        EXPECT_EQ(buffer._packet_num, 1);
        EXPECT_EQ(buffer._result_batch_queue.size(), 0);
        EXPECT_TRUE(dep->ready());
        EXPECT_TRUE(data);
        EXPECT_FALSE(close);
        EXPECT_FALSE(fail);
        EXPECT_EQ(presult.empty_batch(), false);
        EXPECT_EQ(presult.packet_seq(), 0);
        EXPECT_EQ(presult.eos(), false);
        EXPECT_EQ(presult.status().status_code(), ErrorCode::OK);
        data = false;
    }
    {
        EXPECT_TRUE(buffer.get_batch(ctx).ok());
        EXPECT_EQ(buffer._instance_rows[ins_id], 0);
        EXPECT_TRUE(buffer._instance_rows_in_queue.empty());
        EXPECT_EQ(buffer._waiting_rpc.size(), 1);
        EXPECT_EQ(buffer._packet_num, 1);
        EXPECT_EQ(buffer._result_batch_queue.size(), 0);
        EXPECT_TRUE(dep->ready());
        EXPECT_FALSE(data);
        EXPECT_FALSE(close);
        EXPECT_FALSE(fail);
    }
    {
        auto in_block = std::make_shared<Block>(ColumnHelper::create_block<DataTypeInt64>({1, 2}));
        EXPECT_TRUE(buffer.add_batch(&state, in_block).ok());
        EXPECT_EQ(buffer._instance_rows[ins_id], 0);
        EXPECT_TRUE(buffer._instance_rows_in_queue.empty());
        EXPECT_TRUE(buffer._waiting_rpc.empty());
        EXPECT_EQ(buffer._packet_num, 2);
        EXPECT_EQ(buffer._result_batch_queue.size(), 0);
        EXPECT_TRUE(data);
        EXPECT_FALSE(close);
        EXPECT_FALSE(fail);
        EXPECT_TRUE(dep->ready());
        EXPECT_EQ(presult.empty_batch(), false);
        EXPECT_EQ(presult.packet_seq(), 1);
        EXPECT_EQ(presult.eos(), false);
        EXPECT_EQ(presult.status().status_code(), ErrorCode::OK);
        data = false;
    }
    {
        EXPECT_TRUE(buffer.get_batch(ctx).ok());
        EXPECT_EQ(buffer._instance_rows[ins_id], 0);
        EXPECT_TRUE(buffer._instance_rows_in_queue.empty());
        EXPECT_EQ(buffer._waiting_rpc.size(), 1);
        EXPECT_EQ(buffer._packet_num, 2);
        EXPECT_EQ(buffer._result_batch_queue.size(), 0);
        EXPECT_TRUE(dep->ready());
        EXPECT_FALSE(data);
        EXPECT_FALSE(close);
        EXPECT_FALSE(fail);
    }
    {
        bool is_fully_closed = false;
        EXPECT_TRUE(buffer.close(ins_id, Status::OK(), 0, is_fully_closed).ok());
        EXPECT_TRUE(is_fully_closed);
        EXPECT_EQ(buffer._instance_rows[ins_id], 0);
        EXPECT_TRUE(buffer._instance_rows_in_queue.empty());
        EXPECT_EQ(buffer._waiting_rpc.size(), 0);
        EXPECT_EQ(buffer._packet_num, 2);
        EXPECT_EQ(buffer._result_batch_queue.size(), 0);
        EXPECT_TRUE(dep->ready());
        EXPECT_FALSE(data);
        EXPECT_TRUE(close);
        EXPECT_FALSE(fail);
        close = false;
    }
    {
        EXPECT_TRUE(buffer.get_batch(ctx).ok());
        EXPECT_EQ(buffer._instance_rows[ins_id], 0);
        EXPECT_TRUE(buffer._instance_rows_in_queue.empty());
        EXPECT_EQ(buffer._waiting_rpc.size(), 0);
        EXPECT_EQ(buffer._packet_num, 2);
        EXPECT_EQ(buffer._result_batch_queue.size(), 0);
        EXPECT_TRUE(dep->ready());
        EXPECT_FALSE(data);
        EXPECT_TRUE(close);
        EXPECT_FALSE(fail);
    }
}

TEST_F(ArrowResultBlockBufferTest, TestCancelArrowResultBlockBuffer) {
    MockRuntimeState state;
    state._batch_size = 1;
    int buffer_size = 16;
    auto dep = Dependency::create_shared(0, 0, "Test", true);
    auto ins_id = TUniqueId();
    bool fail = false;
    bool close = false;
    bool data = false;
    std::shared_ptr<arrow::Schema> schema;
    ArrowFlightResultBlockBuffer buffer(TUniqueId(), &state, schema, buffer_size);
    buffer.set_dependency(ins_id, dep);
    PFetchArrowDataResult presult;

    MockClosure done([&]() -> void { std::cout << "cb" << std::endl; });
    std::shared_ptr<GetArrowResultBatchCtx> ctx = MockGetArrowResultBatchCtx::create_shared(
            [&]() -> void { fail = true; }, [&]() -> void { close = true; },
            [&]() -> void { data = true; }, &presult, &done);

    {
        EXPECT_TRUE(buffer.get_batch(ctx).ok());
        EXPECT_EQ(buffer._instance_rows[ins_id], 0);
        EXPECT_TRUE(buffer._instance_rows_in_queue.empty());
        EXPECT_EQ(buffer._waiting_rpc.size(), 1);
        EXPECT_EQ(buffer._packet_num, 0);
        EXPECT_EQ(buffer._result_batch_queue.size(), 0);
        EXPECT_TRUE(dep->ready());
        EXPECT_FALSE(data);
        EXPECT_FALSE(close);
        EXPECT_FALSE(fail);
    }
    {
        auto cancel_status = Status::InternalError("");
        buffer.cancel(cancel_status);
        EXPECT_EQ(buffer._instance_rows[ins_id], 0);
        EXPECT_TRUE(buffer._instance_rows_in_queue.empty());
        EXPECT_EQ(buffer._waiting_rpc.size(), 0);
        EXPECT_EQ(buffer._packet_num, 0);
        EXPECT_EQ(buffer._result_batch_queue.size(), 0);
        EXPECT_EQ(buffer._status.code(), ErrorCode::INTERNAL_ERROR);
        EXPECT_TRUE(dep->ready());
        EXPECT_FALSE(data);
        EXPECT_FALSE(close);
        EXPECT_TRUE(fail);
        fail = false;
    }
    {
        EXPECT_EQ(buffer.get_batch(ctx).code(), ErrorCode::INTERNAL_ERROR);
        EXPECT_EQ(buffer._instance_rows[ins_id], 0);
        EXPECT_TRUE(buffer._instance_rows_in_queue.empty());
        EXPECT_TRUE(buffer._waiting_rpc.empty());
        EXPECT_EQ(buffer._packet_num, 0);
        EXPECT_EQ(buffer._result_batch_queue.size(), 0);
        EXPECT_FALSE(data);
        EXPECT_FALSE(close);
        EXPECT_TRUE(fail);
        EXPECT_TRUE(dep->ready());
        fail = false;
    }
    {
        auto in_block = std::make_shared<Block>(ColumnHelper::create_block<DataTypeInt64>({1, 2}));
        EXPECT_FALSE(buffer.add_batch(&state, in_block).ok());
        EXPECT_EQ(buffer._instance_rows[ins_id], 0);
        EXPECT_TRUE(buffer._instance_rows_in_queue.empty());
        EXPECT_TRUE(buffer._waiting_rpc.empty());
        EXPECT_EQ(buffer._packet_num, 0);
        EXPECT_EQ(buffer._result_batch_queue.size(), 0);
        EXPECT_FALSE(data);
        EXPECT_FALSE(close);
        EXPECT_FALSE(fail);
        EXPECT_TRUE(dep->ready());
    }
}

TEST_F(ArrowResultBlockBufferTest, TestErrorClose) {
    MockRuntimeState state;
    state._batch_size = 1;
    int buffer_size = 16;
    auto dep = Dependency::create_shared(0, 0, "Test", true);
    auto ins_id = TUniqueId();
    bool fail = false;
    bool close = false;
    bool data = false;
    std::shared_ptr<arrow::Schema> schema;
    ArrowFlightResultBlockBuffer buffer(TUniqueId(), &state, schema, buffer_size);
    buffer.set_dependency(ins_id, dep);
    PFetchArrowDataResult presult;

    MockClosure done([&]() -> void { std::cout << "cb" << std::endl; });
    std::shared_ptr<GetArrowResultBatchCtx> ctx = MockGetArrowResultBatchCtx::create_shared(
            [&]() -> void { fail = true; }, [&]() -> void { close = true; },
            [&]() -> void { data = true; }, &presult, &done);

    {
        EXPECT_TRUE(buffer.get_batch(ctx).ok());
        EXPECT_EQ(buffer._instance_rows[ins_id], 0);
        EXPECT_TRUE(buffer._instance_rows_in_queue.empty());
        EXPECT_EQ(buffer._waiting_rpc.size(), 1);
        EXPECT_EQ(buffer._packet_num, 0);
        EXPECT_EQ(buffer._result_batch_queue.size(), 0);
        EXPECT_TRUE(dep->ready());
        EXPECT_FALSE(data);
        EXPECT_FALSE(close);
        EXPECT_FALSE(fail);
    }
    {
        bool is_fully_closed = false;
        EXPECT_EQ(buffer.close(ins_id, Status::InternalError(""), 0, is_fully_closed).code(),
                  ErrorCode::INTERNAL_ERROR);
        EXPECT_TRUE(is_fully_closed);
        EXPECT_EQ(buffer._instance_rows[ins_id], 0);
        EXPECT_TRUE(buffer._instance_rows_in_queue.empty());
        EXPECT_EQ(buffer._waiting_rpc.size(), 0);
        EXPECT_EQ(buffer._packet_num, 0);
        EXPECT_EQ(buffer._result_batch_queue.size(), 0);
        EXPECT_TRUE(dep->ready());
        EXPECT_TRUE(buffer._result_sink_dependencies.empty());
        EXPECT_FALSE(data);
        EXPECT_FALSE(close);
        EXPECT_TRUE(fail);
        fail = false;
    }
    {
        auto new_ins_id = TUniqueId();
        new_ins_id.lo = 1;
        auto new_dep = Dependency::create_shared(0, 0, "Test", true);
        buffer.set_dependency(new_ins_id, new_dep);
        bool is_fully_closed = true; // will be set to false since new_dep remains
        EXPECT_EQ(buffer.close(ins_id, Status::InternalError(""), 0, is_fully_closed).code(),
                  ErrorCode::INTERNAL_ERROR);
        EXPECT_FALSE(is_fully_closed);
        EXPECT_FALSE(data);
        EXPECT_FALSE(close);
        EXPECT_FALSE(fail);
    }
}

static std::shared_ptr<Block> quantile_result_block() {
    auto values = ColumnQuantileState::create();
    QuantileState source;
    for (int i = 0; i < 4096; ++i) {
        source.add_value(10);
    }
    values->insert_value(source);
    values->insert_value(source);
    auto block = Block::create_shared();
    block->insert({std::move(values), std::make_shared<DataTypeQuantileState>(), "q"});
    return block;
}

DORIS_TEST_CONFIG(ArrowResultBlockBufferTest, QuantileResultOnlyRetainedForSend) {
    config::mem_tracker_consume_min_size_bytes = 1;
}

TEST_F(ArrowResultBlockBufferTest, QuantileResultOnlyRetainedForSend) {
    MockRuntimeState state;
    auto input = quantile_result_block();
    const auto type = input->get_by_position(0).type;
    input->insert({make_nullable(input->get_by_position(0).column), make_nullable(type), "n"});
    VExprContextSPtrs exprs {
            VExprContext::create_shared(VSlotRef::create_shared(0, 0, -1, type, "q")),
            VExprContext::create_shared(
                    VSlotRef::create_shared(1, 1, -1, make_nullable(type), "n"))};
    auto buffer = std::make_shared<ArrowFlightResultBlockBuffer>(TUniqueId(), &state, nullptr, 16);
    RuntimeProfile profile("writer");
    VArrowFlightResultWriter writer(buffer, exprs, &profile);
    state._query_options.__set_dry_run_query(true);
    ASSERT_TRUE(writer.init(&state).ok());
    ASSERT_TRUE(writer.write(&state, *input).ok());
    EXPECT_EQ(2, writer.get_written_rows());
    EXPECT_EQ(0, writer._bytes_sent);
    EXPECT_TRUE(buffer->_result_batch_queue.empty());
    EXPECT_EQ(0, buffer->mem_tracker()->peak_consumption());

    writer._is_dry_run = false;
    ASSERT_TRUE(writer.write(&state, *input).ok());
    ASSERT_EQ(1, buffer->_result_batch_queue.size());
    EXPECT_GT(buffer->mem_tracker()->consumption(), 0);
    SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(buffer->mem_tracker());
    const auto& source = assert_cast<const ColumnQuantileState&>(*input->get_by_position(0).column);
    const auto& result = *buffer->_result_batch_queue.front();
    ASSERT_EQ(2, result.columns());
    const auto& plain = assert_cast<const ColumnQuantileState&>(*result.get_by_position(0).column);
    for (const auto& column : result) {
        const auto& rows = assert_cast<const ColumnQuantileState&>(*remove_nullable(column.column));
        const auto& first = rows.get_element(0);
        const auto& second = rows.get_element(1);
        EXPECT_NE(source.get_element(0)._tdigest_ptr, first._tdigest_ptr);
        EXPECT_EQ(plain.get_element(0)._tdigest_ptr, first._tdigest_ptr);
        EXPECT_EQ(first._tdigest_ptr, second._tdigest_ptr);
        std::vector<uint8_t> bytes(first.get_serialized_size());
        MemTracker tracker("serialize");
        SCOPED_CONSUME_MEM_TRACKER(&tracker);
        EXPECT_EQ(bytes.size(), first.serialize(bytes.data()));
        EXPECT_EQ(bytes.size(), second.get_serialized_size());
        EXPECT_EQ(bytes.size(), second.serialize(bytes.data()));
        EXPECT_EQ(0, tracker.peak_consumption());
        EXPECT_EQ(10, first.get_value_by_percentile(0.5));
    }
}

static void check_drain_during_preparation(const std::string& point) {
    MockRuntimeState state;
    auto input = quantile_result_block();
    VExprContextSPtrs exprs {VExprContext::create_shared(
            VSlotRef::create_shared(0, 0, -1, input->get_data_type(0), "q"))};
    auto buffer = std::make_shared<ArrowFlightResultBlockBuffer>(TUniqueId(), &state, nullptr, 16);
    RuntimeProfile profile("writer");
    VArrowFlightResultWriter writer(buffer, exprs, &profile);
    ASSERT_TRUE(writer.init(&state).ok());
    ASSERT_TRUE(writer.write(&state, *input).ok());

    PFetchArrowDataResult result;
    int calls = 0;
    MockClosure done([&] { ++calls; });
    auto ctx = GetArrowResultBatchCtx::create_shared(&result, &done);
    auto* sync = SyncPoint::get_instance();
    SyncPoint::CallbackGuard guard;
    std::future<void> fetch;
    sync->set_call_back(
            point,
            [&](auto&&) {
                if (fetch.valid()) {
                    return;
                }
                fetch = std::async(std::launch::async, [&] {
                    SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(buffer->mem_tracker());
                    std::shared_ptr<Block> first;
                    bool eos = false;
                    ASSERT_TRUE(buffer->get_arrow_batch(&first, &eos).ok());
                    ASSERT_NE(nullptr, first);
                    EXPECT_EQ(2, first->rows());
                    first.reset();
                    ASSERT_TRUE(buffer->get_batch(ctx).ok());
                });
                EXPECT_EQ(std::future_status::ready, fetch.wait_for(std::chrono::seconds(10)));
            },
            &guard);
    sync->enable_processing();
    Defer disable {[&] { sync->disable_processing(); }};
    ASSERT_TRUE(writer.write(&state, *input).ok());
    ASSERT_TRUE(fetch.valid());
    fetch.get();
    EXPECT_EQ(1, calls);
    EXPECT_EQ(1, result.packet_seq());
    EXPECT_TRUE(buffer->_waiting_rpc.empty());
    EXPECT_TRUE(buffer->_result_batch_queue.empty());
}

TEST_F(ArrowResultBlockBufferTest, DrainAndWaitDuringOwnershipCopy) {
    check_drain_during_preparation("QuantileState::own_batch_digests:copy");
}

TEST_F(ArrowResultBlockBufferTest, DrainAndWaitDuringCompression) {
    check_drain_during_preparation("QuantileState::read_processed:compress");
}

static void check_cancel_during_preparation(bool waiting) {
    MockRuntimeState state;
    auto input = quantile_result_block();
    auto buffer = std::make_shared<ArrowFlightResultBlockBuffer>(TUniqueId(), &state, nullptr, 16);
    auto* sync = SyncPoint::get_instance();
    SyncPoint::CallbackGuard guard;
    PFetchArrowDataResult result;
    int calls = 0;
    MockClosure done([&] { ++calls; });
    if (waiting) {
        ASSERT_TRUE(buffer->get_batch(GetArrowResultBatchCtx::create_shared(&result, &done)).ok());
    }
    std::future<void> cancellation;
    sync->set_call_back(
            waiting ? "QuantileState::read_processed:compress"
                    : "QuantileState::own_batch_digests:copy",
            [&](auto&&) {
                if (!cancellation.valid()) {
                    cancellation = std::async(std::launch::async, [&] {
                        buffer->cancel(Status::Cancelled("cancel during result preparation"));
                    });
                    EXPECT_EQ(std::future_status::ready,
                              cancellation.wait_for(std::chrono::seconds(10)));
                }
            },
            &guard);
    sync->enable_processing();
    Defer disable {[&] { sync->disable_processing(); }};
    SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(buffer->mem_tracker());
    EXPECT_TRUE(buffer->add_batch(&state, input).is<ErrorCode::CANCELLED>());
    ASSERT_TRUE(cancellation.valid());
    cancellation.get();
    EXPECT_TRUE(buffer->_result_batch_queue.empty());
    EXPECT_TRUE(buffer->_instance_rows_in_queue.empty());
    EXPECT_EQ(waiting ? 1 : 0, calls);
    if (waiting) {
        EXPECT_EQ(ErrorCode::CANCELLED, result.status().status_code());
        EXPECT_FALSE(result.has_block());
        EXPECT_EQ(0, buffer->_packet_num);
    }
}

TEST_F(ArrowResultBlockBufferTest, CancellationDuringOwnershipCopyDiscardsBatch) {
    check_cancel_during_preparation(false);
}

TEST_F(ArrowResultBlockBufferTest, CancellationDuringCompressionCompletesWaitingFetch) {
    check_cancel_during_preparation(true);
}

TEST_F(ArrowResultBlockBufferTest, WaitingFetchUsesProducerReservation) {
    MockRuntimeState state;
    auto producer = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "producer");
    SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(producer);
    auto input = quantile_result_block();
    VExprContextSPtrs exprs {VExprContext::create_shared(
            VSlotRef::create_shared(0, 0, -1, input->get_data_type(0), "q"))};
    auto buffer = std::make_shared<ArrowFlightResultBlockBuffer>(TUniqueId(), &state, nullptr, 16);
    RuntimeProfile profile("writer");
    VArrowFlightResultWriter writer(buffer, exprs, &profile);
    ASSERT_TRUE(writer.init(&state).ok());
    PFetchArrowDataResult result;
    int calls = 0;
    MockClosure done([&] { ++calls; });
    ASSERT_TRUE(buffer->get_batch(GetArrowResultBatchCtx::create_shared(&result, &done)).ok());

    auto& mgr = *thread_context()->thread_mem_tracker_mgr;
    ASSERT_TRUE(mgr.try_reserve(1024 * 1024).ok());
    DEFER_RELEASE_RESERVED();
    auto* sync = SyncPoint::get_instance();
    SyncPoint::CallbackGuard guard;
    int compressions = 0;
    sync->set_call_back(
            "QuantileState::read_processed:compress",
            [&](auto&&) {
                ++compressions;
                EXPECT_EQ(producer.get(), mgr.limiter_mem_tracker());
                EXPECT_GT(mgr.reserved_mem(), 0);
            },
            &guard);
    sync->enable_processing();
    Defer disable {[&] { sync->disable_processing(); }};
    ASSERT_TRUE(writer.write(&state, *input).ok());
    EXPECT_EQ(1, compressions);
    EXPECT_LT(mgr.reserved_mem(), 1024 * 1024);
    EXPECT_EQ(1, calls);
    EXPECT_TRUE(result.has_block());
    EXPECT_TRUE(buffer->_result_batch_queue.empty());
}

TEST_F(ArrowResultBlockBufferTest, WaitingFetchReusesProcessedQuantile) {
    MockRuntimeState state;
    auto input = quantile_result_block();
    const auto& q = input->get_by_position(0);
    const auto& source = assert_cast<const ColumnQuantileState&>(*q.column).get_element(0);
    ASSERT_EQ(10, source.get_value_by_percentile(0.5));
    ASSERT_EQ(2, source._tdigest_ptr.use_count());
    VExprContextSPtrs exprs {
            VExprContext::create_shared(VSlotRef::create_shared(0, 0, -1, q.type, "q"))};
    auto buffer = std::make_shared<ArrowFlightResultBlockBuffer>(TUniqueId(), &state, nullptr, 16);
    RuntimeProfile profile("writer");
    VArrowFlightResultWriter writer(buffer, exprs, &profile);
    ASSERT_TRUE(writer.init(&state).ok());

    PFetchArrowDataResult result;
    int calls = 0;
    MockClosure done([&] {
        ++calls;
        // Both input rows and both rows being serialized still share the digest.
        EXPECT_EQ(4, source._tdigest_ptr.use_count());
    });
    auto ctx = GetArrowResultBatchCtx::create_shared(&result, &done);
    ASSERT_TRUE(buffer->get_batch(ctx).ok());
    ASSERT_TRUE(writer.write(&state, *input).ok());
    EXPECT_EQ(1, calls);
    EXPECT_TRUE(result.has_block());
    EXPECT_TRUE(buffer->_result_batch_queue.empty());
    EXPECT_EQ(2, source._tdigest_ptr.use_count());

    // With no waiter both a fresh queue entry and a batch appended to it must detach.
    ASSERT_TRUE(writer.write(&state, *input).ok());
    ASSERT_TRUE(writer.write(&state, *input).ok());
    ASSERT_EQ(1, buffer->_result_batch_queue.size());
    const auto& queued = assert_cast<const ColumnQuantileState&>(
            *buffer->_result_batch_queue.front()->get_by_position(0).column);
    ASSERT_EQ(4, queued.size());
    for (int i : {0, 2}) {
        EXPECT_NE(source._tdigest_ptr, queued.get_element(i)._tdigest_ptr);
        EXPECT_EQ(queued.get_element(i)._tdigest_ptr, queued.get_element(i + 1)._tdigest_ptr);
    }
}

DORIS_TEST_CONFIG(ArrowResultBlockBufferTest, RetainsNestedQuantileUntilFetch) {
    config::mem_tracker_consume_min_size_bytes = 1;
}

TEST_F(ArrowResultBlockBufferTest, RetainsNestedQuantileUntilFetch) {
    MockRuntimeState state;
    auto buffer = std::make_shared<ArrowFlightResultBlockBuffer>(TUniqueId(), &state, nullptr, 16);
    auto producer = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "producer");
    {
        SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(producer);
        auto input = quantile_result_block();
        const auto& q = input->get_by_position(0);
        auto type = std::make_shared<DataTypeStruct>(DataTypes {q.type, q.type});
        auto fields = ColumnStruct::create(Columns {q.column, q.column});
        input->insert({std::move(fields), type, "s"});
        VExprContextSPtrs exprs {
                VExprContext::create_shared(VSlotRef::create_shared(1, 1, -1, type, "s"))};
        RuntimeProfile profile("writer");
        VArrowFlightResultWriter writer(buffer, exprs, &profile);
        ASSERT_TRUE(writer.init(&state).ok());
        ASSERT_TRUE(writer.write(&state, *input).ok());
        ASSERT_EQ(1, buffer->_result_batch_queue.size());
        EXPECT_GT(producer->consumption(), 0);
    }
    // Only the queued struct remains. Its digest must not hold the producer's quota.
    EXPECT_EQ(0, producer->consumption());
    EXPECT_GT(buffer->mem_tracker()->consumption(), 0);
    {
        SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(buffer->mem_tracker());
        std::shared_ptr<Block> output;
        bool eos = false;
        ASSERT_TRUE(buffer->get_arrow_batch(&output, &eos).ok());
        ASSERT_NE(nullptr, output);
        ASSERT_EQ(1, output->columns());
        const auto& fields = assert_cast<const ColumnStruct&>(*output->get_by_position(0).column);
        const auto& a = assert_cast<const ColumnQuantileState&>(fields.get_column(0));
        const auto& b = assert_cast<const ColumnQuantileState&>(fields.get_column(1));
        EXPECT_EQ(a.get_element(0)._tdigest_ptr, b.get_element(1)._tdigest_ptr);
        EXPECT_EQ(10, a.get_element(0).get_value_by_percentile(0.5));
    }
    EXPECT_EQ(0, buffer->mem_tracker()->consumption());
    EXPECT_EQ(0, producer->consumption());
}

TEST_F(ArrowResultBlockBufferTest, QuantileSerializeFailureCompletesFetch) {
    for (bool waiter_first : {false, true}) {
        MockRuntimeState state;
        ArrowFlightResultBlockBuffer buffer(TUniqueId(), &state, nullptr, 16);
        PFetchArrowDataResult result;
        int calls = 0;
        MockClosure done([&] { ++calls; });
        auto ctx = GetArrowResultBatchCtx::create_shared(&result, &done);
        std::thread fetch([&] {
            SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(buffer.mem_tracker());
            auto input = quantile_result_block();
            // Only the first read of the pending samples needs a new digest buffer.
            buffer.mem_tracker()->set_limit(1024);
            if (waiter_first) {
                ASSERT_TRUE(buffer.get_batch(ctx).ok());
            }
            auto status = buffer.add_batch(&state, input);
            EXPECT_EQ(ErrorCode::MEM_LIMIT_EXCEEDED, status.code()) << status;
            if (!waiter_first) {
                EXPECT_EQ(ErrorCode::MEM_LIMIT_EXCEEDED, buffer.get_batch(ctx).code());
            }
        });
        fetch.join();
        EXPECT_FALSE(result.has_block());
        EXPECT_EQ(ErrorCode::MEM_LIMIT_EXCEEDED, result.status().status_code());
        EXPECT_EQ(1, calls);
        buffer.cancel(Status::Cancelled("end"));
        EXPECT_EQ(1, calls);
    }
}

DORIS_TEST_CONFIG(ArrowResultBlockBufferTest, DryRunSkipsResultMaterialization) {
    config::mem_tracker_consume_min_size_bytes = 1;
}

TEST_F(ArrowResultBlockBufferTest, DryRunSkipsResultMaterialization) {
    MockRuntimeState state;
    state._query_options.__set_dry_run_query(true);
    auto buffer = std::make_shared<ArrowFlightResultBlockBuffer>(TUniqueId(), &state, nullptr, 16);
    auto type = std::make_shared<DataTypeString>();
    auto col = ColumnString::create();
    const std::string payload(65536, 'd');
    col->insert_data(payload.data(), payload.size());
    col->insert_data(payload.data(), payload.size());
    Block input;
    input.insert({std::move(col), type, "s"});
    VExprContextSPtrs exprs {
            VExprContext::create_shared(VSlotRef::create_shared(0, 0, -1, type, "s"))};
    RuntimeProfile profile("writer");
    VArrowFlightResultWriter writer(buffer, exprs, &profile);
    ASSERT_TRUE(writer.init(&state).ok());
    ASSERT_TRUE(writer.write(&state, input).ok());
    EXPECT_EQ(2, writer.get_written_rows());
    EXPECT_EQ(0, writer._bytes_sent);
    EXPECT_TRUE(buffer->_result_batch_queue.empty());
    EXPECT_EQ(0, buffer->mem_tracker()->peak_consumption());
}

class ArrowSerializeFailDataType final : public DataTypeString {
public:
    char* serialize(const IColumn& column, char* buf, int be_exec_version) const override {
        throw Exception(ErrorCode::MEM_LIMIT_EXCEEDED, "injected serialize failure");
    }
};

TEST_F(ArrowResultBlockBufferTest, SerializeFailureCompletesFetchWaiter) {
    for (bool waiter_first : {false, true}) {
        MockRuntimeState state;
        ArrowFlightResultBlockBuffer buffer(TUniqueId(), &state, nullptr, 16);
        PFetchArrowDataResult result;
        int calls = 0;
        MockClosure done([&] { ++calls; });
        auto ctx = GetArrowResultBatchCtx::create_shared(&result, &done);
        auto col = ColumnString::create();
        col->insert_data("hello", 5);
        col->insert_data("world", 5);
        auto input = std::make_shared<Block>();
        input->insert({std::move(col), std::make_shared<ArrowSerializeFailDataType>(), "s"});
        ASSERT_TRUE((waiter_first ? buffer.get_batch(ctx) : buffer.add_batch(&state, input)).ok());
        auto status = waiter_first ? buffer.add_batch(&state, input) : buffer.get_batch(ctx);
        EXPECT_EQ(ErrorCode::MEM_LIMIT_EXCEEDED, status.code()) << status;
        EXPECT_FALSE(result.has_block());
        EXPECT_EQ(ErrorCode::MEM_LIMIT_EXCEEDED, result.status().status_code());
        EXPECT_EQ(1, calls);
        buffer.cancel(Status::Cancelled("end"));
        EXPECT_EQ(1, calls);
    }
}

TEST_F(ArrowResultBlockBufferTest, TestArrowResultSerializeFailure) {
    MockRuntimeState state;
    state._batch_size = 1;
    int buffer_size = 16;
    auto dep = Dependency::create_shared(0, 0, "Test", true);
    auto ins_id = TUniqueId();
    bool fail = false;
    bool close = false;
    bool data = false;
    std::shared_ptr<arrow::Schema> schema;
    ArrowFlightResultBlockBuffer buffer(TUniqueId(), &state, schema, buffer_size);
    buffer.set_dependency(ins_id, dep);
    PFetchArrowDataResult presult;

    MockClosure done([&]() -> void { std::cout << "cb" << std::endl; });
    std::shared_ptr<GetArrowResultBatchCtx> ctx = MockGetArrowResultBatchCtx::create_shared(
            [&]() -> void { fail = true; }, [&]() -> void { close = true; },
            [&]() -> void { data = true; }, &presult, &done);

    {
        auto num_rows = 2;
        auto in_block = std::make_shared<Block>(ColumnHelper::create_block<DataTypeInt64>({1, 2}));
        EXPECT_TRUE(buffer.add_batch(&state, in_block).ok());
        EXPECT_EQ(buffer._instance_rows[ins_id], num_rows);
        EXPECT_EQ(buffer._instance_rows_in_queue.back()[ins_id], num_rows);
        EXPECT_TRUE(buffer._waiting_rpc.empty());
        EXPECT_EQ(buffer._packet_num, 0);
        EXPECT_EQ(buffer._result_batch_queue.size(), 1);
        EXPECT_FALSE(dep->ready());

        in_block = std::make_shared<Block>(ColumnHelper::create_block<DataTypeInt64>({1, 2}));
        EXPECT_TRUE(buffer.add_batch(&state, in_block).ok());
        EXPECT_EQ(buffer._instance_rows[ins_id], num_rows * 2);
        EXPECT_EQ(buffer._instance_rows_in_queue.back()[ins_id], num_rows * 2);
        EXPECT_TRUE(buffer._waiting_rpc.empty());
        EXPECT_EQ(buffer._packet_num, 0);
        EXPECT_EQ(buffer._result_batch_queue.size(), 1);
        EXPECT_FALSE(dep->ready());
    }
    {
        ctx->_max_msg_size = 0;
        EXPECT_TRUE(buffer.get_batch(ctx).ok());
        EXPECT_EQ(buffer._instance_rows[ins_id], 0);
        EXPECT_TRUE(buffer._instance_rows_in_queue.empty());
        EXPECT_TRUE(buffer._waiting_rpc.empty());
        EXPECT_EQ(buffer._packet_num, 1);
        EXPECT_EQ(buffer._result_batch_queue.size(), 0);
        EXPECT_TRUE(dep->ready());
        EXPECT_TRUE(data);
        EXPECT_FALSE(close);
        EXPECT_FALSE(fail);
        EXPECT_EQ(presult.empty_batch(), false);
        EXPECT_EQ(presult.packet_seq(), 0);
        EXPECT_EQ(presult.eos(), false);
        EXPECT_EQ(presult.status().status_code(), ErrorCode::INTERNAL_ERROR);
        data = false;
    }
}

} // namespace doris
