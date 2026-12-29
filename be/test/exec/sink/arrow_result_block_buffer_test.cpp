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

#include <cstdint>
#include <memory>
#include <string>

#include "common/config.h"
#include "common/status.h"
#include "core/block/block.h"
#include "core/column/column_array.h"
#include "core/column/column_complex.h"
#include "core/column/column_const.h"
#include "core/column/column_nullable.h"
#include "core/column/column_string.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_array.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_quantilestate.h"
#include "core/data_type/data_type_string.h"
#include "core/value/quantile_state.h"
#include "exec/pipeline/dependency.h"
#include "exec/sink/writer/varrow_flight_result_writer.h"
#include "exprs/vexpr_context.h"
#include "exprs/vslot_ref.h"
#include "runtime/memory/mem_tracker_limiter.h"
#include "runtime/query_context.h"
#include "runtime/runtime_profile.h"
#include "runtime/thread_context.h"
#include "testutil/column_helper.h"
#include "testutil/mock/mock_query_context.h"
#include "testutil/mock/mock_runtime_state.h"
#include "testutil/test_config.h"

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

static VExprContextSPtrs flight_output(const DataTypePtr& type) {
    return {VExprContext::create_shared(VSlotRef::create_shared(0, 0, -1, type, "v"))};
}

TEST_F(ArrowResultBlockBufferTest, EmptySenderDoesNotRetainQueryResources) {
    MockRuntimeState state;
    ArrowFlightResultBlockBuffer buffer(TUniqueId(), &state, nullptr, 16);
    std::weak_ptr<ResourceContext> resource = state.get_query_ctx()->resource_ctx();
    buffer.set_dependency(TUniqueId(), Dependency::create_shared(0, 0, "empty", true));
    bool closed = false;
    ASSERT_TRUE(buffer.close(TUniqueId(), Status::OK(), 0, closed).ok());
    ASSERT_TRUE(closed);
    state._query_ctx = nullptr;
    state._query_ctx_uptr.reset();
    EXPECT_TRUE(resource.expired());
}

TEST_F(ArrowResultBlockBufferTest, CountsMaterializedConstantBytes) {
    ScopedInitThreadContext context;
    MockRuntimeState state;
    auto buffer = std::make_shared<ArrowFlightResultBlockBuffer>(TUniqueId(), &state, nullptr, 16);
    EXPECT_NE(state.get_query_ctx()->query_mem_tracker(), buffer->mem_tracker());
    auto type = std::make_shared<DataTypeString>();
    auto exprs = flight_output(type);
    auto column = ColumnString::create();
    column->insert_data("constant", 8);
    Block input;
    input.insert({ColumnConst::create(std::move(column), 128), type, "s"});
    RuntimeProfile profile("writer");
    VArrowFlightResultWriter writer(buffer, exprs, &profile);
    ASSERT_TRUE(writer.init(&state).ok());
    ASSERT_TRUE(writer.write(&state, input).ok());
    ASSERT_EQ(1, buffer->_result_batch_queue.size());
    const auto& sent = buffer->_result_batch_queue.front();
    ASSERT_EQ(128, sent->rows());
    EXPECT_GT(sent->bytes(), input.bytes());
    EXPECT_EQ(sent->bytes(), writer._bytes_sent);
    buffer->cancel(Status::Cancelled("end"));
}

static Block flight_digest_input() {
    QuantileState value;
    for (int i = 0; i < 4096; ++i) {
        value.add_value(i);
    }
    auto column = ColumnQuantileState::create();
    column->insert_value(value);
    column->insert_value(std::move(value));
    Block input;
    input.insert({std::move(column), std::make_shared<DataTypeQuantileState>(), "q"});
    return input;
}

TEST_F(ArrowResultBlockBufferTest, NullRowsDoNotKeepHiddenDigests) {
    ScopedInitThreadContext context;
    MockRuntimeState state;
    auto buffer = std::make_shared<ArrowFlightResultBlockBuffer>(TUniqueId(), &state, nullptr, 16);
    auto type = make_nullable(std::make_shared<DataTypeQuantileState>());
    auto exprs = flight_output(type);
    RuntimeProfile profile("writer");
    VArrowFlightResultWriter writer(buffer, exprs, &profile);
    ASSERT_TRUE(writer.init(&state).ok());

    // IF(cond, NULL, q) can mask a non-empty value without touching the underlying column.
    auto input = flight_digest_input();
    auto original = input.get_by_position(0).column;
    auto mask = ColumnUInt8::create(2, 1);
    mask->get_data()[1] = 0;
    input.get_by_position(0).column = ColumnNullable::create(original, std::move(mask));
    input.get_by_position(0).type = type;
    ASSERT_TRUE(writer.write(&state, input).ok());
    ASSERT_EQ(1, buffer->_result_batch_queue.size());
    const auto& result = assert_cast<const ColumnNullable&>(
            *buffer->_result_batch_queue.front()->get_by_position(0).column);
    const auto& states = assert_cast<const ColumnQuantileState&>(result.get_nested_column());
    EXPECT_TRUE(result.is_null_at(0));
    EXPECT_FALSE(result.is_null_at(1));
    EXPECT_EQ(nullptr, states.get_element(0)._tdigest_ptr);
    const auto& source = assert_cast<const ColumnQuantileState&>(*original).get_element(0);
    EXPECT_NE(nullptr, source._tdigest_ptr);
    EXPECT_NE(source._tdigest_ptr, states.get_element(1)._tdigest_ptr);
    EXPECT_DOUBLE_EQ(4095, states.get_element(1).get_value_by_percentile(1));
    buffer->cancel(Status::Cancelled("end"));
}

TEST_F(ArrowResultBlockBufferTest, NullArrayResetsOnlyItsOwnDigestRange) {
    ScopedInitThreadContext context;
    MockRuntimeState state;
    auto buffer = std::make_shared<ArrowFlightResultBlockBuffer>(TUniqueId(), &state, nullptr, 16);
    auto type = make_nullable(
            std::make_shared<DataTypeArray>(std::make_shared<DataTypeQuantileState>()));
    auto exprs = flight_output(type);
    RuntimeProfile profile("writer");
    VArrowFlightResultWriter writer(buffer, exprs, &profile);
    ASSERT_TRUE(writer.init(&state).ok());

    // Two array rows share one holder. The first row and the last element are NULL.
    auto source = flight_digest_input();
    const auto& value = assert_cast<const ColumnQuantileState&>(*source.get_by_position(0).column)
                                .get_element(0);
    auto values = ColumnQuantileState::create();
    for (int i = 0; i < 4; ++i) {
        values->insert_value(value);
    }
    auto offsets = ColumnArray::ColumnOffsets::create();
    offsets->insert_value(2);
    offsets->insert_value(4);
    auto elements = ColumnUInt8::create(4, 0);
    elements->get_data()[3] = 1;
    auto array = ColumnArray::create(ColumnNullable::create(std::move(values), std::move(elements)),
                                     std::move(offsets));
    auto mask = ColumnUInt8::create(2, 0);
    mask->get_data()[0] = 1;
    Block input;
    input.insert({ColumnNullable::create(std::move(array), std::move(mask)), type, "q"});
    ASSERT_TRUE(writer.write(&state, input).ok());
    ASSERT_EQ(1, buffer->_result_batch_queue.size());
    const auto& output = assert_cast<const ColumnNullable&>(
            *buffer->_result_batch_queue.front()->get_by_position(0).column);
    const auto& rows = assert_cast<const ColumnArray&>(output.get_nested_column());
    ASSERT_EQ(2, rows.size_at(0));
    ASSERT_EQ(2, rows.size_at(1));
    const auto& items = assert_cast<const ColumnNullable&>(rows.get_data());
    const auto& states = assert_cast<const ColumnQuantileState&>(items.get_nested_column());
    EXPECT_TRUE(output.is_null_at(0));
    EXPECT_TRUE(items.is_null_at(3));
    for (size_t i : {0, 1, 3}) {
        EXPECT_EQ(nullptr, states.get_element(i)._tdigest_ptr);
    }
    EXPECT_NE(value._tdigest_ptr, states.get_element(2)._tdigest_ptr);
    EXPECT_DOUBLE_EQ(4095, states.get_element(2).get_value_by_percentile(1));
    buffer->cancel(Status::Cancelled("end"));
}

static void check_quantile_flight_fetch(bool waiter_first) {
    MockRuntimeState state;
    auto type = std::make_shared<DataTypeQuantileState>();
    auto exprs = flight_output(type);
    exprs.emplace_back(VExprContext::create_shared(VSlotRef::create_shared(0, 0, -1, type, "v2")));
    auto buffer = std::make_shared<ArrowFlightResultBlockBuffer>(TUniqueId(), &state, nullptr, 16);
    auto tracker = buffer->mem_tracker();
    EXPECT_NE(state.get_query_ctx()->query_mem_tracker(), tracker);
    const auto initial = tracker->consumption();
    std::weak_ptr<ResourceContext> resource = state.get_query_ctx()->resource_ctx();
    PFetchArrowDataResult result;
    int calls = 0;
    MockClosure done([&] { ++calls; });
    auto ctx = MockGetArrowResultBatchCtx::create_shared(
            [] { ADD_FAILURE(); }, [] { ADD_FAILURE(); },
            [&] {
                EXPECT_EQ(tracker.get(),
                          thread_context()->thread_mem_tracker_mgr->limiter_mem_tracker());
            },
            &result, &done);
    std::weak_ptr<void> source;
    {
        SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(state.get_query_ctx()->query_mem_tracker());
        RuntimeProfile profile("writer");
        VArrowFlightResultWriter writer(buffer, exprs, &profile);
        ASSERT_TRUE(writer.init(&state).ok());
        auto input = flight_digest_input();
        source = assert_cast<const ColumnQuantileState&>(*input.get_by_position(0).column)
                         .get_element(0)
                         ._tdigest_ptr;
        if (waiter_first) {
            ASSERT_TRUE(buffer->get_batch(ctx).ok());
        }
        ASSERT_TRUE(writer.write(&state, input).ok());
        if (!waiter_first) {
            ASSERT_EQ(1, buffer->_result_batch_queue.size());
            const auto& batch = *buffer->_result_batch_queue.front();
            ASSERT_EQ(2, batch.columns());
            ASSERT_EQ(2, batch.rows());
            const auto& col =
                    assert_cast<const ColumnQuantileState&>(*batch.get_by_position(0).column);
            const auto& repeat =
                    assert_cast<const ColumnQuantileState&>(*batch.get_by_position(1).column);
            const auto& copy = col.get_element(0)._tdigest_ptr;
            ASSERT_NE(nullptr, copy);
            EXPECT_NE(source.lock(), copy);
            EXPECT_EQ(copy, col.get_element(1)._tdigest_ptr);
            EXPECT_EQ(copy, repeat.get_element(0)._tdigest_ptr);
            EXPECT_EQ(copy, repeat.get_element(1)._tdigest_ptr);
            EXPECT_GT(tracker->consumption() - initial, batch.bytes());
        }
    }
    EXPECT_TRUE(source.expired());
    if (!waiter_first) {
        state._query_ctx = nullptr;
        state._query_ctx_uptr.reset();
        EXPECT_TRUE(resource.expired());
        ASSERT_TRUE(buffer->get_batch(ctx).ok());
    }
    EXPECT_EQ(1, calls);
    EXPECT_TRUE(result.has_block());
    EXPECT_TRUE(buffer->_result_batch_queue.empty());
    EXPECT_EQ(initial, tracker->consumption());
    buffer->cancel(Status::Cancelled("end"));
}

DORIS_TEST_CONFIG(ArrowResultBlockBufferTest, QueuedDigestIsIndependentOfProducer) {
    config::mem_tracker_consume_min_size_bytes = 1;
}

TEST_F(ArrowResultBlockBufferTest, QueuedDigestIsIndependentOfProducer) {
    ScopedInitThreadContext context;
    ASSERT_NO_FATAL_FAILURE(check_quantile_flight_fetch(false));
    ASSERT_NO_FATAL_FAILURE(check_quantile_flight_fetch(true));
}

DORIS_TEST_CONFIG(ArrowResultBlockBufferTest, ReleasesUnreadDigestOnDestruction) {
    config::mem_tracker_consume_min_size_bytes = 1;
}

TEST_F(ArrowResultBlockBufferTest, ReleasesUnreadDigestOnDestruction) {
    ScopedInitThreadContext context;
    MockRuntimeState state;
    auto buffer = std::make_shared<ArrowFlightResultBlockBuffer>(TUniqueId(), &state, nullptr, 16);
    auto tracker = buffer->mem_tracker();
    const auto initial = tracker->consumption();
    buffer->set_dependency(TUniqueId(), Dependency::create_shared(0, 0, "unread", true));
    {
        auto exprs = flight_output(std::make_shared<DataTypeQuantileState>());
        RuntimeProfile profile("writer");
        VArrowFlightResultWriter writer(buffer, exprs, &profile);
        ASSERT_TRUE(writer.init(&state).ok());
        auto input = flight_digest_input();
        ASSERT_TRUE(writer.write(&state, input).ok());
    }
    bool closed = false;
    ASSERT_TRUE(buffer->close(TUniqueId(), Status::OK(), 2, closed).ok());
    ASSERT_TRUE(closed);
    ASSERT_EQ(1, buffer->_result_batch_queue.size());
    std::weak_ptr<Block> unread = buffer->_result_batch_queue.front();
    EXPECT_GT(tracker->consumption(), initial);
    // No reader or timeout cancellation runs between completion and destruction.
    buffer.reset();
    EXPECT_TRUE(unread.expired());
    EXPECT_EQ(initial, tracker->consumption());
}

DORIS_TEST_CONFIG(ArrowResultBlockBufferTest, DigestPreparationFailureCompletesWaitingRpc) {
    config::mem_tracker_consume_min_size_bytes = 1;
}

TEST_F(ArrowResultBlockBufferTest, DigestPreparationFailureCompletesWaitingRpc) {
    ScopedInitThreadContext context;
    MockRuntimeState state;
    auto buffer = std::make_shared<ArrowFlightResultBlockBuffer>(TUniqueId(), &state, nullptr, 16);
    auto exprs = flight_output(std::make_shared<DataTypeQuantileState>());
    RuntimeProfile profile("writer");
    VArrowFlightResultWriter writer(buffer, exprs, &profile);
    ASSERT_TRUE(writer.init(&state).ok());
    auto input = flight_digest_input();
    PFetchArrowDataResult result;
    int calls = 0;
    MockClosure done([&] { ++calls; });
    ASSERT_TRUE(buffer->get_batch(GetArrowResultBatchCtx::create_shared(&result, &done)).ok());
    ASSERT_EQ(1, buffer->_waiting_rpc.size());
    auto tracker = buffer->mem_tracker();
    const auto initial = tracker->consumption();
    // The rows fit, but the result tracker cannot also copy 4096 pending samples.
    tracker->set_enable_check_limit(true);
    tracker->set_limit(initial + 16 * 1024);
    auto st = writer.write(&state, input);
    ASSERT_EQ(ErrorCode::MEM_LIMIT_EXCEEDED, st.code()) << st;
    PStatus expected;
    st.to_protobuf(&expected);
    EXPECT_EQ(expected.SerializeAsString(), result.status().SerializeAsString());
    EXPECT_EQ(1, calls);
    EXPECT_FALSE(result.has_block());
    EXPECT_TRUE(buffer->_waiting_rpc.empty());
    EXPECT_TRUE(buffer->_result_batch_queue.empty());
    EXPECT_EQ(0, writer.get_written_rows());
    EXPECT_GT(tracker->peak_consumption(), initial);
    EXPECT_EQ(initial, tracker->consumption());
    buffer->cancel(Status::Cancelled("end"));
    EXPECT_EQ(1, calls);
}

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
