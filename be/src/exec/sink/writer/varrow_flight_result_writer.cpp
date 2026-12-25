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

#include "exec/sink/writer/varrow_flight_result_writer.h"

#include <gen_cpp/Data_types.h>
#include <gen_cpp/PaloInternalService_types.h>
#include <gen_cpp/internal_service.pb.h>

#include <algorithm>
#include <utility>

#include "common/cast_set.h"
#include "core/block/block.h"
#include "core/data_type/data_type_array.h"
#include "core/data_type/data_type_map.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_struct.h"
#include "exprs/vexpr.h"
#include "exprs/vexpr_context.h"
#include "runtime/query_context.h"
#include "runtime/result_block_buffer.h"
#include "runtime/runtime_state.h"
#include "runtime/thread_context.h"

namespace doris {

void GetArrowResultBatchCtx::on_failure(const Status& status) {
    DCHECK(!status.ok()) << "status is ok, errmsg=" << status;
    status.to_protobuf(_result->mutable_status());
    _done->Run();
}

void GetArrowResultBatchCtx::on_close(int64_t packet_seq, int64_t /* returned_rows */) {
    Status status;
    status.to_protobuf(_result->mutable_status());
    _result->set_packet_seq(packet_seq);
    _result->set_eos(true);
    _done->Run();
}

Status GetArrowResultBatchCtx::on_data(const std::shared_ptr<Block>& block,
                                       const int64_t packet_seq, ResultBlockBufferBase* buffer) {
    if (_result != nullptr) {
        auto* arrow_buffer = assert_cast<ArrowFlightResultBlockBuffer*>(buffer);
        size_t uncompressed_bytes = 0, compressed_bytes = 0;
        int64_t compressed_time = 0;
        SCOPED_TIMER(arrow_buffer->_serialize_batch_ns_timer);
        auto status =
                block->serialize(arrow_buffer->_be_exec_version, _result->mutable_block(),
                                 &uncompressed_bytes, &compressed_bytes, &compressed_time,
                                 arrow_buffer->_fragment_transmission_compression_type, false);
        // The waiter is no longer queued. A failed serialization must still complete this RPC.
        if (!status.ok()) {
            _result->clear_block();
            on_failure(status);
            return status;
        }
        COUNTER_UPDATE(arrow_buffer->_uncompressed_bytes_counter, uncompressed_bytes);
        COUNTER_UPDATE(arrow_buffer->_compressed_bytes_counter, compressed_bytes);
        _result->set_packet_seq(packet_seq);
        _result->set_eos(false);
        if (packet_seq == 0) {
            _result->set_timezone(arrow_buffer->_timezone);
        }
    } else {
        _result->set_empty_batch(true);
        _result->set_packet_seq(packet_seq);
        _result->set_eos(false);
    }
    Status st = Status::OK();
    /// The size limit of proto buffer message is 2G
    if (_result->ByteSizeLong() > _max_msg_size) {
        st = Status::InternalError("Message size exceeds 2GB: {}", _result->ByteSizeLong());
        _result->clear_block();
    }
    st.to_protobuf(_result->mutable_status());

    _done->Run();
    return Status::OK();
}

Status ArrowFlightResultBlockBuffer::get_schema(std::shared_ptr<arrow::Schema>* arrow_schema) {
    std::lock_guard<std::mutex> lock(_lock);
    if (!_status.ok()) {
        return _status;
    }

    // normal path end
    if (_arrow_schema != nullptr) {
        *arrow_schema = _arrow_schema;
        return Status::OK();
    }

    if (_is_close) {
        return Status::RuntimeError(fmt::format("Closed ()", print_id(_fragment_id)));
    }
    return Status::InternalError(fmt::format("Get Arrow Schema Abnormal Ending (), ()",
                                             print_id(_fragment_id), _status));
}

// Arrow maps QUANTILE_STATE, HLL and ordinary binary values to the same
// storage type. Inspect the Doris expressions before the sender is published.
static bool contains_quantile_state(const DataTypePtr& type) {
    const auto nested = remove_nullable(type);
    if (const auto* array = typeid_cast<const DataTypeArray*>(nested.get())) {
        return contains_quantile_state(array->get_nested_type());
    }
    if (const auto* map = typeid_cast<const DataTypeMap*>(nested.get())) {
        return contains_quantile_state(map->get_key_type()) ||
               contains_quantile_state(map->get_value_type());
    }
    if (const auto* tuple = typeid_cast<const DataTypeStruct*>(nested.get())) {
        return std::ranges::any_of(tuple->get_elements(), contains_quantile_state);
    }
    return nested->get_primitive_type() == TYPE_QUANTILE_STATE;
}

ArrowFlightResultBlockBuffer::ArrowFlightResultBlockBuffer(TUniqueId id, RuntimeState* state,
                                                           std::shared_ptr<arrow::Schema> schema,
                                                           int buffer_size,
                                                           const VExprContextSPtrs& output_exprs)
        : ResultBlockBuffer<GetArrowResultBatchCtx>(
                  id, state, buffer_size,
                  std::ranges::any_of(output_exprs,
                                      [](const auto& expr) {
                                          return contains_quantile_state(expr->root()->data_type());
                                      })),
          _arrow_schema(std::move(schema)),
          _profile("ResultBlockBuffer " + print_id(_fragment_id)),
          _timezone_obj(state->timezone_obj()),
          _query_id(state->query_id()),
          _query_ctx(state->get_query_ctx() ? state->get_query_ctx()->weak_from_this()
                                            : std::weak_ptr<QueryContext> {}) {
    _serialize_batch_ns_timer = ADD_TIMER(&_profile, "SerializeBatchNsTime");
    _uncompressed_bytes_counter = ADD_COUNTER(&_profile, "UncompressedBytes", TUnit::BYTES);
    _compressed_bytes_counter = ADD_COUNTER(&_profile, "CompressedBytes", TUnit::BYTES);
}

void ArrowFlightResultBlockBuffer::cancel_query(const Status& reason) {
    cancel(reason);
    // The result buffer can be keyed by a fragment instance id rather than the query id.
    // Keep only a weak query reference, and cancel outside the buffer/map locks.
    if (auto query_ctx = _query_ctx.lock()) {
        query_ctx->cancel(reason);
    }
}

Status ArrowFlightResultBlockBuffer::get_arrow_batch(std::shared_ptr<Block>* result, bool* eos) {
    *result = nullptr;
    *eos = false;
    std::unique_lock<std::mutex> l(_lock);
    Defer defer {[&]() { _update_dependency(); }};
    if (!_status.ok()) {
        return _status;
    }

    if (!_arrow_data_arrival.wait_for(l, std::chrono::milliseconds(20), [&] {
            return !_result_batch_queue.empty() || !_status.ok() || _is_close;
        })) {
        // Let the reader check RPC cancellation without treating an empty wait as EOF.
        return Status::OK();
    }

    if (!_status.ok()) {
        return _status;
    }

    if (!_result_batch_queue.empty()) {
        *result = std::move(_result_batch_queue.front());
        _result_batch_queue.pop_front();

        for (auto it : _instance_rows_in_queue.front()) {
            _instance_rows[it.first] -= it.second;
        }
        _instance_rows_in_queue.pop_front();
        _packet_num++;
        return Status::OK();
    }

    // normal path end
    if (_is_close) {
        *eos = true;
        if (!_status.ok()) {
            return _status;
        }
        std::stringstream ss;
        _profile.pretty_print(&ss);
        LOG(INFO) << fmt::format(
                "ResultBlockBuffer finished, fragment_id={}, is_close={}, is_cancelled={}, "
                "packet_num={}, peak_memory_usage={}, profile={}",
                print_id(_fragment_id), _is_close, !_status.ok(), _packet_num,
                _mem_tracker->peak_consumption(), ss.str());
        return Status::OK();
    }
    return Status::InternalError(
            fmt::format("Get Arrow Batch Abnormal Ending (), ()", print_id(_fragment_id), _status));
}

VArrowFlightResultWriter::VArrowFlightResultWriter(std::shared_ptr<ResultBlockBufferBase> sinker,
                                                   const VExprContextSPtrs& output_vexpr_ctxs,
                                                   RuntimeProfile* parent_profile)
        : _sinker(std::dynamic_pointer_cast<ArrowFlightResultBlockBuffer>(sinker)),
          _output_vexpr_ctxs(output_vexpr_ctxs),
          _parent_profile(parent_profile) {}

Status VArrowFlightResultWriter::init(RuntimeState* state) {
    _init_profile();
    DCHECK(_sinker);
    _is_dry_run = state->query_options().dry_run_query;
    return Status::OK();
}

void VArrowFlightResultWriter::_init_profile() {
    _append_row_batch_timer = ADD_TIMER(_parent_profile, "AppendBatchTime");
    _result_send_timer = ADD_CHILD_TIMER(_parent_profile, "ResultSendTime", "AppendBatchTime");
    _sent_rows_counter = ADD_COUNTER(_parent_profile, "NumSentRows", TUnit::UNIT);
    _bytes_sent_counter = ADD_COUNTER(_parent_profile, "BytesSent", TUnit::BYTES);
}

Status VArrowFlightResultWriter::write(RuntimeState* state, Block& input_block) {
    SCOPED_TIMER(_append_row_batch_timer);
    Status status = Status::OK();
    if (UNLIKELY(input_block.rows() == 0)) {
        return status;
    }

    // Exec vectorized expr here to speed up, block.rows() == 0 means expr exec
    // failed, just return the error status
    Block block;
    RETURN_IF_ERROR(VExprContext::get_output_block_after_execute_exprs(_output_vexpr_ctxs,
                                                                       input_block, &block));

    // Evaluate expressions in a dry run, but do not materialize an unsent result.
    if (_is_dry_run) {
        _written_rows += cast_set<int64_t>(block.rows());
        return Status::OK();
    }

    auto output_block = Block::create_shared();
    output_block->swap(block);
    auto num_rows = output_block->rows();
    uint64_t bytes_sent = output_block->bytes();
    {
        SCOPED_TIMER(_result_send_timer);
        status = _sinker->add_batch(state, output_block);
    }
    if (status.ok()) {
        _written_rows += num_rows;
        _bytes_sent += bytes_sent;
    } else {
        LOG(WARNING) << "append result batch to sink failed.";
    }
    return status;
}

Status VArrowFlightResultWriter::close(Status st) {
    COUNTER_SET(_sent_rows_counter, _written_rows);
    COUNTER_UPDATE(_bytes_sent_counter, _bytes_sent);
    return Status::OK();
}

} // namespace doris
