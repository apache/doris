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

#include "exec/operator/deltalake_table_sink_operator.h"

#include "exec/sink/writer/deltalake/vdeltalake_delete_writer.h"
#include "exec/sink/writer/deltalake/vdeltalake_table_writer.h"

namespace doris {

DeltaLakeTableSinkLocalState::DeltaLakeTableSinkLocalState(DataSinkOperatorXBase* parent,
                                                           RuntimeState* state)
        : Base(parent, state) {}

DeltaLakeTableSinkLocalState::~DeltaLakeTableSinkLocalState() = default;

Status DeltaLakeTableSinkOperatorX::init(const TDataSink& sink) {
    RETURN_IF_ERROR(Base::init(sink));
    const auto& target = sink.deltalake_table_sink;
    if (target.__isset.write_mode && target.write_mode != TDeltaLakeWriteMode::APPEND) {
        // Do not duplicate the candidate map for each parallel driver.
        _delete_sink = std::make_shared<const TDeltaLakeTableSink>(target);
    }
    return VExpr::create_expr_trees(_t_output_exprs, _output_vexpr_ctxs);
}

Status DeltaLakeTableSinkOperatorX::prepare(RuntimeState* state) {
    RETURN_IF_ERROR(Base::prepare(state));
    RETURN_IF_ERROR(VExpr::prepare(_output_vexpr_ctxs, state, _row_desc));
    return VExpr::open(_output_vexpr_ctxs, state);
}

Status DeltaLakeTableSinkLocalState::init(RuntimeState* state, LocalSinkStateInfo& info) {
    RETURN_IF_ERROR(Base::init(state, info));
    const auto& target = _parent->cast<Parent>()._delete_sink;
    if (target) {
        _writer = std::make_unique<VDeltaLakeDeleteWriter>(target, _output_vexpr_ctxs);
    } else {
        _writer = std::make_unique<VDeltaLakeTableWriter>(info.tsink, _output_vexpr_ctxs);
    }
    _writer->defer_file_cleanup_until_outer_close();
    return Status::OK();
}

Status DeltaLakeTableSinkLocalState::open(RuntimeState* state) {
    SCOPED_TIMER(exec_time_counter());
    SCOPED_TIMER(_open_timer);
    RETURN_IF_ERROR(Base::open(state));
    const auto& exprs = _parent->cast<Parent>()._output_vexpr_ctxs;
    _output_vexpr_ctxs.resize(exprs.size());
    for (size_t i = 0; i < exprs.size(); ++i) {
        RETURN_IF_ERROR(exprs[i]->clone(state, _output_vexpr_ctxs[i]));
    }
    return _writer->open(state, operator_profile());
}

Status DeltaLakeTableSinkOperatorX::sink_impl(RuntimeState* state, Block* block, bool eos) {
    auto& local = get_local_state(state);
    SCOPED_TIMER(local.exec_time_counter());
    COUNTER_UPDATE(local.rows_input_counter(), block->rows());
    if (block->rows() > 0) {
        RETURN_IF_ERROR(local._writer->write(state, *block));
    }
    // Flush the last row group while the EOS sink call still holds the pipeline reservation.
    return eos ? local.close_writer(state->is_cancelled() ? state->cancel_reason() : Status::OK())
               : Status::OK();
}

Status DeltaLakeTableSinkLocalState::close_writer(Status status) {
    if (!_writer_closed) {
        _writer_close_status = _writer->close(status);
        _writer_closed = true;
    }
    return status.ok() ? _writer_close_status : status;
}

Status DeltaLakeTableSinkLocalState::close(RuntimeState* state, Status status) {
    if (_closed) {
        return Status::OK();
    }
    SCOPED_TIMER(exec_time_counter());
    SCOPED_TIMER(_close_timer);
    if (!_writer) { // Local-state initialization failed before creating the writer.
        return Base::close(state, status);
    }
    if (status.ok() && state->is_cancelled()) {
        status = state->cancel_reason();
    }
    status = close_writer(status);
    // Cancellation can arrive while the file footer is being written.
    if (status.ok() && state->is_cancelled()) {
        status = state->cancel_reason();
    }
    const Status base_status = Base::close(state, status);
    if (status.ok()) {
        status = base_status;
    }
    _writer->finish_deferred_file_cleanup(status);
    _writer.reset();
    return status;
}

} // namespace doris
