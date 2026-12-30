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

#include "exec/operator/result_sink_operator.h"

#include <fmt/format.h>
#include <sys/select.h>

#include <memory>

#include "common/config.h"
#include "exec/operator/operator.h"
#include "exec/sink/writer/varrow_flight_result_writer.h"
#include "exec/sink/writer/vmysql_result_writer.h"
#include "exprs/vexpr.h"
#include "exprs/vexpr_context.h"
#include "format/arrow/arrow_row_batch.h"
#include "runtime/arrow_flight_result_block_buffer.h"
#include "runtime/exec_env.h"
#include "runtime/mysql_result_block_buffer.h"
#include "runtime/result_block_buffer.h"
#include "runtime/result_buffer_mgr.h"

namespace doris {

// What the protocol of the client decides in a result sink: the buffer that holds the rows until the
// client reads them, and the writer that fills it. Only create() looks at the sink type.
class ResultSinkFactory {
public:
    static Result<std::unique_ptr<const ResultSinkFactory>> create(const TResultSink& sink);

    virtual ~ResultSinkFactory() = default;

    virtual Result<std::shared_ptr<ResultBlockBufferBase>> create_buffer(
            const TUniqueId& buffer_id, RuntimeState* state,
            const VExprContextSPtrs& output_exprs) const = 0;

    virtual std::shared_ptr<ResultWriter> create_writer(
            const std::shared_ptr<ResultBlockBufferBase>& buffer, RuntimeState* state,
            const VExprContextSPtrs& output_exprs, RuntimeProfile* profile) const = 0;
};

namespace {

class MySQLResultSinkFactory final : public ResultSinkFactory {
public:
    Result<std::shared_ptr<ResultBlockBufferBase>> create_buffer(
            const TUniqueId& buffer_id, RuntimeState* state,
            const VExprContextSPtrs& /*output_exprs*/) const override {
        return std::make_shared<MySQLResultBlockBuffer>(buffer_id, state, RESULT_SINK_BUFFER_SIZE);
    }

    std::shared_ptr<ResultWriter> create_writer(
            const std::shared_ptr<ResultBlockBufferBase>& buffer, RuntimeState* state,
            const VExprContextSPtrs& output_exprs, RuntimeProfile* profile) const override {
        return std::make_shared<VMysqlResultWriter>(buffer, output_exprs, profile,
                                                    state->mysql_row_binary_format());
    }
};

class ArrowFlightResultSinkFactory final : public ResultSinkFactory {
public:
    explicit ArrowFlightResultSinkFactory(const TResultSink& sink)
            : _enable_type_metadata(sink.__isset.enable_arrow_type_metadata &&
                                    sink.enable_arrow_type_metadata),
              _map_as_list(sink.__isset.arrow_flight_sql_map_as_list &&
                           sink.arrow_flight_sql_map_as_list) {}

    Result<std::shared_ptr<ResultBlockBufferBase>> create_buffer(
            const TUniqueId& buffer_id, RuntimeState* state,
            const VExprContextSPtrs& output_exprs) const override {
        // Capability negotiation selects one immutable policy for schema fetches and batches.
        std::unique_ptr<const DorisArrowSchemaConvertor> convertor;
        if (_enable_type_metadata) {
            convertor =
                    std::make_unique<ArrowFlightSchemaConvertor>(state->timezone(), _map_as_list);
        } else {
            convertor = std::make_unique<LegacyArrowFlightSchemaConvertor>(state->timezone(),
                                                                           _map_as_list);
        }
        std::shared_ptr<arrow::Schema> schema;
        RETURN_IF_ERROR_RESULT(convertor->get_arrow_schema_from_expr_ctxs(output_exprs, &schema));
        return std::make_shared<ArrowFlightResultBlockBuffer>(
                buffer_id, state, std::move(schema),
                config::arrow_flight_result_sink_buffer_size_rows);
    }

    std::shared_ptr<ResultWriter> create_writer(
            const std::shared_ptr<ResultBlockBufferBase>& buffer, RuntimeState* /*state*/,
            const VExprContextSPtrs& output_exprs, RuntimeProfile* profile) const override {
        return std::make_shared<VArrowFlightResultWriter>(buffer, output_exprs, profile);
    }

private:
    const bool _enable_type_metadata;
    const bool _map_as_list;
};

} // namespace

Result<std::unique_ptr<const ResultSinkFactory>> ResultSinkFactory::create(
        const TResultSink& sink) {
    switch (sink.__isset.type ? sink.type : TResultSinkType::MYSQL_PROTOCOL) {
    case TResultSinkType::MYSQL_PROTOCOL:
        return std::make_unique<const MySQLResultSinkFactory>();
    case TResultSinkType::ARROW_FLIGHT_PROTOCOL:
        return std::make_unique<const ArrowFlightResultSinkFactory>(sink);
    default:
        return ResultError(Status::InternalError("Unknown result sink type"));
    }
}

bool ResultSinkLocalState::is_blockable() const {
    return VExpr::contains_blockable_function(_output_vexpr_ctxs);
}

Status ResultSinkLocalState::init(RuntimeState* state, LocalSinkStateInfo& info) {
    RETURN_IF_ERROR(Base::init(state, info));
    SCOPED_TIMER(exec_time_counter());
    SCOPED_TIMER(_init_timer);
    _write_data_timer = ADD_TIMER(custom_profile(), "WriteDataTime");
    static const std::string timer_name = "WaitForDependencyTime";
    _wait_for_dependency_timer = ADD_TIMER_WITH_LEVEL(custom_profile(), timer_name, 1);
    auto fragment_instance_id = state->fragment_instance_id();

    auto& p = _parent->cast<ResultSinkOperatorX>();
    _output_vexpr_ctxs.resize(p._output_vexpr_ctxs.size());
    for (size_t i = 0; i < _output_vexpr_ctxs.size(); i++) {
        RETURN_IF_ERROR(p._output_vexpr_ctxs[i]->clone(state, _output_vexpr_ctxs[i]));
    }
    if (state->query_options().enable_parallel_result_sink) {
        _sender = _parent->cast<ResultSinkOperatorX>()._sender;
    } else {
        VLOG_DEBUG << "create sender in INIT with instance id " << fragment_instance_id;
        RETURN_IF_ERROR(
                p._create_sender(fragment_instance_id, state, _output_vexpr_ctxs, &_sender));
    }
    _sender->set_dependency(fragment_instance_id, _dependency->shared_from_this());
    return Status::OK();
}

Status ResultSinkLocalState::open(RuntimeState* state) {
    SCOPED_TIMER(exec_time_counter());
    SCOPED_TIMER(_open_timer);
    RETURN_IF_ERROR(Base::open(state));
    auto& p = _parent->cast<ResultSinkOperatorX>();
    _writer = p._factory->create_writer(_sender, state, _output_vexpr_ctxs, custom_profile());
    RETURN_IF_ERROR(_writer->init(state));
    return Status::OK();
}

ResultSinkOperatorX::ResultSinkOperatorX(int operator_id, int node_id,
                                         const RowDescriptor& row_desc,
                                         const std::vector<TExpr>& t_output_expr)
        : DataSinkOperatorX(operator_id, node_id, node_id),
          _row_desc(row_desc),
          _t_output_expr(t_output_expr) {
    _name = "ResultSink";
}

ResultSinkOperatorX::~ResultSinkOperatorX() = default;

Status ResultSinkOperatorX::init(const TDataSink& tsink) {
    RETURN_IF_ERROR(DataSinkOperatorX<ResultSinkLocalState>::init(tsink));
    _factory = DORIS_TRY(ResultSinkFactory::create(tsink.result_sink));
    return Status::OK();
}

Status ResultSinkOperatorX::prepare(RuntimeState* state) {
    RETURN_IF_ERROR(DataSinkOperatorX<ResultSinkLocalState>::prepare(state));
    // prepare output_expr
    // From the thrift expressions create the real exprs.
    RETURN_IF_ERROR(VExpr::create_expr_trees(_t_output_expr, _output_vexpr_ctxs));
    // Prepare the exprs to run.
    RETURN_IF_ERROR(VExpr::prepare(_output_vexpr_ctxs, state, _row_desc));

    if (state->query_options().enable_parallel_result_sink) {
        VLOG_DEBUG << "create sender in prepare with query id " << state->query_id();
        RETURN_IF_ERROR(_create_sender(state->query_id(), state, _output_vexpr_ctxs, &_sender));
    }
    return VExpr::open(_output_vexpr_ctxs, state);
}

Status ResultSinkOperatorX::_create_sender(const TUniqueId& buffer_id, RuntimeState* state,
                                           const VExprContextSPtrs& output_exprs,
                                           std::shared_ptr<ResultBlockBufferBase>* sender) const {
    auto buffer = DORIS_TRY(_factory->create_buffer(buffer_id, state, output_exprs));
    RETURN_IF_ERROR(
            state->exec_env()->result_mgr()->register_buffer(buffer, state->execution_timeout()));
    *sender = std::move(buffer);
    return Status::OK();
}

Status ResultSinkOperatorX::sink_impl(RuntimeState* state, Block* block, bool eos) {
    auto& local_state = get_local_state(state);
    SCOPED_TIMER(local_state.exec_time_counter());
    COUNTER_UPDATE(local_state.rows_input_counter(), (int64_t)block->rows());
    {
        SCOPED_TIMER(local_state._write_data_timer);
        RETURN_IF_ERROR(local_state._writer->write(state, *block));
    }
    return Status::OK();
}

Status ResultSinkLocalState::close(RuntimeState* state, Status exec_status) {
    if (_closed) {
        return Status::OK();
    }
    SCOPED_TIMER(_close_timer);
    SCOPED_TIMER(exec_time_counter());
    COUNTER_SET(_wait_for_dependency_timer, _dependency->watcher_elapse_time());
    Status final_status = exec_status;
    if (_writer) {
        // close the writer
        Status st = _writer->close();
        if (!st.ok() && final_status.ok()) {
            // close file writer failed, should return this error to client
            final_status = st;
        }

        VLOG_NOTICE << fmt::format(
                "Query {} result sink closed with status {} and has written {} rows",
                print_id(state->query_id()), final_status.to_string_no_stack(),
                _writer->get_written_rows());
    }

    // close sender, this is normal path end
    if (_sender) {
        int64_t written_rows = 0;
        if (_writer) {
            written_rows = _writer->get_written_rows();
            state->get_query_ctx()->resource_ctx()->io_context()->update_returned_rows(
                    written_rows);
        }
        bool is_fully_closed = false;
        RETURN_IF_ERROR(_sender->close(state->fragment_instance_id(), final_status, written_rows,
                                       is_fully_closed));
        // Schedule deferred cleanup only when the last instance closes the shared
        // buffer.  In parallel result-sink mode the buffer is keyed by query_id;
        // in non-parallel mode it is keyed by fragment_instance_id.  Either way,
        // _sender->buffer_id() returns the correct registration key, so there is
        // no need to branch on enable_parallel_result_sink here.
        if (is_fully_closed) {
            state->exec_env()->result_mgr()->cancel_at_time(
                    time(nullptr) + config::result_buffer_cancelled_interval_time,
                    _sender->buffer_id());
        }
    }
    RETURN_IF_ERROR(Base::close(state, exec_status));
    return final_status;
}

} // namespace doris
