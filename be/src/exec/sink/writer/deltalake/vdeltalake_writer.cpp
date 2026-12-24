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

#include "exec/sink/writer/deltalake/vdeltalake_writer.h"

#include "core/block/block.h"
#include "exec/sink/writer/external_file_writer_compatibility.h"
#include "exprs/vexpr_context.h"
#include "runtime/runtime_state.h"

namespace doris {

VDeltaLakeWriter::~VDeltaLakeWriter() {
    _abort_files();
}

Status VDeltaLakeWriter::open(RuntimeState* state, RuntimeProfile* profile) {
    _state = state;
    RETURN_IF_ERROR(validate_external_file_report_ack(state->query_options()));
    _write_time = ADD_TIMER(profile, "WriteTime");
    return _open(profile);
}

Status VDeltaLakeWriter::write(RuntimeState* state, Block& block) {
    if (block.rows() == 0) {
        return Status::OK();
    }
    Block output;
    auto status = VExprContext::get_output_block_after_execute_exprs(_exprs, block, &output, false);
    if (!status.ok()) {
        _reset();
        _abort_files();
        return status;
    }
    return write_prepared_block(output);
}

Status VDeltaLakeWriter::write_prepared_block(Block& block) {
    if (block.rows() == 0) {
        return Status::OK();
    }
    SCOPED_TIMER(_write_time);
    auto status = _write(block);
    if (!status.ok()) {
        _reset();
        _abort_files();
    }
    return status;
}

Status VDeltaLakeWriter::close(Status status) {
    if (_state && status.ok()) {
        status = _finish_writes();
    }
    _reset();
    if (!status.ok()) {
        _abort_files();
    } else if (!_deferred) {
        _handoff();
    }
    return status;
}

void VDeltaLakeWriter::_abort_files() {
    for (auto& cleanup : _closed_files) {
        cleanup();
    }
    _closed_files.clear();
}

void VDeltaLakeWriter::_handoff() {
    while (!_closed_files.empty()) {
        // Keep a rollback owner until the callback is successfully installed in the shared report.
        _state->add_rejected_external_file_report_cleanup(_closed_files.back());
        _closed_files.pop_back();
    }
}

void VDeltaLakeWriter::finish_deferred_file_cleanup(Status status) {
    if (status.ok()) {
        _handoff();
    } else {
        _abort_files();
    }
    _deferred = false;
}

} // namespace doris
