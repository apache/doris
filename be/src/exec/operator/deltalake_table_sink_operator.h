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

#pragma once

#include <memory>

#include "exec/operator/operator.h"

namespace doris {

class VDeltaLakeWriter;
class TDeltaLakeTableSink;
class DeltaLakeTableSinkOperatorX;

class DeltaLakeTableSinkLocalState final : public PipelineXSinkLocalState<FakeSharedState> {
public:
    using Base = PipelineXSinkLocalState<FakeSharedState>;
    using Parent = DeltaLakeTableSinkOperatorX;
    ENABLE_FACTORY_CREATOR(DeltaLakeTableSinkLocalState);
    DeltaLakeTableSinkLocalState(DataSinkOperatorXBase* parent, RuntimeState* state);
    ~DeltaLakeTableSinkLocalState() override;

    Status init(RuntimeState* state, LocalSinkStateInfo& info) override;
    Status open(RuntimeState* state) override;
    Status close(RuntimeState* state, Status exec_status) override;
    [[nodiscard]] bool is_blockable() const override { return true; }

private:
    friend class DeltaLakeTableSinkOperatorX;
    Status close_writer(Status status);

    VExprContextSPtrs _output_vexpr_ctxs;
    std::unique_ptr<VDeltaLakeWriter> _writer;
    bool _writer_closed = false;
    Status _writer_close_status;
};

extern template class DataSinkOperatorX<DeltaLakeTableSinkLocalState>;

class DeltaLakeTableSinkOperatorX final : public DataSinkOperatorX<DeltaLakeTableSinkLocalState> {
public:
    using Base = DataSinkOperatorX<DeltaLakeTableSinkLocalState>;
    DeltaLakeTableSinkOperatorX(int operator_id, const RowDescriptor& row_desc,
                                const std::vector<TExpr>& output_exprs)
            : Base(operator_id, 0, 0), _row_desc(row_desc), _t_output_exprs(output_exprs) {}

    Status init(const TDataSink& sink) override;
    Status prepare(RuntimeState* state) override;
    Status sink_impl(RuntimeState* state, Block* block, bool eos) override;

private:
    friend class DeltaLakeTableSinkLocalState;
    const RowDescriptor& _row_desc;
    const std::vector<TExpr>& _t_output_exprs;
    std::shared_ptr<const TDeltaLakeTableSink> _delete_sink;
    VExprContextSPtrs _output_vexpr_ctxs;
};

} // namespace doris
