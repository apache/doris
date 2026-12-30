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

#include "exec/operator/operator.h"
#include "exec/sink/writer/vfile_result_writer.h"

namespace doris {
class BroadcastPBlockHolder;
} // namespace doris

namespace doris {

class ResultFileSinkOperatorX;
class ResultFileSinkLocalState final
        : public AsyncWriterSink<VFileResultWriter, ResultFileSinkOperatorX> {
public:
    using Base = AsyncWriterSink<VFileResultWriter, ResultFileSinkOperatorX>;
    ENABLE_FACTORY_CREATOR(ResultFileSinkLocalState);
    ResultFileSinkLocalState(DataSinkOperatorXBase* parent, RuntimeState* state);
    ~ResultFileSinkLocalState() override;

    Status init(RuntimeState* state, LocalSinkStateInfo& info) override;
    Status close(RuntimeState* state, Status exec_status) override;

    [[nodiscard]] int sender_id() const { return _sender_id; }

private:
    friend class ResultFileSinkOperatorX;

    std::shared_ptr<ResultBlockBufferBase> _sender;

    std::shared_ptr<BroadcastPBlockHolder> _block_holder;
    int _sender_id;
};

class ResultFileSinkOperatorX final : public DataSinkOperatorX<ResultFileSinkLocalState> {
public:
    ResultFileSinkOperatorX(int operator_id, const RowDescriptor& row_desc,
                            const std::vector<TExpr>& t_output_expr);
    ResultFileSinkOperatorX(int operator_id, const RowDescriptor& row_desc,
                            const TResultFileSink& sink,
                            const std::vector<TPlanFragmentDestination>& destinations,
                            const std::vector<TExpr>& t_output_expr, DescriptorTbl& descs);
    Status init(const TDataSink& thrift_sink) override;

    Status prepare(RuntimeState* state) override;

    Status sink_impl(RuntimeState* state, Block* in_block, bool eos) override;

private:
    friend class ResultFileSinkLocalState;
    template <typename Writer, typename Parent>
        requires(std::is_base_of_v<AsyncResultWriter, Writer>)
    friend class AsyncWriterSink;

    // Creates a buffer that the client can read by `buffer_id`. The result is a row about the
    // written files, in the format of the MySQL protocol.
    Status _create_sender(const TUniqueId& buffer_id, RuntimeState* state,
                          std::shared_ptr<ResultBlockBufferBase>* sender) const;

    const RowDescriptor& _row_desc;
    const std::vector<TExpr>& _t_output_expr;

    const std::vector<TPlanFragmentDestination> _dests;

    // set file options when sink type is FILE
    std::unique_ptr<ResultFileOptions> _file_opts;
    TStorageBackendType::type _storage_type;

    // Owned by the RuntimeState.
    RowDescriptor _output_row_descriptor;
    int _buf_size = 4096; // Allocated from _pool
    std::string _header;
    std::string _header_type;

    VExprContextSPtrs _output_vexpr_ctxs;
    std::shared_ptr<ResultBlockBufferBase> _sender = nullptr;
};

/// Instantiated once in operator.cpp; suppresses per-TU implicit instantiation.
extern template class AsyncWriterSink<VFileResultWriter, ResultFileSinkOperatorX>;

} // namespace doris
