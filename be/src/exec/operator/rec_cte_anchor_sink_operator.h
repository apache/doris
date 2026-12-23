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

#include "common/status.h"
#include "core/block/block.h"
#include "exec/operator/operator.h"
#include "exec/operator/union_sink_operator.h"
#include "exec/pipeline/rec_cte_shared_state.h"

namespace doris {
class RuntimeState;

class DataQueue;

class RecCTEAnchorSinkOperatorX;
class RecCTEAnchorSinkLocalState final : public PipelineXSinkLocalState<RecCTESharedState> {
public:
    ENABLE_FACTORY_CREATOR(RecCTEAnchorSinkLocalState);
    RecCTEAnchorSinkLocalState(DataSinkOperatorXBase* parent, RuntimeState* state)
            : Base(parent, state) {}
    Status open(RuntimeState* state) override;

    bool is_blockable() const override { return true; }

private:
    friend class RecCTEAnchorSinkOperatorX;
    using Base = PipelineXSinkLocalState<RecCTESharedState>;
    using Parent = RecCTEAnchorSinkOperatorX;

    VExprContextSPtrs _child_expr;
};

class RecCTEAnchorSinkOperatorX MOCK_REMOVE(final)
        : public DataSinkOperatorX<RecCTEAnchorSinkLocalState> {
public:
    using Base = DataSinkOperatorX<RecCTEAnchorSinkLocalState>;

    friend class RecCTEAnchorSinkLocalState;
    RecCTEAnchorSinkOperatorX(int sink_id, int dest_id, const TPlanNode& tnode,
                              const DescriptorTbl& descs)
            : Base(sink_id, tnode.node_id, dest_id), _row_descriptor(descs, tnode.row_tuples) {}

    ~RecCTEAnchorSinkOperatorX() override = default;

    Status init(const TPlanNode& tnode, RuntimeState* state) override;
    Status prepare(RuntimeState* state) override;

    bool is_serial_operator() const override { return true; }

    DataDistribution required_data_distribution(RuntimeState* /*state*/) const override {
        return {TLocalPartitionType::NOOP};
    }

    Status terminate(RuntimeState* state) override {
        RETURN_IF_ERROR(_notify_rec_side_ready_if_needed(state));
        return Base::terminate(state);
    }

    Status close(RuntimeState* state) override {
        RETURN_IF_ERROR(_notify_rec_side_ready_if_needed(state));
        return Base::close(state);
    }

    using Base::get_reserve_mem_size;
    size_t get_reserve_mem_size(RuntimeState* state, bool eos, const Block* block) override {
        return Base::get_reserve_mem_size(state, eos) +
               (block ? get_local_state(state)._shared_state->key_memory(*block) : 0);
    }

    Status sink_impl(RuntimeState* state, Block* input_block, bool eos) override {
        auto& local_state = get_local_state(state);

        RETURN_IF_ERROR(_notify_rec_side_ready_if_needed(state));

        COUNTER_UPDATE(local_state.rows_input_counter(), (int64_t)input_block->rows());
        if (input_block->rows() != 0) {
            Block block;
            RETURN_IF_ERROR(materialize_block(local_state._child_expr, input_block, &block, true));
            RETURN_IF_ERROR(local_state._shared_state->emplace_block(state, std::move(block)));
        }

        if (eos) {
            local_state._shared_state->anchor_dep->set_ready();
        }
        return Status::OK();
    }

    std::shared_ptr<BasicSharedState> create_shared_state() const override {
        std::shared_ptr<BasicSharedState> ss = std::make_shared<RecCTESharedState>();
        ss->id = operator_id();
        for (const auto& dest : dests_id()) {
            ss->related_op_ids.insert(dest);
        }
        return ss;
    }

private:
    Status _notify_rec_side_ready_if_needed(RuntimeState* state) {
        if (_need_notify_rec_side_ready) {
            _need_notify_rec_side_ready = false;
            RETURN_IF_ERROR(get_local_state(state)._shared_state->send_data_to_targets(state, 0));
        }
        return Status::OK();
    }

    const RowDescriptor _row_descriptor;
    VExprContextSPtrs _child_expr;

    bool _need_notify_rec_side_ready = true;
};

/// Instantiated once in operator.cpp; suppresses per-TU implicit instantiation.
extern template class PipelineXSinkLocalState<RecCTESharedState>;

} // namespace doris