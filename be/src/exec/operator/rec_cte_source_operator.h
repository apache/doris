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

#include <gen_cpp/internal_service.pb.h>

#include <optional>

#include "common/status.h"
#include "core/block/block.h"
#include "exec/operator/operator.h"
#include "exec/operator/union_sink_operator.h"
#include "exec/pipeline/rec_cte_shared_state.h"
#include "runtime/query_context.h"
#include "runtime/recursive_cte_round.h"
#include "util/brpc_client_cache.h"
#include "util/uid_util.h"

namespace doris {
class RuntimeState;

class Block;

class DataQueue;

class RecCTESourceOperatorX;
class RecCTESourceLocalState final : public PipelineXLocalState<RecCTESharedState> {
public:
    ENABLE_FACTORY_CREATOR(RecCTESourceLocalState);
    using Base = PipelineXLocalState<RecCTESharedState>;
    using Parent = RecCTESourceOperatorX;
    RecCTESourceLocalState(RuntimeState* state, OperatorXBase* parent);

    Status open(RuntimeState* state) override;
    Status init(RuntimeState* state, LocalStateInfo& info) override;

    bool is_blockable() const override { return true; }

    std::vector<Dependency*> dependencies() const override {
        return std::vector<Dependency*> {_dependency, _anchor_dependency.get()};
    }

private:
    friend class RecCTESourceOperatorX;
    friend class OperatorX<RecCTESourceLocalState>;

    std::shared_ptr<Dependency> _anchor_dependency = nullptr;
};

// RecCTESourceOperatorX drives the recursive CTE fragment rerun lifecycle.
//
// It orchestrates child fragment destruction and recreation for each recursion round
// via the rerun_fragment RPC (defined in internal_service.proto). The 4 opcodes are:
//
//   wait_for_destroy (=1) : notify old PFC to close, async wait for tasks to finish
//   rebuild          (=2) : apply target once, deregister old runtime filters, create new PFC
//   submit           (=3) : submit new PFC pipeline tasks for execution
//   final_close      (=4) : last round cleanup, send final report, destroy fragment
//
// State Transition Diagram
// ========================
//
//   ┌────────────────────────────────────┐
//   │          Query Start (FE)          │
//   │  FE sets need_notify_close = true  │
//   │  on recursive-side child fragments │
//   └──────────────┬─────────────────────┘
//                  │
//                  ▼
//   ┌────────────────────────────────────┐
//   │      Initial Registration (BE)     │
//   │  FragmentMgr saves params in       │
//   │  _rerunnable_params_map            │
//   │  PFC created, prepared & submitted │
//   └──────────────┬─────────────────────┘
//                  │
//                  ▼
//   ┌────────────────────────────────────┐
//   │        Fragment Running            │
//   │  PFC executing pipeline tasks      │◄─────────────────────────────┐
//   │  _need_notify_close = true         │                              │
//   └──────────────┬─────────────────────┘                              │
//                  │                                                    │
//                  │ tasks complete, but PFC does NOT                   │
//                  │ self-remove (blocked by _need_notify_close)        │
//                  ▼                                                    │
//   ┌────────────────────────────────────┐                              │
//   │  RecCTESourceOperatorX::get_block()│                              │
//   │  ready_to_return? round < max?     │                              │
//   └───────┬─────────────────┬──────────┘                              │
//           │                 │                                         │
//   more rounds remain   no more rounds                                │
//           │                 │                                         │
//           ▼                 │                                         │
//   ┌──────────────────┐     │                                         │
//   │_recursive_process│     │                                         │
//   └───────┬──────────┘     │                                         │
//           │                │                                         │
//           ▼                │                                         │
//   ┌────────────────────────────────────┐                              │
//   │ Step 1: wait_for_destroy (=1)      │                              │
//   │  • collect deregister RF IDs       │                              │
//   │  • store brpc closure guard        │                              │
//   │  • notify_close() on old PFC       │                              │
//   │    → _need_notify_close = false    │                              │
//   │    → old PFC begins shutdown       │                              │
//   └──────────────┬─────────────────────┘                              │
//                  │                                                    │
//                  ▼                                                    │
//   ┌────────────────────────────────────┐                              │
//   │ Step 1.5: reset_global_rf          │                              │
//   │  • reset global runtime filters    │                              │
//   │    on merge coordinator            │                              │
//   └──────────────┬─────────────────────┘                              │
//                  │                                                    │
//                  ▼                                                    │
//   ┌────────────────────────────────────┐                              │
//   │ Step 2: rebuild (=2)               │                              │
//   │  • increment recursion stage       │                              │
//   │  • deregister old runtime filters  │                              │
//   │  • create NEW PFC from saved params│                              │
//   │  • prepare() new PFC              │                              │
//   │  • insert into _pipeline_map       │                              │
//   └──────────────┬─────────────────────┘                              │
//                  │                                                    │
//                  ▼                                                    │
//   ┌────────────────────────────────────┐                              │
//   │ Step 3: submit (=3)                │                              │
//   │  • find new PFC in pipeline_map    │                              │
//   │  • call fragment_ctx->submit()     │                              │
//   │  • pipeline tasks start running    │                              │
//   └──────────────┬─────────────────────┘                              │
//                  │                                                    │
//                  ▼                                                    │
//   ┌────────────────────────────────────┐                              │
//   │ Step 4: send_data_to_targets       │                              │
//   │  • transmit_rec_cte_block() to     │                              │
//   │    RecursiveCteScanNode targets    │                              │
//   │  • new recursion round begins      │                              │
//   └──────────────┬─────────────────────┘                              │
//                  │                                                    │
//                  └──── loop back to Fragment Running ─────────────────┘
//
//           (when no more rounds remain)
//                  │
//                  ▼
//   ┌────────────────────────────────────┐
//   │ final_close (=4)                   │
//   │  • listen_wait_close(guard,        │
//   │    need_send_report = true)        │
//   │  • send final status report        │
//   │  • remove saved rerunnable params  │
//   │  • notify_close() on PFC           │
//   └──────────────┬─────────────────────┘
//                  │
//                  ▼
//   ┌────────────────────────────────────┐
//   │       Fragment Destroyed           │
//   └────────────────────────────────────┘
//
class RecCTESourceOperatorX : public OperatorX<RecCTESourceLocalState> {
public:
    using Base = OperatorX<RecCTESourceLocalState>;
    RecCTESourceOperatorX(ObjectPool* pool, const TPlanNode& tnode, int operator_id,
                          const DescriptorTbl& descs)
            : Base(pool, tnode, operator_id, descs),
              _is_union_all(tnode.rec_cte_node.is_union_all),
              _targets(tnode.rec_cte_node.targets),
              _fragments_to_reset(tnode.rec_cte_node.fragments_to_reset),
              _global_rf_ids(tnode.rec_cte_node.rec_side_runtime_filter_ids),
              _is_used_by_other_rec_cte(tnode.rec_cte_node.is_used_by_other_rec_cte) {
        DCHECK(tnode.__isset.rec_cte_node);
    }
    ~RecCTESourceOperatorX() override = default;

    Status init(const TPlanNode& tnode, RuntimeState* state) override;
    Status prepare(RuntimeState* state) override;

    Status terminate(RuntimeState* state) override {
        RETURN_IF_ERROR(_send_close(state));
        return Base::terminate(state);
    }

    Status close(RuntimeState* state) override {
        RETURN_IF_ERROR(_send_close(state));
        return Base::close(state);
    }

    Status set_child(OperatorPtr child) override {
        Base::_child = child;
        return Status::OK();
    }

    bool is_serial_operator() const override { return true; }

    DataDistribution required_data_distribution(RuntimeState* /*state*/) const override {
        return {TLocalPartitionType::NOOP};
    }

    Status get_block_impl(RuntimeState* state, Block* block, bool* eos) override {
        auto& local_state = get_local_state(state);
        auto& ctx = local_state._shared_state;
        ctx->update_ready_to_return();

        if (!ctx->ready_to_return) {
            if (ctx->current_round + 1 > _max_recursion_depth) {
                return Status::Aborted("reach cte_max_recursion_depth {}", _max_recursion_depth);
            }

            ctx->source_dep->block();
            // ctx->blocks.size() may be changed after _recursive_process
            int current_blocks_size = int(ctx->blocks.size());
            RETURN_IF_ERROR(_recursive_process(state, ctx->last_round_offset));
            ctx->current_round++;
            ctx->last_round_offset = current_blocks_size;
        } else {
            if (ctx->blocks.empty()) {
                *eos = true;
            } else {
                block->swap(ctx->blocks.back());
                RETURN_IF_ERROR(local_state.filter_block(local_state.conjuncts(), block));
                ctx->blocks.pop_back();
            }
        }
        return Status::OK();
    }

    bool is_source() const override { return true; }

private:
    Status _send_close(RuntimeState* state) {
        if (!_already_send_close && !_is_used_by_other_rec_cte) {
            _already_send_close = true;
            auto* round_counter = ADD_COUNTER(get_local_state(state).Base::custom_profile(),
                                              "RecursiveRound", TUnit::UNIT);
            round_counter->set(int64_t(get_local_state(state)._shared_state->current_round));

            RETURN_IF_ERROR(_send_rerun_fragments(state, PRerunFragmentParams::FINAL_CLOSE));
        }
        return Status::OK();
    }

    Status _recursive_process(RuntimeState* state, size_t last_round_offset) const {
        RecursiveCteRound target;
        RETURN_IF_ERROR(state->get_query_ctx()->next_recursive_cte_round(node_id(), &target));
        RETURN_IF_ERROR(_send_rerun_fragments(state, PRerunFragmentParams::WAIT_FOR_DESTROY));
        RETURN_IF_ERROR(_send_reset_global_rf(state, target));
        RETURN_IF_ERROR(
                _send_rerun_fragments_with_target(state, PRerunFragmentParams::REBUILD, target));
        RETURN_IF_ERROR(_send_rerun_fragments(state, PRerunFragmentParams::SUBMIT));
        RETURN_IF_ERROR(get_local_state(state)._shared_state->send_data_to_targets(
                state, last_round_offset));
        state->get_query_ctx()->complete_recursive_cte_round(target);
        return Status::OK();
    }

    Status _send_reset_global_rf(RuntimeState* state, const RecursiveCteRound& target) const {
        TNetworkAddress addr;
        RETURN_IF_ERROR(state->global_runtime_filter_mgr()->get_merge_addr(&addr));
        auto stub =
                state->get_query_ctx()->exec_env()->brpc_internal_client_cache()->get_client(addr);
        // Stub initialization can fail before a Controller exists.
        if (!stub) {
            return Status::NetworkError("Failed to initialize reset_global_rf client to {}:{}",
                                        addr.hostname, addr.port);
        }
        PResetGlobalRfParams request;
        request.mutable_target_round()->set_controller_node_id(target.controller_node_id);
        request.mutable_target_round()->set_round(target.round);
        request.mutable_query_id()->CopyFrom(UniqueId(state->query_id()).to_proto());
        for (auto filter_id : _global_rf_ids) {
            request.add_filter_ids(filter_id);
        }

        PResetGlobalRfResult result;
        brpc::Controller controller;
        controller.set_timeout_ms(
                get_execution_rpc_timeout_ms(state->get_query_ctx()->execution_timeout()));
        stub->reset_global_rf(&controller, &request, &result, brpc::DoNothing());
        brpc::Join(controller.call_id());
        // An empty response defaults status_code to OK. A lost reset ACK must stop
        // the driver before REBUILD/SUBMIT/data delivery, not advance its round.
        if (controller.Failed()) {
            return Status::NetworkError("reset_global_rf RPC failed ({}): {}",
                                        controller.ErrorCode(), controller.ErrorText());
        }
        if (!result.has_status()) {
            return Status::InternalError("reset_global_rf response has no status");
        }
        return Status::create(result.status());
    }

    Status _send_rerun_fragments(RuntimeState* state, PRerunFragmentParams_Opcode stage) const {
        return _send_rerun_fragments_with_target(state, stage, std::nullopt);
    }

    Status _send_rerun_fragments_with_target(RuntimeState* state, PRerunFragmentParams_Opcode stage,
                                             const std::optional<RecursiveCteRound>& target) const {
        for (auto fragment : _fragments_to_reset) {
            auto stub =
                    state->get_query_ctx()->exec_env()->brpc_internal_client_cache()->get_client(
                            fragment.addr);

            PRerunFragmentParams request;
            request.mutable_query_id()->CopyFrom(UniqueId(state->query_id()).to_proto());
            request.set_fragment_id(fragment.fragment_id);
            request.set_stage(stage);
            if (target) {
                request.mutable_target_round()->set_controller_node_id(target->controller_node_id);
                request.mutable_target_round()->set_round(target->round);
            }

            PRerunFragmentResult result;
            brpc::Controller controller;
            controller.set_timeout_ms(
                    get_execution_rpc_timeout_ms(state->get_query_ctx()->execution_timeout()));
            stub->rerun_fragment(&controller, &request, &result, brpc::DoNothing());
            brpc::Join(controller.call_id());
            if (controller.Failed()) {
                return Status::InternalError(controller.ErrorText());
            }

            auto rpc_st = Status::create(result.status());
            if (!rpc_st.ok()) {
                return rpc_st;
            }
        }
        return Status::OK();
    }

    friend class RecCTESourceLocalState;
    std::vector<DataTypePtr> _hash_table_key_types;

    const bool _is_union_all = false;
    std::vector<TRecCTETarget> _targets;
    std::vector<TRecCTEResetInfo> _fragments_to_reset;
    std::vector<int> _global_rf_ids;

    int _max_recursion_depth = 0;

    bool _already_send_close = false;

    bool _is_used_by_other_rec_cte = false;
};

/// Instantiated once in operator.cpp; suppresses per-TU implicit instantiation.
extern template class PipelineXLocalState<RecCTESharedState>;

} // namespace doris
