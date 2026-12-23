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

#include "exec/operator/set_sink_operator.h"

#include <memory>
#include <utility>

#include "common/cast_set.h"
#include "core/block/materialize_block.h"
#include "exec/common/key_input.h"
#include "exec/common/set_utils.h"
#include "exec/common/template_helpers.hpp"
#include "exec/operator/operator.h"

namespace doris {

template <bool is_intersect>
Status SetSinkLocalState<is_intersect>::terminate(RuntimeState* state) {
    SCOPED_TIMER(exec_time_counter());
    if (_terminated) {
        return Status::OK();
    }
    // Defensive null-guard, mirroring the close()/sink() paths in this
    // file which already gate on `_runtime_filter_producer_helper`.
    // terminate() may run on a cancel / early-wake path before the helper
    // is attached, in which case skip_process() would NPE.
    if (_runtime_filter_producer_helper) {
        RETURN_IF_ERROR(_runtime_filter_producer_helper->skip_process(state));
    }
    return Base::terminate(state);
}

template <bool is_intersect>
Status SetSinkLocalState<is_intersect>::close(RuntimeState* state, Status exec_status) {
    if (_closed) {
        return Status::OK();
    }

    if (!_terminated && _runtime_filter_producer_helper && !state->is_cancelled()) {
        try {
            RETURN_IF_ERROR(_runtime_filter_producer_helper->process(
                    state, &_shared_state->build_block, _build_hash_table_size));
        } catch (Exception& e) {
            return Status::InternalError(
                    "rf process meet error: {}, _terminated: {}, _finish_dependency: {}",
                    e.to_string(), _terminated,
                    _finish_dependency ? _finish_dependency->debug_string() : "null");
        }
    }

    if (_runtime_filter_producer_helper) {
        _runtime_filter_producer_helper->collect_realtime_profile(custom_profile());
    }

    return Base::close(state, exec_status);
}

template <bool is_intersect>
Status SetSinkOperatorX<is_intersect>::sink_impl(RuntimeState* state, Block* in_block, bool eos) {
    RETURN_IF_CANCELLED(state);
    auto& local_state = get_local_state(state);

    SCOPED_TIMER(local_state.exec_time_counter());
    COUNTER_UPDATE(local_state.rows_input_counter(), (int64_t)in_block->rows());

    auto& build_block = local_state._shared_state->build_block;
    auto& valid_element_in_hash_tbl = local_state._shared_state->valid_element_in_hash_tbl;

    if (in_block->rows() != 0) {
        if (local_state._mutable_block.empty()) {
            auto tmp_build_block = *(in_block->create_same_struct_block(0, false));
            local_state._mutable_block =
                    MutableBlock::build_mutable_block(std::move(tmp_build_block));
        }

        {
            SCOPED_TIMER(local_state._merge_block_timer);
            RETURN_IF_ERROR(local_state._mutable_block.merge_ignore_overflow(std::move(*in_block)));
        }
        if (local_state._mutable_block.rows() > std::numeric_limits<uint32_t>::max()) {
            return Status::NotSupported("set operator do not support build table rows over:" +
                                        std::to_string(std::numeric_limits<uint32_t>::max()));
        }
    }

    if (eos) {
        SCOPED_TIMER(local_state._build_timer);
        build_block = local_state._mutable_block.to_block();
        RETURN_IF_ERROR(_process_build_block(local_state, build_block, state));
        local_state._mutable_block.clear();

        uint64_t hash_table_size = local_state._shared_state->get_hash_table_size();
        valid_element_in_hash_tbl = is_intersect ? 0 : hash_table_size;

        // record hash table
        COUNTER_SET(local_state._hash_table_size, (int64_t)hash_table_size);
        COUNTER_SET(local_state._valid_element_in_hash_table, valid_element_in_hash_tbl);

        // Snapshot hash table size before enabling the probe pipeline. The probe side
        // can shrink the hash table via _refresh_hash_table() after set_ready(), so
        // close() must use this saved value for runtime filter processing.
        local_state._build_hash_table_size = hash_table_size;

        local_state._shared_state->probe_finished_children_dependency[_cur_child_id + 1]
                ->set_ready();
        DCHECK_GT(_child_quantity, 1);
        RETURN_IF_ERROR(local_state._runtime_filter_producer_helper->send_filter_size(
                state, hash_table_size, local_state._finish_dependency));
    }
    return Status::OK();
}

template <bool is_intersect>
Status SetSinkOperatorX<is_intersect>::_process_build_block(
        SetSinkLocalState<is_intersect>& local_state, Block& block, RuntimeState* state) {
    if (block.rows() == 0) {
        return Status::OK();
    }

    materialize_block_inplace(block);
    // Dispose the overflow of ColumnString
    for (auto& data : block) {
        data.column = std::move(*data.column).mutate()->convert_column_if_overflow();
    }
    std::vector<int> slots(_child_exprs.size());
    RETURN_IF_ERROR(_extract_build_column(local_state, block, slots));
    // Keep the original row for output. Only the lookup key is normalized.
    const KeyInput columns(block, slots);
    auto& shared = *local_state._shared_state;
    auto build = [&](auto& context) -> Status {
        const auto keys = context.prepare_keys(columns);
        constexpr size_t check_frequency = 65536;
        for (size_t row = 0; row < keys.size(); ++row) {
            if (row % check_frequency == 0) {
                RETURN_IF_CANCELLED(state);
            }
            keys.lazy_emplace(
                    context.table(), row,
                    [&](const auto& ctor, auto key, auto&) {
                        persist_key(key, shared.arena);
                        ctor(key, RowRefWithFlag(row));
                    },
                    [&](auto& mapped) { mapped = RowRefWithFlag(row); });
        }
        return Status::OK();
    };
    return std::visit(Overload {[](std::monostate&) {
                                    return Status::InternalError("Uninitialized set hash table");
                                },
                                std::move(build)},
                      shared.hash_table_variants->context);
}

template <bool is_intersect>
Status SetSinkOperatorX<is_intersect>::_extract_build_column(
        SetSinkLocalState<is_intersect>& local_state, Block& block, std::vector<int>& slots) {
    auto& child_expr = local_state._child_exprs;
    bool is_all_const = true;

    for (size_t i = 0; i < child_expr.size(); ++i) {
        RETURN_IF_ERROR(child_expr[i]->execute(&block, &slots[i]));
        is_all_const &= is_column_const(*block.get_by_position(slots[i]).column);
    }

    for (size_t i = 0; i < child_expr.size(); ++i) {
        auto& slot = slots[i];
        auto& entry = block.get_by_position(slot);
        if (is_column_const(*entry.column)) {
            entry.column =
                    is_all_const
                            ? assert_cast<const ColumnConst&>(*entry.column).get_data_column_ptr()
                            : entry.column->convert_to_full_column_if_const();
        }
        // Keep the original type in the input block when another child is nullable.
        if (local_state._shared_state->build_not_ignore_null[i] && !entry.column->is_nullable()) {
            block.insert({make_nullable(entry.column, false), make_nullable(entry.type), ""});
            slot = cast_set<int>(block.columns() - 1);
        }
        local_state._shared_state->build_col_idx.emplace(cast_set<int>(i), slot);
    }
    return Status::OK();
}

template <bool is_intersect>
Status SetSinkLocalState<is_intersect>::init(RuntimeState* state, LocalSinkStateInfo& info) {
    RETURN_IF_ERROR(PipelineXSinkLocalState<SetSharedState>::init(state, info));
    SCOPED_TIMER(exec_time_counter());
    SCOPED_TIMER(_init_timer);
    _merge_block_timer = ADD_TIMER(custom_profile(), "MergeBlocksTime");
    _build_timer = ADD_TIMER(custom_profile(), "BuildTime");
    _hash_table_size = ADD_COUNTER(_common_profile, "HashTableSize", TUnit::UNIT);
    _valid_element_in_hash_table =
            ADD_COUNTER(_common_profile, "ValidElementInHashTable", TUnit::UNIT);
    auto& parent = _parent->cast<Parent>();
    _shared_state->probe_finished_children_dependency[parent._cur_child_id] = _dependency;
    DCHECK(parent._cur_child_id == 0);
    auto& child_exprs_lists = _shared_state->child_exprs_lists;
    DCHECK(child_exprs_lists.empty() || child_exprs_lists.size() == parent._child_quantity);
    if (child_exprs_lists.empty()) {
        child_exprs_lists.resize(parent._child_quantity);
    }
    _child_exprs.resize(parent._child_exprs.size());
    for (size_t i = 0; i < _child_exprs.size(); i++) {
        RETURN_IF_ERROR(parent._child_exprs[i]->clone(state, _child_exprs[i]));
    }
    child_exprs_lists[parent._cur_child_id] = _child_exprs;
    _shared_state->child_quantity = parent._child_quantity;
    _shared_state->build_not_ignore_null.resize(_child_exprs.size());

    RETURN_IF_ERROR(_shared_state->update_build_not_ignore_null(_child_exprs));
    _runtime_filter_producer_helper = std::make_shared<RuntimeFilterProducerHelperSet>();
    RETURN_IF_ERROR(_runtime_filter_producer_helper->init(state, _child_exprs,
                                                          parent._runtime_filter_descs));
    return Status::OK();
}

template <bool is_intersect>
Status SetSinkLocalState<is_intersect>::open(RuntimeState* state) {
    SCOPED_TIMER(exec_time_counter());
    SCOPED_TIMER(_open_timer);
    RETURN_IF_ERROR(PipelineXSinkLocalState<SetSharedState>::open(state));

    auto& parent = _parent->cast<Parent>();
    DCHECK(parent._cur_child_id == 0);
    _shared_state->hash_table_variants = std::make_unique<SetDataVariants>();
    RETURN_IF_ERROR(_shared_state->hash_table_init());
    return Status::OK();
}

template <bool is_intersect>
Status SetSinkOperatorX<is_intersect>::init(const TPlanNode& tnode, RuntimeState* state) {
    Base::_name = "SET_SINK_OPERATOR";
    const std::vector<std::vector<TExpr>>* result_texpr_lists;

    // Create result_expr_ctx_lists_ from thrift exprs.
    if (tnode.node_type == TPlanNodeType::type::INTERSECT_NODE) {
        result_texpr_lists = &(tnode.intersect_node.result_expr_lists);
    } else if (tnode.node_type == TPlanNodeType::type::EXCEPT_NODE) {
        result_texpr_lists = &(tnode.except_node.result_expr_lists);
    } else {
        return Status::NotSupported("Not Implemented, Check The Operation Node.");
    }

    const auto& texpr = (*result_texpr_lists)[_cur_child_id];
    RETURN_IF_ERROR(VExpr::create_expr_trees(texpr, _child_exprs));

    return Status::OK();
}

template <bool is_intersect>
size_t SetSinkOperatorX<is_intersect>::get_reserve_mem_size(RuntimeState* state, bool eos) {
    return get_reserve_mem_size(state, eos, nullptr);
}

template <bool is_intersect>
size_t SetSinkOperatorX<is_intersect>::get_reserve_mem_size(RuntimeState* state, bool eos,
                                                            const Block* block) {
    auto& local_state = get_local_state(state);
    const size_t incoming = block ? block->rows() : state->batch_size();
    const auto rows = local_state._mutable_block.rows() + incoming;
    size_t size_to_reserve = std::visit(
            [&](auto&& arg) -> size_t {
                using HashTableCtxType = std::decay_t<decltype(arg)>;
                if constexpr (std::is_same_v<HashTableCtxType, std::monostate>) {
                    return 0;
                } else {
                    return arg.table().estimate_memory(state->batch_size());
                }
            },
            local_state._shared_state->hash_table_variants->context);

    const auto bytes =
            local_state._mutable_block.allocated_bytes() + (block ? block->allocated_bytes() : 0);
    size_to_reserve += bytes;
    if (eos) {
        size_to_reserve += local_state._shared_state->hash_table_variants->key_memory(rows, bytes);
    }
    for (auto& _child_expr : _child_exprs) {
        size_to_reserve += _child_expr->root()->estimate_memory(state->batch_size());
    }
    return size_to_reserve;
}

template <bool is_intersect>
Status SetSinkOperatorX<is_intersect>::prepare(RuntimeState* state) {
    RETURN_IF_ERROR(Base::prepare(state));
    RETURN_IF_ERROR(
            VExpr::prepare(_child_exprs, state, _child->operator_row_desc_after_projection()));
    return VExpr::open(_child_exprs, state);
}

template class SetSinkLocalState<true>;
template class SetSinkLocalState<false>;
template class SetSinkOperatorX<true>;
template class SetSinkOperatorX<false>;

} // namespace doris
