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

#include "exec/operator/set_probe_sink_operator.h"

#include <glog/logging.h>

#include <memory>
#include <utility>

#include "common/cast_set.h"
#include "exec/common/equality_key_columns.h"
#include "exec/common/set_utils.h"
#include "exec/common/template_helpers.hpp"
#include "exec/operator/operator.h"
#include "exec/pipeline/pipeline_task.h"

namespace doris {
class RuntimeState;

class Block;
} // namespace doris

namespace doris {

template <bool is_intersect>
Status SetProbeSinkOperatorX<is_intersect>::init(const TPlanNode& tnode, RuntimeState* state) {
    DataSinkOperatorX<SetProbeSinkLocalState<is_intersect>>::_name = "SET_PROBE_SINK_OPERATOR";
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
Status SetProbeSinkOperatorX<is_intersect>::prepare(RuntimeState* state) {
    RETURN_IF_ERROR(DataSinkOperatorX<SetProbeSinkLocalState<is_intersect>>::prepare(state));
    RETURN_IF_ERROR(
            VExpr::prepare(_child_exprs, state, _child->operator_row_desc_after_projection()));
    return VExpr::open(_child_exprs, state);
}

template <bool is_intersect>
Status SetProbeSinkOperatorX<is_intersect>::sink_impl(RuntimeState* state, Block* in_block,
                                                      bool eos) {
    RETURN_IF_CANCELLED(state);
    auto& local_state = get_local_state(state);
    SCOPED_TIMER(local_state.exec_time_counter());
    COUNTER_UPDATE(local_state.rows_input_counter(), (int64_t)in_block->rows());
    SCOPED_PEAK_MEM(&local_state._estimate_memory_usage);

    if (in_block->rows() > 0) {
        std::vector<int> slots(_child_exprs.size());
        {
            SCOPED_TIMER(local_state._extract_probe_data_timer);
            RETURN_IF_ERROR(_extract_probe_column(local_state, *in_block, slots));
        }

        SCOPED_TIMER(local_state._probe_timer);
        const EqualityKeyColumns columns(*in_block, slots);
        auto& shared = *local_state._shared_state;
        auto probe = [&](auto& context) -> Status {
            const auto keys = context.prepare_keys(columns);
            for (size_t row = 0; row < keys.size(); ++row) {
                auto* match = keys.find(context.table(), row);
                if (match && !match->visited) {
                    match->visited = true;
                    shared.valid_element_in_hash_tbl += is_intersect ? 1 : -1;
                }
            }
            return Status::OK();
        };
        RETURN_IF_ERROR(std::visit(Overload {[](std::monostate&) {
                                                 return Status::InternalError(
                                                         "Uninitialized set hash table");
                                             },
                                             std::move(probe)},
                                   shared.hash_table_variants->context));
    }

    if (eos && !local_state._terminated) {
        _finalize_probe(local_state);
    }
    return Status::OK();
}

template <bool is_intersect>
Status SetProbeSinkLocalState<is_intersect>::init(RuntimeState* state, LocalSinkStateInfo& info) {
    RETURN_IF_ERROR(Base::init(state, info));
    SCOPED_TIMER(exec_time_counter());
    SCOPED_TIMER(_init_timer);

    _probe_timer = ADD_TIMER(Base::custom_profile(), "ProbeTime");
    _extract_probe_data_timer = ADD_TIMER(Base::custom_profile(), "ExtractProbeDataTime");
    _hash_table_size = ADD_COUNTER(_common_profile, "HashTableSize", TUnit::UNIT);
    _valid_element_in_hash_table =
            ADD_COUNTER(_common_profile, "ValidElementInHashTable", TUnit::UNIT);
    Parent& parent = _parent->cast<Parent>();
    _shared_state->probe_finished_children_dependency[parent._cur_child_id] = _dependency;
    _dependency->block();

    _child_exprs.resize(parent._child_exprs.size());
    for (size_t i = 0; i < _child_exprs.size(); i++) {
        RETURN_IF_ERROR(parent._child_exprs[i]->clone(state, _child_exprs[i]));
    }
    auto& child_exprs_lists = _shared_state->child_exprs_lists;
    child_exprs_lists[parent._cur_child_id] = _child_exprs;

    RETURN_IF_ERROR(_shared_state->update_build_not_ignore_null(_child_exprs));

    return Status::OK();
}

template <bool is_intersect>
Status SetProbeSinkLocalState<is_intersect>::open(RuntimeState* state) {
    SCOPED_TIMER(exec_time_counter());
    SCOPED_TIMER(_open_timer);
    return Base::open(state);
}

template <bool is_intersect>
Status SetProbeSinkOperatorX<is_intersect>::_extract_probe_column(
        SetProbeSinkLocalState<is_intersect>& local_state, Block& block, std::vector<int>& slots) {
    const auto& nullable = local_state._shared_state->build_not_ignore_null;
    for (size_t i = 0; i < local_state._child_exprs.size(); ++i) {
        auto& slot = slots[i];
        RETURN_IF_ERROR(local_state._child_exprs[i]->execute(&block, &slot));
        auto& entry = block.get_by_position(slot);
        entry.column = entry.column->convert_to_full_column_if_const();
        if (entry.column->is_nullable()) {
            if (!nullable[i]) {
                return Status::InternalError("Unexpected nullable column {} in set probe", i);
            }
        } else if (nullable[i]) {
            block.insert({make_nullable(entry.column, false), make_nullable(entry.type), ""});
            slot = cast_set<int>(block.columns() - 1);
        }
    }
    return Status::OK();
}

template <bool is_intersect>
void SetProbeSinkOperatorX<is_intersect>::_finalize_probe(
        SetProbeSinkLocalState<is_intersect>& local_state) {
    auto& shared = *local_state._shared_state;
    const size_t next_child = _cur_child_id + 1;
    const bool last = next_child == shared.child_quantity;
    if (!last) {
        _refresh_hash_table(local_state);
    }

    // The next probe can change the count and replace the table as soon as it runs.
    COUNTER_SET(local_state._hash_table_size, static_cast<int64_t>(shared.get_hash_table_size()));
    COUNTER_SET(local_state._valid_element_in_hash_table, shared.valid_element_in_hash_tbl);
    if (last) {
        shared.set_ready_to_read();
        return;
    }

    // INTERSECT counts matches afresh. EXCEPT keeps the surviving count even
    // when the table still contains previously excluded rows.
    if constexpr (is_intersect) {
        shared.valid_element_in_hash_tbl = 0;
    }
    shared.probe_finished_children_dependency[next_child]->set_ready();
}

template <bool is_intersect>
size_t SetProbeSinkOperatorX<is_intersect>::get_reserve_mem_size(RuntimeState* state, bool eos) {
    auto& local_state = get_local_state(state);
    return local_state._estimate_memory_usage;
}

namespace {

// Build the next child's table without changing the source. Its visit flags
// start clear, including the separate NULL slot that the iterator skips.
template <bool is_intersect, typename Table>
std::shared_ptr<Table> shrink_set_table(const Table& table, size_t remaining) {
    auto next = std::make_shared<Table>();
    next->reserve(remaining);
    if constexpr (stores_null_key<Table>) {
        if (table.has_null_key_data()) {
            const auto& row = table.template get_null_key_data<RowRefWithFlag>();
            if (row.is_result(is_intersect)) {
                next->has_null_key_data() = true;
                next->template get_null_key_data<RowRefWithFlag>() = RowRefWithFlag(row.row_num);
            }
        }
    }
    for (const auto& entry : table) {
        const auto& row = entry.get_second();
        if (row.is_result(is_intersect)) {
            next->insert(entry.get_first(), RowRefWithFlag(row.row_num));
        }
    }
    return next;
}

} // namespace

template <bool is_intersect>
void SetProbeSinkOperatorX<is_intersect>::_refresh_hash_table(
        SetProbeSinkLocalState<is_intersect>& local_state) {
    const auto& state = *local_state._shared_state;
    const auto remaining = cast_set<size_t>(state.valid_element_in_hash_tbl);
    auto refresh = [remaining]<typename Context>(Context& context) {
        using Table = typename Context::TableType;
        auto& table = context.table();
        // INTERSECT removes every miss. EXCEPT can keep its marks until fewer
        // than a quarter of the rows remain.
        constexpr double shrink_ratio = 0.25;
        const bool shrink = is_intersect ? remaining < table.size()
                                         : static_cast<double>(remaining) <
                                                   static_cast<double>(table.size()) * shrink_ratio;
        if (shrink) {
            context.replace_table(shrink_set_table<is_intersect>(table, remaining));
        } else if constexpr (is_intersect) {
            DCHECK_EQ(remaining, table.size());
            if constexpr (stores_null_key<Table>) {
                if (table.has_null_key_data()) {
                    table.template get_null_key_data<RowRefWithFlag>().visited = false;
                }
            }
            for (auto& entry : table) {
                entry.get_second().visited = false;
            }
        }
    };
    std::visit(Overload {[](std::monostate&) {
                             LOG(WARNING) << "Uninited hash table in Set Probe Sink Operator";
                         },
                         std::move(refresh)},
               state.hash_table_variants->context);
}

template class SetProbeSinkLocalState<true>;
template class SetProbeSinkLocalState<false>;
template class SetProbeSinkOperatorX<true>;
template class SetProbeSinkOperatorX<false>;

} // namespace doris
