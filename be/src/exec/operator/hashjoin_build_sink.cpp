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

#include "exec/operator/hashjoin_build_sink.h"

#include <algorithm>
#include <cstdlib>
#include <string>
#include <variant>

#include "common/cast_set.h"
#include "core/block/block.h"
#include "core/column/column_const.h"
#include "core/column/column_nullable.h"
#include "core/custom_allocator.h"
#include "core/data_type/data_type_nullable.h"
#include "exec/common/asof_grouping.h"
#include "exec/common/hash_table/hash_map_util.h"
#include "exec/common/join_utils.h"
#include "exec/common/key_input.h"
#include "exec/common/template_helpers.hpp"
#include "exec/operator/hashjoin_probe_operator.h"
#include "exec/operator/operator.h"
#include "exec/pipeline/pipeline_task.h"
#include "exprs/vslot_ref.h"
#include "util/pretty_printer.h"
#include "util/simd/bits.h"
#include "util/uid_util.h"

namespace doris {
HashJoinBuildSinkLocalState::HashJoinBuildSinkLocalState(DataSinkOperatorXBase* parent,
                                                         RuntimeState* state)
        : JoinBuildSinkLocalState(parent, state) {
    _finish_dependency = std::make_shared<CountedFinishDependency>(
            parent->operator_id(), parent->node_id(), parent->get_name() + "_FINISH_DEPENDENCY");
}

Status HashJoinBuildSinkLocalState::init(RuntimeState* state, LocalSinkStateInfo& info) {
    RETURN_IF_ERROR(JoinBuildSinkLocalState::init(state, info));
    SCOPED_TIMER(exec_time_counter());
    SCOPED_TIMER(_init_timer);
    _task_idx = info.task_idx;
    auto& p = _parent->cast<HashJoinBuildSinkOperatorX>();
    _shared_state->join_op_variants = p._join_op_variants;
    custom_profile()->add_info_string("InstanceID", print_id(state->fragment_instance_id()));

    _build_expr_ctxs.resize(p._build_expr_ctxs.size());
    for (size_t i = 0; i < _build_expr_ctxs.size(); i++) {
        RETURN_IF_ERROR(p._build_expr_ctxs[i]->clone(state, _build_expr_ctxs[i]));
    }
    _shared_state->build_exprs_size = _build_expr_ctxs.size();

    _should_build_hash_table = true;
    custom_profile()->add_info_string("BroadcastJoin", std::to_string(p._is_broadcast_join));
    if (p._use_shared_hash_table) {
        _should_build_hash_table = info.task_idx == 0;
    }
    custom_profile()->add_info_string("BuildShareHashTable",
                                      std::to_string(_should_build_hash_table));
    custom_profile()->add_info_string("ShareHashTableEnabled",
                                      std::to_string(p._use_shared_hash_table));
    if (!_should_build_hash_table) {
        _dependency->block();
        _finish_dependency->block();
        {
            LockGuard guard(p._mutex);
            p._finish_dependencies.push_back(_finish_dependency);
        }
    } else {
        _dependency->set_ready();
    }

    _build_blocks_memory_usage =
            ADD_COUNTER_WITH_LEVEL(custom_profile(), "MemoryUsageBuildBlocks", TUnit::BYTES, 1);
    _hash_table_memory_usage =
            ADD_COUNTER_WITH_LEVEL(custom_profile(), "MemoryUsageHashTable", TUnit::BYTES, 1);
    _build_arena_memory_usage =
            ADD_COUNTER_WITH_LEVEL(custom_profile(), "MemoryUsageBuildKeyArena", TUnit::BYTES, 1);

    // Build phase
    auto* record_profile = _should_build_hash_table ? custom_profile() : faker_runtime_profile();
    _build_table_timer = ADD_TIMER(custom_profile(), "BuildHashTableTime");
    _build_side_merge_block_timer = ADD_TIMER(custom_profile(), "MergeBuildBlockTime");
    _build_table_insert_timer = ADD_TIMER(record_profile, "BuildTableInsertTime");
    _build_expr_call_timer = ADD_TIMER(record_profile, "BuildExprCallTime");

    // ASOF index build counters (only for ASOF join types)
    if (is_asof_join(p._join_op) && state->enable_profile() && state->profile_level() >= 2) {
        static constexpr auto ASOF_INDEX_BUILD_TIMER = "AsofIndexBuildTime";
        _asof_index_total_timer = ADD_TIMER_WITH_LEVEL(custom_profile(), ASOF_INDEX_BUILD_TIMER, 2);
        _asof_index_expr_timer = ADD_CHILD_TIMER_WITH_LEVEL(custom_profile(), "AsofIndexExprTime",
                                                            ASOF_INDEX_BUILD_TIMER, 2);
        _asof_index_sort_timer = ADD_CHILD_TIMER_WITH_LEVEL(custom_profile(), "AsofIndexSortTime",
                                                            ASOF_INDEX_BUILD_TIMER, 2);
        _asof_index_group_timer = ADD_CHILD_TIMER_WITH_LEVEL(custom_profile(), "AsofIndexGroupTime",
                                                             ASOF_INDEX_BUILD_TIMER, 2);
    }

    _runtime_filter_producer_helper = std::make_shared<RuntimeFilterProducerHelper>(
            _should_build_hash_table, p._is_broadcast_join);
    RETURN_IF_ERROR(
            _runtime_filter_producer_helper->init(state, _build_expr_ctxs, p._runtime_filter_descs,
                                                  p._child->operator_row_desc_after_projection()));
    return Status::OK();
}

Status HashJoinBuildSinkLocalState::open(RuntimeState* state) {
    SCOPED_TIMER(exec_time_counter());
    SCOPED_TIMER(_open_timer);
    RETURN_IF_ERROR(JoinBuildSinkLocalState::open(state));
    return Status::OK();
}

Status HashJoinBuildSinkLocalState::terminate(RuntimeState* state) {
    SCOPED_TIMER(exec_time_counter());
    if (_terminated) {
        return Status::OK();
    }
    // Defensive null-guard: other paths in this file already gate on
    // `_runtime_filter_producer_helper` because cancel / early wake-up may
    // run terminate before the helper is attached. The terminate path used
    // to be the only one missing the guard, which would NPE inside
    // skip_process() and surface as a generic crash deep in the allocator.
    if (_runtime_filter_producer_helper) {
        RETURN_IF_ERROR(_runtime_filter_producer_helper->skip_process(state));
    }
    return JoinBuildSinkLocalState::terminate(state);
}

size_t HashJoinBuildSinkOperatorX::estimate_build_bytes(size_t rows, size_t variable_bytes) const {
    // Include the sentinel exactly once, even for the first (and last) input block.
    const auto size = JoinTableSize::for_build(rows + 1, _join_op);
    return size.bytes() + size.rows * sizeof(uint32_t) +
           _key_layout->key_bytes(size.rows, variable_bytes, keep_null_key());
}

size_t HashJoinBuildSinkLocalState::get_reserve_mem_size(RuntimeState* state, bool eos,
                                                         const Block* block) {
    if (!_should_build_hash_table || _shared_state->build_block) {
        return 0;
    }
    const size_t buffered = _build_side_mutable_block.rows();
    const size_t incoming = block ? block->rows() : state->batch_size();
    const size_t input_bytes = block ? block->allocated_bytes() : 0;
    const size_t bytes = _build_side_mutable_block.bytes();
    const size_t capacity = _build_side_mutable_block.allocated_bytes();
    const size_t next_bytes =
            buffered ? std::max(input_bytes, bytes / buffered * incoming) : input_bytes;
    size_t reserve = 0;
    if (bytes + next_bytes > capacity * 0.85) {
        reserve = std::max(bytes + next_bytes, static_cast<size_t>(capacity * 1.15));
    }
    if (eos) {
        auto& parent = _parent->cast<HashJoinBuildSinkOperatorX>();
        reserve += _evaluate_mem_usage +
                   parent.estimate_build_bytes(_build_side_rows + incoming, bytes + next_bytes);
    }
    return reserve;
}

Status HashJoinBuildSinkLocalState::close(RuntimeState* state, Status exec_status) {
    if (_closed) {
        return Status::OK();
    }
    auto& p = _parent->cast<HashJoinBuildSinkOperatorX>();
    bool publish_build = false;
    Defer defer {[&]() {
        if (!_should_build_hash_table) {
            return;
        }
        if (_shared_state->build_block) {
            // release the memory of unused column in probe stage
            _shared_state->build_block->clear_column_mem_not_keep(p._should_keep_column_flags,
                                                                  p._use_shared_hash_table);
        }

        if (p._use_shared_hash_table) {
            LockGuard lock(p._mutex);
            // Do not wake non-builders into a monostate hash table after early termination/errors.
            if (publish_build) {
                p._signaled = true;
            }
            for (auto& dep : _shared_state->sink_deps) {
                dep->set_ready();
            }
            for (auto& dep : p._finish_dependencies) {
                dep->set_ready();
            }
        }
    }};

    try {
        if (!_terminated && _runtime_filter_producer_helper && !state->is_cancelled()) {
            RETURN_IF_ERROR(_runtime_filter_producer_helper->build(
                    state, _shared_state->build_block.get(), p._use_shared_hash_table,
                    p._runtime_filters));
            // only single join conjunct and left semi join can direct return
            if (p.allow_left_semi_direct_return(state)) {
                auto wrapper = _runtime_filter_producer_helper->detect_local_in_filter(state);
                if (wrapper) {
                    _shared_state->left_semi_direct_return = true;
                    wrapper->set_disable_always_true_logic();
                    custom_profile()->add_info_string(
                            "LeftSemiDirectReturn",
                            std::to_string(_shared_state->left_semi_direct_return));
                }
            }
            RETURN_IF_ERROR(_runtime_filter_producer_helper->publish(state));
        }
    } catch (Exception& e) {
        bool blocked_by_shared_hash_table_signal =
                !_should_build_hash_table && p._use_shared_hash_table && !p._signaled;

        return Status::InternalError(
                "rf process meet error: {}, _terminated: {}, should_build_hash_table: "
                "{}, _finish_dependency: {}, "
                "blocked_by_shared_hash_table_signal: "
                "{}",
                e.to_string(), _terminated, _should_build_hash_table,
                _finish_dependency ? _finish_dependency->debug_string() : "null",
                blocked_by_shared_hash_table_signal);
    }
    if (_runtime_filter_producer_helper) {
        _runtime_filter_producer_helper->collect_realtime_profile(custom_profile());
    }
    auto status = Base::close(state, exec_status);
    publish_build = status.ok() && exec_status.ok() && !_terminated && _build_complete;
    return status;
}

bool HashJoinBuildSinkLocalState::build_unique() const {
    return _parent->cast<HashJoinBuildSinkOperatorX>()._build_unique;
}

void HashJoinBuildSinkLocalState::init_short_circuit_for_probe() {
    auto& p = _parent->cast<HashJoinBuildSinkOperatorX>();
    bool empty_block =
            !_shared_state->build_block ||
            !(_shared_state->build_block->rows() > 1); // build size always mock a row into block
    _shared_state->short_circuit_for_probe =
            ((_shared_state->_has_null_in_build_side &&
              p._join_op == TJoinOp::NULL_AWARE_LEFT_ANTI_JOIN) ||
             (empty_block &&
              (p._join_op == TJoinOp::INNER_JOIN || p._join_op == TJoinOp::LEFT_SEMI_JOIN ||
               p._join_op == TJoinOp::RIGHT_OUTER_JOIN || p._join_op == TJoinOp::RIGHT_SEMI_JOIN ||
               p._join_op == TJoinOp::RIGHT_ANTI_JOIN ||
               p._join_op == TJoinOp::ASOF_LEFT_INNER_JOIN))) &&
            !p._is_mark_join;

    //when build table rows is 0 and not have other_join_conjunct and not _is_mark_join and join type is one of LEFT_OUTER_JOIN/FULL_OUTER_JOIN/LEFT_ANTI_JOIN
    //we could get the result is probe table + null-column(if need output)
    _shared_state->empty_right_table_need_probe_dispose =
            (empty_block && !p._have_other_join_conjunct && !p._is_mark_join) &&
            (p._join_op == TJoinOp::LEFT_OUTER_JOIN || p._join_op == TJoinOp::FULL_OUTER_JOIN ||
             p._join_op == TJoinOp::LEFT_ANTI_JOIN || p._join_op == TJoinOp::ASOF_LEFT_OUTER_JOIN);
}

Status HashJoinBuildSinkLocalState::build_asof_index(Block& block, DorisVector<uint32_t>& buckets) {
    auto& p = _parent->cast<HashJoinBuildSinkOperatorX>();

    DCHECK(is_asof_join(p._join_op));
    DCHECK_EQ(buckets.size(), block.rows());

    // The index owns the extracted keys; the temporary materialized column is no longer needed.
    Defer release_asof_key([&]() { block.erase(_asof_build_col_id); });
    SCOPED_TIMER(_asof_index_total_timer);

    DORIS_CHECK(block.rows() != 0);
    if (block.rows() == 1) {
        // Empty or only mock row
        return Status::OK();
    }

    // Set inequality direction from opcode (moved from probe open())
    _shared_state->asof_inequality_is_greater =
            (p._asof_opcode == TExprOpcode::GE || p._asof_opcode == TExprOpcode::GT);
    _shared_state->asof_inequality_is_strict =
            (p._asof_opcode == TExprOpcode::GT || p._asof_opcode == TExprOpcode::LT);

    // The ASOF key was materialized on real input rows before merging with the mock row.
    auto asof_build_col = block.get_by_position(_asof_build_col_id).column;

    // Handle nullable: extract nested column for value access, keep nullable for null checks
    const ColumnNullable* nullable_col = nullptr;
    ColumnPtr build_col_nested = asof_build_col;
    if (const auto* nullable = check_and_get_column<ColumnNullable>(asof_build_col.get())) {
        nullable_col = nullable;
        build_col_nested = nullable_col->get_nested_column_ptr();
    }

    const uint8_t* time_nulls = nullable_col ? nullable_col->get_null_map_data().data() : nullptr;
    // An outer join can mark only the mock row NULL. Keep the fast path for
    // non-nullable input and ignore that synthetic row when selecting it.
    if (time_nulls && !simd::contain_one(time_nulls + 1, block.rows() - 1)) {
        time_nulls = nullptr;
    }
    asof_column_dispatch(build_col_nested.get(), [&](const auto* typed_col) {
        using ColType = std::remove_const_t<std::remove_pointer_t<decltype(typed_col)>>;
        if constexpr (std::is_same_v<ColType, IColumn>) {
            throw Exception(ErrorCode::INTERNAL_ERROR,
                            "Unsupported ASOF column type for inline optimization");
        } else {
            const auto& data = typed_col->get_data();
            using IntType = typename AsofColumnIntType<ColType>::type;
            auto& groups = _shared_state->asof_index_groups
                                   .emplace<std::vector<AsofIndexGroup<IntType>>>();
            auto build_groups = [&](auto& ctx) {
                SCOPED_TIMER(_asof_index_group_timer);
                ctx.table().build_asof_groups(
                        buckets, time_nulls,
                        [&](uint32_t row) { return data[row].to_date_int_val(); }, groups);
            };
            std::visit(
                    Overload {[](std::monostate&) { DORIS_CHECK(false); }, std::move(build_groups)},
                    _shared_state->hash_table_variant_vector.front()->context);
            // The time index now owns the rows. Drop build scratch before sorting.
            DorisVector<uint32_t>().swap(buckets);
            SCOPED_TIMER(_asof_index_sort_timer);
            for (auto& group : groups) {
                group.sort_and_finalize();
            }
        }
    });

    return Status::OK();
}

Status HashJoinBuildSinkLocalState::_do_evaluate(Block& block, VExprContextSPtrs& exprs,
                                                 RuntimeProfile::Counter& expr_call_timer,
                                                 std::vector<int>& res_col_ids, bool is_mock) {
    auto origin_size = block.allocated_bytes();
    for (size_t i = 0; i < exprs.size(); ++i) {
        int result_col_id = -1;
        // execute build column
        {
            SCOPED_TIMER(&expr_call_timer);
            RETURN_IF_ERROR(exprs[i]->execute(&block, &result_col_id));
        }

        // _extract_join_column() handles physical ColumnNullable only, so build-key const
        // columns, including Const(Nullable), must be materialized before they are merged.
        // TODO: if const-key optimization is added, update _extract_join_column() together.
        block.get_by_position(result_col_id).column =
                block.get_by_position(result_col_id).column->convert_to_full_column_if_const();
        res_col_ids[i] = result_col_id;
    }

    auto& p = _parent->cast<HashJoinBuildSinkOperatorX>();
    if (is_asof_join(p._join_op)) {
        SCOPED_TIMER(_asof_index_total_timer);
        SCOPED_TIMER(_asof_index_expr_timer);
        DORIS_CHECK(p._asof_build_side_expr);
        ColumnWithTypeAndName asof_key {nullptr, p._asof_build_side_expr->execute_type(&block),
                                        p._asof_build_side_expr->expr_name()};
        // The mock row only reserves hash-table index 0. Evaluating years_sub(dt, 400)
        // on its default 1970 value would make a strict TIMESTAMP_NS cast overflow,
        // even when every real input (e.g. dt = 2200, key = 1800) is in range.
        if (is_mock) {
            _asof_build_col_id = block.columns();
            auto column = asof_key.type->create_column();
            column->insert_default();
            asof_key.column = std::move(column);
        } else {
            DCHECK_EQ(_asof_build_col_id, block.columns());
            RETURN_IF_ERROR(p._asof_build_side_expr->execute(&block, asof_key.column));
        }
        // Match MutableBlock's row-aligned storage, including constant/nullable keys.
        asof_key.column = asof_key.column->convert_to_full_column_if_const();
        block.insert(std::move(asof_key));
    }

    _evaluate_mem_usage = block.allocated_bytes() - origin_size;
    return Status::OK();
}

std::vector<uint16_t> HashJoinBuildSinkLocalState::_convert_block_to_null(Block& block) {
    std::vector<uint16_t> results;
    for (int i = 0; i < block.columns(); ++i) {
        if (auto& column_type = block.safe_get_by_position(i); !column_type.type->is_nullable()) {
            DCHECK(!column_type.column->is_nullable());
            column_type.column = make_nullable(column_type.column);
            column_type.type = make_nullable(column_type.type);
            results.emplace_back(i);
        }
    }
    return results;
}

ColumnRawPtrs HashJoinBuildSinkLocalState::_extract_join_column(const Block& block,
                                                                ColumnUInt8* null_map,
                                                                Columns& nullable_wrappers) {
    ColumnRawPtrs raw_ptrs(_build_expr_ctxs.size());
    DCHECK(_should_build_hash_table);
    auto& shared_state = *_shared_state;
    for (size_t i = 0; i < shared_state.build_exprs_size; ++i) {
        const auto& column_ptr = block.get_by_position(_build_col_ids[i]).column;
        const auto* column = column_ptr.get();
        const bool serialize_null_into_key =
                _parent->cast<HashJoinBuildSinkOperatorX>()._serialize_null_into_key[i];
        // _do_evaluate() must have materialized Const(Nullable) build keys. If this check fails,
        // is_nullable() no longer implies a physical ColumnNullable for the logic below.
        const auto* const_column = check_and_get_column<ColumnConst>(*column);
        DORIS_CHECK(const_column == nullptr ||
                    !is_column_nullable(const_column->get_data_column()));
        if (!column->is_nullable() && serialize_null_into_key) {
            nullable_wrappers.emplace_back(make_nullable(column_ptr));
            raw_ptrs[i] = nullable_wrappers.back().get();
        } else if (const auto* nullable = check_and_get_column<ColumnNullable>(*column);
                   !serialize_null_into_key && nullable) {
            // This key uses the external NULL map instead of serializing NULL markers.
            const auto& col_nested = nullable->get_nested_column();
            const auto& col_nullmap = nullable->get_null_map_data();
            DCHECK(null_map);
            VectorizedUtils::update_null_map(null_map->get_data(), col_nullmap);
            raw_ptrs[i] = &col_nested;
        } else {
            raw_ptrs[i] = column;
        }
    }
    return raw_ptrs;
}

Status HashJoinBuildSinkLocalState::process_build_block(RuntimeState* state, Block& block) {
    DCHECK(_should_build_hash_table);
    auto& p = _parent->cast<HashJoinBuildSinkOperatorX>();
    SCOPED_TIMER(_build_table_timer);
    auto rows = (uint32_t)block.rows();
    // Dispose the overflow of ColumnString.
    for (auto& data : block) {
        data.column = IColumn::mutate(std::move(data.column))->convert_column_if_overflow();
    }

    ColumnUInt8::MutablePtr null_map_val;
    if (p._join_op == TJoinOp::LEFT_OUTER_JOIN || p._join_op == TJoinOp::FULL_OUTER_JOIN ||
        p._join_op == TJoinOp::ASOF_LEFT_OUTER_JOIN) {
        _convert_block_to_null(block);
        // first row is mocked
        for (int i = 0; i < block.columns(); i++) {
            auto [column, is_const] = unpack_if_const(block.safe_get_by_position(i).column);
            assert_cast<ColumnNullable*>(column->assert_mutable().get())
                    ->get_null_map_column()
                    .get_data()
                    .data()[0] = 1;
        }
    }

    _set_build_side_has_external_nullmap(block, _build_col_ids);
    if (_build_side_has_external_nullmap) {
        null_map_val = ColumnUInt8::create();
        null_map_val->get_data().assign((size_t)rows, (uint8_t)0);
    }

    Columns wrappers;
    auto raw_ptrs = _extract_join_column(block, null_map_val.get(), wrappers);

    const auto* nulls = null_map_val ? null_map_val->get_data().data() : nullptr;
    // Ignore the build sentinel. Only real NULLs should constrain range selection.
    const bool has_null = nulls && rows > 1 && simd::contain_one(nulls + 1, rows - 1);
    _shared_state->_has_null_in_build_side = has_null;
    if (p._short_circuit_for_null_in_build_side && has_null) {
        return Status::OK();
    }

    auto& variants = *_shared_state->hash_table_variant_vector.front();
    auto result = [&] {
        SCOPED_TIMER(_build_table_insert_timer);
        const KeyInput input(std::move(raw_ptrs), has_null ? nulls : nullptr);
        return variants.build(*p._key_layout, input,
                              {.op = p._join_op,
                               .batch_size = state->batch_size(),
                               .has_null = has_null,
                               .keep_null = p.keep_null_key()});
    }();
    if (is_asof_join(p._join_op)) {
        RETURN_IF_ERROR(build_asof_index(block, result.asof_buckets));
    }
    // Hashed ASOF joins allocate collision links while grouping.
    COUNTER_SET(_hash_table_memory_usage, static_cast<int64_t>(variants.table_bytes()));
    COUNTER_SET(_build_arena_memory_usage, static_cast<int64_t>(result.key_bytes));
    COUNTER_SET(_memory_used_counter, _build_blocks_memory_usage->value() +
                                              _hash_table_memory_usage->value() +
                                              static_cast<int64_t>(result.key_bytes));
    return Status::OK();
}

void HashJoinBuildSinkLocalState::_set_build_side_has_external_nullmap(
        Block& block, const std::vector<int>& res_col_ids) {
    DCHECK(_should_build_hash_table);
    auto& p = _parent->cast<HashJoinBuildSinkOperatorX>();
    if (p._short_circuit_for_null_in_build_side) {
        _build_side_has_external_nullmap = true;
        return;
    }
    for (size_t i = 0; i < _build_expr_ctxs.size(); ++i) {
        const auto* column = block.get_by_position(res_col_ids[i]).column.get();
        if (column->is_nullable() && !p._serialize_null_into_key[i]) {
            _build_side_has_external_nullmap = true;
            return;
        }
    }
}

HashJoinBuildSinkOperatorX::HashJoinBuildSinkOperatorX(ObjectPool* pool, int operator_id,
                                                       int dest_id, const TPlanNode& tnode,
                                                       const DescriptorTbl& descs)
        : JoinBuildSinkOperatorX(pool, operator_id, dest_id, tnode, descs),
          _join_distribution(tnode.hash_join_node.__isset.dist_type ? tnode.hash_join_node.dist_type
                                                                    : TJoinDistributionType::NONE),
          _is_broadcast_join(tnode.hash_join_node.__isset.is_broadcast_join &&
                             tnode.hash_join_node.is_broadcast_join),
          _partition_exprs(tnode.__isset.distribute_expr_lists && !_is_broadcast_join
                                   ? tnode.distribute_expr_lists[1]
                                   : std::vector<TExpr> {}) {}

Status HashJoinBuildSinkOperatorX::init(const TPlanNode& tnode, RuntimeState* state) {
    RETURN_IF_ERROR(JoinBuildSinkOperatorX::init(tnode, state));
    DCHECK(tnode.__isset.hash_join_node);
    if (_is_mark_join && _join_op == TJoinOp::RIGHT_ANTI_JOIN) {
        return Status::InternalError(
                "Hash join does not support right anti mark join, query={}, node={}, join_op={}",
                print_id(state->query_id()), node_id(), to_string(_join_op));
    }

    if (tnode.hash_join_node.__isset.hash_output_slot_ids) {
        _hash_output_slot_ids = tnode.hash_join_node.hash_output_slot_ids;
    }

    const std::vector<TEqJoinCondition>& eq_join_conjuncts = tnode.hash_join_node.eq_join_conjuncts;
    for (const auto& eq_join_conjunct : eq_join_conjuncts) {
        VExprContextSPtr build_ctx;
        RETURN_IF_ERROR(VExpr::create_expr_tree(eq_join_conjunct.right, build_ctx));
        {
            // for type check
            VExprContextSPtr probe_ctx;
            RETURN_IF_ERROR(VExpr::create_expr_tree(eq_join_conjunct.left, probe_ctx));
            auto build_side_expr_type = build_ctx->root()->data_type();
            auto probe_side_expr_type = probe_ctx->root()->data_type();
            if (!make_nullable(build_side_expr_type)
                         ->equals(*make_nullable(probe_side_expr_type))) {
                return Status::InternalError(
                        "build side type {}, not match probe side type {} , node info "
                        "{}",
                        build_side_expr_type->get_name(), probe_side_expr_type->get_name(),
                        this->debug_string(0));
            }
        }
        _build_expr_ctxs.push_back(build_ctx);

        const bool null_safe = null_safe_join_key(eq_join_conjunct);
        _is_null_safe_eq_join.push_back(null_safe);
        _serialize_null_into_key.push_back(eq_join_conjuncts.size() > 1 && null_safe);
    }

    // For ASOF JOIN, extract the build-side expression from match_condition field.
    // match_condition is bound on input tuples (left child output + right child output),
    // so child(1) references build child's slots directly.
    if (is_asof_join(_join_op)) {
        DORIS_CHECK(tnode.hash_join_node.__isset.match_condition);
        DORIS_CHECK(!_asof_build_side_expr);
        VExprContextSPtr full_conjunct;
        RETURN_IF_ERROR(
                VExpr::create_expr_tree(tnode.hash_join_node.match_condition, full_conjunct));
        DORIS_CHECK(full_conjunct);
        DORIS_CHECK(full_conjunct->root());
        DORIS_CHECK(full_conjunct->root()->get_num_children() == 2);
        _asof_opcode = full_conjunct->root()->op();
        auto right_child_expr = full_conjunct->root()->get_child(1);
        _asof_build_side_expr = std::make_shared<VExprContext>(right_child_expr);
    }

    return Status::OK();
}

Status HashJoinBuildSinkOperatorX::prepare(RuntimeState* state) {
    RETURN_IF_ERROR(JoinBuildSinkOperatorX<HashJoinBuildSinkLocalState>::prepare(state));
    if (_is_broadcast_join && (_match_all_build || _is_right_semi_anti)) {
        return Status::NotSupported(
                "Broadcast hash join does not support {} because build-side rows must be "
                "finalized exactly once",
                to_string(_join_op));
    }
    _use_shared_hash_table =
            _is_broadcast_join && state->enable_share_hash_table_for_broadcast_join();
    const auto& build_desc = _child->operator_row_desc_after_projection();
    RETURN_IF_ERROR(VExpr::prepare(_build_expr_ctxs, state, build_desc));
    DataTypes types;
    for (size_t i = 0; i < _build_expr_ctxs.size(); ++i) {
        const auto& type = _build_expr_ctxs[i]->root()->data_type();
        types.push_back(_serialize_null_into_key[i] ? make_nullable(type) : remove_nullable(type));
    }
    _key_layout = std::make_shared<KeyLayoutSpec>(types);
    for (const auto* tuple : build_desc.tuple_descriptors()) {
        for (const auto* slot : tuple->slots()) {
            _should_keep_column_flags.push_back(
                    std::ranges::find(_hash_output_slot_ids, slot->id()) !=
                    _hash_output_slot_ids.end());
        }
    }
    // Single-key lookups can borrow an input slot even when it is not projected.
    // Computed keys are appended beyond this mask. Finish the mask before tasks share it.
    if (_build_expr_ctxs.size() == 1) {
        if (const auto* slot =
                    dynamic_cast<const VSlotRef*>(_build_expr_ctxs.front()->root().get())) {
            const auto column = cast_set<size_t>(slot->column_id());
            DORIS_CHECK(column < _should_keep_column_flags.size());
            _should_keep_column_flags[column] = true;
        }
    }
    // Prepare ASOF build-side expression against build child's row_desc directly.
    // match_condition is bound on input tuples, so child(1) references build child's slots.
    if (is_asof_join(_join_op)) {
        DORIS_CHECK(_asof_build_side_expr);
        RETURN_IF_ERROR(_asof_build_side_expr->prepare(state, build_desc));
        RETURN_IF_ERROR(_asof_build_side_expr->open(state));
    }
    return VExpr::open(_build_expr_ctxs, state);
}

Status HashJoinBuildSinkOperatorX::sink_impl(RuntimeState* state, Block* in_block, bool eos) {
    auto& local_state = get_local_state(state);
    SCOPED_TIMER(local_state.exec_time_counter());
    COUNTER_UPDATE(local_state.rows_input_counter(), (int64_t)in_block->rows());

    if (local_state._should_build_hash_table) {
        // If eos or have already met a null value using short-circuit strategy, we do not need to pull
        // data from probe side.

        if (local_state._build_side_mutable_block.empty()) {
            auto tmp_build_block = VectorizedUtils::create_empty_columnswithtypename(
                    _child->operator_row_desc_after_projection());
            tmp_build_block = *(tmp_build_block.create_same_struct_block(1, false));
            local_state._build_col_ids.resize(_build_expr_ctxs.size());
            RETURN_IF_ERROR(local_state._do_evaluate(tmp_build_block, local_state._build_expr_ctxs,
                                                     *local_state._build_expr_call_timer,
                                                     local_state._build_col_ids, true));
            local_state._build_side_mutable_block =
                    MutableBlock::build_mutable_block(std::move(tmp_build_block));
        }

        if (!in_block->empty()) {
            std::vector<int> res_col_ids(_build_expr_ctxs.size());
            RETURN_IF_ERROR(local_state._do_evaluate(*in_block, local_state._build_expr_ctxs,
                                                     *local_state._build_expr_call_timer,
                                                     res_col_ids));
            local_state._build_side_rows += in_block->rows();
            if (local_state._build_side_rows > std::numeric_limits<uint32_t>::max()) {
                return Status::NotSupported(
                        "Hash join do not support build table rows over: {}, you should enable "
                        "join spill to avoid this issue",
                        std::to_string(std::numeric_limits<uint32_t>::max()));
            }

            SCOPED_TIMER(local_state._build_side_merge_block_timer);
            RETURN_IF_ERROR(local_state._build_side_mutable_block.merge_ignore_overflow(
                    std::move(*in_block)));
            int64_t blocks_mem_usage = local_state._build_side_mutable_block.allocated_bytes();
            COUNTER_SET(local_state._memory_used_counter, blocks_mem_usage);
            COUNTER_SET(local_state._build_blocks_memory_usage, blocks_mem_usage);
        }
    }

    if (local_state._should_build_hash_table && eos) {
        DCHECK(!local_state._build_side_mutable_block.empty());
        local_state._shared_state->build_block =
                std::make_shared<Block>(local_state._build_side_mutable_block.to_block());

        RETURN_IF_ERROR(local_state._runtime_filter_producer_helper->send_filter_size(
                state, local_state._shared_state->build_block->rows(),
                local_state._finish_dependency));

        RETURN_IF_ERROR(
                local_state.process_build_block(state, (*local_state._shared_state->build_block)));
        local_state.init_short_circuit_for_probe();
        local_state._build_complete = true;
        // An empty build can end the local probe as soon as its read dependency becomes ready.
        // Keep RF size synchronization and publication alive for remote scans after build EOS.
        if (!_runtime_filter_descs.empty()) {
            local_state._finish_dependency->require_finish_after_downstream_closes();
        }
    } else if (!local_state._should_build_hash_table) {
        // Early termination also wakes the readers, without publishing a table.
        if (!_signaled) {
            return Status::Error<ErrorCode::END_OF_FILE>("source has closed");
        }
        const auto& variants = local_state._shared_state->hash_table_variant_vector;
        const auto task = cast_set<size_t>(local_state._task_idx);
        DCHECK_LT(task, variants.size());
        // A null-aware anti join can finish successfully without building a table.
        if (!local_state._shared_state->short_circuit_for_probe) {
            RETURN_IF_ERROR(variants[task]->init_probe(*variants.front()));
        }
    }

    if (eos) {
        // If a shared hash table is used, states are shared by all tasks.
        // Sink and source has n-n relationship If a shared hash table is used otherwise 1-1 relationship.
        // So we should notify the `_task_idx` source task if a shared hash table is used.
        local_state._shared_state->set_ready_to_read(_use_shared_hash_table ? local_state._task_idx
                                                                            : 0);
    }

    return Status::OK();
}

size_t HashJoinBuildSinkOperatorX::get_reserve_mem_size(RuntimeState* state, bool eos) {
    auto& local_state = get_local_state(state);
    return local_state.get_reserve_mem_size(state, eos);
}

size_t HashJoinBuildSinkOperatorX::get_reserve_mem_size(RuntimeState* state, bool eos,
                                                        const Block* block) {
    return get_local_state(state).get_reserve_mem_size(state, eos, block);
}

size_t HashJoinBuildSinkOperatorX::get_memory_usage(RuntimeState* state) const {
    auto& local_state = get_local_state(state);
    return local_state._memory_used_counter->value();
}

std::string HashJoinBuildSinkOperatorX::get_memory_usage_debug_str(RuntimeState* state) const {
    auto& local_state = get_local_state(state);
    return fmt::format("build block: {}, hash table: {}, build key arena: {}",
                       PrettyPrinter::print_bytes(local_state._build_blocks_memory_usage->value()),
                       PrettyPrinter::print_bytes(local_state._hash_table_memory_usage->value()),
                       PrettyPrinter::print_bytes(local_state._build_arena_memory_usage->value()));
}

} // namespace doris
