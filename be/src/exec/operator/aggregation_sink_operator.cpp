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

#include "exec/operator/aggregation_sink_operator.h"

#include <memory>
#include <string>

#include "common/cast_set.h"
#include "common/status.h"
#include "exec/common/aggregate_groups.h"
#include "exec/common/grouping_keys.h"
#include "exec/operator/operator.h"
#include "exprs/aggregate/aggregate_function_simple_factory.h"
#include "exprs/vectorized_agg_fn.h"
#include "runtime/runtime_profile.h"
#include "runtime/thread_context.h"

namespace doris {
AggSinkLocalState::AggSinkLocalState(DataSinkOperatorXBase* parent, RuntimeState* state)
        : Base(parent, state) {}

Status AggSinkLocalState::init(RuntimeState* state, LocalSinkStateInfo& info) {
    RETURN_IF_ERROR(Base::init(state, info));
    SCOPED_TIMER(Base::exec_time_counter());
    SCOPED_TIMER(Base::_init_timer);
    _agg_data = Base::_shared_state->agg_data.get();
    _hash_table_size_counter = ADD_COUNTER(custom_profile(), "HashTableSize", TUnit::UNIT);
    _hash_table_memory_usage =
            ADD_COUNTER_WITH_LEVEL(Base::custom_profile(), "MemoryUsageHashTable", TUnit::BYTES, 1);
    _serialize_key_arena_memory_usage = ADD_COUNTER_WITH_LEVEL(
            Base::custom_profile(), "MemoryUsageSerializeKeyArena", TUnit::BYTES, 1);

    _build_timer = ADD_TIMER(Base::custom_profile(), "BuildTime");
    _merge_timer = ADD_TIMER(Base::custom_profile(), "MergeTime");
    _expr_timer = ADD_TIMER(Base::custom_profile(), "ExprTime");
    _deserialize_data_timer = ADD_TIMER(Base::custom_profile(), "DeserializeAndMergeTime");
    _hash_table_compute_timer = ADD_TIMER(Base::custom_profile(), "HashTableComputeTime");
    _hash_table_limit_compute_timer = ADD_TIMER(Base::custom_profile(), "DoLimitComputeTime");
    _hash_table_emplace_timer = ADD_TIMER(Base::custom_profile(), "HashTableEmplaceTime");
    _hash_table_input_counter =
            ADD_COUNTER(Base::custom_profile(), "HashTableInputCount", TUnit::UNIT);

    _memory_usage_container = ADD_COUNTER(custom_profile(), "MemoryUsageContainer", TUnit::BYTES);
    _memory_usage_arena = ADD_COUNTER(custom_profile(), "MemoryUsageArena", TUnit::BYTES);

    return Status::OK();
}

Status AggSinkLocalState::open(RuntimeState* state) {
    SCOPED_TIMER(Base::exec_time_counter());
    SCOPED_TIMER(Base::_open_timer);
    RETURN_IF_ERROR(Base::open(state));
    auto& p = Base::_parent->template cast<AggSinkOperatorX>();
    Base::_shared_state->align_aggregate_states = p._align_aggregate_states;
    Base::_shared_state->total_size_of_aggregate_states = p._total_size_of_aggregate_states;
    Base::_shared_state->offsets_of_aggregate_states = p._offsets_of_aggregate_states;
    Base::_shared_state->make_nullable_keys = p._make_nullable_keys;
    Base::_shared_state->probe_expr_ctxs.resize(p._probe_expr_ctxs.size());

    if (p._do_sort_limit && p._limit > 0) {
        _shared_state->ordered_limit =
                std::make_unique<GroupingLimit>(p._limit, p._order_directions, p._null_directions);
    }
    for (size_t i = 0; i < Base::_shared_state->probe_expr_ctxs.size(); i++) {
        RETURN_IF_ERROR(
                p._probe_expr_ctxs[i]->clone(state, Base::_shared_state->probe_expr_ctxs[i]));
    }

    if (Base::_shared_state->probe_expr_ctxs.empty()) {
        _agg_data->without_key = reinterpret_cast<AggregateDataPtr>(
                Base::_shared_state->agg_profile_arena.aligned_alloc(
                        p._total_size_of_aggregate_states, p._align_aggregate_states));

    } else {
        RETURN_IF_ERROR(init_hash_table_context(
                _agg_data, get_data_types(Base::_shared_state->probe_expr_ctxs),
                grouping_hash_for_phase(p._is_first_phase)));

        std::visit(Overload {[&](std::monostate& arg) {
                                 throw doris::Exception(ErrorCode::INTERNAL_ERROR,
                                                        "uninited hash table");
                             },
                             [&](auto& context) {
                                 using Context = std::decay_t<decltype(context)>;
                                 using KeyType = typename Context::Key;

                                 /// some aggregate functions (like AVG for decimal) have align issues.
                                 Base::_shared_state->aggregate_data_container =
                                         std::make_unique<AggregateDataContainer>(
                                                 sizeof(KeyType),
                                                 ((p._total_size_of_aggregate_states +
                                                   p._align_aggregate_states - 1) /
                                                  p._align_aggregate_states) *
                                                         p._align_aggregate_states);
                             }},
                   _agg_data->context);

        _should_limit_output = p._limit != -1 &&       // has limit
                               (!p._have_conjuncts) && // no having conjunct
                               !Base::_shared_state->enable_spill;
    }
    for (auto& evaluator : p._aggregate_evaluators) {
        Base::_shared_state->aggregate_evaluators.push_back(evaluator->clone(state, p._pool));
    }
    for (auto& evaluator : Base::_shared_state->aggregate_evaluators) {
        evaluator->set_timer(_merge_timer, _expr_timer);
    }
    // An aggregate may need the JVM of the thread running open().
    if (_shared_state->probe_expr_ctxs.empty()) {
        create_aggregate_states(_agg_data->without_key, _shared_state->aggregate_evaluators,
                                _shared_state->offsets_of_aggregate_states);
        _shared_state->agg_data_created_without_key = true;
    }

    // Determine whether to use simple count aggregation.
    // For queries like: SELECT xxx, count(*) / count(not_null_column) FROM table GROUP BY xxx,
    // count(*) / count(not_null_column) can store a uint64 counter directly in the hash table,
    // instead of storing the full aggregate state, saving memory and computation overhead.
    // Requirements:
    // 0. The aggregation has a GROUP BY clause.
    // 1. There is exactly one count aggregate function, and its arguments need no evaluation
    //    (slots or literals only).
    // 2. No limit optimization is applied.
    // 3. Spill is not enabled (the spill path accesses aggregate_data_container, which is empty in inline count mode).
    // Supports update / merge / finalize / serialize phases, since count's serialization format is UInt64 itself.

    if (!Base::_shared_state->probe_expr_ctxs.empty() /* has GROUP BY */
        && (p._aggregate_evaluators.size() == 1 &&
            p._aggregate_evaluators[0]->is_simple_count()) /* only one count(*) / count(slot) */
        && !_should_limit_output /* no limit optimization */ &&
        !Base::_shared_state->enable_spill /* spill not enabled */) {
        _shared_state->use_simple_count = true;
#ifndef NDEBUG
        // Randomly enable/disable in debug mode to verify correctness of multi-phase agg promotion/demotion.
        _shared_state->use_simple_count = rand() % 2 == 0;
#endif
    }

    return Status::OK();
}

Status AggSinkLocalState::_execute_without_key(Block* block) {
    DCHECK(_agg_data->without_key != nullptr);
    auto& shared = *_shared_state;
    for (size_t i = 0; i < shared.aggregate_evaluators.size(); ++i) {
        auto* evaluator = shared.aggregate_evaluators[i];
        auto* state = _agg_data->without_key + shared.offsets_of_aggregate_states[i];
        if (evaluator->is_merge()) {
            const auto slot = AggSharedState::get_slot_column_id(evaluator);
            SCOPED_TIMER(_deserialize_data_timer);
            evaluator->deserialize_and_merge_from_column(
                    state, *block->get_by_position(slot).column, shared.agg_arena_pool);
        } else {
            RETURN_IF_ERROR(evaluator->execute_single_add(block, state, shared.agg_arena_pool));
        }
    }
    return Status::OK();
}

size_t AggSinkLocalState::_memory_usage() const {
    if (0 == get_hash_table_size()) {
        return 0;
    }
    size_t usage = 0;
    usage += Base::_shared_state->agg_arena_pool.size();

    if (Base::_shared_state->aggregate_data_container) {
        usage += Base::_shared_state->aggregate_data_container->memory_usage();
    }

    std::visit(Overload {[&](std::monostate& arg) -> void {
                             throw doris::Exception(ErrorCode::INTERNAL_ERROR,
                                                    "uninited hash table");
                         },
                         [&](auto& context) -> void {
                             usage += context.table().get_buffer_size_in_bytes();
                         }},
               _agg_data->context);

    return usage;
}

bool AggSinkLocalState::is_blockable() const {
    return std::any_of(Base::_shared_state->aggregate_evaluators.begin(),
                       Base::_shared_state->aggregate_evaluators.end(),
                       [](const AggFnEvaluator* evaluator) { return evaluator->is_blockable(); });
}

void AggSinkLocalState::_update_memusage_with_keys() {
    std::visit(
            Overload {[&](std::monostate& arg) -> void {
                          throw doris::Exception(ErrorCode::INTERNAL_ERROR, "uninited hash table");
                      },
                      [&](auto& context) -> void {
                          auto& data = context.table();
                          int64_t memory_usage_arena = Base::_shared_state->agg_arena_pool.size();
                          int64_t memory_usage_container =
                                  _shared_state->aggregate_data_container->memory_usage();
                          int64_t hash_table_memory_usage = data.get_buffer_size_in_bytes();

                          COUNTER_SET(_memory_usage_arena, memory_usage_arena);
                          COUNTER_SET(_memory_usage_container, memory_usage_container);
                          COUNTER_SET(_hash_table_memory_usage, hash_table_memory_usage);
                          COUNTER_SET(_serialize_key_arena_memory_usage,
                                      memory_usage_arena + memory_usage_container);

                          COUNTER_SET(_memory_used_counter, memory_usage_arena +
                                                                    memory_usage_container +
                                                                    hash_table_memory_usage);
                      }},
            _agg_data->context);
}

Status AggSinkLocalState::_execute_with_keys(Block* block) {
    auto& shared = *_shared_state;
    std::vector<int> slots;
    {
        SCOPED_TIMER(_expr_timer);
        RETURN_IF_ERROR(evaluate_grouping_exprs(*block, shared.probe_expr_ctxs, slots));
    }
    if (shared.ordered_limit && shared.ordered_limit->ready()) {
        SCOPED_TIMER(_hash_table_limit_compute_timer);
        shared.ordered_limit->filter(*block, slots);
        if (block->empty()) {
            return Status::OK();
        }
    }

    const auto columns = [&] {
        SCOPED_TIMER(_expr_timer);
        return KeyInput(*block, slots);
    }();
    const AggregateLookup lookup {.data = *_agg_data,
                                  .compute_timer = _hash_table_compute_timer,
                                  .emplace_timer = _hash_table_emplace_timer,
                                  .input_counter = _hash_table_input_counter};
    if (shared.use_simple_count) {
        // Inline COUNT is enabled only when there is no limit or spill.
        const auto* evaluator = shared.aggregate_evaluators.front();
        const IColumn* counts =
                evaluator->is_merge()
                        ? block->get_by_position(AggSharedState::get_slot_column_id(evaluator))
                                  .column.get()
                        : nullptr;
        lookup.count(columns, shared.agg_arena_pool, counts);
        return Status::OK();
    }

    _places.resize(block->rows());
    // An unordered LIMIT freezes the set of groups. With ORDER BY, an
    // unseen key can still replace the current boundary.
    const bool existing_only = shared.reach_limit && !shared.ordered_limit;
    if (existing_only) {
        lookup.find(columns, _places.data());
    } else {
        lookup.emplace(columns, AggregateGroups::from(shared), _places.data());
    }
    RETURN_IF_ERROR(_update_groups(block, existing_only));

    if (_should_limit_output && !shared.reach_limit) {
        const auto& parent = _parent->cast<AggSinkOperatorX>();
        auto threshold = parent._limit;
        if (shared.ordered_limit && !parent._is_merge) {
            threshold *= config::topn_agg_limit_multiplier;
        }
        shared.reach_limit = get_hash_table_size() >= threshold;
        if (shared.reach_limit && shared.ordered_limit) {
            shared.ordered_limit->build(*_agg_data, *shared.aggregate_data_container,
                                        shared.probe_expr_ctxs);
        }
    }
    return Status::OK();
}

// A single plan node can merge intermediate states for some aggregates
// and evaluate original arguments for others.
Status AggSinkLocalState::_update_groups(Block* block, bool existing_only) {
    auto& shared = *_shared_state;
    const size_t rows = block->rows();
    for (size_t i = 0; i < shared.aggregate_evaluators.size(); ++i) {
        auto* evaluator = shared.aggregate_evaluators[i];
        const auto offset = shared.offsets_of_aggregate_states[i];
        if (!evaluator->is_merge()) {
            if (existing_only) {
                RETURN_IF_ERROR(evaluator->execute_batch_add_selected(block, offset, _places.data(),
                                                                      shared.agg_arena_pool));
            } else {
                RETURN_IF_ERROR(evaluator->execute_batch_add(block, offset, _places.data(),
                                                             shared.agg_arena_pool));
            }
            continue;
        }

        const auto slot = AggSharedState::get_slot_column_id(evaluator);
        const auto* column = block->get_by_position(slot).column.get();
        AggregateDataPtr scratch = nullptr;
        if (const auto bytes = evaluator->deserialize_and_merge_scratch_size(rows)) {
            _deserialize_arena.clear();
            scratch = _deserialize_arena.aligned_alloc(bytes, evaluator->align_of_data());
        }
        SCOPED_TIMER(_deserialize_data_timer);
        if (existing_only) {
            evaluator->deserialize_and_merge_vec_selected(_places.data(), offset, scratch, column,
                                                          shared.agg_arena_pool, rows);
        } else {
            evaluator->deserialize_and_merge_vec(_places.data(), offset, scratch, column,
                                                 shared.agg_arena_pool, rows);
        }
    }
    return Status::OK();
}

void AggSinkLocalState::_update_memusage_without_key() {
    int64_t arena_memory_usage = Base::_shared_state->agg_arena_pool.size();
    COUNTER_SET(_memory_used_counter, arena_memory_usage);
    COUNTER_SET(_serialize_key_arena_memory_usage, arena_memory_usage);
}

size_t AggSinkLocalState::get_hash_table_size() const {
    return std::visit(Overload {[&](std::monostate& arg) -> size_t { return 0; },
                                [&](auto& context) { return context.table().size(); }},
                      _agg_data->context);
}

size_t AggSinkLocalState::get_reserve_mem_size(RuntimeState* state, bool eos) const {
    size_t size_to_reserve = std::visit(
            [&](auto&& arg) -> size_t {
                using HashTableCtxType = std::decay_t<decltype(arg)>;
                if constexpr (std::is_same_v<HashTableCtxType, std::monostate>) {
                    return 0;
                } else {
                    return arg.table().estimate_memory(state->batch_size());
                }
            },
            _agg_data->context);

    size_to_reserve += std::max<size_t>(_memory_usage_last_executing,
                                        _agg_data->key_memory(state->batch_size()));
    return size_to_reserve;
}

// TODO: Tricky processing if `multi_distinct_` exists which will be re-planed by optimizer.
AggSinkOperatorX::AggSinkOperatorX(ObjectPool* pool, int operator_id, int dest_id,
                                   const TPlanNode& tnode, const DescriptorTbl& descs)
        : DataSinkOperatorX<AggSinkLocalState>(operator_id, tnode, dest_id),
          _intermediate_tuple_id(tnode.agg_node.intermediate_tuple_id),
          _output_tuple_id(tnode.agg_node.output_tuple_id),
          _needs_finalize(tnode.agg_node.need_finalize),
          _is_merge(false),
          _is_first_phase(tnode.agg_node.__isset.is_first_phase && tnode.agg_node.is_first_phase),
          _pool(pool),
          _limit(tnode.limit),
          _have_conjuncts(tnode.__isset.conjuncts && !tnode.conjuncts.empty()),
          _is_colocate(tnode.agg_node.__isset.is_colocate && tnode.agg_node.is_colocate),
          _agg_fn_output_row_descriptor(descs, tnode.row_tuples) {}

void AggSinkOperatorX::update_operator(const TPlanNode& tnode, bool followed_by_shuffled_operator,
                                       bool require_bucket_distribution) {
    _followed_by_shuffled_operator = followed_by_shuffled_operator;
    _require_bucket_distribution = require_bucket_distribution;
    _partition_exprs =
            tnode.__isset.distribute_expr_lists &&
                            (_followed_by_shuffled_operator ||
                             std::any_of(
                                     tnode.agg_node.aggregate_functions.begin(),
                                     tnode.agg_node.aggregate_functions.end(),
                                     [](const TExpr& texpr) -> bool {
                                         return texpr.nodes[0].fn.name.function_name.starts_with(
                                                 DISTINCT_FUNCTION_PREFIX);
                                     }))
                    ? tnode.distribute_expr_lists[0]
                    : tnode.agg_node.grouping_exprs;
}

Status AggSinkOperatorX::init(const TPlanNode& tnode, RuntimeState* state) {
    RETURN_IF_ERROR(DataSinkOperatorX<AggSinkLocalState>::init(tnode, state));
    // ignore return status for now , so we need to introduce ExecNode::init()
    RETURN_IF_ERROR(VExpr::create_expr_trees(tnode.agg_node.grouping_exprs, _probe_expr_ctxs));

    // init aggregate functions
    _aggregate_evaluators.reserve(tnode.agg_node.aggregate_functions.size());

    TSortInfo dummy;
    for (int i = 0; i < tnode.agg_node.aggregate_functions.size(); ++i) {
        AggFnEvaluator* evaluator = nullptr;
        RETURN_IF_ERROR(AggFnEvaluator::create(
                _pool, tnode.agg_node.aggregate_functions[i],
                tnode.agg_node.__isset.agg_sort_infos ? tnode.agg_node.agg_sort_infos[i] : dummy,
                tnode.agg_node.grouping_exprs.empty(), false, &evaluator));
        _aggregate_evaluators.push_back(evaluator);
        _is_merge |= evaluator->is_merge();
    }

    if (tnode.agg_node.__isset.agg_sort_info_by_group_key) {
        _do_sort_limit = true;
        const auto& agg_sort_info = tnode.agg_node.agg_sort_info_by_group_key;
        DCHECK_EQ(agg_sort_info.nulls_first.size(), agg_sort_info.is_asc_order.size());

        const size_t order_by_key_size = agg_sort_info.is_asc_order.size();
        _order_directions.resize(order_by_key_size);
        _null_directions.resize(order_by_key_size);
        for (int i = 0; i < order_by_key_size; ++i) {
            _order_directions[i] = agg_sort_info.is_asc_order[i] ? 1 : -1;
            _null_directions[i] =
                    agg_sort_info.nulls_first[i] ? -_order_directions[i] : _order_directions[i];
        }
    }

    return Status::OK();
}

Status AggSinkOperatorX::prepare(RuntimeState* state) {
    RETURN_IF_ERROR(DataSinkOperatorX<AggSinkLocalState>::prepare(state));

    RETURN_IF_ERROR(_init_probe_expr_ctx(state));

    RETURN_IF_ERROR(_init_aggregate_evaluators(state));

    RETURN_IF_ERROR(_calc_aggregate_evaluators());

    RETURN_IF_ERROR(_check_agg_fn_output());

    return Status::OK();
}

Status AggSinkOperatorX::_init_probe_expr_ctx(RuntimeState* state) {
    _intermediate_tuple_desc = state->desc_tbl().get_tuple_descriptor(_intermediate_tuple_id);
    _output_tuple_desc = state->desc_tbl().get_tuple_descriptor(_output_tuple_id);
    DCHECK_EQ(_intermediate_tuple_desc->slots().size(), _output_tuple_desc->slots().size());
    RETURN_IF_ERROR(VExpr::prepare(
            _probe_expr_ctxs, state,
            DataSinkOperatorX<AggSinkLocalState>::_child->operator_row_desc_after_projection()));

    RETURN_IF_ERROR(VExpr::open(_probe_expr_ctxs, state));
    return Status::OK();
}

Status AggSinkOperatorX::_init_aggregate_evaluators(RuntimeState* state) {
    size_t j = _probe_expr_ctxs.size();
    for (size_t i = 0; i < j; ++i) {
        auto nullable_output = _output_tuple_desc->slots()[i]->is_nullable();
        auto nullable_input = _probe_expr_ctxs[i]->root()->is_nullable();
        if (nullable_output != nullable_input) {
            DCHECK(nullable_output);
            _make_nullable_keys.emplace_back(i);
        }
    }
    for (size_t i = 0; i < _aggregate_evaluators.size(); ++i, ++j) {
        SlotDescriptor* intermediate_slot_desc = _intermediate_tuple_desc->slots()[j];
        SlotDescriptor* output_slot_desc = _output_tuple_desc->slots()[j];
        RETURN_IF_ERROR(_aggregate_evaluators[i]->prepare(
                state,
                DataSinkOperatorX<AggSinkLocalState>::_child->operator_row_desc_after_projection(),
                intermediate_slot_desc, output_slot_desc));
        _aggregate_evaluators[i]->set_version(state->be_exec_version());
    }

    for (auto& _aggregate_evaluator : _aggregate_evaluators) {
        RETURN_IF_ERROR(_aggregate_evaluator->open(state));
    }
    return Status::OK();
}

Status AggSinkOperatorX::_calc_aggregate_evaluators() {
    _offsets_of_aggregate_states.resize(_aggregate_evaluators.size());
    for (size_t i = 0; i < _aggregate_evaluators.size(); ++i) {
        _offsets_of_aggregate_states[i] = _total_size_of_aggregate_states;

        const auto* agg_function = _aggregate_evaluators[i];
        // aggreate states are aligned based on maximum requirement
        _align_aggregate_states = std::max(_align_aggregate_states, agg_function->align_of_data());
        _total_size_of_aggregate_states += agg_function->size_of_data();

        // If not the last aggregate_state, we need pad it so that next aggregate_state will be aligned.
        if (i + 1 < _aggregate_evaluators.size()) {
            size_t alignment_of_next_state = _aggregate_evaluators[i + 1]->align_of_data();
            if ((alignment_of_next_state & (alignment_of_next_state - 1)) != 0) {
                return Status::RuntimeError("Logical error: align_of_data is not 2^N");
            }

            /// Extend total_size to next alignment requirement
            /// Add padding by rounding up 'total_size_of_aggregate_states' to be a multiplier of alignment_of_next_state.
            _total_size_of_aggregate_states =
                    (_total_size_of_aggregate_states + alignment_of_next_state - 1) /
                    alignment_of_next_state * alignment_of_next_state;
        }
    }
    return Status::OK();
}

Status AggSinkOperatorX::_check_agg_fn_output() {
    if (_needs_finalize) {
        RETURN_IF_ERROR(AggFnEvaluator::check_agg_fn_output(
                cast_set<uint32_t>(_probe_expr_ctxs.size()), _aggregate_evaluators,
                _agg_fn_output_row_descriptor));
    }
    return Status::OK();
}

Status AggSinkOperatorX::sink_impl(doris::RuntimeState* state, Block* in_block, bool eos) {
    auto& local_state = get_local_state(state);
    SCOPED_TIMER(local_state.exec_time_counter());
    COUNTER_UPDATE(local_state.rows_input_counter(), (int64_t)in_block->rows());
    local_state._shared_state->input_num_rows += in_block->rows();
    if (in_block->rows() > 0) {
        local_state._memory_usage_last_executing = 0;
        const bool grouped = !local_state._shared_state->probe_expr_ctxs.empty();
        {
            SCOPED_PEAK_MEM(&local_state._memory_usage_last_executing);
            SCOPED_TIMER(_is_merge ? local_state._merge_timer : local_state._build_timer);
            if (grouped) {
                RETURN_IF_ERROR(local_state._execute_with_keys(in_block));
            } else {
                RETURN_IF_ERROR(local_state._execute_without_key(in_block));
            }
        }
        if (grouped) {
            local_state._update_memusage_with_keys();
        } else {
            local_state._update_memusage_without_key();
        }
        COUNTER_SET(local_state._hash_table_size_counter,
                    (int64_t)local_state.get_hash_table_size());
    }
    if (eos) {
        local_state._shared_state->set_ready_to_read();
    }
    return Status::OK();
}

size_t AggSinkOperatorX::get_revocable_mem_size(RuntimeState* state) const {
    auto& local_state = get_local_state(state);
    return local_state._memory_usage();
}

Status AggSinkOperatorX::reset_hash_table(RuntimeState* state) {
    auto& local_state = get_local_state(state);
    auto& ss = *local_state.Base::_shared_state;
    RETURN_IF_ERROR(ss.reset_hash_table());
    local_state._serialize_key_arena_memory_usage->set((int64_t)0);
    local_state.Base::_shared_state->agg_arena_pool.clear(true);
    return Status::OK();
}

size_t AggSinkOperatorX::get_reserve_mem_size(RuntimeState* state, bool eos) {
    auto& local_state = get_local_state(state);
    return local_state.get_reserve_mem_size(state, eos);
}

size_t AggSinkOperatorX::get_hash_table_size(RuntimeState* state) const {
    auto& local_state = get_local_state(state);
    return local_state.get_hash_table_size();
}

Status AggSinkLocalState::close(RuntimeState* state, Status exec_status) {
    SCOPED_TIMER(Base::exec_time_counter());
    SCOPED_TIMER(Base::_close_timer);
    if (Base::_closed) {
        return Status::OK();
    }
    PODArray<AggregateDataPtr> tmp_places;
    _places.swap(tmp_places);
    _deserialize_arena.clear(true);

    return Base::close(state, exec_status);
}

} // namespace doris
