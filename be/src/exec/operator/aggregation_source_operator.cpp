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

#include "exec/operator/aggregation_source_operator.h"

#include <memory>
#include <numeric>
#include <string>

#include "common/exception.h"
#include "exec/common/agg_utils.h"
#include "exec/common/aggregate_groups.h"
#include "exec/common/equality_key_columns.h"
#include "exec/common/grouping_keys.h"
#include "exec/operator/operator.h"
#include "exprs/vectorized_agg_fn.h"
#include "exprs/vexpr_fwd.h"
#include "runtime/runtime_profile.h"
#include "runtime/thread_context.h"

namespace doris {

AggLocalState::AggLocalState(RuntimeState* state, OperatorXBase* parent) : Base(state, parent) {}

Status AggLocalState::init(RuntimeState* state, LocalStateInfo& info) {
    RETURN_IF_ERROR(Base::init(state, info));
    SCOPED_TIMER(exec_time_counter());
    SCOPED_TIMER(_init_timer);
    _get_results_timer = ADD_TIMER(custom_profile(), "GetResultsTime");
    _hash_table_iterate_timer = ADD_TIMER(custom_profile(), "HashTableIterateTime");
    _insert_keys_to_column_timer = ADD_TIMER(custom_profile(), "InsertKeysToColumnTime");
    _insert_values_to_column_timer = ADD_TIMER(custom_profile(), "InsertValuesToColumnTime");

    _merge_timer = ADD_TIMER(Base::custom_profile(), "MergeTime");
    _deserialize_data_timer = ADD_TIMER(Base::custom_profile(), "DeserializeAndMergeTime");
    _hash_table_compute_timer = ADD_TIMER(Base::custom_profile(), "HashTableComputeTime");
    _hash_table_emplace_timer = ADD_TIMER(Base::custom_profile(), "HashTableEmplaceTime");
    _hash_table_input_counter =
            ADD_COUNTER_WITH_LEVEL(Base::custom_profile(), "HashTableInputCount", TUnit::UNIT, 1);
    _hash_table_memory_usage =
            ADD_COUNTER_WITH_LEVEL(Base::custom_profile(), "MemoryUsageHashTable", TUnit::BYTES, 1);
    _hash_table_size_counter =
            ADD_COUNTER_WITH_LEVEL(Base::custom_profile(), "HashTableSize", TUnit::UNIT, 1);

    _memory_usage_container = ADD_COUNTER(custom_profile(), "MemoryUsageContainer", TUnit::BYTES);
    _memory_usage_arena = ADD_COUNTER(custom_profile(), "MemoryUsageArena", TUnit::BYTES);

    return Status::OK();
}

bool AggLocalState::_read_groups(RuntimeState* state, Block* block,
                                 const RowDescriptor* final_schema) {
    SCOPED_TIMER(_get_results_timer);
    auto& shared = *_shared_state;
    using Source = AggregateGroupReader::Source;
    const AggregateGroupReader reader {
            .data = *shared.agg_data,
            .source = shared.use_simple_count
                              ? Source::inline_count()
                              : Source::from_states(*shared.aggregate_data_container),
            .key_exprs = shared.probe_expr_ctxs,
            .evaluators = shared.aggregate_evaluators,
            .offsets = shared.offsets_of_aggregate_states,
            .values = shared.values,
            .iterate_timer = _hash_table_iterate_timer,
            .insert_keys_timer = _insert_keys_to_column_timer,
            .insert_values_timer = _insert_values_to_column_timer};
    const bool reuse = shared.make_nullable_keys.empty() && block->mem_reuse();
    return reader.read(*block, state->batch_size(), reuse, final_schema);
}

Status AggLocalState::_serialize_without_key(RuntimeState* state, Block* block, bool* eos) {
    SCOPED_TIMER(_get_results_timer);
    auto& shared_state = *_shared_state;
    // 1. `child(0)->rows_returned() == 0` mean not data from child
    // in level two aggregation node should return NULL result
    //    level one aggregation node set `eos = true` return directly
    if (UNLIKELY(_shared_state->input_num_rows == 0)) {
        *eos = true;
        return Status::OK();
    }
    block->clear();

    DCHECK(shared_state.agg_data->without_key != nullptr);
    size_t agg_size = shared_state.aggregate_evaluators.size();

    MutableColumns value_columns(agg_size);
    std::vector<DataTypePtr> data_types(agg_size);
    // will serialize data to string column
    for (int i = 0; i < shared_state.aggregate_evaluators.size(); ++i) {
        data_types[i] = shared_state.aggregate_evaluators[i]->get_serialized_type();
        value_columns[i] = shared_state.aggregate_evaluators[i]->create_serialize_column();
    }

    for (int i = 0; i < shared_state.aggregate_evaluators.size(); ++i) {
        shared_state.aggregate_evaluators[i]->serialize_without_key_to_column(
                shared_state.agg_data->without_key + shared_state.offsets_of_aggregate_states[i],
                *value_columns[i]);
    }

    {
        ColumnsWithTypeAndName data_with_schema;
        for (int i = 0; i < shared_state.aggregate_evaluators.size(); ++i) {
            ColumnWithTypeAndName column_with_schema = {nullptr, data_types[i], ""};
            data_with_schema.push_back(std::move(column_with_schema));
        }
        *block = Block(data_with_schema);
    }

    block->set_columns(std::move(value_columns));
    *eos = true;
    return Status::OK();
}

Status AggLocalState::_finalize_without_key(RuntimeState* state, Block* block, bool* eos) {
    auto& shared_state = *_shared_state;
    DCHECK(_shared_state->agg_data->without_key != nullptr);
    block->clear();

    auto& p = _parent->cast<AggSourceOperatorX>();
    *block = VectorizedUtils::create_empty_columnswithtypename(
            p.operator_row_desc_before_projection());
    size_t agg_size = shared_state.aggregate_evaluators.size();

    MutableColumns columns(agg_size);
    std::vector<DataTypePtr> data_types(agg_size);
    for (int i = 0; i < shared_state.aggregate_evaluators.size(); ++i) {
        data_types[i] = shared_state.aggregate_evaluators[i]->get_return_type();
        columns[i] = data_types[i]->create_column();
    }

    for (int i = 0; i < shared_state.aggregate_evaluators.size(); ++i) {
        auto column = columns[i].get();
        shared_state.aggregate_evaluators[i]->insert_result_info(
                shared_state.agg_data->without_key + shared_state.offsets_of_aggregate_states[i],
                column);
    }

    const auto& block_schema = block->get_columns_with_type_and_name();
    DCHECK_EQ(block_schema.size(), columns.size());
    for (int i = 0; i < block_schema.size(); ++i) {
        const auto column_type = block_schema[i].type;
        if (!column_type->equals(*data_types[i])) {
            if (column_type->get_primitive_type() != TYPE_ARRAY) {
                if (!column_type->is_nullable() || data_types[i]->is_nullable() ||
                    !remove_nullable(column_type)->equals(*data_types[i])) {
                    return Status::InternalError(
                            "node id = {}, column_type not match data_types, column_type={}, "
                            "data_types={}",
                            _parent->node_id(), column_type->get_name(), data_types[i]->get_name());
                }
            }

            // Result of operator is nullable, but aggregate function result is not nullable
            // this happens when:
            // 1. no group by
            // 2. input of aggregate function is empty
            // 3. all of input columns are not nullable
            if (column_type->is_nullable() && !data_types[i]->is_nullable()) {
                ColumnPtr ptr = std::move(columns[i]);
                // unless `count`, other aggregate function dispose empty set should be null
                // so here check the children row return
                ptr = make_nullable(ptr, shared_state.input_num_rows == 0);
                columns[i] = ptr->assert_mutable();
            }
        }
    }

    block->set_columns(std::move(columns));
    *eos = true;
    return Status::OK();
}

AggSourceOperatorX::AggSourceOperatorX(ObjectPool* pool, const TPlanNode& tnode, int operator_id,
                                       const DescriptorTbl& descs)
        : Base(pool, tnode, operator_id, descs),
          _needs_finalize(tnode.agg_node.need_finalize),
          _without_key(tnode.agg_node.grouping_exprs.empty()) {}

Status AggSourceOperatorX::get_block_impl(RuntimeState* state, Block* block, bool* eos) {
    auto& local_state = get_local_state(state);
    SCOPED_TIMER(local_state.exec_time_counter());
    SCOPED_PEAK_MEM(&local_state._estimate_memory_usage);
    if (_without_key) {
        if (_needs_finalize) {
            RETURN_IF_ERROR(local_state._finalize_without_key(state, block, eos));
        } else {
            RETURN_IF_ERROR(local_state._serialize_without_key(state, block, eos));
        }
    } else {
        const auto* schema = _needs_finalize ? &operator_row_desc_before_projection() : nullptr;
        *eos = local_state._read_groups(state, block, schema);
    }
    return local_state._finish_output(block, eos);
}

Status AggLocalState::_finish_output(Block* block, bool* eos) {
    // The TopN boundary uses the grouping expressions' original nullability.
    // A HAVING conjunct disables this optimization in the sink.
    const bool filtered = _shared_state->reach_limit && _shared_state->ordered_limit &&
                          _shared_state->ordered_limit->filter(*block);
    make_nullable_output_key(block);
    RETURN_IF_ERROR(filter_block(_conjuncts, block));
    if (_shared_state->reach_limit && !filtered) {
        reached_limit(block, eos);
    } else {
        _num_rows_returned += block->rows();
    }
    return Status::OK();
}

void AggLocalState::make_nullable_output_key(Block* block) {
    if (block->rows() != 0) {
        for (auto cid : _shared_state->make_nullable_keys) {
            block->get_by_position(cid).column = make_nullable(block->get_by_position(cid).column);
            block->get_by_position(cid).type = make_nullable(block->get_by_position(cid).type);
        }
    }
}

Status AggLocalState::merge_with_serialized_key_helper(Block* block) {
    SCOPED_TIMER(_merge_timer);
    SCOPED_PEAK_MEM(&_estimate_memory_usage);

    size_t key_size = Base::_shared_state->probe_expr_ctxs.size();
    // Spill blocks store the grouping columns in the leading slots.
    std::vector<int> slots(key_size);
    std::iota(slots.begin(), slots.end(), 0);
    const EqualityKeyColumns key_columns(*block, slots);

    uint32_t rows = (uint32_t)block->rows();
    if (_places.size() < rows) {
        _places.resize(rows);
    }

    const AggregateLookup lookup {.data = *_shared_state->agg_data,
                                  .compute_timer = _hash_table_compute_timer,
                                  .emplace_timer = _hash_table_emplace_timer,
                                  .input_counter = _hash_table_input_counter};
    lookup.emplace(key_columns, AggregateGroups::from(*_shared_state), _places.data());
    std::visit(Overload {[](std::monostate&) {},
                         [&](auto& context) {
                             COUNTER_SET(_hash_table_memory_usage,
                                         static_cast<int64_t>(
                                                 context.table().get_buffer_size_in_bytes()));
                             COUNTER_SET(_hash_table_size_counter,
                                         static_cast<int64_t>(context.table().size()));
                         }},
               _shared_state->agg_data->context);
    COUNTER_SET(_memory_usage_container,
                static_cast<int64_t>(_shared_state->aggregate_data_container->memory_usage()));
    COUNTER_SET(_memory_usage_arena, static_cast<int64_t>(_shared_state->agg_arena_pool.size()));

    for (int i = 0; i < Base::_shared_state->aggregate_evaluators.size(); ++i) {
        auto col_id = Base::_shared_state->probe_expr_ctxs.size() + i;
        auto column = block->get_by_position(col_id).column;

        const auto* evaluator = Base::_shared_state->aggregate_evaluators[i];
        AggregateDataPtr scratch = nullptr;
        if (const auto bytes = evaluator->deserialize_and_merge_scratch_size(rows)) {
            _deserialize_arena.clear();
            scratch = _deserialize_arena.aligned_alloc(bytes, evaluator->align_of_data());
        }

        {
            SCOPED_TIMER(_deserialize_data_timer);
            Base::_shared_state->aggregate_evaluators[i]->deserialize_and_merge_vec(
                    _places.data(), _shared_state->offsets_of_aggregate_states[i], scratch,
                    column.get(), Base::_shared_state->agg_arena_pool, rows);
        }
    }

    return Status::OK();
}

Status AggSourceOperatorX::merge_with_serialized_key_helper(RuntimeState* state, Block* block) {
    auto& local_state = get_local_state(state);
    return local_state.merge_with_serialized_key_helper(block);
}

size_t AggSourceOperatorX::get_estimated_memory_size_for_merging(RuntimeState* state,
                                                                 size_t rows) const {
    auto& local_state = get_local_state(state);
    size_t size = std::visit(
            Overload {[&](std::monostate& arg) -> size_t {
                          throw doris::Exception(ErrorCode::INTERNAL_ERROR, "uninited hash table");
                          return 0;
                      },
                      [&](auto& context) { return context.table().estimate_memory(rows); }},
            local_state._shared_state->agg_data->context);
    size += local_state._shared_state->aggregate_data_container->estimate_memory(rows);
    return size;
}

Status AggSourceOperatorX::reset_hash_table(RuntimeState* state) {
    auto& local_state = get_local_state(state);
    auto& ss = *local_state.Base::_shared_state;
    RETURN_IF_ERROR(ss.reset_hash_table());
    ss.agg_arena_pool.clear(true);
    return Status::OK();
}

Status AggSourceOperatorX::get_serialized_block(RuntimeState* state, Block* block, bool* eos) {
    auto& local_state = get_local_state(state);
    // Always use the serialized intermediate output path, regardless of _needs_finalize.
    *eos = local_state._read_groups(state, block, nullptr);
    return Status::OK();
}

Status AggLocalState::close(RuntimeState* state) {
    SCOPED_TIMER(exec_time_counter());
    SCOPED_TIMER(_close_timer);
    if (_closed) {
        return Status::OK();
    }

    PODArray<AggregateDataPtr> tmp_places;
    _places.swap(tmp_places);
    _deserialize_arena.clear(true);

    return Base::close(state);
}

} // namespace doris
