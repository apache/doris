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

#include "exec/operator/bucketed_aggregation_sink_operator.h"

#include <algorithm>
#include <array>
#include <cstring>
#include <limits>
#include <memory>
#include <string>

#include "common/status.h"
#include "core/column/column_vector.h"
#include "exec/common/hash_table/bucketed_string_key.h"
#include "exec/common/hash_table/hash.h"
#include "exec/operator/compact_count_replay.h"
#include "exec/operator/operator.h"
#include "exprs/vectorized_agg_fn.h"
#include "runtime/runtime_profile.h"
#include "runtime/thread_context.h"

namespace doris {

BucketedAggSinkLocalState::BucketedAggSinkLocalState(DataSinkOperatorXBase* parent,
                                                     RuntimeState* state)
        : Base(parent, state) {}

Status BucketedAggSinkLocalState::init(RuntimeState* state, LocalSinkStateInfo& info) {
    RETURN_IF_ERROR(Base::init(state, info));
    SCOPED_TIMER(Base::exec_time_counter());
    SCOPED_TIMER(Base::_init_timer);

    _instance_idx = info.task_idx;

    // Sink dependencies start as ready=false by default. We must explicitly
    // set them to ready so the pipeline task can execute (call sink()).
    // This follows the same pattern as HashJoinBuildSinkLocalState::init().
    _dependency->set_ready();

    _hash_table_size_counter = ADD_COUNTER(custom_profile(), "HashTableSize", TUnit::UNIT);
    _hash_table_memory_usage =
            ADD_COUNTER_WITH_LEVEL(Base::custom_profile(), "MemoryUsageHashTable", TUnit::BYTES, 1);

    _build_timer = ADD_TIMER(Base::custom_profile(), "BuildTime");
    _expr_timer = ADD_TIMER(Base::custom_profile(), "ExprTime");
    _hash_table_compute_timer = ADD_TIMER(Base::custom_profile(), "HashTableComputeTime");
    _hash_table_emplace_timer = ADD_TIMER(Base::custom_profile(), "HashTableEmplaceTime");
    _partition_timer = ADD_TIMER(Base::custom_profile(), "PartitionTime");
    _hash_table_input_counter =
            ADD_COUNTER(Base::custom_profile(), "HashTableInputCount", TUnit::UNIT);
    for (const auto* name :
         {"KeySamplePairs", "KeySampleChanges", "KeyRunRows", "KeyRuns", "KeySingleRunRows",
          "KeyRunDeferredRows", "KeyRunSkipped", "KeyRunRetries", "KeyRunResumes"}) {
        ADD_COUNTER(custom_profile(), name, TUnit::UNIT);
    }
    _memory_usage_arena = ADD_COUNTER(custom_profile(), "MemoryUsageArena", TUnit::BYTES);

    return Status::OK();
}

Status BucketedAggSinkLocalState::open(RuntimeState* state) {
    SCOPED_TIMER(Base::exec_time_counter());
    SCOPED_TIMER(Base::_open_timer);
    RETURN_IF_ERROR(Base::open(state));

    auto& p = Base::_parent->template cast<BucketedAggSinkOperatorX>();
    auto& shared_state = *Base::_shared_state;

    // Initialize per-instance data and shared metadata. Multiple sink instances call open()
    // concurrently, so all shared-state writes must be inside call_once to avoid data races.
    // init_instances stores the init status in shared state so all threads see failures.
    RETURN_IF_ERROR(shared_state.init_instances(
            state->task_num(),
            [&]() -> Status {
                // Copy metadata to shared state (once, from the first instance to reach here).
                shared_state.align_aggregate_states = p._align_aggregate_states;
                shared_state.total_size_of_aggregate_states = p._total_size_of_aggregate_states;
                shared_state.offsets_of_aggregate_states = p._offsets_of_aggregate_states;
                shared_state.make_nullable_keys = p._make_nullable_keys;

                shared_state.probe_expr_ctxs.resize(p._probe_expr_ctxs.size());
                for (size_t i = 0; i < shared_state.probe_expr_ctxs.size(); i++) {
                    RETURN_IF_ERROR(
                            p._probe_expr_ctxs[i]->clone(state, shared_state.probe_expr_ctxs[i]));
                }

                for (auto& evaluator : p._aggregate_evaluators) {
                    shared_state.aggregate_evaluators.push_back(evaluator->clone(state, p._pool));
                }

                // Detect simple_count: exactly one COUNT(*) / COUNT(slot), with GROUP BY present.
                // Bucketed agg always has GROUP BY (without-key not supported).
                if (p._aggregate_evaluators.size() == 1 &&
                    p._aggregate_evaluators[0]->is_simple_count()) {
                    shared_state.use_simple_count = true;
                    auto* eval = p._aggregate_evaluators[0];
                    if (p._compact_topk && p._probe_expr_ctxs.size() == 1 &&
                        eval->input_exprs_ctxs().empty() && !eval->is_merge()) {
                        const auto& expr = p._probe_expr_ctxs[0]->root();
                        const auto type = expr->data_type()->get_primitive_type();
                        if (expr->node_type() == TExprNodeType::SLOT_REF &&
                            !expr->data_type()->is_nullable() &&
                            (type == TYPE_STRING || type == TYPE_VARCHAR)) {
                            p._compact_replay = std::make_shared<CompactCountReplay>(
                                    shared_state.num_sink_instances, shared_state.num_buckets,
                                    p._compact_topk);
                        }
                    }
                }
                return Status::OK();
            },
            p._num_buckets));

    _num_buckets = shared_state.num_buckets;
    COUNTER_SET(ADD_COUNTER(custom_profile(), "NumBuckets", TUnit::UNIT),
                static_cast<int64_t>(_num_buckets));
    COUNTER_SET(ADD_COUNTER(custom_profile(), "NumSinkInstances", TUnit::UNIT),
                static_cast<int64_t>(shared_state.num_sink_instances));

    // Now safe to access per_instance_data since init_instances has been called.
    auto& inst = shared_state.per_instance_data[_instance_idx];
    _arena = inst.arena.get();

    // Clone probe expression contexts for this sink instance. Each instance needs
    // its own VExprContext because VExprContext::execute() mutates _last_result_column_id
    // and FunctionContext internal state, causing data races when multiple sink
    // instances call execute() concurrently on shared VExprContext objects.
    _probe_expr_ctxs.resize(p._probe_expr_ctxs.size());
    for (size_t i = 0; i < _probe_expr_ctxs.size(); ++i) {
        RETURN_IF_ERROR(p._probe_expr_ctxs[i]->clone(state, _probe_expr_ctxs[i]));
    }

    // Clone aggregate evaluators for this sink instance. Each instance needs
    // its own evaluators because AggFnEvaluator::_calc_argument_columns()
    // mutates internal state (_agg_columns), causing data races when multiple
    // sink instances call execute_batch_add() concurrently on shared evaluators.
    for (auto& evaluator : p._aggregate_evaluators) {
        _aggregate_evaluators.push_back(evaluator->clone(state, p._pool));
    }

    // The cloned expression and aggregate types are fixed for the lifetime of this sink.
    _integer_runs_eligible = _supports_integer_runs();

    // Set up _bucket_agg_data as pointers into this instance's bucket hash tables.
    _bucket_agg_data.resize(_num_buckets);
    for (int b = 0; b < _num_buckets; ++b) {
        _bucket_agg_data[b] = inst.bucket_agg_data[b].get();
    }

    // Initialize hash method for all bucket hash tables. Each bucket uses
    // the same hash key type. We use per-instance _probe_expr_ctxs here (read-only
    // for data types), which is safe since they were cloned above.
    RETURN_IF_ERROR(_init_hash_method(_probe_expr_ctxs));
    if (p._compact_replay) {
        _deferred_rows = ADD_COUNTER(custom_profile(), "AdaptiveStagedRows", TUnit::UNIT);
        _deferred_bytes = ADD_COUNTER(custom_profile(), "AdaptiveStagedBytes", TUnit::BYTES);
        _staged_records = ADD_COUNTER(custom_profile(), "AdaptiveStagedRecords", TUnit::UNIT);
        _defer_timer = ADD_TIMER(custom_profile(), "AdaptiveStageTime");
    } else if (p._enable_adaptive && _can_defer()) {
        if (p._freeze_threshold > 0) {
            _freeze.resize(_num_buckets);
            COUNTER_SET(ADD_COUNTER(custom_profile(), "AdaptiveFreezeThreshold", TUnit::UNIT),
                        static_cast<int64_t>(p._freeze_threshold));
            _frozen_buckets = ADD_COUNTER(custom_profile(), "AdaptiveFrozenBuckets", TUnit::UNIT);
            _bypassed_buckets = ADD_COUNTER(custom_profile(), "AdaptiveBypassBuckets", TUnit::UNIT);
            _probe_hits = ADD_COUNTER(custom_profile(), "AdaptiveProbeHits", TUnit::UNIT);
            _probe_rows = ADD_COUNTER(custom_profile(), "AdaptiveProbeRows", TUnit::UNIT);
            _staged_records = ADD_COUNTER(custom_profile(), "AdaptiveStagedRecords", TUnit::UNIT);
        } else {
            _policy.start_sampling();
        }
        _deferred_rows = ADD_COUNTER(custom_profile(), "AdaptiveStagedRows", TUnit::UNIT);
        _deferred_bytes = ADD_COUNTER(custom_profile(), "AdaptiveStagedBytes", TUnit::BYTES);
        _defer_timer = ADD_TIMER(custom_profile(), "AdaptiveStageTime");
    }

    return Status::OK();
}

Status BucketedAggSinkLocalState::_create_agg_status(AggregateDataPtr data) {
    auto& shared_state = *Base::_shared_state;
    for (int i = 0; i < _aggregate_evaluators.size(); ++i) {
        try {
            _aggregate_evaluators[i]->create(data + shared_state.offsets_of_aggregate_states[i]);
        } catch (...) {
            for (int j = 0; j < i; ++j) {
                _aggregate_evaluators[j]->destroy(data +
                                                  shared_state.offsets_of_aggregate_states[j]);
            }
            throw;
        }
    }
    return Status::OK();
}

Status BucketedAggSinkLocalState::_destroy_agg_status(AggregateDataPtr data) {
    auto& shared_state = *Base::_shared_state;
    for (int i = 0; i < _aggregate_evaluators.size(); ++i) {
        _aggregate_evaluators[i]->destroy(data + shared_state.offsets_of_aggregate_states[i]);
    }
    return Status::OK();
}

bool BucketedAggSinkLocalState::_can_defer() const {
    if (_num_buckets < 64 || _shared_state->num_sink_instances < 2 ||
        _aggregate_evaluators.empty() ||
        std::holds_alternative<MethodSerialized<AggregatedDataWithStringKey>>(
                _bucket_agg_data[0]->method_variant)) {
        return false;
    }
    auto integer_slot = [](const auto& ctx) {
        const auto& expr = ctx->root();
        if (expr->node_type() != TExprNodeType::SLOT_REF || expr->data_type()->is_nullable()) {
            return false;
        }
        auto type = expr->data_type()->get_primitive_type();
        return type == TYPE_TINYINT || type == TYPE_SMALLINT || type == TYPE_INT ||
               type == TYPE_BIGINT;
    };
    auto supported = [&](const auto* eval) {
        const auto& args = eval->input_exprs_ctxs();
        const auto name = eval->get_name();
        return !eval->is_merge() && eval->is_trivial() &&
               (name == "sum" || name == "avg" || name == "count") &&
               (args.empty() ? name == "count" : args.size() == 1 && integer_slot(args.front()));
    };
    return std::ranges::all_of(_probe_expr_ctxs, integer_slot) &&
           std::ranges::all_of(_aggregate_evaluators, supported);
}

Status BucketedAggSinkLocalState::_defer_rows(Block* block, ColumnRawPtrs& keys, uint32_t rows) {
    SCOPED_TIMER(_defer_timer);
    for (int b = 0; b < _num_buckets; ++b) {
        _bucket_row_indices[b].clear();
    }
    // Use exactly the same packed-key hash and bucket mapping as the original sink.
    std::visit(Overload {[](std::monostate&) {
                             throw Exception(ErrorCode::INTERNAL_ERROR, "uninitialized bucket");
                         },
                         [&](auto& method) {
                             method.init_serialized_keys(keys, rows);
                             for (uint32_t i = 0; i < rows; ++i) {
                                 const auto b = BucketedAggSharedState::bucket_index(
                                         method.hash_values[i], _num_buckets);
                                 _bucket_row_indices[b].push_back(i);
                             }
                         }},
               _bucket_agg_data[0]->method_variant);

    // No row has been staged yet. The caller can still aggregate this entire block.
    size_t largest = 0;
    for (int b = 0; b < _num_buckets; ++b) {
        largest = std::max(largest, _bucket_row_indices[b].size());
    }
    if (_policy.resume_if_skewed(rows, largest)) {
        COUNTER_SET(ADD_COUNTER(custom_profile(), "AdaptiveSkewFallbacks", TUnit::UNIT),
                    int64_t {1});
        return Status::OK();
    }

    return _append_deferred(block, keys, rows);
}

// Adjacent misses in the same bucket can share one count, even across input
// blocks. Keep the full key for equality and split runs before count overflow.
static size_t append_count_runs(const ColumnInt32& keys, const DorisVector<uint32_t>& indices,
                                MutableColumns& chunk) {
    auto& out = assert_cast<ColumnInt32&>(*chunk[0]).get_data();
    auto& counts = assert_cast<ColumnInt32&>(*chunk[1]).get_data();
    const auto before = out.size();
    const auto& data = keys.get_data();
    for (const auto row : indices) {
        const auto key = data[row];
        if (!out.empty() && out.back() == key &&
            counts.back() < std::numeric_limits<Int32>::max()) {
            ++counts.back();
        } else {
            out.push_back(key);
            counts.push_back(1);
        }
    }
    return out.size() - before;
}

Status BucketedAggSinkLocalState::_append_deferred(Block* block, ColumnRawPtrs& keys,
                                                   uint32_t rows) {
    const bool runs = !_freeze.empty() && _shared_state->use_simple_count && keys.size() == 1 &&
                      _probe_expr_ctxs[0]->root()->data_type()->get_primitive_type() == TYPE_INT;
    ColumnRawPtrs columns = keys;
    for (const auto* eval : _aggregate_evaluators) {
        const auto& args = eval->input_exprs_ctxs();
        if (!args.empty() && !runs) {
            int pos = -1;
            RETURN_IF_ERROR(args.front()->execute(block, &pos));
            auto& column = block->get_by_position(pos).column;
            column = column->convert_to_full_column_if_const();
            columns.push_back(column.get());
        }
    }
    for (int b = 0; b < _num_buckets; ++b) {
        const auto& indices = _bucket_row_indices[b];
        if (indices.empty()) {
            continue;
        }
        auto& buffer = _bucket_agg_data[b]->deferred;
        if (!buffer) {
            buffer = std::make_unique<DeferredBucketRows>();
            buffer->count_runs = runs;
        }
        auto& chunks = buffer->chunks;
        if (chunks.empty() ||
            chunks.back()[0]->size() + indices.size() > DeferredBucketRows::CHUNK_ROWS) {
            auto& chunk = chunks.emplace_back();
            for (const auto* col : columns) {
                chunk.emplace_back(col->clone_empty());
            }
            if (runs) {
                chunk.emplace_back(ColumnInt32::create());
            }
        }
        auto& chunk = chunks.back();
        size_t records = indices.size();
        if (runs) {
            _buffered_bytes -= chunk[0]->allocated_bytes() + chunk[1]->allocated_bytes();
            records = append_count_runs(assert_cast<const ColumnInt32&>(*keys[0]), indices, chunk);
            _buffered_bytes += chunk[0]->allocated_bytes() + chunk[1]->allocated_bytes();
        } else {
            for (size_t i = 0; i < columns.size(); ++i) {
                auto& dst = chunk[i];
                _buffered_bytes -= dst->allocated_bytes();
                dst->insert_indices_from(*columns[i], indices.data(),
                                         indices.data() + indices.size());
                _buffered_bytes += dst->allocated_bytes();
            }
        }
        buffer->rows += indices.size();
        buffer->records += records;
        if (_staged_records) {
            COUNTER_UPDATE(_staged_records, records);
        }
    }
    COUNTER_UPDATE(_deferred_rows, rows);
    COUNTER_SET(_deferred_bytes, _buffered_bytes);
    return Status::OK();
}

// The sample only selects a strategy. Even if it misses every boundary,
// compare all columns exactly before changing any hash table.
static bool collect_integer_runs(const ColumnRawPtrs& keys, uint32_t rows,
                                 std::vector<uint32_t>& starts, RuntimeProfile* profile) {
    constexpr uint32_t samples = IntegerRunSamplingPolicy::SAMPLE_PAIRS;
    constexpr uint32_t min_run = 32;
    DCHECK_GT(rows, samples);
    auto changed = [&](uint32_t i) {
        return std::ranges::any_of(
                keys, [i](const auto* key) { return key->compare_at(i, i - 1, *key, 1) != 0; });
    };
    uint32_t changes = 0;
    for (uint32_t i = 0; i < samples; ++i) {
        changes +=
                changed(1 + static_cast<uint32_t>(static_cast<uint64_t>(i) * (rows - 1) / samples));
    }
    COUNTER_UPDATE(profile->get_counter("KeySamplePairs"), samples);
    COUNTER_UPDATE(profile->get_counter("KeySampleChanges"), changes);
    if (changes > samples / min_run) {
        return false;
    }

    starts.push_back(0);
    uint32_t i = 1;
    // A 32-byte equality test compares adjacent Int32 keys in groups of eight.
    // It covers every gap, including the one immediately after a run boundary.
    const auto* ints = keys.size() == 1 ? check_and_get_column<ColumnInt32>(*keys[0]) : nullptr;
    while (i < rows) {
        if (ints && rows - i >= 8 &&
            std::memcmp(ints->get_data().data() + i - 1, ints->get_data().data() + i,
                        8 * sizeof(Int32)) == 0) {
            i += 8;
            continue;
        }
        if (changed(i)) {
            if (starts.size() >= rows / min_run) {
                return false;
            }
            starts.push_back(i);
        }
        ++i;
    }
    starts.push_back(rows);
    return true;
}

bool BucketedAggSinkLocalState::_supports_integer_runs() const {
    return std::ranges::all_of(_probe_expr_ctxs,
                               [](const auto& ctx) {
                                   const auto& type = ctx->root()->data_type();
                                   const auto t = type->get_primitive_type();
                                   return !type->is_nullable() &&
                                          (t == TYPE_TINYINT || t == TYPE_SMALLINT ||
                                           t == TYPE_INT || t == TYPE_BIGINT || t == TYPE_LARGEINT);
                               }) &&
           std::ranges::all_of(_aggregate_evaluators, [](const auto* eval) {
               const auto name = eval->get_name();
               return !eval->is_merge() && eval->is_trivial() &&
                      (name == "count" || name == "sum" || name == "avg");
           });
}

bool BucketedAggSinkLocalState::_try_integer_runs(const ColumnRawPtrs& keys, uint32_t rows,
                                                  std::vector<uint32_t>& starts) {
    using Action = IntegerRunSamplingPolicy::Action;
    const auto action = _run_sampling.next(rows);
    if (action == Action::IGNORE) {
        return false;
    }
    if (action == Action::SKIP) {
        COUNTER_UPDATE(custom_profile()->get_counter("KeyRunSkipped"), 1);
        return false;
    }
    const bool accepted = collect_integer_runs(keys, rows, starts, custom_profile());
    _run_sampling.observe(accepted);
    if (action == Action::RETRY) {
        COUNTER_UPDATE(custom_profile()->get_counter("KeyRunRetries"), 1);
        if (accepted) {
            COUNTER_UPDATE(custom_profile()->get_counter("KeyRunResumes"), 1);
        }
    }
    return accepted;
}

Status BucketedAggSinkLocalState::_aggregate_integer_runs(Block* block, ColumnRawPtrs& key_columns,
                                                          const std::vector<uint32_t>& starts) {
    const auto rows = starts.back();
    auto& shared_state = *Base::_shared_state;
    auto& p = Base::_parent->template cast<BucketedAggSinkOperatorX>();
    const auto runs = static_cast<uint32_t>(starts.size() - 1);
    COUNTER_UPDATE(custom_profile()->get_counter("KeyRuns"), runs);
    COUNTER_UPDATE(custom_profile()->get_counter("KeyRunRows"), rows);
    if (runs == 1) {
        COUNTER_UPDATE(custom_profile()->get_counter("KeySingleRunRows"), rows);
    }
    // Use the existing key packer and bucket mapping on just the run heads.
    MutableColumns heads;
    ColumnRawPtrs compact;
    for (const auto* key : key_columns) {
        auto col = key->clone_empty();
        col->insert_indices_from(*key, starts.data(), starts.data() + runs);
        compact.push_back(col.get());
        heads.emplace_back(std::move(col));
    }
    _block_misses = 0;
    if (!shared_state.use_simple_count) {
        _places.resize(runs);
        std::fill_n(_places.data(), runs, nullptr);
    }
    _emplace_into_hash_table(_places.data(), compact, runs, starts.data());
    const auto missed_runs = _block_misses;
    if (missed_runs) {
        SCOPED_TIMER(_defer_timer);
        _block_misses = 0;
        // Expand only misses back to original row numbers. For [A,A,B,B,B]
        // a deferred head 1 means rows [2,5), not input row 1.
        for (int b = 0; b < _num_buckets; ++b) {
            auto& indices = _bucket_row_indices[b];
            if (indices.empty()) {
                continue;
            }
            DorisVector<uint32_t> expanded;
            for (auto r : indices) {
                for (uint32_t j = starts[r]; j < starts[r + 1]; ++j) {
                    expanded.push_back(j);
                }
            }
            indices.swap(expanded);
            _block_misses += indices.size();
        }
        COUNTER_UPDATE(custom_profile()->get_counter("KeyRunDeferredRows"), _block_misses);
        RETURN_IF_ERROR(_append_deferred(block, key_columns, _block_misses));
    }
    // The regular emplace routine already counted the accepted heads.
    COUNTER_UPDATE(_hash_table_input_counter, (rows - _block_misses) - (runs - missed_runs));
    if (!shared_state.use_simple_count && missed_runs < runs) {
        for (size_t i = 0; i < _aggregate_evaluators.size(); ++i) {
            RETURN_IF_ERROR(_aggregate_evaluators[i]->execute_run_add(
                    block, p._offsets_of_aggregate_states[i], _places.data(), starts, *_arena));
        }
    }
    return Status::OK();
}

Status BucketedAggSinkLocalState::_execute_with_serialized_key(Block* block) {
    SCOPED_TIMER(_build_timer);
    DCHECK(!_probe_expr_ctxs.empty());
    _memory_usage_last_executing = 0;
    SCOPED_PEAK_MEM(&_memory_usage_last_executing);

    auto& shared_state = *Base::_shared_state;
    auto& p = Base::_parent->template cast<BucketedAggSinkOperatorX>();
    size_t key_size = _probe_expr_ctxs.size();
    ColumnRawPtrs key_columns(key_size);

    {
        SCOPED_TIMER(_expr_timer);
        for (size_t i = 0; i < key_size; ++i) {
            int result_column_id = -1;
            RETURN_IF_ERROR(_probe_expr_ctxs[i]->execute(block, &result_column_id));
            block->get_by_position(result_column_id).column =
                    block->get_by_position(result_column_id)
                            .column->convert_to_full_column_if_const();
            auto mutable_column =
                    IColumn::mutate(std::move(block->get_by_position(result_column_id).column));
            mutable_column->replace_float_special_values();
            block->get_by_position(result_column_id).column = std::move(mutable_column);
            key_columns[i] = block->get_by_position(result_column_id).column.get();
        }
    }

    auto rows = (uint32_t)block->rows();
    if (p._compact_replay) {
        SCOPED_TIMER(_defer_timer);
        auto staged = p._compact_replay->append(_instance_idx, *key_columns[0], rows);
        _buffered_bytes = staged.bytes;
        COUNTER_UPDATE(_deferred_rows, rows);
        COUNTER_SET(_deferred_bytes, _buffered_bytes);
        COUNTER_SET(_staged_records, static_cast<int64_t>(staged.records));
        return Status::OK();
    }
    if (_policy.deferring()) {
        RETURN_IF_ERROR(_defer_rows(block, key_columns, rows));
        if (_policy.deferring()) {
            return Status::OK();
        }
    }
    std::vector<uint32_t> starts;
    if (_integer_runs_eligible && _try_integer_runs(key_columns, rows, starts)) {
        return _aggregate_integer_runs(block, key_columns, starts);
    }
    // Inline COUNT updates mapped counters and never reads the places array.
    if (!shared_state.use_simple_count && _places.size() < rows) {
        _places.resize(rows);
    }

    _block_misses = 0;
    if (!_freeze.empty() && !shared_state.use_simple_count) {
        std::fill_n(_places.data(), rows, nullptr);
    }
    _emplace_into_hash_table(_places.data(), key_columns, rows);

    if (_block_misses) {
        {
            SCOPED_TIMER(_defer_timer);
            RETURN_IF_ERROR(_append_deferred(block, key_columns, _block_misses));
        }
        if (!shared_state.use_simple_count && _block_misses < rows) {
            for (size_t i = 0; i < _aggregate_evaluators.size(); ++i) {
                RETURN_IF_ERROR(_aggregate_evaluators[i]->execute_batch_add_selected(
                        block, p._offsets_of_aggregate_states[i], _places.data(), *_arena));
            }
        }
        return Status::OK();
    }

    if (!shared_state.use_simple_count) {
        for (int i = 0; i < _aggregate_evaluators.size(); ++i) {
            RETURN_IF_ERROR(_aggregate_evaluators[i]->execute_batch_add(
                    block, p._offsets_of_aggregate_states[i], _places.data(), *_arena));
        }
    }

    return Status::OK();
}

template <typename Method, typename Creator, typename NullCreator>
void BucketedAggSinkLocalState::_probe_in_input_order(uint32_t num_rows, Method& method,
                                                      typename Method::State& state,
                                                      Creator& creator, NullCreator& null_creator,
                                                      AggregateDataPtr* places,
                                                      const uint32_t* starts) {
    const bool use_simple_count = _shared_state->use_simple_count;
    const auto limit = Base::_parent->template cast<BucketedAggSinkOperatorX>()._freeze_threshold;
    std::array<typename Method::HashMapType*, BUCKETED_AGG_NUM_BUCKETS> tables {};
    std::array<uint32_t, BUCKETED_AGG_NUM_BUCKETS> probes {};
    for (int b = 0; b < _num_buckets; ++b) {
        tables[b] = std::get<Method>(_bucket_agg_data[b]->method_variant).hash_table.get();
        _bucket_row_indices[b].clear();
    }
    // A bucket sees the same subsequence of rows as before. Save only deferred rows,
    // in bucket order, for the existing column gather and COUNT run encoding.
    for (uint32_t row = 0; row < num_rows; ++row) {
        const auto hash = method.hash_values[row];
        const auto b = BucketedAggSharedState::bucket_index(hash, _num_buckets);
        auto& policy = _freeze[b];
        if (policy.bypass()) {
            _bucket_row_indices[b].push_back(row);
            continue;
        }
        auto& table = *tables[b];
        if (policy.should_freeze(table.size(), limit, _budget_reached)) {
            policy.freeze();
            COUNTER_UPDATE(_frozen_buckets, 1);
        }
        auto& key = method.keys[row];
        AggregateDataPtr* mapped;
        if (policy.frozen()) {
            ++probes[b];
            auto* found = table.find(key, hash);
            if (!found) {
                _bucket_row_indices[b].push_back(row);
                continue;
            }
            mapped = &found->second;
        } else {
            mapped = state.lazy_emplace_key(table, row, key, hash, creator, null_creator);
        }
        if (use_simple_count) {
            reinterpret_cast<UInt64&>(*mapped) += starts ? starts[row + 1] - starts[row] : 1;
        } else {
            places[row] = *mapped;
        }
    }
    // Decide bypass only at the block boundary. Bypassed rows are not probes.
    for (int b = 0; b < _num_buckets; ++b) {
        const auto misses = _bucket_row_indices[b].size();
        _block_misses += misses;
        if (probes[b]) {
            const auto hits = probes[b] - misses;
            COUNTER_UPDATE(_probe_rows, probes[b]);
            COUNTER_UPDATE(_probe_hits, hits);
            if (_freeze[b].observe_probes(probes[b], hits, _num_buckets)) {
                COUNTER_UPDATE(_bypassed_buckets, 1);
            }
        }
    }
}

// Keep keys in input order while routing each probe to its usual bucket.
template <typename Method, typename Creator, typename NullCreator, typename ResultHandler>
static void emplace_in_input_order(const std::vector<BucketedAggDataVariants*>& buckets,
                                   Method& method, typename Method::State& state, uint32_t num_rows,
                                   Creator& creator, NullCreator& null_creator,
                                   ResultHandler& on_mapped) {
    // Resolve the variant once per bucket. The table object stays put when its slots grow.
    const auto num_buckets = static_cast<int>(buckets.size());
    DCHECK_LE(num_buckets, BUCKETED_AGG_NUM_BUCKETS);
    std::array<typename Method::HashMapType*, BUCKETED_AGG_NUM_BUCKETS> tables {};
    for (int b = 0; b < num_buckets; ++b) {
        tables[b] = std::get<Method>(buckets[b]->method_variant).hash_table.get();
    }

    for (uint32_t row = 0; row < num_rows; ++row) {
        const auto next = row + HASH_MAP_PREFETCH_DIST;
        if (next < num_rows) {
            const auto hash = method.hash_values[next];
            auto* table = tables[BucketedAggSharedState::bucket_index(hash, num_buckets)];
            table->template prefetch<false>(method.keys[next], hash);
        }
        const auto hash = method.hash_values[row];
        auto* table = tables[BucketedAggSharedState::bucket_index(hash, num_buckets)];
        auto* mapped =
                state.lazy_emplace_key(*table, row, method.keys[row], hash, creator, null_creator);
        on_mapped(row, *mapped);
    }
}

void BucketedAggSinkLocalState::_emplace_into_hash_table(AggregateDataPtr* places,
                                                         ColumnRawPtrs& key_columns,
                                                         uint32_t num_rows,
                                                         const uint32_t* starts) {
    auto& p = Base::_parent->template cast<BucketedAggSinkOperatorX>();

    const bool use_simple_count = Base::_shared_state->use_simple_count;
    auto create_mapped = [&]() -> AggregateDataPtr {
        if (use_simple_count) {
            return nullptr;
        }
        auto* mapped =
                _arena->aligned_alloc(p._total_size_of_aggregate_states, p._align_aggregate_states);
        auto st = _create_agg_status(mapped);
        if (!st) {
            throw Exception(st.code(), st.to_string());
        }
        return mapped;
    };
    auto creator_for_null_key = [&](auto& mapped) { mapped = create_mapped(); };

    // Each emplace calls on_mapped for the same row before the next lookup. A new
    // string key can account for its first row in the insert itself.
    bool counted_on_insert = false;
    auto on_mapped = [&](uint32_t row, auto& mapped) {
        if (!use_simple_count) {
            places[row] = mapped;
        } else if (counted_on_insert) {
            counted_on_insert = false;
        } else {
            reinterpret_cast<UInt64&>(mapped) += starts ? starts[row + 1] - starts[row] : 1;
        }
    };

    // Use bucket 0's method to compute keys and hash values for all rows.
    // All buckets use the same hash key type, so the hash function is identical.
    std::visit(
            Overload {[&](std::monostate& arg) -> void {
                          throw doris::Exception(ErrorCode::INTERNAL_ERROR, "uninited hash table");
                      },
                      [&](auto& agg_method) -> void {
                          using HashMethodType = std::decay_t<decltype(agg_method)>;
                          using AggState = typename HashMethodType::State;
                          AggState state(key_columns);

                          {
                              SCOPED_TIMER(_hash_table_compute_timer);
                              agg_method.init_serialized_keys(key_columns, num_rows);
                          }

                          // Weighted runs and frozen buckets account for rows in their own paths.
                          const bool count_on_insert =
                                  std::is_same_v<typename HashMethodType::Key, BucketedStringKey> &&
                                  use_simple_count && starts == nullptr && _freeze.empty();
                          auto creator = [&](const auto& ctor, auto& key, auto& origin) {
                              HashMethodType::try_presis_key_and_origin(key, origin, *_arena);
                              if (count_on_insert) {
                                  ctor(key, reinterpret_cast<AggregateDataPtr>(UInt64 {1}));
                                  counted_on_insert = true;
                              } else {
                                  ctor(key, create_mapped());
                              }
                          };

                          {
                              SCOPED_TIMER(_hash_table_emplace_timer);

                              // A single bucket can consume the whole batch without scattering.
                              if (_num_buckets == 1) {
                                  lazy_emplace_batch(agg_method, state, num_rows, creator,
                                                     creator_for_null_key, on_mapped);
                                  COUNTER_UPDATE(_hash_table_input_counter, num_rows);
                                  return;
                              }

                              if constexpr (std::is_same_v<typename HashMethodType::HashMapType,
                                                           AggData<typename HashMethodType::Key>>) {
                                  if (!_freeze.empty()) {
                                      _probe_in_input_order(num_rows, agg_method, state, creator,
                                                            creator_for_null_key, places, starts);
                                      COUNTER_UPDATE(_hash_table_input_counter,
                                                     num_rows - _block_misses);
                                      return;
                                  }
                              }

                              const bool integer_keys =
                                      std::ranges::all_of(_probe_expr_ctxs, [](const auto& ctx) {
                                          const auto type =
                                                  ctx->root()->data_type()->get_primitive_type();
                                          return type == TYPE_TINYINT || type == TYPE_SMALLINT ||
                                                 type == TYPE_INT || type == TYPE_BIGINT ||
                                                 type == TYPE_LARGEINT;
                                      });
                              if (std::is_same_v<typename HashMethodType::Key, BucketedStringKey> ||
                                  integer_keys) {
                                  emplace_in_input_order(_bucket_agg_data, agg_method, state,
                                                         num_rows, creator, creator_for_null_key,
                                                         on_mapped);
                                  COUNTER_UPDATE(_hash_table_input_counter, num_rows);
                                  return;
                              }

                              // Phase 1: Group rows by bucket to turn random scatter into sequential batches.
                              {
                                  SCOPED_TIMER(_partition_timer);
                                  for (int b = 0; b < _num_buckets; ++b) {
                                      _bucket_row_indices[b].clear();
                                  }
                                  for (uint32_t i = 0; i < num_rows; ++i) {
                                      int bucket =
                                              static_cast<int>(BucketedAggSharedState::bucket_index(
                                                      agg_method.hash_values[i], _num_buckets));
                                      _bucket_row_indices[bucket].push_back(i);
                                  }
                              }

                              // Phase 2: Process each bucket's rows as a batch for cache locality and prefetch.
                              for (int b = 0; b < _num_buckets; ++b) {
                                  auto& indices = _bucket_row_indices[b];
                                  if (indices.empty()) {
                                      continue;
                                  }

                                  auto& bucket_method = std::get<HashMethodType>(
                                          _bucket_agg_data[b]->method_variant);
                                  auto& bucket_ht = *bucket_method.hash_table;

                                  for (size_t j = 0; j < indices.size(); ++j) {
                                      if (j + HASH_MAP_PREFETCH_DIST < indices.size()) {
                                          uint32_t prefetch_row =
                                                  indices[j + HASH_MAP_PREFETCH_DIST];
                                          bucket_ht.template prefetch<false>(
                                                  agg_method.keys[prefetch_row],
                                                  agg_method.hash_values[prefetch_row]);
                                      }
                                      uint32_t row = indices[j];
                                      auto* mapped = state.lazy_emplace_key(
                                              bucket_ht, row, agg_method.keys[row],
                                              agg_method.hash_values[row], creator,
                                              creator_for_null_key);
                                      on_mapped(row, *mapped);
                                  }
                              }
                          }

                          COUNTER_UPDATE(_hash_table_input_counter, num_rows - _block_misses);
                      }},
            _bucket_agg_data[0]->method_variant);
}

size_t BucketedAggSinkLocalState::_get_hash_table_size() const {
    size_t total = 0;
    for (int b = 0; b < _num_buckets; ++b) {
        total += std::visit(Overload {[&](std::monostate& arg) -> size_t { return 0; },
                                      [&](auto& agg_method) -> size_t {
                                          return agg_method.hash_table->size();
                                      }},
                            _bucket_agg_data[b]->method_variant);
    }
    return total;
}

Status BucketedAggSinkLocalState::_init_hash_method(const VExprContextSPtrs& probe_exprs) {
    // Initialize all bucket hash tables with the same hash key type.
    auto data_types = get_data_types(probe_exprs);
    for (int b = 0; b < _num_buckets; ++b) {
        RETURN_IF_ERROR(init_hash_method<BucketedAggDataVariants>(_bucket_agg_data[b], data_types,
                                                                  true /* is_first_phase */));
    }
    return Status::OK();
}

void BucketedAggSinkLocalState::_update_memusage() {
    int64_t hash_table_memory_usage = 0;
    for (int b = 0; b < _num_buckets; ++b) {
        std::visit(Overload {[&](std::monostate& arg) -> void {},
                             [&](auto& agg_method) -> void {
                                 hash_table_memory_usage +=
                                         agg_method.hash_table->get_buffer_size_in_bytes();
                             }},
                   _bucket_agg_data[b]->method_variant);
    }
    int64_t arena_memory_usage = _arena->size();

    // Stop adding local keys on the next block if wide states hit the per-sink
    // guard before the key cap. Staged columns stay in the query memory tracker.
    constexpr int64_t local_table_budget = 512LL << 20;
    if (!_freeze.empty() && !_budget_reached &&
        hash_table_memory_usage + arena_memory_usage >= local_table_budget) {
        _budget_reached = true;
        COUNTER_SET(ADD_COUNTER(custom_profile(), "AdaptiveBudgetReached", TUnit::UNIT),
                    int64_t {1});
    }
    COUNTER_SET(_hash_table_memory_usage, hash_table_memory_usage);
    COUNTER_SET(_memory_usage_arena, arena_memory_usage);
    COUNTER_SET(_memory_used_counter,
                hash_table_memory_usage + arena_memory_usage + _buffered_bytes);
}

size_t BucketedAggSinkLocalState::get_reserve_mem_size(RuntimeState* state, bool eos) const {
    // Sum the growth estimates for all active buckets. Allow twice the average
    // batch contribution per bucket, capped at the full batch for a single bucket.
    size_t size_to_reserve = 0;
    for (int b = 0; b < _num_buckets; ++b) {
        size_to_reserve += std::visit(
                Overload {[&](std::monostate& arg) -> size_t { return 0; },
                          [&](auto& agg_method) -> size_t {
                              auto per_bucket_rows = std::max<size_t>(
                                      1, state->batch_size() / std::max(1, _num_buckets / 2));
                              return agg_method.hash_table->estimate_memory(per_bucket_rows);
                          }},
                _bucket_agg_data[b]->method_variant);
    }
    size_to_reserve += _memory_usage_last_executing;
    return size_to_reserve;
}

Status BucketedAggSinkLocalState::close(RuntimeState* state, Status exec_status) {
    SCOPED_TIMER(Base::exec_time_counter());
    SCOPED_TIMER(Base::_close_timer);
    if (Base::_closed) {
        return Status::OK();
    }
    PODArray<AggregateDataPtr> tmp_places;
    _places.swap(tmp_places);
    return Base::close(state, exec_status);
}

bool BucketedAggSinkLocalState::is_blockable() const {
    return Base::_parent->template cast<BucketedAggSinkOperatorX>().has_blockable_aggregate();
}

// ============ BucketedAggSinkOperatorX ============

BucketedAggSinkOperatorX::BucketedAggSinkOperatorX(ObjectPool* pool, int operator_id, int dest_id,
                                                   const TPlanNode& tnode,
                                                   const DescriptorTbl& descs)
        : DataSinkOperatorX<BucketedAggSinkLocalState>(operator_id, tnode, dest_id),
          _enable_adaptive(tnode.bucketed_agg_node.__isset.enable_adaptive &&
                           tnode.bucketed_agg_node.enable_adaptive),
          _freeze_threshold(tnode.bucketed_agg_node.__isset.freeze_threshold
                                    ? tnode.bucketed_agg_node.freeze_threshold
                                    : 0),
          _tuple_id(tnode.bucketed_agg_node.tuple_id),
          _pool(pool) {}

bool BucketedAggSinkOperatorX::has_blockable_aggregate() const {
    return std::any_of(_aggregate_evaluators.begin(), _aggregate_evaluators.end(),
                       [](const AggFnEvaluator* evaluator) { return evaluator->is_blockable(); });
}

Status BucketedAggSinkOperatorX::init(const TPlanNode& tnode, RuntimeState* state) {
    RETURN_IF_ERROR(DataSinkOperatorX<BucketedAggSinkLocalState>::init(tnode, state));

    if (tnode.bucketed_agg_node.__isset.num_buckets) {
        _num_buckets = tnode.bucketed_agg_node.num_buckets;
    }

    RETURN_IF_ERROR(
            VExpr::create_expr_trees(tnode.bucketed_agg_node.grouping_exprs, _probe_expr_ctxs));

    _aggregate_evaluators.reserve(tnode.bucketed_agg_node.aggregate_functions.size());
    TSortInfo dummy;
    for (int i = 0; i < tnode.bucketed_agg_node.aggregate_functions.size(); ++i) {
        AggFnEvaluator* evaluator = nullptr;
        RETURN_IF_ERROR(AggFnEvaluator::create(
                _pool, tnode.bucketed_agg_node.aggregate_functions[i], dummy,
                tnode.bucketed_agg_node.grouping_exprs.empty(), false, &evaluator));
        _aggregate_evaluators.push_back(evaluator);
    }

    return Status::OK();
}

Status BucketedAggSinkOperatorX::prepare(RuntimeState* state) {
    RETURN_IF_ERROR(DataSinkOperatorX<BucketedAggSinkLocalState>::prepare(state));

    _intermediate_tuple_desc = state->desc_tbl().get_tuple_descriptor(_tuple_id);
    _output_tuple_desc = _intermediate_tuple_desc;

    RETURN_IF_ERROR(VExpr::prepare(_probe_expr_ctxs, state,
                                   DataSinkOperatorX<BucketedAggSinkLocalState>::_child
                                           ->operator_row_desc_after_projection()));
    RETURN_IF_ERROR(VExpr::open(_probe_expr_ctxs, state));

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
                DataSinkOperatorX<BucketedAggSinkLocalState>::_child
                        ->operator_row_desc_after_projection(),
                intermediate_slot_desc, output_slot_desc));
        _aggregate_evaluators[i]->set_version(state->be_exec_version());
    }

    for (auto& evaluator : _aggregate_evaluators) {
        RETURN_IF_ERROR(evaluator->open(state));
    }

    // Compute aggregate state layout.
    _offsets_of_aggregate_states.resize(_aggregate_evaluators.size());
    for (size_t i = 0; i < _aggregate_evaluators.size(); ++i) {
        _offsets_of_aggregate_states[i] = _total_size_of_aggregate_states;
        const auto* agg_function = _aggregate_evaluators[i];
        _align_aggregate_states = std::max(_align_aggregate_states, agg_function->align_of_data());
        _total_size_of_aggregate_states += agg_function->size_of_data();
        if (i + 1 < _aggregate_evaluators.size()) {
            size_t alignment_of_next_state = _aggregate_evaluators[i + 1]->align_of_data();
            if ((alignment_of_next_state & (alignment_of_next_state - 1)) != 0) {
                return Status::RuntimeError("Logical error: align_of_data is not 2^N");
            }
            _total_size_of_aggregate_states =
                    (_total_size_of_aggregate_states + alignment_of_next_state - 1) /
                    alignment_of_next_state * alignment_of_next_state;
        }
    }

    return Status::OK();
}

Status BucketedAggSinkOperatorX::sink_impl(RuntimeState* state, Block* in_block, bool eos) {
    auto& local_state = get_local_state(state);
    SCOPED_TIMER(local_state.exec_time_counter());
    COUNTER_UPDATE(local_state.rows_input_counter(), (int64_t)in_block->rows());
    local_state._shared_state->input_num_rows += in_block->rows();

    if (in_block->rows() > 0) {
        RETURN_IF_ERROR(local_state._execute_with_serialized_key(in_block));
        local_state._update_memusage();
        if (!local_state._policy.deferring()) {
            const size_t groups = local_state._get_hash_table_size();
            COUNTER_SET(local_state._hash_table_size_counter, static_cast<int64_t>(groups));
            // Decide once per sink at a block boundary. Sample states stay in the
            // ordinary merge path, including any keys repeated after the switch.
            local_state._policy.observe(in_block->rows(), groups);
        }
    }

    if (eos) {
        if (_compact_replay) {
            const auto cutoff = _compact_replay->finish(local_state._instance_idx);
            COUNTER_SET(
                    ADD_COUNTER(local_state.custom_profile(), "CompactReplayCutoff", TUnit::UNIT),
                    static_cast<int64_t>(cutoff));
        }
        // Mark this sink instance as finished and try to become the merge target.
        // The first sink to finish becomes the merge target — its bucket hash tables
        // are the destination for all other sinks' data during source-side merge.
        auto* ss = local_state._shared_state;
        int expected = -1;
        ss->merge_target_instance.compare_exchange_strong(expected, local_state._instance_idx);
        // Mark this instance's data as safe to read by source.
        ss->sink_finished[local_state._instance_idx].store(true, std::memory_order_release);
        // Increment finished count, bump state generation, and unblock all source instances.
        // Every sink completion triggers source wakeup so sources can merge
        // newly-available data immediately, rather than waiting for all sinks.
        ss->num_sinks_finished.fetch_add(1, std::memory_order_release);
        ss->state_generation.fetch_add(1, std::memory_order_release);
        for (int i = 0; i < static_cast<int>(ss->source_deps.size()); i++) {
            local_state._dependency->set_ready_to_read(i);
        }
    }
    return Status::OK();
}

size_t BucketedAggSinkOperatorX::get_reserve_mem_size(RuntimeState* state, bool eos) {
    auto& local_state = get_local_state(state);
    return local_state.get_reserve_mem_size(state, eos);
}

} // namespace doris
