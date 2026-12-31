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

#include <stdint.h>

#include "exec/common/agg_utils.h"
#include "exec/operator/adaptive_bucket_policy.h"
#include "exec/operator/operator.h"
#include "runtime/exec_env.h"
#include "runtime/runtime_profile.h"

namespace doris {

class CompactCountReplay;
class BucketedAggSinkOperatorX;

/// Sink-side local state for bucketed hash aggregation.
/// Each pipeline instance builds a configurable number of per-bucket hash tables.
/// No locking: each instance writes to per_instance_data[_instance_idx].
class BucketedAggSinkLocalState : public PipelineXSinkLocalState<BucketedAggSharedState> {
public:
    ENABLE_FACTORY_CREATOR(BucketedAggSinkLocalState);
    using Base = PipelineXSinkLocalState<BucketedAggSharedState>;
    BucketedAggSinkLocalState(DataSinkOperatorXBase* parent, RuntimeState* state);
    ~BucketedAggSinkLocalState() override = default;

    Status init(RuntimeState* state, LocalSinkStateInfo& info) override;
    Status open(RuntimeState* state) override;
    Status close(RuntimeState* state, Status exec_status) override;

    size_t get_reserve_mem_size(RuntimeState* state, bool eos) const;

    bool is_blockable() const override;

private:
    friend class BucketedAggSinkOperatorX;

    bool _can_defer() const;
    bool _supports_integer_runs() const;
    bool _try_integer_runs(const ColumnRawPtrs& keys, uint32_t rows, std::vector<uint32_t>& starts);
    Status _aggregate_integer_runs(Block* block, ColumnRawPtrs& key_columns,
                                   const std::vector<uint32_t>& starts);
    Status _defer_rows(Block* block, ColumnRawPtrs& keys, uint32_t rows);
    Status _append_deferred(Block* block, ColumnRawPtrs& keys, uint32_t rows);
    Status _execute_with_serialized_key(Block* block);
    template <typename Method, typename Creator, typename NullCreator>
    void _probe_in_input_order(uint32_t num_rows, Method& agg_method, typename Method::State& state,
                               Creator& creator, NullCreator& creator_for_null_key,
                               AggregateDataPtr* places, const uint32_t* starts);
    void _emplace_into_hash_table(AggregateDataPtr* places, ColumnRawPtrs& key_columns,
                                  uint32_t num_rows, const uint32_t* starts = nullptr);
    Status _create_agg_status(AggregateDataPtr data);
    Status _destroy_agg_status(AggregateDataPtr data);
    Status _init_hash_method(const VExprContextSPtrs& probe_exprs);
    size_t _get_hash_table_size() const;
    void _update_memusage();

    int _instance_idx = 0;
    int _num_buckets = 0;
    /// Pointers into shared_state->per_instance_data[_instance_idx].
    std::vector<BucketedAggDataVariants*> _bucket_agg_data;
    Arena* _arena = nullptr;

    /// Per-instance clones of probe expression contexts. Required because
    /// VExprContext::execute() mutates _last_result_column_id and FunctionContext
    /// internal state, causing data races when multiple sink instances share the
    /// same VExprContext and call execute() concurrently.
    VExprContextSPtrs _probe_expr_ctxs;

    /// Per-instance clones of aggregate evaluators. Required because
    /// AggFnEvaluator::_calc_argument_columns() mutates internal state
    /// (_agg_columns), which causes data races when multiple sink instances
    /// share the same evaluator and call execute_batch_add() concurrently.
    std::vector<AggFnEvaluator*> _aggregate_evaluators;

    PODArray<AggregateDataPtr> _places;

    AdaptiveBucketPolicy _policy;
    std::vector<BucketFreezePolicy> _freeze;
    uint32_t _block_misses = 0;
    bool _budget_reached = false;
    bool _integer_runs_eligible = false;
    IntegerRunSamplingPolicy _run_sampling;
    RuntimeProfile::Counter* _frozen_buckets = nullptr;
    RuntimeProfile::Counter* _bypassed_buckets = nullptr;
    RuntimeProfile::Counter* _probe_hits = nullptr;
    RuntimeProfile::Counter* _probe_rows = nullptr;
    RuntimeProfile::Counter* _staged_records = nullptr;
    int64_t _buffered_bytes = 0;
    RuntimeProfile::Counter* _deferred_rows = nullptr;
    RuntimeProfile::Counter* _deferred_bytes = nullptr;
    RuntimeProfile::Counter* _defer_timer = nullptr;

    /// Pre-grouped row indices by bucket, reused across blocks.
    /// _bucket_row_indices[b] holds row indices that map to bucket b.
    DorisVector<uint32_t> _bucket_row_indices[BUCKETED_AGG_NUM_BUCKETS];

    RuntimeProfile::Counter* _hash_table_compute_timer = nullptr;
    RuntimeProfile::Counter* _hash_table_emplace_timer = nullptr;
    RuntimeProfile::Counter* _partition_timer = nullptr;
    RuntimeProfile::Counter* _hash_table_input_counter = nullptr;
    RuntimeProfile::Counter* _build_timer = nullptr;
    RuntimeProfile::Counter* _expr_timer = nullptr;
    RuntimeProfile::Counter* _hash_table_memory_usage = nullptr;
    RuntimeProfile::Counter* _hash_table_size_counter = nullptr;
    RuntimeProfile::Counter* _memory_usage_arena = nullptr;

    /// Peak memory consumed during the last _execute_with_serialized_key call.
    /// Used by get_reserve_mem_size() so the pipeline scheduler can apply
    /// back-pressure before OOM.
    int64_t _memory_usage_last_executing = 0;
};

/// Bucketed hash aggregation sink operator.
/// Fuses local + global aggregation for single-BE deployments.
/// Each pipeline instance builds per-bucket hash tables from raw input.
/// The source operator then merges across instances per-bucket (second-phase agg).
class BucketedAggSinkOperatorX final : public DataSinkOperatorX<BucketedAggSinkLocalState> {
public:
    BucketedAggSinkOperatorX(ObjectPool* pool, int operator_id, int dest_id, const TPlanNode& tnode,
                             const DescriptorTbl& descs);
    ~BucketedAggSinkOperatorX() override = default;

    Status init(const TDataSink& tsink) override {
        return Status::InternalError("{} should not init with TDataSink",
                                     DataSinkOperatorX<BucketedAggSinkLocalState>::_name);
    }

    Status init(const TPlanNode& tnode, RuntimeState* state) override;
    Status prepare(RuntimeState* state) override;
    Status sink_impl(RuntimeState* state, Block* in_block, bool eos) override;

    // No local exchange needed — each instance builds its own hash tables independently.
    DataDistribution required_data_distribution(RuntimeState* state) const override {
        return DataDistribution(TLocalPartitionType::NOOP);
    }

    size_t get_reserve_mem_size(RuntimeState* state, bool eos) override;

    // Whether an aggregate function (or one of its arguments) may block, e.g. AI_AGG sends a
    // synchronous HTTP request. Both the sink (update) and the source (merge / finalize) run
    // these functions, so both tasks must go to the blocking scheduler.
    // Only valid after prepare(). Reads the operator's own evaluators, which never change
    // after prepare(), so it is safe to call before the local states are opened.
    bool has_blockable_aggregate() const;

    void set_compact_topk(uint32_t k) { _compact_topk = k; }
    CompactCountReplay* compact_replay() const { return _compact_replay.get(); }

    using DataSinkOperatorX<BucketedAggSinkLocalState>::node_id;
    using DataSinkOperatorX<BucketedAggSinkLocalState>::operator_id;
    using DataSinkOperatorX<BucketedAggSinkLocalState>::get_local_state;

private:
    friend class BucketedAggSinkLocalState;

    // Missing Thrift field preserves the behavior of an older FE. Zero selects auto.
    int _num_buckets = BUCKETED_AGG_NUM_BUCKETS;
    uint32_t _compact_topk = 0;
    std::shared_ptr<CompactCountReplay> _compact_replay;
    const bool _enable_adaptive;
    const int _freeze_threshold;
    std::vector<AggFnEvaluator*> _aggregate_evaluators;

    // Bucketed agg is one-phase: intermediate and output tuples are identical.
    TupleId _tuple_id;
    TupleDescriptor* _intermediate_tuple_desc = nullptr;
    TupleDescriptor* _output_tuple_desc = nullptr;

    size_t _align_aggregate_states = 1;
    Sizes _offsets_of_aggregate_states;
    size_t _total_size_of_aggregate_states = 0;

    VExprContextSPtrs _probe_expr_ctxs;
    ObjectPool* _pool = nullptr;
    std::vector<size_t> _make_nullable_keys;
};

} // namespace doris
