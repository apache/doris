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

#include "exec/pipeline/shared_state.h"

#include <algorithm>
#include <memory>
#include <mutex>
#include <type_traits>
#include <variant>

#include "common/logging.h"
#include "exec/common/agg_utils.h"
#include "exec/common/aggregate_groups.h"
#include "exec/common/grouping_keys.h"
#include "exec/common/hash_table/hash_map_util.h"
#include "exec/common/join_utils.h"
#include "exec/common/set_utils.h"
#include "exec/common/template_helpers.hpp"
#include "exec/exchange/local_exchanger.h"
#include "exec/operator/multi_cast_data_streamer.h"
#include "exec/spill/spill_file_manager.h"
#include "exprs/vectorized_agg_fn.h"
#include "exprs/vexpr_context.h"
#include "exprs/vslot_ref.h"
#include "runtime/exec_env.h"
#include "util/debug_points.h"

namespace doris {

Dependency* BasicSharedState::create_source_dependency(int operator_id, int node_id,
                                                       const std::string& name) {
    source_deps.push_back(std::make_shared<Dependency>(operator_id, node_id, name + "_DEPENDENCY"));
    return source_deps.back().get();
}

void BasicSharedState::create_source_dependencies(int num_sources, int operator_id, int node_id,
                                                  const std::string& name) {
    source_deps.resize(num_sources, nullptr);
    for (auto& source_dep : source_deps) {
        source_dep = std::make_shared<Dependency>(operator_id, node_id, name + "_DEPENDENCY");
    }
}

Dependency* BasicSharedState::create_sink_dependency(int dest_id, int node_id,
                                                     const std::string& name) {
    sink_deps.push_back(std::make_shared<Dependency>(dest_id, node_id, name + "_DEPENDENCY", true));
    return sink_deps.back().get();
}

void LocalExchangeSharedState::sub_running_sink_operators() {
    std::unique_lock<std::mutex> lc(le_lock);
    if (exchanger->_running_sink_operators.fetch_sub(1) == 1) {
        _set_always_ready();
    }
}

void LocalExchangeSharedState::sub_running_source_operators() {
    std::unique_lock<std::mutex> lc(le_lock);
    if (exchanger->_running_source_operators.fetch_sub(1) == 1) {
        _set_always_ready();
        exchanger->finalize();
    }
}

LocalExchangeSharedState::LocalExchangeSharedState(int num_instances) {
    source_deps.resize(num_instances, nullptr);
    mem_counters.resize(num_instances, nullptr);
}

AggSharedState::AggSharedState() {
    agg_data = std::make_unique<AggregatedDataVariants>();
}

AggSharedState::~AggSharedState() {
    if (agg_data_created_without_key) {
        destroy_aggregate_states(agg_data->without_key, aggregate_evaluators,
                                 offsets_of_aggregate_states);
    } else if (!probe_expr_ctxs.empty() && !use_simple_count) {
        destroy_groups(*agg_data, aggregate_evaluators, offsets_of_aggregate_states);
    }
}

BucketedAggSharedState::PerInstanceData::PerInstanceData(int num_buckets)
        : arena(std::make_unique<Arena>()) {
    bucket_agg_data.resize(num_buckets);
    for (auto& p : bucket_agg_data) {
        p = std::make_unique<BucketedAggDataVariants>();
    }
}

BucketedAggSharedState::~BucketedAggSharedState() {
    if (!use_simple_count) {
        for (auto& inst : per_instance_data) {
            for (auto& data : inst.bucket_agg_data) {
                destroy_groups(*data, aggregate_evaluators, offsets_of_aggregate_states);
            }
        }
    }
}

Status BucketedAggSharedState::init_instances(int num_instances,
                                              const std::function<Status()>& metadata_init,
                                              int requested_num_buckets) {
    std::call_once(_init_once, [&]() {
        // Mask-based routing requires a power of two, and the merge state has 256 slots.
        if (requested_num_buckets < 0 || requested_num_buckets > BUCKETED_AGG_NUM_BUCKETS ||
            (requested_num_buckets & (requested_num_buckets - 1)) != 0) {
            _init_status = Status::InvalidArgument(
                    "Bucketed aggregation bucket count must be 0 or a power of two in [1, {}], got "
                    "{}",
                    BUCKETED_AGG_NUM_BUCKETS, requested_num_buckets);
            return;
        }
        // One sink can feed several sources. Keep multiple buckets in that case,
        // otherwise one source holds the only bucket lock across every output batch.
        num_buckets = requested_num_buckets;
        if (num_buckets == 0) {
            num_buckets =
                    num_instances == 1 && source_deps.size() == 1 ? 1 : BUCKETED_AGG_NUM_BUCKETS;
        }
        num_sink_instances = num_instances;
        per_instance_data.reserve(num_instances);
        for (int i = 0; i < num_instances; ++i) {
            per_instance_data.emplace_back(num_buckets);
        }
        sink_finished = std::make_unique<std::atomic<bool>[]>(per_instance_data.size());
        for (int i = 0; i < num_instances; ++i) {
            sink_finished[i].store(false, std::memory_order_relaxed);
        }
        for (int b = 0; b < num_buckets; ++b) {
            bucket_states[b].merged_instances.resize(num_instances, false);
        }
        source_merge_arenas.resize(source_deps.size());
        for (auto& arena : source_merge_arenas) {
            arena = std::make_unique<Arena>();
        }
        _init_status = metadata_init();
    });
    return _init_status;
}

HashJoinSharedState::HashJoinSharedState() {
    hash_table_variant_vector.push_back(std::make_shared<JoinDataVariants>());
}

HashJoinSharedState::HashJoinSharedState(int num_instances) {
    source_deps.resize(num_instances, nullptr);
    hash_table_variant_vector.resize(num_instances, nullptr);
    for (int i = 0; i < num_instances; i++) {
        hash_table_variant_vector[i] = std::make_shared<JoinDataVariants>();
    }
}

SetSharedState::SetSharedState() : hash_table_variants(std::make_unique<SetDataVariants>()) {}

SetSharedState::~SetSharedState() = default;

Status AggSharedState::reset_hash_table() {
    if (!use_simple_count) {
        destroy_groups(*agg_data, aggregate_evaluators, offsets_of_aggregate_states);
    }
    return std::visit(
            Overload {
                    [&](std::monostate& arg) -> Status {
                        return Status::InternalError("Uninited hash table");
                    },
                    [&](auto& context) {
                        auto& hash_table = context.table();
                        using HashTableType = std::decay_t<decltype(hash_table)>;

                        context.reset_batch();

                        if (!use_simple_count) {
                            DBUG_EXECUTE_IF("AggSharedState.reset_hash_table.after_destroy",
                                            DBUG_RUN_CALLBACK());

                            aggregate_data_container.reset(new AggregateDataContainer(
                                    sizeof(typename HashTableType::key_type),
                                    ((total_size_of_aggregate_states + align_aggregate_states - 1) /
                                     align_aggregate_states) *
                                            align_aggregate_states));
                        }
                        context.replace_table(std::make_shared<HashTableType>());
                        return Status::OK();
                    }},
            agg_data->context);
}

void PartitionedAggSharedState::close() {
    bool false_close = false;
    if (!is_closed.compare_exchange_strong(false_close, true)) {
        return;
    }

    for (auto& partition : _spill_partitions) {
        if (partition) {
            ExecEnv::GetInstance()->spill_file_mgr()->delete_spill_file(partition);
        }
    }
    _spill_partitions.clear();
}

void SpillSortSharedState::close() {
    // need to use CAS instead of only `if (!is_closed)` statement,
    // to avoid concurrent entry of close() both pass the if statement
    bool false_close = false;
    if (!is_closed.compare_exchange_strong(false_close, true)) {
        return;
    }
    DCHECK(!false_close && is_closed);
    sorted_spill_groups.clear();
}

MultiCastSharedState::MultiCastSharedState(ObjectPool* pool, int cast_sender_count, int node_id)
        : multi_cast_data_streamer(
                  std::make_unique<MultiCastDataStreamer>(pool, cast_sender_count, node_id)) {}

int AggSharedState::get_slot_column_id(const AggFnEvaluator* evaluator) {
    auto ctxs = evaluator->input_exprs_ctxs();
    CHECK(ctxs.size() == 1 && ctxs[0]->root()->is_slot_ref())
            << "input_exprs_ctxs is invalid, input_exprs_ctx[0]="
            << ctxs[0]->root()->debug_string();
    return ((VSlotRef*)ctxs[0]->root().get())->column_id();
}

LocalExchangeSharedState::~LocalExchangeSharedState() {
    // Queued blocks can still update the shared state's memory counters during exchanger teardown.
    exchanger.reset();
}

Status SetSharedState::update_build_not_ignore_null(const VExprContextSPtrs& ctxs) {
    if (ctxs.size() > build_not_ignore_null.size()) {
        return Status::InternalError("build_not_ignore_null not initialized");
    }

    for (int i = 0; i < ctxs.size(); ++i) {
        build_not_ignore_null[i] = build_not_ignore_null[i] || ctxs[i]->root()->is_nullable();
    }

    return Status::OK();
}

size_t SetSharedState::get_hash_table_size() const {
    size_t hash_table_size = 0;
    std::visit(
            [&](auto&& arg) {
                using HashTableCtxType = std::decay_t<decltype(arg)>;
                if constexpr (!std::is_same_v<HashTableCtxType, std::monostate>) {
                    hash_table_size = arg.table().size();
                }
            },
            hash_table_variants->context);
    return hash_table_size;
}

Status SetSharedState::hash_table_init() {
    std::vector<DataTypePtr> data_types;
    for (size_t i = 0; i != child_exprs_lists[0].size(); ++i) {
        auto& ctx = child_exprs_lists[0][i];
        auto data_type = ctx->root()->data_type();
        if (build_not_ignore_null[i]) {
            data_type = make_nullable(data_type);
        }
        data_types.emplace_back(std::move(data_type));
    }
    return init_hash_table_context(hash_table_variants.get(), data_types);
}

} // namespace doris
