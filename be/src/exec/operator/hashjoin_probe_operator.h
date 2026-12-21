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

#include "common/be_mock_util.h"
#include "common/status.h"
#include "exec/operator/join/process_hash_table_probe.h"
#include "exec/operator/join_probe_operator.h"
#include "exec/operator/operator.h"

namespace doris {
class RuntimeState;

class HashJoinProbeLocalState;

using HashTableCtxVariants =
        std::variant<std::monostate, ProcessHashTableProbe<TJoinOp::INNER_JOIN>,
                     ProcessHashTableProbe<TJoinOp::LEFT_SEMI_JOIN>,
                     ProcessHashTableProbe<TJoinOp::LEFT_ANTI_JOIN>,
                     ProcessHashTableProbe<TJoinOp::LEFT_OUTER_JOIN>,
                     ProcessHashTableProbe<TJoinOp::FULL_OUTER_JOIN>,
                     ProcessHashTableProbe<TJoinOp::RIGHT_OUTER_JOIN>,
                     ProcessHashTableProbe<TJoinOp::RIGHT_SEMI_JOIN>,
                     ProcessHashTableProbe<TJoinOp::RIGHT_ANTI_JOIN>,
                     ProcessHashTableProbe<TJoinOp::NULL_AWARE_LEFT_ANTI_JOIN>,
                     ProcessHashTableProbe<TJoinOp::NULL_AWARE_LEFT_SEMI_JOIN>,
                     ProcessHashTableProbe<TJoinOp::ASOF_LEFT_INNER_JOIN>,
                     ProcessHashTableProbe<TJoinOp::ASOF_LEFT_OUTER_JOIN>>;

class HashJoinProbeOperatorX;
class HashJoinProbeLocalState MOCK_REMOVE(final)
        : public JoinProbeLocalState<HashJoinSharedState, HashJoinProbeLocalState> {
public:
    using Parent = HashJoinProbeOperatorX;
    ENABLE_FACTORY_CREATOR(HashJoinProbeLocalState);
    HashJoinProbeLocalState(RuntimeState* state, OperatorXBase* parent);
    ~HashJoinProbeLocalState() override = default;

    Status init(RuntimeState* state, LocalStateInfo& info) override;
    Status open(RuntimeState* state) override;
    Status close(RuntimeState* state) override;

    void register_probe_rf_dependencies(const std::vector<DependencySPtr>& filters) override {
        auto& channels = _shared_state->probe_rf_dependencies;
        auto& dependencies = channels[channels.size() == 1 ? 0 : _task_idx];
        dependencies.assign(filters.begin(), filters.end());
    }

    void prepare_for_next();
    Status filter_data_and_build_output(RuntimeState* state, Block* output_block, bool* eos,
                                        Block* temp_block, bool check_rows_count = true);

    bool has_null_in_build_side() { return _shared_state->_has_null_in_build_side; }
    const std::shared_ptr<Block>& build_block() const { return _shared_state->build_block; }
    bool empty_right_table_shortcut() const {
        return _shared_state->empty_right_table_need_probe_dispose;
    }
    std::string debug_string(int indentation_level) const override;

private:
    void _prepare_probe_block();
    bool _need_probe_null_map(Block& block, const std::vector<int>& res_col_ids);
    std::vector<uint16_t> _convert_block_to_null(Block& block);
    Status _extract_join_column(Block& block, const std::vector<int>& res_col_ids);
    friend class HashJoinProbeOperatorX;
    template <TJoinOp::type JoinOpType>
    friend struct ProcessHashTableProbe;

    // one probe row may match multiple build rows. and we need output whenever we filled a block.
    // so we use _probe_index to record the current probe row index for multi times do probe for one probe block.
    int _probe_index = -1;
    uint32_t _build_index = 0;
    bool _ready_probe = false;
    bool _probe_eos = false;
    int _last_probe_match;
    // For mark join, last probe index of null mark
    int _last_probe_null_mark;

    Block _probe_block;
    ColumnRawPtrs _probe_columns;
    // other expr
    VExprContextSPtrs _other_join_conjuncts;

    VExprContextSPtrs _mark_join_conjuncts;

    std::vector<ColumnPtr> _key_columns_holder;

    // probe expr
    VExprContextSPtrs _probe_expr_ctxs;
    std::vector<uint16_t> _probe_column_disguise_null;
    std::vector<uint16_t> _probe_column_convert_to_null;

    bool _need_null_map_for_probe = false;
    bool _has_set_need_null_map_for_probe = false;
    ColumnUInt8::MutablePtr _null_map_column;
    std::unique_ptr<HashTableCtxVariants> _process_hashtable_ctx_variants =
            std::make_unique<HashTableCtxVariants>();

    int _task_idx;

    RuntimeProfile::Counter* _probe_expr_call_timer = nullptr;
    RuntimeProfile::Counter* _probe_side_output_timer = nullptr;
    RuntimeProfile::HighWaterMarkCounter* _probe_arena_memory_usage = nullptr;
    RuntimeProfile::Counter* _search_hashtable_timer = nullptr;
    RuntimeProfile::Counter* _init_probe_side_timer = nullptr;
    RuntimeProfile::Counter* _build_side_output_timer = nullptr;
    RuntimeProfile::Counter* _non_equal_join_conjuncts_timer = nullptr;

    // ASOF probe counters
    RuntimeProfile::Counter* _asof_probe_expr_timer = nullptr;
    RuntimeProfile::Counter* _asof_probe_hash_chain_timer = nullptr;
    RuntimeProfile::Counter* _asof_probe_search_timer = nullptr;
};

class HashJoinProbeOperatorX MOCK_REMOVE(final)
        : public JoinProbeOperatorX<HashJoinProbeLocalState> {
public:
    HashJoinProbeOperatorX(ObjectPool* pool, const TPlanNode& tnode, int operator_id,
                           const DescriptorTbl& descs);
    Status init(const TPlanNode& tnode, RuntimeState* state) override;
    Status prepare(RuntimeState* state) override;

    Status push(RuntimeState* state, Block* input_block, bool eos) const override;
    Status pull(doris::RuntimeState* state, Block* output_block, bool* eos) const override;

    bool need_more_input_data(RuntimeState* state) const override;
    DataDistribution required_data_distribution(RuntimeState* state) const override {
        if (_join_op == TJoinOp::NULL_AWARE_LEFT_ANTI_JOIN) {
            return {TLocalPartitionType::NOOP};
        } else if (_is_broadcast_join) {
            if (state->enable_broadcast_join_force_passthrough()) {
                return DataDistribution(TLocalPartitionType::PASSTHROUGH);
            } else {
                return _child && _child->is_serial_operator()
                               ? DataDistribution(TLocalPartitionType::PASSTHROUGH)
                               : DataDistribution(TLocalPartitionType::NOOP);
            }
        }

        return (_join_distribution == TJoinDistributionType::BUCKET_SHUFFLE ||
                                _join_distribution == TJoinDistributionType::COLOCATE
                        ? DataDistribution(TLocalPartitionType::BUCKET_HASH_SHUFFLE,
                                           _partition_exprs)
                        : DataDistribution(TLocalPartitionType::GLOBAL_EXECUTION_HASH_SHUFFLE,
                                           _partition_exprs));
    }
    bool is_broadcast_join() const { return _is_broadcast_join; }

    bool is_hash_join_probe() const override { return true; }

    bool is_shuffled_operator() const override {
        return _join_distribution == TJoinDistributionType::PARTITIONED ||
               _join_distribution == TJoinDistributionType::BUCKET_SHUFFLE ||
               _join_distribution == TJoinDistributionType::COLOCATE;
    }
    bool is_colocated_operator() const override {
        return _join_distribution == TJoinDistributionType::BUCKET_SHUFFLE ||
               _join_distribution == TJoinDistributionType::COLOCATE;
    }
    bool followed_by_shuffled_operator() const override {
        return (is_shuffled_operator() && !is_colocated_operator()) ||
               _followed_by_shuffled_operator;
    }

    bool can_do_lazy_materialized() const { return _have_other_join_conjunct || _is_mark_join; }

    bool is_lazy_materialized_column(int column_id) const {
        return can_do_lazy_materialized() &&
               !_should_not_lazy_materialized_column_ids.contains(column_id);
    }

private:
    Status _do_evaluate(Block& block, VExprContextSPtrs& exprs,
                        RuntimeProfile::Counter& expr_call_timer,
                        std::vector<int>& res_col_ids) const;
    friend class HashJoinProbeLocalState;
    template <TJoinOp::type JoinOpType>
    friend struct ProcessHashTableProbe;

    const TJoinDistributionType::type _join_distribution;

    const bool _is_broadcast_join;
    // other expr
    VExprContextSPtrs _other_join_conjuncts;

    VExprContextSPtrs _mark_join_conjuncts;
    // mark the build hash table whether it needs to store null value
    std::vector<bool> _serialize_null_into_key;

    // probe expr
    VExprContextSPtrs _probe_expr_ctxs;

    // ASOF JOIN: probe-side expression extracted from MATCH_CONDITION's left child
    // Prepared against probe child's row_desc directly
    VExprContextSPtr _asof_probe_expr;

    DataTypes _right_table_data_types;
    DataTypes _left_table_data_types;
    std::vector<SlotId> _hash_output_slot_ids;
    std::vector<bool> _left_output_slot_flags;
    std::vector<bool> _right_output_slot_flags;
    std::set<int> _should_not_lazy_materialized_column_ids;
    std::vector<std::string> _right_table_column_names;
    std::vector<TExpr> _partition_exprs;

    // Index of column(slot) from right table in the join row descriptor.
    size_t _right_col_idx;
};

/// Instantiated once in operator.cpp / join_probe_operator.cpp; suppresses per-TU
/// implicit instantiation.
extern template class StatefulOperatorX<HashJoinProbeLocalState>;
extern template class JoinProbeLocalState<HashJoinSharedState, HashJoinProbeLocalState>;
extern template class JoinProbeOperatorX<HashJoinProbeLocalState>;

} // namespace doris
