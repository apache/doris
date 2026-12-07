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

#include <cstdint>

#include "common/be_mock_util.h"
#include "common/status.h"
#include "core/block/block.h"
#include "exec/operator/hashjoin_build_sink.h"
#include "exec/operator/hashjoin_probe_operator.h"
#include "exec/operator/join_build_sink_operator.h"
#include "exec/operator/operator.h"
#include "exec/partitioner/partitioner.h"
#include "exec/pipeline/dependency.h"
#include "exec/spill/spill_file.h"
#include "exec/spill/spill_file_writer.h"

namespace doris {
class RuntimeState;

class PartitionedHashJoinSinkOperatorX;

class PartitionedHashJoinSinkLocalState
        : public PipelineXSpillSinkLocalState<PartitionedHashJoinSharedState> {
public:
    using Parent = PartitionedHashJoinSinkOperatorX;
    ENABLE_FACTORY_CREATOR(PartitionedHashJoinSinkLocalState);
    ~PartitionedHashJoinSinkLocalState() override = default;
    Status init(RuntimeState* state, LocalSinkStateInfo& info) override;
    Status open(RuntimeState* state) override;
    Status close(RuntimeState* state, Status exec_status) override;
    Status revoke_memory(RuntimeState* state);
    size_t revocable_mem_size(RuntimeState* state) const;
    Status terminate(RuntimeState* state) override;
    [[nodiscard]] size_t get_reserve_mem_size(RuntimeState* state, bool eos);
    void update_memory_usage();
    MOCK_FUNCTION void update_profile_from_inner();

    Dependency* finishdependency() override;

    bool is_blockable() const override;

protected:
    PartitionedHashJoinSinkLocalState(DataSinkOperatorXBase* parent, RuntimeState* state)
            : PipelineXSpillSinkLocalState<PartitionedHashJoinSharedState>(parent, state) {}

    Status _spill_to_disk(uint32_t partition_index);

    Status _partition_block(RuntimeState* state, Block* in_block, size_t begin, size_t end);

    Status _revoke_unpartitioned_block(RuntimeState* state);

    Status _finish_spilling(RuntimeState* state);
    // Flush any remaining partitioned in-memory blocks and close spill streams.
    // Called after revoke operations to guarantee memory is cleared.
    Status _force_flush_partitions(RuntimeState* state);

    /**
     * @brief Spill partitioned build blocks to disk if needed.
     *
     * @param state Runtime state for the operator.
     * @param force_spill If true, spill all non-empty partition blocks regardless of size;
     *                    if false, only spill blocks whose size exceeds the spill buffer threshold.
     *                    Use force_spill at call sites for clarity.
     */
    Status _execute_spill_partitioned_blocks(RuntimeState* state, bool force_spill);

    Status _setup_internal_operator(RuntimeState* state);

    // Whether the inner sink releases its probe in close().
    // See `HashJoinBuildSinkOperatorX::sink_impl`.
    bool _inner_releases_probe_on_close() const;
    // Holds back the probe until close() or until the release timer expires.
    void _hold_probe_until_close(RuntimeState* state);

    friend class PartitionedHashJoinSinkOperatorX;

    bool _child_eos {false};
    // The probe side is released in close(), after the inner sink is closed.
    bool _release_probe_on_close {false};
    // Never read, but keeps the timer alive. See `HashJoinBuildSinkLocalState`.
    std::shared_ptr<RuntimeFilterTimer> _release_probe_timer;

    std::unique_ptr<PartitionerBase> _partitioner;

    std::unique_ptr<RuntimeProfile> _internal_runtime_profile;
    std::shared_ptr<Dependency> _finish_dependency;

    RuntimeProfile::Counter* _partition_shuffle_timer = nullptr;
    RuntimeProfile::Counter* _spill_build_timer = nullptr;
    RuntimeProfile::Counter* _in_mem_rows_counter = nullptr;
    RuntimeProfile::Counter* _memory_usage_reserved = nullptr;

    std::vector<SpillFileWriterSPtr> _build_writers;
};

class PartitionedHashJoinSinkOperatorX
        : public JoinBuildSinkOperatorX<PartitionedHashJoinSinkLocalState> {
public:
    PartitionedHashJoinSinkOperatorX(ObjectPool* pool, int operator_id, int dest_id,
                                     const TPlanNode& tnode, const DescriptorTbl& descs);

    Status init(const TDataSink& tsink) override {
        return Status::InternalError("{} should not init with TDataSink",
                                     PartitionedHashJoinSinkOperatorX::_name);
    }

    Status init(const TPlanNode& tnode, RuntimeState* state) override;

    Status prepare(RuntimeState* state) override;

    Status sink_impl(RuntimeState* state, Block* in_block, bool eos) override;

    bool should_dry_run(RuntimeState* state) override { return false; }

    size_t revocable_mem_size(RuntimeState* state) const override;

    Status revoke_memory(RuntimeState* state) override;

    size_t get_reserve_mem_size(RuntimeState* state, bool eos) override;

    DataDistribution required_data_distribution(RuntimeState* /*state*/) const override {
        if (_join_op == TJoinOp::NULL_AWARE_LEFT_ANTI_JOIN) {
            return {TLocalPartitionType::NOOP};
        }

        return _join_distribution == TJoinDistributionType::BUCKET_SHUFFLE ||
                               _join_distribution == TJoinDistributionType::COLOCATE
                       ? DataDistribution(TLocalPartitionType::BUCKET_HASH_SHUFFLE,
                                          _distribution_partition_exprs)
                       : DataDistribution(TLocalPartitionType::GLOBAL_EXECUTION_HASH_SHUFFLE,
                                          _distribution_partition_exprs);
    }

    void set_inner_operators(const std::shared_ptr<HashJoinBuildSinkOperatorX>& sink_operator,
                             const std::shared_ptr<HashJoinProbeOperatorX>& probe_operator) {
        _inner_sink_operator = sink_operator;
        _inner_probe_operator = probe_operator;
    }

    bool is_colocated_operator() const override {
        return _inner_sink_operator->is_colocated_operator();
    }
    bool is_shuffled_operator() const override {
        return _inner_sink_operator->is_shuffled_operator();
    }
    bool followed_by_shuffled_operator() const override {
        return _inner_sink_operator->followed_by_shuffled_operator();
    }

    void update_operator(const TPlanNode& tnode, bool followed_by_shuffled_operator,
                         bool require_bucket_distribution) override {
        _inner_sink_operator->update_operator(tnode, followed_by_shuffled_operator,
                                              require_bucket_distribution);
    }

private:
    friend class PartitionedHashJoinSinkLocalState;
#ifdef BE_TEST
    friend class PartitionedHashJoinSinkOperatorTest;
#endif

    const TJoinDistributionType::type _join_distribution;

    std::vector<TExpr> _build_exprs;

    std::shared_ptr<HashJoinBuildSinkOperatorX> _inner_sink_operator;
    std::shared_ptr<HashJoinProbeOperatorX> _inner_probe_operator;

    const std::vector<TExpr> _distribution_partition_exprs;
    const TPlanNode _tnode;
    const DescriptorTbl _descriptor_tbl;

    uint32_t _partition_count;
    std::unique_ptr<PartitionerBase> _partitioner;
};

/// Instantiated once in join_build_sink_operator.cpp; suppresses per-TU implicit
/// instantiation.
extern template class JoinBuildSinkOperatorX<PartitionedHashJoinSinkLocalState>;
extern template class JoinBuildSinkLocalState<PartitionedHashJoinSharedState,
                                              PartitionedHashJoinSinkLocalState>;

} // namespace doris
