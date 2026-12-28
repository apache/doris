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

#include <atomic>

#include "exec/operator/operator.h"
#include "load/group_commit/group_commit_mgr.h"
#include "storage/tablet_info.h"
#include "util/bitmap.h"

namespace doris {
class OlapTableBlockConvertor;
} // namespace doris

namespace doris {

class GroupCommitBlockSinkOperatorX;
class GroupCommitBlockSinkLocalState final : public PipelineXSinkLocalState<BasicSharedState> {
    ENABLE_FACTORY_CREATOR(GroupCommitBlockSinkLocalState);
    using Base = PipelineXSinkLocalState<BasicSharedState>;

public:
    GroupCommitBlockSinkLocalState(DataSinkOperatorXBase* parent, RuntimeState* state)
            : Base(parent, state), _filter_bitmap(1024) {
        _finish_dependency =
                std::make_shared<Dependency>(parent->operator_id(), parent->node_id(),
                                             parent->get_name() + "_FINISH_DEPENDENCY", true);
        _create_plan_dependency = Dependency::create_shared(
                parent->operator_id(), parent->node_id(), "CreateGroupCommitPlanDependency", true);
        _put_block_dependency = Dependency::create_shared(parent->operator_id(), parent->node_id(),
                                                          "GroupCommitPutBlockDependency", true);
    }

    ~GroupCommitBlockSinkLocalState() override;

    Status init(RuntimeState* state, LocalSinkStateInfo& info) override;
    Status open(RuntimeState* state) override;
    Status close(RuntimeState* state, Status exec_status) override;
    Dependency* finishdependency() override { return _finish_dependency.get(); }
    std::vector<Dependency*> dependencies() const override {
        return {_create_plan_dependency.get(), _put_block_dependency.get()};
    }
    std::string debug_string(int indentation_level) const override;

private:
    friend class GroupCommitBlockSinkOperatorX;
    Status _add_block(RuntimeState* state, std::shared_ptr<Block> block);
    Status _add_blocks(RuntimeState* state, bool is_blocks_contain_all_load_data);
    size_t _calculate_estimated_wal_bytes(bool is_blocks_contain_all_load_data);
    void _remove_estimated_wal_bytes();
    Status _finish_load(const UniqueId& load_id);
    Status _initialize_load_queue();

    VExprContextSPtrs _output_vexpr_ctxs;

    std::unique_ptr<OlapTableBlockConvertor> _block_convertor;

    std::shared_ptr<LoadBlockQueue> _load_block_queue = nullptr;
    // used to calculate if meet the max filter ratio
    std::vector<std::shared_ptr<Block>> _blocks;
    bool _is_block_appended = false;
    // True once this load's load_id has already been removed from the queue
    std::atomic<bool> _load_id_removed = false;
    // used for find_partition
    std::unique_ptr<VOlapTablePartitionParam> _vpartition = nullptr;
    // reuse for find_tablet.
    std::vector<VOlapTablePartition*> _partitions;
    bool _has_filtered_rows = false;
    size_t _estimated_wal_bytes = 0;
    TGroupCommitMode::type _group_commit_mode;
    Bitmap _filter_bitmap;
    int64_t _table_id;
    std::shared_ptr<Dependency> _finish_dependency;
    size_t _load_wal_end_offset = 0;
    std::shared_ptr<WalSyncWaiter> _wal_sync_waiter;
    std::shared_ptr<Dependency> _create_plan_dependency = nullptr;
    std::shared_ptr<Dependency> _put_block_dependency = nullptr;

    RuntimeProfile::Counter* _init_load_queue_timer = nullptr;
    RuntimeProfile::Counter* _valid_and_convert_block_timer = nullptr;
    RuntimeProfile::Counter* _find_partition_timer = nullptr;
    RuntimeProfile::Counter* _append_blocks_timer = nullptr;
};

class GroupCommitBlockSinkOperatorX final
        : public DataSinkOperatorX<GroupCommitBlockSinkLocalState> {
    using Base = DataSinkOperatorX<GroupCommitBlockSinkLocalState>;

public:
    GroupCommitBlockSinkOperatorX(int operator_id, const RowDescriptor& row_desc,
                                  const std::vector<TExpr>& t_output_expr)
            : Base(operator_id, 0, 0), _row_desc(row_desc), _t_output_expr(t_output_expr) {}

    ~GroupCommitBlockSinkOperatorX() override = default;

    Status init(const TDataSink& sink) override;

    Status prepare(RuntimeState* state) override;

    Status sink_impl(RuntimeState* state, Block* block, bool eos) override;

private:
    friend class GroupCommitBlockSinkLocalState;

    Status _init_ann_validation();
    Status _validate_ann_vectors(const Block& block) const;

    struct AnnColumn {
        size_t position;
        size_t dimension;
        std::string name;
    };
    std::vector<AnnColumn> _ann_columns;

    const RowDescriptor& _row_desc;
    const std::vector<TExpr>& _t_output_expr;
    VExprContextSPtrs _output_vexpr_ctxs;

    int _tuple_desc_id = -1;
    std::shared_ptr<OlapTableSchemaParam> _schema;

    TupleDescriptor* _output_tuple_desc = nullptr;

    int64_t _db_id;
    int64_t _table_id;
    int64_t _base_schema_version = 0;
    UniqueId _load_id;
    double _max_filter_ratio = 0.0;

    TOlapTablePartitionParam _partition;
    TGroupCommitMode::type _group_commit_mode;
};

} // namespace doris
