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

#include <optional>

#include "common/status.h"
#include "core/custom_allocator.h"
#include "exec/operator/operator.h"
#include "exprs/table_function/table_function.h"

namespace doris {
class RuntimeState;
} // namespace doris

namespace doris {

class TableFunctionOperatorX;
class TableFunctionLocalState MOCK_REMOVE(final) : public PipelineXLocalState<> {
public:
    using Parent = TableFunctionOperatorX;
    ENABLE_FACTORY_CREATOR(TableFunctionLocalState);
    TableFunctionLocalState(RuntimeState* state, OperatorXBase* parent);
    ~TableFunctionLocalState() override = default;

    Status init(RuntimeState* state, LocalStateInfo& infos) override;
    Status open(RuntimeState* state) override;
    Status close(RuntimeState* state) override {
        for (auto* fn : _fns) {
            RETURN_IF_ERROR(fn->close());
        }
        RETURN_IF_ERROR(PipelineXLocalState<>::close(state));
        return Status::OK();
    }
    void process_next_child_row();
    Status get_expanded_block(RuntimeState* state, Block* output_block, bool* eos);

private:
    friend class TableFunctionOperatorX;
    friend class StatefulOperatorX<TableFunctionLocalState>;

    MOCK_FUNCTION Status _clone_table_function(RuntimeState* state);

    void _copy_output_slots(std::vector<MutableColumnPtr>& columns,
                            const TableFunctionOperatorX& p);
    bool _roll_table_functions(int last_eos_idx);
    // return:
    //  0: all fns are eos
    // -1: all fns are not eos
    // >0: some of fns are eos
    int _find_last_fn_eos_idx() const;
    bool _is_inner_and_empty();
    bool _can_use_block_fast_path() const;
    void _reset_block_fast_path_state();
    Status _prepare_block_fast_path(RuntimeState* state);
    std::optional<size_t> _contiguous_element_count() const;
    bool _can_share_elements(RuntimeState* state, size_t visible_rows) const;
    void _finish_child_block();
    Status _get_expanded_block_block_fast_path(RuntimeState* state,
                                               std::vector<MutableColumnPtr>& columns);

    Status _get_expanded_block_for_outer_conjuncts(RuntimeState* state, Block* output_block,
                                                   bool* eos);

    std::vector<TableFunction*> _fns;
    VExprContextSPtrs _vfn_ctxs;
    VExprContextSPtrs _expand_conjuncts_ctxs;
    // for table function with outer conjuncts, need to handle those child rows which all expanded rows are filtered out
    bool _need_to_handle_outer_conjuncts = false;
    int64_t _cur_child_offset = -1;
    std::unique_ptr<Block> _child_block;
    int _current_row_insert_times = 0;
    bool _child_eos = false;
    DorisVector<bool> _child_rows_has_output;

    enum class Expansion { UNPREPARED, ROW_WISE, COPY_RANGES, SHARE_ELEMENTS };
    Expansion _expansion = Expansion::UNPREPARED;
    TableFunction::BlockFastPathContext _block_fast_path_ctx;
    int64_t _block_fast_path_row = 0;
    uint64_t _block_fast_path_in_row_offset = 0;

    RuntimeProfile::Counter* _init_function_timer = nullptr;
    RuntimeProfile::Counter* _process_rows_timer = nullptr;
    RuntimeProfile::Counter* _filter_timer = nullptr;
    RuntimeProfile::Counter* _zero_copy_blocks = nullptr;
    RuntimeProfile::Counter* _zero_copy_rows = nullptr;
    RuntimeProfile::Counter* _large_zero_copy_blocks = nullptr;
    RuntimeProfile::Counter* _large_zero_copy_rows = nullptr;
};

class TableFunctionOperatorX MOCK_REMOVE(final)
        : public StatefulOperatorX<TableFunctionLocalState> {
public:
    using Base = StatefulOperatorX<TableFunctionLocalState>;
    TableFunctionOperatorX(ObjectPool* pool, const TPlanNode& tnode, int operator_id,
                           const DescriptorTbl& descs);

#ifdef BE_TEST
    TableFunctionOperatorX() = default;
#endif

    Status init(const TPlanNode& tnode, RuntimeState* state) override;
    Status prepare(doris::RuntimeState* state) override;

    bool need_more_input_data(RuntimeState* state) const override {
        auto& local_state = state->get_local_state(operator_id())->cast<TableFunctionLocalState>();
        return !local_state._child_block->rows() && !local_state._child_eos;
    }

    DataDistribution required_data_distribution(RuntimeState* /*state*/) const override {
        return {TLocalPartitionType::PASSTHROUGH};
    }

    Status push(RuntimeState* state, Block* input_block, bool eos) const override {
        auto& local_state = get_local_state(state);
        if (input_block->rows() == 0) {
            return Status::OK();
        }

        for (auto* fn : local_state._fns) {
            SCOPED_TIMER(local_state._init_function_timer);
            RETURN_IF_ERROR(fn->process_init(input_block, state));
        }
        local_state._child_rows_has_output.resize(input_block->rows(), false);
        local_state.process_next_child_row();
        return Status::OK();
    }

    Status pull(RuntimeState* state, Block* output_block, bool* eos) const override {
        auto& local_state = get_local_state(state);
        RETURN_IF_ERROR(local_state.get_expanded_block(state, output_block, eos));
        local_state.reached_limit(output_block, eos);
        return Status::OK();
    }

private:
    friend class TableFunctionLocalState;

    // prepare() resolves slot IDs once. All expansion paths then use these zero-based
    // block positions, including the path that emits unmatched left join rows.
    struct ChildColumnMapping {
        int input;
        int output;
    };
    // In a compact plan, entry i is the source slot ID for expanded column i.
    // An omitted list keeps the original positions of every child column.
    std::optional<DorisVector<SlotId>> _child_slot_ids;
    DorisVector<ChildColumnMapping> _child_columns;
    // The first generator follows all child columns in the expanded block, including
    // any legacy placeholders. Counting just the copied columns would miss those.
    int _first_fn_column = 0;
    // For the full layout, the bitmap is indexed by slot ID and the list below
    // holds the output positions that need defaults instead of copied values.
    std::vector<bool> _output_slot_ids;
    DorisVector<int> _default_columns;

    std::vector<SlotDescriptor*> _output_slots;

    VExprContextSPtrs _vfn_ctxs;
    VExprContextSPtrs _expand_conjuncts_ctxs;

    std::vector<TableFunction*> _fns;
    int _fn_num = 0;
};

/// Instantiated once in operator.cpp; suppresses per-TU implicit instantiation.
extern template class StatefulOperatorX<TableFunctionLocalState>;

} // namespace doris
