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

#include "exec/common/partition_sort_utils.h"

#include <algorithm>

namespace doris {

Status PartitionBlocks::append_block_by_selector(const Block* input_block, bool eos) {
    auto selector_rows = _selector.size();

    if (selector_rows) {
        if (_blocks.empty() || reach_limit()) {
            _init_rows = _partition_sort_info->_runtime_state->batch_size();
            _blocks.push_back(Block::create_unique(
                    VectorizedUtils::create_empty_block(_partition_sort_info->_row_desc)));
        }
        auto filters = input_block->applied_runtime_filters();
        if (!_blocks.back()->empty()) {
            filters &= _blocks.back()->applied_runtime_filters();
        }
        {
            auto columns = input_block->get_columns();
            auto mutable_columns_guard = _blocks.back()->mutate_columns_scoped();
            auto& mutable_columns = mutable_columns_guard.mutable_columns();
            DCHECK(columns.size() == mutable_columns.size());
            for (int i = 0; i < mutable_columns.size(); ++i) {
                columns[i]->append_data_by_selector(mutable_columns[i], _selector);
            }
        }
        _blocks.back()->set_applied_runtime_filters(filters);
        _init_rows = _init_rows - selector_rows;
        _current_input_rows = _current_input_rows + selector_rows;
        _selector.clear();
        if (!eos && _partition_sort_info->_partition_inner_limit != -1 &&
            _current_input_rows >= _partition_sort_rows_threshold &&
            _partition_sort_info->_topn_phase != TPartTopNPhase::TWO_PHASE_GLOBAL) {
            create_sorter_if_needed();
            RETURN_IF_ERROR(do_partition_topn_sort());
            // Amortize reprocessing retained peers over at least as many fresh rows.
            _partition_sort_rows_threshold =
                    std::max(PARTITION_SORT_ROWS_THRESHOLD,
                             static_cast<size_t>(_partition_topn_sorter->get_output_rows()));
            // Retained rows are already in _blocks. Release the completed pass's
            // unread blocks and previous peer cursor before buffering more input.
            _partition_topn_sorter->reset_sorter_state(_partition_sort_info->_runtime_state);
            _current_input_rows = 0; // reset record
        }
    }
    return Status::OK();
}

void PartitionBlocks::create_sorter_if_needed() {
    if (_partition_topn_sorter == nullptr) {
        _previous_row = std::make_unique<SortCursorCmp>();
        _partition_topn_sorter = PartitionSorter::create_unique(
                *_partition_sort_info->_ordering_expr_ctxs, _partition_sort_info->_limit,
                _partition_sort_info->_offset, _partition_sort_info->_pool,
                _partition_sort_info->_is_asc_order, _partition_sort_info->_nulls_first,
                _partition_sort_info->_row_desc, _partition_sort_info->_runtime_state,
                _is_first_sorter ? _partition_sort_info->_runtime_profile : nullptr,
                _partition_sort_info->_has_global_limit,
                _partition_sort_info->_partition_inner_limit,
                _partition_sort_info->_top_n_algorithm, _previous_row.get());
        _partition_topn_sorter->init_profile(_partition_sort_info->_runtime_profile);
    }
}

Status PartitionBlocks::do_partition_topn_sort() {
    for (const auto& block : _blocks) {
        RETURN_IF_ERROR(_partition_topn_sorter->append_block(block.get()));
    }
    _blocks.clear();
    RETURN_IF_ERROR(_partition_topn_sorter->prepare_for_read(false));
    bool current_eos = false;
    while (!current_eos) {
        // output_block maybe need better way
        auto output_block = Block::create_unique(
                VectorizedUtils::create_empty_block(_partition_sort_info->_row_desc));
        RETURN_IF_ERROR(_partition_topn_sorter->get_next(_partition_sort_info->_runtime_state,
                                                         output_block.get(), &current_eos));
        auto rows = output_block->rows();
        if (rows > 0) {
            _blocks.emplace_back(std::move(output_block));
        }
    }

    return Status::OK();
}

} // namespace doris
