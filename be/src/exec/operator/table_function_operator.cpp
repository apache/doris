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

#include "exec/operator/table_function_operator.h"

#include <algorithm>
#include <cstring>
#include <limits>
#include <memory>
#include <numeric>

#include "common/cast_set.h"
#include "core/assert_cast.h"
#include "core/block/block.h"
#include "core/block/column_numbers.h"
#include "core/column/column_array.h"
#include "core/column/column_nullable.h"
#include "core/column/column_struct.h"
#include "core/column/column_vector.h"
#include "core/custom_allocator.h"
#include "core/data_type/data_type_array.h"
#include "core/data_type/data_type_nullable.h"
#include "exec/common/hash_table/phmap_fwd_decl.h"
#include "exec/operator/operator.h"
#include "exprs/table_function/table_function_factory.h"
#include "util/simd/bits.h"

namespace doris {
class RuntimeState;
} // namespace doris

namespace doris {

TableFunctionLocalState::TableFunctionLocalState(RuntimeState* state, OperatorXBase* parent)
        : PipelineXLocalState<>(state, parent), _child_block(Block::create_unique()) {}

Status TableFunctionLocalState::init(RuntimeState* state, LocalStateInfo& info) {
    RETURN_IF_ERROR(PipelineXLocalState<>::init(state, info));
    SCOPED_TIMER(exec_time_counter());
    SCOPED_TIMER(_init_timer);
    _init_function_timer = ADD_TIMER(custom_profile(), "InitTableFunctionTime");
    _process_rows_timer = ADD_TIMER(custom_profile(), "ProcessRowsTime");
    _filter_timer = ADD_TIMER(custom_profile(), "FilterTime");
    _zero_copy_blocks = ADD_COUNTER(custom_profile(), "ZeroCopyBlocks", TUnit::UNIT);
    _zero_copy_rows = ADD_COUNTER(custom_profile(), "ZeroCopyRows", TUnit::UNIT);
    _large_zero_copy_blocks = ADD_COUNTER(custom_profile(), "LargeZeroCopyBlocks", TUnit::UNIT);
    _large_zero_copy_rows = ADD_COUNTER(custom_profile(), "LargeZeroCopyRows", TUnit::UNIT);
    return Status::OK();
}

Status TableFunctionLocalState::_clone_table_function(RuntimeState* state) {
    auto& p = _parent->cast<TableFunctionOperatorX>();
    _vfn_ctxs.resize(p._vfn_ctxs.size());
    for (size_t i = 0; i < _vfn_ctxs.size(); i++) {
        RETURN_IF_ERROR(p._vfn_ctxs[i]->clone(state, _vfn_ctxs[i]));

        TableFunction* fn = nullptr;
        RETURN_IF_ERROR(TableFunctionFactory::get_fn(_vfn_ctxs[i]->root()->fn(), state->obj_pool(),
                                                     &fn, state->be_exec_version()));
        fn->set_expr_context(_vfn_ctxs[i]);
        _fns.push_back(fn);
    }
    _expand_conjuncts_ctxs.resize(p._expand_conjuncts_ctxs.size());
    for (size_t i = 0; i < _expand_conjuncts_ctxs.size(); i++) {
        RETURN_IF_ERROR(p._expand_conjuncts_ctxs[i]->clone(state, _expand_conjuncts_ctxs[i]));
    }
    _need_to_handle_outer_conjuncts = (!_expand_conjuncts_ctxs.empty() && _fns[0]->is_outer());
    return Status::OK();
}

Status TableFunctionLocalState::open(RuntimeState* state) {
    SCOPED_TIMER(PipelineXLocalState<>::exec_time_counter());
    SCOPED_TIMER(PipelineXLocalState<>::_open_timer);
    RETURN_IF_ERROR(PipelineXLocalState<>::open(state));
    RETURN_IF_ERROR(_clone_table_function(state));
    for (auto* fn : _fns) {
        RETURN_IF_ERROR(fn->open(state));
    }
    _cur_child_offset = -1;
    _reset_block_fast_path_state();
    return Status::OK();
}

void TableFunctionLocalState::_copy_output_slots(std::vector<MutableColumnPtr>& columns,
                                                 const TableFunctionOperatorX& p) {
    if (!_current_row_insert_times) {
        return;
    }
    for (const auto& [input, output] : p._child_columns) {
        auto src_column = _child_block->get_by_position(input).column;
        columns[output]->insert_many_from(*src_column, _cur_child_offset,
                                          _current_row_insert_times);
    }
    _current_row_insert_times = 0;
}

// Returns the index of fn of the last eos counted from back to front
// eg: there are 3 functions in `_fns`
//      eos:    false, true, true
//      return: 1
//
//      eos:    false, false, true
//      return: 2
//
//      eos:    false, false, false
//      return: -1
//
//      eos:    true, true, true
//      return: 0
//
// return:
//  0: all fns are eos
// -1: all fns are not eos
// >0: some of fns are eos
int TableFunctionLocalState::_find_last_fn_eos_idx() const {
    for (int i = _parent->cast<TableFunctionOperatorX>()._fn_num - 1; i >= 0; --i) {
        if (!_fns[i]->eos()) {
            if (i == _parent->cast<TableFunctionOperatorX>()._fn_num - 1) {
                return -1;
            } else {
                return i + 1;
            }
        }
    }
    // all eos
    return 0;
}

// Roll to reset the table function.
// Eg:
//  There are 3 functions f1, f2 and f3 in `_fns`.
//  If `last_eos_idx` is 1, which means f2 and f3 are eos.
//  So we need to forward f1, and reset f2 and f3.
bool TableFunctionLocalState::_roll_table_functions(int last_eos_idx) {
    int i = last_eos_idx - 1;
    for (; i >= 0; --i) {
        _fns[i]->forward();
        if (!_fns[i]->eos()) {
            break;
        }
    }
    if (i == -1) {
        // after forward, all functions are eos.
        // we should process next child row to get more table function results.
        return false;
    }

    for (int j = i + 1; j < _parent->cast<TableFunctionOperatorX>()._fn_num; ++j) {
        _fns[j]->reset();
    }

    return true;
}

bool TableFunctionLocalState::_is_inner_and_empty() {
    for (int i = 0; i < _parent->cast<TableFunctionOperatorX>()._fn_num; i++) {
        // if any table function is not outer and has empty result, go to next child row
        // if it's outer function, will be insert into one row NULL
        if (!_fns[i]->is_outer() && _fns[i]->current_empty()) {
            return true;
        }
    }
    return false;
}

bool TableFunctionLocalState::_can_use_block_fast_path() const {
    auto& p = _parent->cast<TableFunctionOperatorX>();
    // Fast path is only valid when:
    // - only one table function exists
    // - there is an active child row to expand
    // - the child block is non-empty
    // - the table function can expose nested/offsets via prepare_block_fast_path()
    return p._fn_num == 1 && _cur_child_offset != -1 && _child_block->rows() > 0 &&
           _fns[0]->support_block_fast_path();
}

void TableFunctionLocalState::_reset_block_fast_path_state() {
    _expansion = Expansion::UNPREPARED;
    _block_fast_path_ctx = {};
    _block_fast_path_row = 0;
    _block_fast_path_in_row_offset = 0;
}

Status TableFunctionLocalState::_prepare_block_fast_path(RuntimeState* state) {
    if (_expansion != Expansion::UNPREPARED) {
        return Status::OK();
    }

    RETURN_IF_ERROR(
            _fns[0]->prepare_block_fast_path(_child_block.get(), state, &_block_fast_path_ctx));
    if (_block_fast_path_ctx.array_col == nullptr ||
        _block_fast_path_ctx.nested_col.get() == nullptr) {
        return Status::InternalError("block fast path context is invalid");
    }

    const auto child_rows = cast_set<int64_t>(_block_fast_path_ctx.array_col->size());
    if (child_rows != cast_set<int64_t>(_child_block->rows())) {
        return Status::InternalError("block fast path offsets size mismatch");
    }

    _block_fast_path_row = _cur_child_offset;
    _block_fast_path_in_row_offset = 0;
    // Choose once per input block. A later pull may start in the middle of an array,
    // so it must keep copying ranges even when the remaining rows fit in one batch.
    const auto visible_rows = _contiguous_element_count();
    if (!visible_rows) {
        _expansion = Expansion::ROW_WISE;
    } else if (_can_share_elements(state, *visible_rows)) {
        _expansion = Expansion::SHARE_ELEMENTS;
    } else {
        _expansion = Expansion::COPY_RANGES;
    }
    return Status::OK();
}

std::optional<size_t> TableFunctionLocalState::_contiguous_element_count() const {
    const auto& offsets = _block_fast_path_ctx.array_col->get_offsets();
    const auto* nulls = _block_fast_path_ctx.array_nullmap_data;
    if (!nulls || !simd::contain_one(nulls, offsets.size())) {
        return offsets.back() - offsets[_block_fast_path_row - 1];
    }

    // A NULL parent can hide physical elements. With offsets [1, 3, 4] and the
    // first row NULL, [1, 4) is contiguous but sharing [0, 4) would leak a value.
    // A hidden middle range instead requires the row-wise path.
    size_t count = 0;
    size_t end = 0;
    for (size_t row = _block_fast_path_row; row < offsets.size(); ++row) {
        const auto begin = offsets[row - 1];
        if (nulls[row] || offsets[row] == begin) {
            continue;
        }
        if (count != 0 && begin != end) {
            return std::nullopt;
        }
        end = offsets[row];
        count += end - begin;
    }
    return count;
}

bool TableFunctionLocalState::_can_share_elements(RuntimeState* state, size_t visible_rows) const {
    const auto& p = _parent->cast<TableFunctionOperatorX>();
    // An old FE omits child_slot_ids. Even COUNT(*) then needs placeholder columns.
    // Only an explicit empty list means the generator owns the entire output block.
    if (!p._child_slot_ids || !p._child_slot_ids->empty() || _fns[0]->is_outer() ||
        _block_fast_path_ctx.generate_row_index || !_expand_conjuncts_ctxs.empty() ||
        !_conjuncts.empty()) {
        return false;
    }

    const auto& elements = _block_fast_path_ctx.array_col->get_data_ptr();
    if (visible_rows == 0 || visible_rows != elements->size()) {
        return false;
    }
    // ARRAY_DISTINCT reserves for every input element before deduplication.
    // For example, 1,024 arrays of 1,024 repeated nullable INTs produce only
    // 5 KiB of values and null flags, but their padded buffers occupy 10 MiB.
    // Even a single batch can leave that allocation in the task's reusable
    // output while the next array is built. Copy just the live ranges instead.
    //
    // Allow small buffers (including several 4 KiB initial allocations) and
    // ordinary power-of-two growth. Fall back only when at least three quarters
    // of a larger allocation is unused. Apply this to both batch sizes.
    constexpr size_t small_buffer_bytes = 16 * 1024;
    constexpr size_t max_capacity_ratio = 4;
    const auto allocated_bytes = elements->allocated_bytes();
    const auto used_bytes = elements->byte_size();
    if (allocated_bytes > small_buffer_bytes &&
        used_bytes <= allocated_bytes / max_capacity_ratio) {
        return false;
    }

    if (visible_rows > cast_set<size_t>(state->batch_size())) {
        // 1,356 arrays of 1,234 nullable INTs occupy about 8 MiB, but would require
        // 206 pulls at batch_size=8160. Share the whole column only across a negotiated
        // edge. Bound both work per pull and retained data for variable-width elements.
        constexpr size_t max_rows = 2 * 1024 * 1024;
        constexpr size_t max_bytes = 16 * 1024 * 1024;
        if (p._large_block_output == LargeBlockInput::DISABLED || visible_rows > max_rows ||
            used_bytes > max_bytes) {
            return false;
        }
    }

    // Exclude conversions (e.g. VARIANT to ARRAY) and changes in element nullability.
    const auto& input_type = _vfn_ctxs[0]->root()->children()[0]->data_type();
    const auto& output_type = p._output_slots[0]->type();
    return input_type->get_primitive_type() == TYPE_ARRAY &&
           assert_cast<const DataTypeArray*>(remove_nullable(input_type).get())
                   ->get_nested_type()
                   ->equals(*output_type) &&
           elements->is_nullable() == output_type->is_nullable();
}

Status TableFunctionLocalState::_get_expanded_block_block_fast_path(
        RuntimeState* state, std::vector<MutableColumnPtr>& columns) {
    auto& p = _parent->cast<TableFunctionOperatorX>();
    DCHECK(_expansion == Expansion::COPY_RANGES);

    const auto remaining_capacity =
            state->batch_size() - cast_set<int>(columns[p._first_fn_column]->size());
    if (remaining_capacity <= 0) {
        return Status::OK();
    }

    const auto& offsets = _block_fast_path_ctx.array_col->get_offsets();
    const auto child_rows = cast_set<int64_t>(offsets.size());

    int64_t child_row = _block_fast_path_row;
    uint64_t in_row_offset = _block_fast_path_in_row_offset;
    int produced_rows = 0;

    const bool is_outer = _fns[0]->is_outer();
    const bool is_posexplode = _block_fast_path_ctx.generate_row_index;
    auto& out_col = columns[p._first_fn_column];

    // Decompose posexplode struct output column if needed
    ColumnStruct* struct_col_ptr = nullptr;
    ColumnUInt8* outer_struct_nullmap_ptr = nullptr;
    IColumn* value_col_ptr = nullptr;
    ColumnInt32* pos_col_ptr = nullptr;
    if (is_posexplode) {
        if (is_column_nullable(*out_col)) {
            auto* nullable = assert_cast<ColumnNullable*>(out_col.get());
            struct_col_ptr = assert_cast<ColumnStruct*>(nullable->get_nested_column_ptr().get());
            outer_struct_nullmap_ptr = nullable->get_null_map_column_ptr().get();
        } else {
            struct_col_ptr = assert_cast<ColumnStruct*>(out_col.get());
        }
        pos_col_ptr = assert_cast<ColumnInt32*>(&struct_col_ptr->get_column(0));
        value_col_ptr = &struct_col_ptr->get_column(1);
    }
    // Segment tracking: accumulate contiguous nested ranges, flush on boundaries.
    // Array column offsets are monotonically non-decreasing, so nested data across child rows
    // is always contiguous (even with NULL/empty rows that contribute zero elements).
    struct ExpandSegmentContext {
        std::vector<uint32_t>
                seg_row_ids; // row ids of non table-function columns to replicate for this segment
        std::vector<int32_t>
                seg_positions; // for posexplode, the position values to write for this segment
        int64_t seg_nested_start = -1; // start offset in the nested column of this segment
        int seg_nested_count =
                0; // number of nested rows in this segment (can be > child row count due to multiple elements per row)
    };
    ExpandSegmentContext segment_ctx;
    if (!p._child_columns.empty()) {
        segment_ctx.seg_row_ids.reserve(remaining_capacity);
    }
    if (is_posexplode) {
        segment_ctx.seg_positions.reserve(remaining_capacity);
    }

    auto reset_expand_segment_ctx = [&segment_ctx, is_posexplode]() {
        segment_ctx.seg_nested_start = -1;
        segment_ctx.seg_nested_count = 0;
        segment_ctx.seg_row_ids.clear();
        if (is_posexplode) {
            segment_ctx.seg_positions.clear();
        }
    };

    // Flush accumulated contiguous segment to output columns
    auto flush_segment = [&]() {
        if (segment_ctx.seg_nested_count == 0) {
            return;
        }

        // Non-TF columns: replicate each child row for every output element
        for (const auto& [input, output] : p._child_columns) {
            auto src_column = _child_block->get_by_position(input).column;
            columns[output]->insert_indices_from(
                    *src_column, segment_ctx.seg_row_ids.data(),
                    segment_ctx.seg_row_ids.data() + segment_ctx.seg_row_ids.size());
        }

        if (is_posexplode) {
            // Write positions
            pos_col_ptr->insert_many_raw_data(
                    reinterpret_cast<const char*>(segment_ctx.seg_positions.data()),
                    segment_ctx.seg_positions.size());
            // Write nested values to the struct's value sub-column
            DCHECK(is_column_nullable(*value_col_ptr))
                    << "posexplode fast path requires nullable value column";
            auto* val_nullable = assert_cast<ColumnNullable*>(value_col_ptr);
            val_nullable->get_nested_column_ptr()->insert_range_from(
                    *_block_fast_path_ctx.nested_col, segment_ctx.seg_nested_start,
                    segment_ctx.seg_nested_count);
            auto* val_nullmap = val_nullable->get_null_map_column_ptr().get();
            auto& val_nullmap_data = val_nullmap->get_data();
            const size_t old_size = val_nullmap_data.size();
            val_nullmap_data.resize(old_size + segment_ctx.seg_nested_count);
            if (_block_fast_path_ctx.nested_nullmap_data != nullptr) {
                memcpy(val_nullmap_data.data() + old_size,
                       _block_fast_path_ctx.nested_nullmap_data + segment_ctx.seg_nested_start,
                       segment_ctx.seg_nested_count * sizeof(UInt8));
            } else {
                memset(val_nullmap_data.data() + old_size, 0,
                       segment_ctx.seg_nested_count * sizeof(UInt8));
            }
            // Struct-level null map: these rows are not null
            if (outer_struct_nullmap_ptr) {
                outer_struct_nullmap_ptr->insert_many_defaults(segment_ctx.seg_nested_count);
            }
        } else if (is_column_nullable(*out_col)) {
            auto* out_nullable = assert_cast<ColumnNullable*>(out_col.get());
            out_nullable->get_nested_column_ptr()->insert_range_from(
                    *_block_fast_path_ctx.nested_col, segment_ctx.seg_nested_start,
                    segment_ctx.seg_nested_count);
            auto* nullmap_column = out_nullable->get_null_map_column_ptr().get();
            auto& nullmap_data = nullmap_column->get_data();
            const size_t old_size = nullmap_data.size();
            nullmap_data.resize(old_size + segment_ctx.seg_nested_count);
            if (_block_fast_path_ctx.nested_nullmap_data != nullptr) {
                memcpy(nullmap_data.data() + old_size,
                       _block_fast_path_ctx.nested_nullmap_data + segment_ctx.seg_nested_start,
                       segment_ctx.seg_nested_count * sizeof(UInt8));
            } else {
                memset(nullmap_data.data() + old_size, 0,
                       segment_ctx.seg_nested_count * sizeof(UInt8));
            }
        } else {
            out_col->insert_range_from(*_block_fast_path_ctx.nested_col,
                                       segment_ctx.seg_nested_start, segment_ctx.seg_nested_count);
        }
        reset_expand_segment_ctx();
    };

    // Emit one NULL output row for an outer-null/empty child row
    auto emit_outer_null = [&](int64_t cr) {
        for (const auto& [input, output] : p._child_columns) {
            auto src_column = _child_block->get_by_position(input).column;
            columns[output]->insert_from(*src_column, cr);
        }
        out_col->insert_default();
    };
    // Walk through child rows, accumulating contiguous segments into the output,
    // then when hitting a null/empty row or reaching the end,
    // flush the segment using bulk operations.
    // For outer-null rows, insert a NULL and copy the non-table-function columns directly.
    // This naturally handles both outer and non-outer modes since non-outer mode
    // just won't produce any null outputs.
    // For posexplode, generate position indices alongside this.
    while (produced_rows < remaining_capacity && child_row < child_rows) {
        const bool is_null_row = _block_fast_path_ctx.array_nullmap_data &&
                                 _block_fast_path_ctx.array_nullmap_data[child_row];

        const uint64_t prev_off = child_row == 0 ? 0 : offsets[child_row - 1];
        const uint64_t cur_off = is_null_row ? prev_off : offsets[child_row];
        const uint64_t nested_len = cur_off - prev_off;

        if (is_null_row || in_row_offset >= nested_len) {
            // for outer functions, emit null row for NULL or empty array rows
            if (is_outer && in_row_offset == 0 && (is_null_row || nested_len == 0)) {
                flush_segment();
                emit_outer_null(child_row);
                produced_rows++;
            }
            child_row++;
            in_row_offset = 0;
            continue;
        }

        const uint64_t remaining_in_row = nested_len - in_row_offset;
        const int take_count =
                std::min<int>(remaining_capacity - produced_rows, cast_set<int>(remaining_in_row));
        const uint64_t nested_start = prev_off + in_row_offset;

        DCHECK_LE(nested_start + take_count, cur_off);
        DCHECK_LE(nested_start + take_count, _block_fast_path_ctx.nested_col->size());

        if (segment_ctx.seg_nested_count == 0) {
            segment_ctx.seg_nested_start = nested_start;
        } else {
            // Nested data from an array column is always contiguous: offsets are monotonically
            // non-decreasing, so skipping NULL/empty rows doesn't create gaps.
            DCHECK_EQ(static_cast<uint64_t>(segment_ctx.seg_nested_start +
                                            segment_ctx.seg_nested_count),
                      nested_start)
                    << "nested data must be contiguous across child rows";
        }

        // For arrays [10, 20] and [30], insert_indices_from() uses row IDs [0, 0, 1]
        // to repeat child values. Skip this vector when no child values are copied.
        // POSEXPLODE still needs positions [0, 1, 0] within the individual arrays.
        if (!p._child_columns.empty()) {
            segment_ctx.seg_row_ids.insert(segment_ctx.seg_row_ids.end(), take_count,
                                           cast_set<uint32_t>(child_row));
        }
        if (is_posexplode) {
            for (int j = 0; j < take_count; ++j) {
                segment_ctx.seg_positions.push_back(cast_set<int32_t>(in_row_offset + j));
            }
        }

        segment_ctx.seg_nested_count += take_count;
        produced_rows += take_count;
        in_row_offset += take_count;
        if (in_row_offset >= nested_len) {
            child_row++;
            in_row_offset = 0;
        }
    }

    // Flush any remaining segment
    flush_segment();

    _block_fast_path_row = child_row;
    _block_fast_path_in_row_offset = in_row_offset;
    if (child_row >= child_rows) {
        _finish_child_block();
    } else {
        _cur_child_offset = child_row;
    }
    return Status::OK();
}

Status TableFunctionLocalState::get_expanded_block(RuntimeState* state, Block* output_block,
                                                   bool* eos) {
    SCOPED_TIMER(_process_rows_timer);
    if (_need_to_handle_outer_conjuncts) {
        return _get_expanded_block_for_outer_conjuncts(state, output_block, eos);
    }

    auto& p = _parent->cast<TableFunctionOperatorX>();
    if (_can_use_block_fast_path()) {
        RETURN_IF_CANCELLED(state);
        RETURN_IF_ERROR(_prepare_block_fast_path(state));
        if (_expansion == Expansion::SHARE_ELEMENTS) {
            // For [[10, NULL], [], [20]] the original nullable element column already
            // is the result [10, NULL, 20]. Publish it before clearing the child so
            // Block::clear_column_data sees the shared subcolumn and detaches it.
            const auto& elements = _block_fast_path_ctx.array_col->get_data_ptr();
            if (output_block->mem_reuse()) {
                output_block->replace_by_position(0, elements);
            } else {
                const auto* slot = p._output_slots[0];
                output_block->insert({elements, slot->type(), slot->col_name()});
            }
            COUNTER_UPDATE(_zero_copy_blocks, 1);
            COUNTER_UPDATE(_zero_copy_rows, elements->size());
            if (elements->size() > cast_set<size_t>(state->batch_size())) {
                COUNTER_UPDATE(_large_zero_copy_blocks, 1);
                COUNTER_UPDATE(_large_zero_copy_rows, elements->size());
            }
            _finish_child_block();
            *eos = _child_eos;
            return Status::OK();
        }
    }

    auto scoped_mutable_block =
            VectorizedUtils::build_scoped_mutable_mem_reuse_block(output_block, p._output_slots);
    auto& m_block = scoped_mutable_block.mutable_block();
    MutableColumns& columns = m_block.mutable_columns();

    for (int i = 0; i < p._fn_num; i++) {
        if (columns[i + p._first_fn_column]->is_nullable()) {
            _fns[i]->set_nullable();
        }
    }

    if (_expansion == Expansion::COPY_RANGES) {
        RETURN_IF_ERROR(_get_expanded_block_block_fast_path(state, columns));
    } else {
        bool skip_child_row = false;
        while (columns[p._first_fn_column]->size() < state->batch_size()) {
            RETURN_IF_CANCELLED(state);

            if (_child_block->rows() == 0) {
                break;
            }
            int idx = _find_last_fn_eos_idx();
            if (idx == 0 || skip_child_row) {
                _copy_output_slots(columns, p);
                // all table functions' results are exhausted, process next child row.
                process_next_child_row();
                if (_cur_child_offset == -1) {
                    break;
                }
            } else if (idx < p._fn_num && idx != -1) {
                // some of table functions' results are exhausted.
                if (!_roll_table_functions(idx)) {
                    // continue to process next child row.
                    continue;
                }
            }

            // if any table function is not outer and has empty result, go to next child row
            if (skip_child_row = _is_inner_and_empty(); skip_child_row) {
                continue;
            }

            DCHECK_LE(1, p._fn_num);
            // It may take multiple iterations of this while loop to process a child row if
            // any table function produces a large number of rows.
            auto repeat_times = _fns[p._fn_num - 1]->get_value(
                    columns[p._first_fn_column + p._fn_num - 1],
                    //// It has already been checked that
                    // columns[p._first_fn_column]->size() < state->batch_size(),
                    // so columns[p._first_fn_column]->size() will not exceed the range of int.
                    state->batch_size() - (int)columns[p._first_fn_column]->size());
            _current_row_insert_times += repeat_times;
            for (int i = 0; i < p._fn_num - 1; i++) {
                _fns[i]->get_same_many_values(columns[i + p._first_fn_column], repeat_times);
            }
        }
    }

    _copy_output_slots(columns, p);

    // A generated column already has one entry per expanded row. A legacy placeholder
    // can still be empty here, even at position 0, so use the generator to size it.
    size_t row_size = columns[p._first_fn_column]->size();
    for (auto index : p._default_columns) {
        columns[index]->insert_many_defaults(row_size - columns[index]->size());
    }
    scoped_mutable_block.restore();

    {
        SCOPED_TIMER(_filter_timer); // 3. eval conjuncts
        RETURN_IF_ERROR(VExprContext::filter_block(_expand_conjuncts_ctxs, output_block,
                                                   output_block->columns()));
        RETURN_IF_ERROR(
                VExprContext::filter_block(_conjuncts, output_block, output_block->columns()));
    }

    *eos = _child_eos && _cur_child_offset == -1;
    return Status::OK();
}

Status TableFunctionLocalState::_get_expanded_block_for_outer_conjuncts(RuntimeState* state,
                                                                        Block* output_block,
                                                                        bool* eos) {
    auto& p = _parent->cast<TableFunctionOperatorX>();
    auto scoped_mutable_block =
            VectorizedUtils::build_scoped_mutable_mem_reuse_block(output_block, p._output_slots);
    auto& m_block = scoped_mutable_block.mutable_block();
    MutableColumns& columns = m_block.mutable_columns();
    auto first_fn_column = p._first_fn_column;
    for (int i = 0; i < p._fn_num; i++) {
        if (columns[i + first_fn_column]->is_nullable()) {
            _fns[i]->set_nullable();
        }
    }

    DorisVector<int64_t> child_row_to_output_rows_indices;
    DorisVector<int64_t> handled_row_indices;
    bool child_block_empty = _child_block->empty();
    if (!child_block_empty) {
        child_row_to_output_rows_indices.push_back(0);
    }

    auto batch_size = state->batch_size();
    auto output_row_count = columns[first_fn_column]->size();
    while (output_row_count < batch_size) {
        RETURN_IF_CANCELLED(state);

        // finished handling current child block
        if (_cur_child_offset == -1) {
            break;
        }

        bool skip_child_row = false;
        while (output_row_count < batch_size) {
            // if table function is not outer and has empty result, go to next child row
            if (_fns[0]->eos() || skip_child_row) {
                _copy_output_slots(columns, p);
                if (!skip_child_row) {
                    handled_row_indices.push_back(_cur_child_offset);
                    child_row_to_output_rows_indices.push_back(output_row_count);
                }
                process_next_child_row();
                if (_cur_child_offset == -1) {
                    break;
                }
            }
            if (skip_child_row = _is_inner_and_empty(); skip_child_row) {
                _child_rows_has_output[_cur_child_offset] = true;
                continue;
            }

            // It may take multiple iterations of this while loop to process a child row if
            // the table function produces a large number of rows.
            auto repeat_times = _fns[0]->get_value(columns[first_fn_column],
                                                   batch_size - (int)output_row_count);
            _current_row_insert_times += repeat_times;
            output_row_count = columns[first_fn_column]->size();
        }
    }
    // Two scenarios the loop above will exit:
    // 1. current child block is finished processing
    //    _cur_child_offset == -1
    // 2. output_block reaches batch size
    //    fn maybe or maybe not eos
    if (output_row_count >= batch_size) {
        _copy_output_slots(columns, p);
        handled_row_indices.push_back(_cur_child_offset);
        child_row_to_output_rows_indices.push_back(output_row_count);
        if (_fns[0]->eos()) {
            process_next_child_row();
        }
    }
    for (auto index : p._default_columns) {
        columns[index]->insert_many_defaults(output_row_count - columns[index]->size());
    }
    scoped_mutable_block.restore();

    /**
    Handle the outer conjuncts after unnest. Currently, only left outer is supported.
    e.g., for the following example data,
    select id, name, tags from items_dict_unnest_t order by id;
    +------+---------------------+-------------------------------------------------+
    | id   | name                | tags                                            |
    +------+---------------------+-------------------------------------------------+
    |    1 | Laptop              | ["Electronics", "Office", "High-End", "Laptop"] |
    |    2 | Mechanical Keyboard | ["Electronics", "Accessories"]                  |
    |    3 | Basketball          | ["Sports", "Outdoor"]                           |
    |    4 | Badminton Racket    | ["Sports", "Equipment"]                         |
    |    5 | Shirt               | ["Clothing", "Office", "Shirt"]                 |
    +------+---------------------+-------------------------------------------------+
    
    for this query: ``` SELECT
        id,
        name,
        tags,
        t.tag
    FROM
        items_dict_unnest_t
        LEFT JOIN lateral unnest(tags) AS t(tag) ON t.tag = name;```
    
    after unnest, before evaluating the outer conjuncts, the result is:
    +------+---------------------+-------------------------------------------------+--------------+
    | id   | name                | tags                                            | unnest(tags) |
    +------+---------------------+-------------------------------------------------+--------------+
    |    1 | Laptop              | ["Electronics", "Office", "High-End", "Laptop"] | Electronics  |
    |    1 | Laptop              | ["Electronics", "Office", "High-End", "Laptop"] | Office       |
    |    1 | Laptop              | ["Electronics", "Office", "High-End", "Laptop"] | High-End     |
    |    1 | Laptop              | ["Electronics", "Office", "High-End", "Laptop"] | Laptop       |
    |    2 | Mechanical Keyboard | ["Electronics", "Accessories"]                  | Electronics  |
    |    2 | Mechanical Keyboard | ["Electronics", "Accessories"]                  | Accessories  |
    |    3 | Basketball          | ["Sports", "Outdoor"]                           | Sports       |
    |    3 | Basketball          | ["Sports", "Outdoor"]                           | Outdoor      |
    |    4 | Badminton Racket    | ["Sports", "Equipment"]                         | Sports       |
    |    4 | Badminton Racket    | ["Sports", "Equipment"]                         | Equipment    |
    |    5 | Shirt               | ["Clothing", "Office", "Shirt"]                 | Clothing     |
    |    5 | Shirt               | ["Clothing", "Office", "Shirt"]                 | Office       |
    |    5 | Shirt               | ["Clothing", "Office", "Shirt"]                 | Shirt        |
    +------+---------------------+-------------------------------------------------+--------------+
    13 rows in set (0.47 sec)
    
    the vector child_row_to_output_rows_indices is used to record the mapping relationship,
    between child row and output rows, for example:
    child row 0 -> output rows [0, 4)
    child row 1 -> output rows [4, 6)
    child row 2 -> output rows [6, 8)
    child row 3 -> output rows [8, 10)
    child row 4 -> output rows [10, 13)
    it's contents are: [0, 4, 6, 8, 10, 13].
    
    After evaluating the left join conjuncts `t.tag = name`,
    the content of filter is: [0, 0, 0, 1, // child row 0
                               0, 0,       // child row 1
                               0, 0,       // child row 2
                               0, 0,       // child row 3
                               0, 0, 1     // child row 4
                               ]
    child rows 1, 2, 3 are all filtered out, so we need to insert one row with NULL tag value for each of them.
    */
    if (!child_block_empty) {
        IColumn::Filter filter;
        auto column_count = output_block->columns();
        ColumnNumbers columns_to_filter(column_count);
        std::iota(columns_to_filter.begin(), columns_to_filter.end(), 0);
        RETURN_IF_ERROR(VExprContext::execute_conjuncts_and_filter_block(
                _expand_conjuncts_ctxs, output_block, columns_to_filter, column_count, filter));
        size_t remain_row_count = output_block->rows();
        // for outer table function, need to handle those child rows which all expanded rows are filtered out
        auto handled_child_row_count = handled_row_indices.size();
        if (remain_row_count < output_row_count) {
            for (size_t i = 0; i < handled_child_row_count; ++i) {
                auto start_row_idx = child_row_to_output_rows_indices[i];
                auto end_row_idx = child_row_to_output_rows_indices[i + 1];
                if (simd::contain_one((uint8_t*)filter.data() + start_row_idx,
                                      end_row_idx - start_row_idx)) {
                    _child_rows_has_output[handled_row_indices[i]] = true;
                }
            }
        } else {
            for (auto row_idx : handled_row_indices) {
                _child_rows_has_output[row_idx] = true;
            }
        }

        if (-1 == _cur_child_offset) {
            // A single array can span several batches. Wait until all its elements have
            // been tested before emitting one NULL-extended row for an unmatched child.
            auto child_block_row_count = _child_block->rows();
            DorisVector<uint32_t> null_row_indices;
            for (uint32_t i = 0; i != child_block_row_count; i++) {
                if (!_child_rows_has_output[i]) {
                    null_row_indices.push_back(i);
                }
            }
            if (!null_row_indices.empty()) {
                auto scoped_mutable_block2 = VectorizedUtils::build_scoped_mutable_mem_reuse_block(
                        output_block, p._output_slots);
                auto& m_block2 = scoped_mutable_block2.mutable_block();
                MutableColumns& columns2 = m_block2.mutable_columns();
                // For [arr, id] -> [id, x], copy id from position 1 to position 0
                // even when no x matched. Only the generated x is NULL-extended.
                for (const auto& [input, output] : p._child_columns) {
                    auto src_column = _child_block->get_by_position(input).column;
                    columns2[output]->insert_indices_from(
                            *src_column, null_row_indices.data(),
                            null_row_indices.data() + null_row_indices.size());
                }
                for (auto index : p._default_columns) {
                    columns2[index]->insert_many_defaults(null_row_indices.size());
                }
                columns2[first_fn_column]->insert_many_defaults(null_row_indices.size());
            }
            _child_rows_has_output.clear();
            _child_block->clear_column_data(_parent->cast<TableFunctionOperatorX>()
                                                    ._child->operator_row_desc_after_projection()
                                                    .num_slots());
        }
    }

    {
        SCOPED_TIMER(_filter_timer); // 3. eval conjuncts
        RETURN_IF_ERROR(
                VExprContext::filter_block(_conjuncts, output_block, output_block->columns()));
    }

    *eos = _child_eos && _cur_child_offset == -1;
    return Status::OK();
}

void TableFunctionLocalState::_finish_child_block() {
    for (TableFunction* fn : _fns) {
        fn->process_close();
    }
    _cur_child_offset = -1;
    // The outer join still needs the input to emit unmatched rows after filtering.
    if (!_need_to_handle_outer_conjuncts) {
        // Keep the fast path's nested_col reference through clear_column_data().
        // For example, SUM(x) over EXPLODE of a projected ARRAY copies ranges
        // into the output. Without this reference the child can clear its ARRAY
        // in place and retain its capacity while building the next one. Keeping
        // the elements shared makes the child replace the ARRAY with an empty clone.
        _child_block->clear_column_data(_parent->cast<TableFunctionOperatorX>()
                                                ._child->operator_row_desc_after_projection()
                                                .num_slots());
    }
    _reset_block_fast_path_state();
}

void TableFunctionLocalState::process_next_child_row() {
    _cur_child_offset++;

    if (_cur_child_offset >= _child_block->rows()) {
        _finish_child_block();
        return;
    }

    for (TableFunction* fn : _fns) {
        fn->process_row(_cur_child_offset);
    }
}

TableFunctionOperatorX::TableFunctionOperatorX(ObjectPool* pool, const TPlanNode& tnode,
                                               int operator_id, const DescriptorTbl& descs)
        : Base(pool, tnode, operator_id, descs) {}

Status TableFunctionOperatorX::init(const TPlanNode& tnode, RuntimeState* state) {
    RETURN_IF_ERROR(Base::init(tnode, state));

    for (const TExpr& texpr : tnode.table_function_node.fnCallExprList) {
        VExprContextSPtr ctx;
        RETURN_IF_ERROR(VExpr::create_expr_tree(texpr, ctx));
        _vfn_ctxs.push_back(ctx);

        auto root = ctx->root();
        TableFunction* fn = nullptr;
        RETURN_IF_ERROR(
                TableFunctionFactory::get_fn(root->fn(), _pool, &fn, state->be_exec_version()));
        fn->set_expr_context(ctx);
        _fns.push_back(fn);
    }
    _fn_num = cast_set<int>(_fns.size());

    for (const TExpr& texpr : tnode.table_function_node.expand_conjuncts) {
        VExprContextSPtr ctx;
        RETURN_IF_ERROR(VExpr::create_expr_tree(texpr, ctx));
        _expand_conjuncts_ctxs.push_back(ctx);
    }
    if (!_expand_conjuncts_ctxs.empty()) {
        DCHECK(1 == _fn_num) << "Only support one table function when there are expand conjuncts.";
    }

    const auto& node = tnode.table_function_node;
    // During a BE-first upgrade an older FE omits child_slot_ids. For COUNT(*) both
    // versions can send empty outputSlotIds, but only an explicit child_slot_ids=[]
    // tells us that the FE removed every child column from the expanded row.
    if (node.__isset.child_slot_ids) {
        _child_slot_ids.emplace(node.child_slot_ids.begin(), node.child_slot_ids.end());
    } else {
        for (auto id : node.outputSlotIds) {
            if (id >= _output_slot_ids.size()) {
                _output_slot_ids.resize(id + 1);
            }
            _output_slot_ids[id] = true;
        }
    }
    return Status::OK();
}

Status TableFunctionOperatorX::prepare(doris::RuntimeState* state) {
    RETURN_IF_ERROR(Base::prepare(state));
    for (auto* fn : _fns) {
        RETURN_IF_ERROR(fn->prepare());
    }
    // UNNEST(arr) AS u(x) reads arr from the child's projected block. For COUNT(x)
    // the expanded block contains only x, so binding the call against it would lose arr.
    // The ON predicate, e.g. x > k, needs the expanded layout with the generated x.
    const auto& input_desc = _child->operator_row_desc_after_projection();
    RETURN_IF_ERROR(VExpr::prepare(_vfn_ctxs, state, input_desc));

    RETURN_IF_ERROR(
            VExpr::prepare(_expand_conjuncts_ctxs, state, operator_row_desc_before_projection()));

    // Flatten row_tuples in descriptor order. The generated columns always come last.
    for (const auto& tuple_desc : operator_row_desc_before_projection().tuple_descriptors()) {
        for (const auto& slot_desc : tuple_desc->slots()) {
            _output_slots.push_back(slot_desc);
        }
    }

    // Suppose the child provides [arr, id] and the function generates x.
    //   Full layout, only x used    [default, default, x]   first generator at 2
    //   Compact, only x used        [x]                     first generator at 0
    //   Compact, id and x used      [id, x]                 first generator at 1
    // In the last case the FE assigned a fresh output slot to id. Look up its
    // original slot ID in input_desc to obtain the mapping {input=1, output=0}.
    _first_fn_column =
            _child_slot_ids ? cast_set<int>(_child_slot_ids->size()) : input_desc.num_slots();
    if (_output_slots.size() != _first_fn_column + _fn_num) {
        return Status::InternalError(
                "Table function node {} has {} output slots for {} child columns and {} functions",
                node_id(), _output_slots.size(), _first_fn_column, _fn_num);
    }
    if (!_child_slot_ids) {
        for (int output = 0; output < _first_fn_column; ++output) {
            const auto id = _output_slots[output]->id();
            if (id < _output_slot_ids.size() && _output_slot_ids[id]) {
                _child_columns.push_back({output, output});
            } else {
                _default_columns.push_back(output);
            }
        }
    } else if (!_child_slot_ids->empty()) {
        // Index the child once. Repeated get_column_id() calls would rescan the entire
        // prefix for every retained slot. The FE list determines the destination order.
        // Use the Doris allocator so the query limit also covers this temporary index.
        doris::flat_hash_map<SlotId, int> input_positions;
        input_positions.reserve(input_desc.num_slots());
        int input = 0;
        for (const auto* tuple : input_desc.tuple_descriptors()) {
            for (const auto* slot : tuple->slots()) {
                input_positions.try_emplace(slot->id(), input++);
            }
        }
        _child_columns.reserve(_child_slot_ids->size());
        for (int output = 0; output < _first_fn_column; ++output) {
            const auto id = (*_child_slot_ids)[output];
            const auto it = input_positions.find(id);
            if (it == input_positions.end()) {
                return Status::InternalError("Table function node {} cannot find child slot {}",
                                             node_id(), id);
            }
            _child_columns.push_back({it->second, output});
        }
    }

    RETURN_IF_ERROR(VExpr::open(_expand_conjuncts_ctxs, state));
    return VExpr::open(_vfn_ctxs, state);
}

} // namespace doris
