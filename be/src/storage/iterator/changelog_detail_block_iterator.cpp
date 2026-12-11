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

#include "storage/iterator/changelog_detail_block_iterator.h"

#include <glog/logging.h>

#include <algorithm>
#include <utility>

#include "common/exception.h"

namespace doris {

ChangelogDetailBlockIterator::ChangelogDetailBlockIterator(std::unique_ptr<BlockIterator> input,
                                                           BlockBatchLimit batch_limit,
                                                           ReadSchemaSPtr read_schema)
        : _cursor(std::move(input), *read_schema, batch_limit),
          _read_schema(std::move(read_schema)),
          _op_col_idx(_read_schema->op_ordinal()) {
    DORIS_CHECK_GE(_op_col_idx, 0);
}

size_t ChangelogDetailBlockIterator::_collect_slice(const Block& src_block, size_t start_pos,
                                                    size_t remaining) {
    _src_row_indices.clear();
    _output_ops.clear();
    auto emit = [&](size_t row, changelog::StreamChangeOp op) {
        _src_row_indices.push_back(static_cast<uint32_t>(row));
        _output_ops.push_back(op);
    };

    const size_t src_rows = src_block.rows();
    const changelog::ChangelogOpColumnView op_view(
            *src_block.get_by_position(static_cast<size_t>(_op_col_idx)).column);
    size_t pos = start_pos;
    for (; pos < src_rows && _output_ops.size() < remaining; ++pos) {
        switch (op_view.op_at(pos)) {
        case ChangelogOp::APPEND:
            emit(pos, changelog::StreamChangeOp::INSERT);
            break;
        case ChangelogOp::DELETE:
            emit(pos, changelog::StreamChangeOp::DELETE);
            break;
        case ChangelogOp::UPDATE:
            emit(pos, changelog::StreamChangeOp::UPDATE_BEFORE);
            emit(pos, changelog::StreamChangeOp::UPDATE_AFTER);
            break;
        case ChangelogOp::UNKNOWN:
            break;
        }
    }
    return pos;
}

Status ChangelogDetailBlockIterator::_copy_slice(const Block& src_block, size_t start_pos,
                                                 size_t end_pos, MutableColumns* target_columns) {
    const size_t emit_count = _output_ops.size();
    RETURN_IF_ERROR(changelog::write_changelog_ops(
            (*target_columns)[static_cast<size_t>(_op_col_idx)].get(), _output_ops));

    const bool all_insert = std::ranges::all_of(
            _output_ops, [](auto op) { return op == changelog::StreamChangeOp::INSERT; });
    const bool all_delete = !all_insert && std::ranges::all_of(_output_ops, [](auto op) {
        return op == changelog::StreamChangeOp::DELETE;
    });
    // Without UPDATEs (no 1-to-2 row expansion) or skipped UNKNOWNs, output rows map 1:1 to
    // `src_block[start_pos .. end_pos)`.
    const bool is_contiguous_range =
            (all_insert || all_delete) && emit_count == end_pos - start_pos;

    auto copy_single_column = [&](IColumn* dst_col, const IColumn& src_col) {
        if (is_contiguous_range) {
            dst_col->insert_range_from(src_col, start_pos, emit_count);
        } else {
            dst_col->insert_indices_from(src_col, _src_row_indices.data(),
                                         _src_row_indices.data() + emit_count);
        }
    };

    if (!all_insert && !all_delete) {
        _multi_srcs.resize(emit_count);
        _multi_positions.resize(emit_count);
        size_t* __restrict dst_pos = _multi_positions.data();
        const uint32_t* __restrict src_idx = _src_row_indices.data();
        for (size_t i = 0; i < emit_count; ++i) {
            dst_pos[i] = src_idx[i];
        }
    }

    for (size_t col_idx = 0; col_idx < target_columns->size(); ++col_idx) {
        if (std::cmp_equal(col_idx, _op_col_idx)) {
            continue;
        }
        IColumn* dst_col = (*target_columns)[col_idx].get();
        const uint32_t before_col_idx =
                _read_schema->before_column_ordinal(static_cast<uint32_t>(col_idx));

        // 1. Key, metadata, and hidden-before columns have no separate before-image column.
        if (before_col_idx == col_idx) {
            copy_single_column(dst_col, *src_block.get_by_position(col_idx).column);
            continue;
        }
        // 2. Value columns in a pure INSERT or pure DELETE slice read from a single column.
        if (all_insert || all_delete) {
            const size_t src_col_idx = all_delete ? before_col_idx : col_idx;
            copy_single_column(dst_col, *src_block.get_by_position(src_col_idx).column);
            continue;
        }
        // 3. Value columns in a mixed slice pick `before_col` or `after_col` per output row.
        const IColumn* after_col = src_block.get_by_position(col_idx).column.get();
        const IColumn* before_col = src_block.get_by_position(before_col_idx).column.get();
        const IColumn** __restrict dst_srcs = _multi_srcs.data();
        const changelog::StreamChangeOp* __restrict ops = _output_ops.data();
        for (size_t i = 0; i < emit_count; ++i) {
            const bool use_before = ops[i] == changelog::StreamChangeOp::DELETE ||
                                    ops[i] == changelog::StreamChangeOp::UPDATE_BEFORE;
            dst_srcs[i] = use_before ? before_col : after_col;
        }
        dst_col->insert_from_multi_column(_multi_srcs, _multi_positions);
    }
    return Status::OK();
}

Status ChangelogDetailBlockIterator::_emit_block_slice(MutableColumns* target_columns,
                                                       size_t* output_rows) {
    const Block& src_block = _cursor.block();
    const size_t start_pos = _cursor.row_pos();
    const size_t remaining = _cursor.row_limit() - *output_rows;
    const size_t end_pos = _collect_slice(src_block, start_pos, remaining);
    if (!_output_ops.empty()) {
        RETURN_IF_ERROR(_copy_slice(src_block, start_pos, end_pos, target_columns));
        *output_rows += _output_ops.size();
    }
    return _cursor.advance_to(end_pos);
}

Status ChangelogDetailBlockIterator::next_block(Block* block, bool* eof) {
    DCHECK_EQ(block->rows(), 0);
    RETURN_IF_ERROR(_cursor.ensure_started());
    if (_cursor.eof()) {
        *eof = true;
        return Status::OK();
    }

    auto target_columns_guard = block->mutate_columns_scoped();
    auto& target_columns = target_columns_guard.mutable_columns();
    size_t output_rows = 0;
    RETURN_IF_ERROR_OR_CATCH_EXCEPTION([&]() -> Status {
        while (output_rows < _cursor.row_limit() && !_cursor.eof()) {
            RETURN_IF_ERROR(_emit_block_slice(&target_columns, &output_rows));
        }
        return Status::OK();
    }());
    *eof = output_rows == 0;
    DCHECK(!(*eof) || _cursor.eof());
    return Status::OK();
}

} // namespace doris
