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

#include "storage/iterator/changelog_iterator_utils.h"

#include <utility>

#include "core/column/column_nullable.h"
#include "core/column/column_vector.h"
#include "core/typeid_cast.h"

namespace doris::changelog {

ChangelogOpColumnView::ChangelogOpColumnView(const IColumn& col) {
    const IColumn* nested = &col;
    if (const auto* nullable = check_and_get_column<ColumnNullable>(*nested)) {
        _null_map = nullable->get_null_map_data().data();
        nested = &nullable->get_nested_column();
    }
    if (const auto* int_col = check_and_get_column<ColumnInt64>(*nested)) {
        _data = int_col->get_data().data();
    }
}

ChangelogOp read_changelog_op(const IColumn& col, size_t row) {
    return ChangelogOpColumnView(col).op_at(row);
}

Status write_changelog_op(IColumn* col, StreamChangeOp op) {
    const StreamChangeOp single[1] = {op};
    return write_changelog_ops(col, single);
}

Status write_changelog_ops(IColumn* col, std::span<const StreamChangeOp> ops) {
    IColumn* nested = col;
    if (auto* nullable = typeid_cast<ColumnNullable*>(nested)) {
        auto& null_map = nullable->get_null_map_data();
        null_map.resize_fill(null_map.size() + ops.size(), 0);
        nested = &nullable->get_nested_column();
    }
    auto* int_col = typeid_cast<ColumnInt64*>(nested);
    if (int_col == nullptr) [[unlikely]] {
        return Status::InternalError("unexpected changelog op column type: {}", col->get_name());
    }
    auto& data = int_col->get_data();
    const size_t old_size = data.size();
    data.resize(old_size + ops.size());
    int64_t* __restrict dst = data.data() + old_size;
    for (size_t i = 0; i < ops.size(); ++i) {
        dst[i] = static_cast<int64_t>(ops[i]);
    }
    return Status::OK();
}

ChangelogInputCursor::ChangelogInputCursor(std::unique_ptr<BlockIterator> input,
                                           const ReadSchema& read_schema,
                                           BlockBatchLimit batch_limit)
        : _input(std::move(input)),
          _batch_limit(batch_limit),
          _block(read_schema.create_read_block()),
          _row_limit(_batch_limit.max_rows()) {}

Status ChangelogInputCursor::ensure_started() {
    if (_block.rows() > 0 || _eof) {
        return Status::OK();
    }
    return _refill();
}

Status ChangelogInputCursor::advance_to(size_t pos) {
    if (_eof) {
        return Status::OK();
    }
    if (pos < _block.rows()) {
        _pos = pos;
        return Status::OK();
    }
    return _refill();
}

Status ChangelogInputCursor::_refill() {
    while (true) {
        _block.clear_column_data();
        bool input_eof = false;
        RETURN_IF_ERROR(_input->next_block(&_block, &input_eof));
        if (input_eof) {
            _eof = true;
            _pos = 0;
            return Status::OK();
        }
        if (_block.rows() > 0) {
            _pos = 0;
            _row_limit = _batch_limit.row_limit(_block);
            return Status::OK();
        }
    }
}

} // namespace doris::changelog
