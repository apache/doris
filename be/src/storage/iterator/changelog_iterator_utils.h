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

#include <cstddef>
#include <cstdint>
#include <memory>
#include <span>
#include <vector>

#include "common/status.h"
#include "core/block/block.h"
#include "core/column/column.h"
#include "storage/changelog_types.h"
#include "storage/iterator/block_batch_limit.h"
#include "storage/iterator/block_iterator.h"
#include "storage/schema.h"

namespace doris::changelog {

// Lightweight per-block view over the changelog op column to avoid per-row type dispatch.
class ChangelogOpColumnView {
public:
    explicit ChangelogOpColumnView(const IColumn& col);

    ChangelogOp op_at(size_t row) const {
        if (_data == nullptr || (_null_map != nullptr && _null_map[row] != 0)) {
            return ChangelogOp::UNKNOWN;
        }
        return static_cast<ChangelogOp>(_data[row]);
    }

private:
    const uint8_t* _null_map = nullptr;
    const int64_t* _data = nullptr;
};

ChangelogOp read_changelog_op(const IColumn& col, size_t row);
Status write_changelog_op(IColumn* col, StreamChangeOp op);
Status write_changelog_ops(IColumn* col, std::span<const StreamChangeOp> ops);

enum class ProjectedMinDeltaCompareMode : uint8_t {
    DEFAULT,
    BITWISE_FLOAT,
    BITWISE_DOUBLE,
    BITWISE_COMPLEX,
    CONSERVATIVE,
};

std::vector<ProjectedMinDeltaCompareMode> resolve_projected_min_delta_compare_modes(
        const ReadSchema& read_schema);

bool projected_min_delta_special_equal(const IColumn& before_col, const IColumn& after_col,
                                       size_t after_row, ProjectedMinDeltaCompareMode mode,
                                       const DataTypePtr& data_type);

// Steps over a BlockIterator, reading its first Block lazily on first use and caching the
// adaptive output row limit once per input Block.
class ChangelogInputCursor {
public:
    ChangelogInputCursor(std::unique_ptr<BlockIterator> input, const ReadSchema& read_schema,
                         BlockBatchLimit batch_limit);

    Status ensure_started();
    Status advance_to(size_t pos);

    bool eof() const { return _eof; }
    const Block& block() const { return _block; }
    size_t row_pos() const { return _pos; }
    size_t row_limit() const { return _row_limit; }

    void update_profile(RuntimeProfile* profile) { _input->update_profile(profile); }

private:
    Status _refill();

    const std::unique_ptr<BlockIterator> _input;
    const BlockBatchLimit _batch_limit;
    Block _block;
    // 0-based index of the next unconsumed row in `_block`.
    size_t _pos = 0;
    // Cached row limit computed by `_batch_limit` for the current `_block` so callers do not
    // recompute `Block::bytes()` on every key group or slice.
    size_t _row_limit;
    bool _eof = false;
};

} // namespace doris::changelog
