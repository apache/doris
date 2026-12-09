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
#include <vector>

#include "common/status.h"
#include "core/block/block.h"
#include "core/column/column.h"
#include "core/custom_allocator.h"
#include "storage/changelog_types.h"
#include "storage/iterator/block_batch_limit.h"
#include "storage/iterator/block_iterator.h"
#include "storage/iterator/changelog_iterator_utils.h"
#include "storage/schema.h"

namespace doris {

// Emits every recorded changelog event in (key, TSO) order for DETAIL scans: APPEND -> INSERT,
// DELETE -> DELETE (with before image), UPDATE -> UPDATE_BEFORE + UPDATE_AFTER (always kept
// together in the same output Block, so an output Block holds at most `row_limit + 1` rows).
// Processes each input Block slice column-by-column using range, index, or multi-column copies.
class ChangelogDetailBlockIterator final : public BlockIterator {
public:
    ChangelogDetailBlockIterator(std::unique_ptr<BlockIterator> input, BlockBatchLimit batch_limit,
                                 ReadSchemaSPtr read_schema);

    Status next_block(Block* block, bool* eof) override;

    void update_profile(RuntimeProfile* profile) override { _cursor.update_profile(profile); }

private:
    size_t _collect_slice(const Block& src_block, size_t start_pos, size_t remaining);
    Status _copy_slice(const Block& src_block, size_t start_pos, size_t end_pos,
                       MutableColumns* target_columns);
    Status _emit_block_slice(MutableColumns* target_columns, size_t* output_rows);

    changelog::ChangelogInputCursor _cursor;
    const ReadSchemaSPtr _read_schema;
    const int32_t _op_col_idx;

    // Reusable per-slice batch buffers to keep column copies vectorized without heap churn.
    DorisVector<uint32_t> _src_row_indices;
    DorisVector<changelog::StreamChangeOp> _output_ops;
    // IColumn::insert_from_multi_column requires std::vector with default allocator.
    std::vector<const IColumn*> _multi_srcs;
    std::vector<size_t> _multi_positions;
};

} // namespace doris
