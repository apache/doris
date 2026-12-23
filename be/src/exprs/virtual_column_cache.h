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
#include <map>
#include <vector>

#include "core/column/column.h"
#include "core/custom_allocator.h"

namespace doris {
class Block;
class VExprContext;

// SegmentIterator uses one cache for one input batch in _execute_common_expr().
// The key (cid) is the position of a virtual column in the input Block.
// Different predicates can use the same result if they refer to the same position.
// Never use this cache for the next batch, even if the Block address stays the same.
//
// VirtualSlotRef checks whether the expression permits reuse.
// If lookup() returns false, VirtualSlotRef evaluates only the requested rows.
// The cache never requests values for rows that a short-circuit branch skips.
//
// A selector lists row positions in the input Block. Positions start at zero.
// For example, storage filters can leave rows [3, 7, 11] in the Block.
// The selector [0, 2] then selects rows 3 and 11.
class VirtualColumnCache {
public:
    // Use the row count after storage filters and before the scan predicates.
    // Block::rows() can return zero if the first column is a ColumnNothing placeholder.
    // Limit all slots together to the default target size of one scan block (8 MiB).
    // A wide temporary must not stay alive while the next predicate allocates its result.
    static constexpr size_t MAX_RETAINED_BYTES = 8 * 1024 * 1024;
    VirtualColumnCache(const Block* block, size_t rows, size_t byte_budget = MAX_RETAINED_BYTES)
            : _block(block), _rows(rows), _remaining_bytes(byte_budget) {}

    // Attach the cache to one expression context for one execute_filter() call.
    // The destructor detaches the cache on success or error.
    // SegmentIterator keeps the results for the next predicate in this batch.
    class Scope {
    public:
        Scope(VExprContext& context, VirtualColumnCache& cache);
        ~Scope();
        Scope(const Scope&) = delete;
        Scope& operator=(const Scope&) = delete;

    private:
        VExprContext& _context;
    };

    // Call matches() before lookup() or store(). Both operations require the same Block.
    // A null selector requests the full batch. In this case, count must equal _rows.
    // If a selector is present, matches() checks only the Block address.
    // The caller must supply valid positions and set count to the selector size.
    bool matches(const Block* block, const IColumn::Selector* selector, size_t count) const {
        return block == _block && (selector != nullptr || count == _rows);
    }

    // Return true and set result if the cache can supply the requested rows.
    // A full column can supply repeated positions. If a selection has only NULLs,
    // evaluate it separately. A function such as LOWER can return a constant NULL
    // for that selection. A caller such as TRIM can require a constant argument.
    // For example, selector [2, 0, 2] selects [31, 11, 31] from [11, 21, 31].
    // A subset requires an exact match. A result for [0, 2] cannot supply [2, 0],
    // [0], or a request for the full column.
    bool lookup(int cid, const IColumn::Selector* selector, size_t count, ColumnPtr& result) const;

    // Store only successful results. Charge column capacity and copied row numbers.
    // Do not refund earlier charges when a full column replaces subsets. A caller
    // can still hold a reference to a subset until its expression finishes.
    // For a subset, copy the positions because the caller can change the selector.
    // Skip empty subsets. Keep at most _rows positions across all subsets for one cid.
    // For example, if _rows is 3 and [0, 2] is in the cache, skip [1, 2].
    // The two subsets would use four positions because position 2 counts twice.
    void store(int cid, const IColumn::Selector* selector, const ColumnPtr& result);

    // Before Block compaction, replace each placeholder that has a full result.
    // Keep one copy of a constant value until the scan applies its filter and read limit.
    // For example, a filter can keep one row from 4096 rows with the same 1 MiB string.
    // Expanding the string before the filter would exceed the 32-bit column size limit.
    // Include each column position in ordinals so the filter applies to the result once.
    // For example, the filter [1, 0, 1] reduces [11, 21, 31] to [11, 31].
    void publish_full_columns(Block& block, std::vector<uint32_t>& ordinals);

    // After Block compaction, return immediately if no rows survived.
    // Otherwise, use a subset only if its positions match all surviving input positions in order.
    // Do not apply the filter to the subset again. Keep constants compact here too.
    // The scan can still discard rows to satisfy its read limit.
    // For the filter [1, 0, 1], subset [0, 2] matches.
    // Subset [0, 1] has the same size but contains the wrong second row.
    // If no subset matches, leave the placeholder. SegmentIterator computes the column later.
    void publish_subsets(Block& block, const IColumn::Filter& filter, size_t survivors);

private:
    struct Subset {
        // rows[i] identifies the input row that produced column[i].
        DorisVector<uint32_t> rows;
        ColumnPtr column;
    };
    struct Entry {
        ColumnPtr full;
        DorisVector<Subset> subsets;
        size_t retained_rows = 0;
    };
    const Block* _block;
    size_t _rows;
    size_t _remaining_bytes;
    DorisMap<int, Entry> _entries;
};
} // namespace doris
