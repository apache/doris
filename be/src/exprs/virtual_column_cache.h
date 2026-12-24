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
    // A full result can serve only a full request. A subset must match all
    // positions in order. For example, [2, 0, 2] cannot serve [0, 2, 2].
    // An expression can return a vector for a batch and a constant for one
    // branch. A caller such as TRIM can require a constant argument.
    bool lookup(int cid, const IColumn::Selector* selector, size_t count, ColumnPtr& result) const;

    // Store only successful results. Charge column capacity and copied row numbers.
    // Keep full and selected results separate until the filter finishes.
    // For a subset, copy the positions because the caller can change the selector.
    // Skip empty subsets. Keep at most _rows positions across all subsets for one cid.
    // For example, if _rows is 3 and [0, 2] is in the cache, skip [1, 2].
    // The two subsets would use four positions because position 2 counts twice.
    void store(int cid, const IColumn::Selector* selector, const ColumnPtr& result);

    // Call this once after the last predicate and before Block compaction.
    // Do not call lookup() or store() again. Release unused results now.
    // For example, ASCII(s) can share the NULL map of s. If the cache keeps
    // that map, filtering s must copy the string buffer, even for one deletion.
    //
    // Keep a full result only if all input rows survived. Filtering the result
    // can hide an error or change a value. For example, IF can return a constant
    // pattern for the remaining rows and change how SPLIT_BY_REGEXP handles it.
    //
    // A subset must match the survivors in order. For filter [1, 0, 1],
    // [0, 2] matches. [2, 0] and [0, 1] do not. Leave the placeholder on a miss.
    void retain_matching_columns(const IColumn::Filter& filter, size_t survivors);

    // After compaction, replace only the placeholders with a matching result.
    // Transfer constants without expansion. The scan expands them at materialization.
    void publish_columns(Block& block);

private:
    struct Subset {
        // rows[i] identifies the input row that produced column[i].
        DorisVector<uint32_t> rows;
        ColumnPtr column;
    };
    struct Entry {
        // During filtering, this is the full result. After retain_matching_columns(),
        // it is the result for the surviving rows, or null if no result matched.
        ColumnPtr result;
        DorisVector<Subset> subsets;
        size_t retained_rows = 0;
    };
    const Block* _block;
    size_t _rows;
    size_t _remaining_bytes;
    DorisMap<int, Entry> _entries;
};
} // namespace doris
