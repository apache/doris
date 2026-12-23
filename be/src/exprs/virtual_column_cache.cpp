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

#include "exprs/virtual_column_cache.h"

#include <algorithm>
#include <utility>

#include "common/logging.h"
#include "core/block/block.h"
#include "core/column/column_nothing.h"
#include "exprs/vexpr.h"
#include "exprs/vexpr_context.h"
#include "runtime/thread_context.h"

namespace doris {

VirtualColumnCache::Scope::Scope(VExprContext& context, VirtualColumnCache& cache)
        : _context(context) {
    DCHECK_EQ(_context._virtual_column_cache, nullptr);
    _context._virtual_column_cache = &cache;
}

VirtualColumnCache::Scope::~Scope() {
    _context._virtual_column_cache = nullptr;
}

bool VirtualColumnCache::lookup(int cid, const IColumn::Selector* selector, size_t count,
                                ColumnPtr& result) const {
    DCHECK(!selector || selector->size() == count);
    auto it = _entries.find(cid);
    if (it == _entries.end()) {
        return false;
    }
    const auto& entry = it->second;
    // An all-NULL gather preserves the values but can lose ColumnConst. Use
    // only an exact subset hit in that case. Otherwise let the expression decide.
    if (entry.full &&
        !(selector && entry.full->is_nullable() && !is_column_const(*entry.full) &&
          std::ranges::all_of(*selector, [&](auto row) { return entry.full->is_null_at(row); }))) {
        result = VExpr::filter_column_with_selector(entry.full, selector, count);
        return true;
    }
    if (selector) {
        for (const auto& subset : entry.subsets) {
            if (std::ranges::equal(subset.rows, *selector)) {
                result = subset.column;
                return true;
            }
        }
    }
    return false;
}

void VirtualColumnCache::store(int cid, const IColumn::Selector* selector,
                               const ColumnPtr& result) {
    // A filter can shrink 128 MiB of strings to one byte without releasing
    // the buffer. Check capacity before keeping any reference, even for a subset.
    const size_t bytes =
            result->allocated_bytes() + (selector ? selector->size() * sizeof((*selector)[0]) : 0);
    if (bytes > _remaining_bytes) {
        return;
    }
    // The current result already counts against the query limit. Leave space
    // for another result of the same size, for example a second REPEAT.
    const auto* tracker = thread_context()->thread_mem_tracker_mgr->limiter_mem_tracker();
    if (tracker->limit() > 0 &&
        tracker->limit() - tracker->consumption() < static_cast<int64_t>(bytes)) {
        return;
    }
    auto& entry = _entries[cid];
    if (!selector) {
        DCHECK_EQ(result->size(), _rows);
        entry.subsets.clear();
        entry.retained_rows = 0;
        entry.full = result;
    } else if (!selector->empty() && entry.retained_rows + selector->size() <= _rows) {
        // The caller can reuse the selector for a different branch. Own the row numbers
        // and retain at most one batch of subset rows per virtual column.
        entry.subsets.push_back({{selector->begin(), selector->end()}, result});
        entry.retained_rows += selector->size();
    } else {
        return;
    }
    _remaining_bytes -= bytes;
}

void VirtualColumnCache::publish_full_columns(Block& block, std::vector<uint32_t>& ordinals) {
    DCHECK_EQ(_block, &block);
    for (auto& [cid, entry] : _entries) {
        if (entry.full) {
            DCHECK(check_and_get_column<ColumnNothing>(block.get_by_position(cid).column.get()));
            // Transfer ownership before Block::filter_block_internal checks for shared columns.
            block.replace_by_position(cid, std::move(entry.full));
            if (std::ranges::find(ordinals, cid) == ordinals.end()) {
                ordinals.push_back(cid);
            }
        }
    }
}

void VirtualColumnCache::publish_subsets(Block& block, const IColumn::Filter& filter,
                                         size_t survivors) {
    DCHECK_EQ(_block, &block);
    DCHECK_EQ(filter.size(), _rows);
    if (survivors == 0) {
        return;
    }
    DorisVector<uint32_t> selected;
    for (auto& [cid, entry] : _entries) {
        // A full result already moved into the block. A separately evaluated
        // all-NULL subset is only for callers inside the filter.
        if (!check_and_get_column<ColumnNothing>(block.get_by_position(cid).column.get())) {
            continue;
        }
        for (auto& subset : entry.subsets) {
            if (subset.rows.size() != survivors) {
                continue;
            }
            if (selected.empty()) {
                // Selectors index the compact input Block. The scan's sel_rowid_idx
                // instead addresses rows before the preceding storage predicates.
                selected.reserve(survivors);
                for (uint32_t i = 0; i < filter.size(); ++i) {
                    if (filter[i]) {
                        selected.push_back(i);
                    }
                }
            }
            if (subset.rows == selected) {
                block.replace_by_position(cid, std::move(subset.column));
                break;
            }
        }
    }
}
} // namespace doris
