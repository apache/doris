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
    if (entry.full) {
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
    auto& entry = _entries[cid];
    if (!selector) {
        DCHECK_EQ(result->size(), _rows);
        entry.subsets.clear();
        entry.full = result;
    } else if (!selector->empty() && entry.retained_rows + selector->size() <= _rows) {
        // The caller can reuse the selector for a different branch. Own the row numbers
        // and retain at most one batch of subset rows per virtual column.
        entry.subsets.push_back({{selector->begin(), selector->end()}, result});
        entry.retained_rows += selector->size();
    }
}

void VirtualColumnCache::publish_full_columns(Block& block, std::vector<uint32_t>& ordinals) {
    DCHECK_EQ(_block, &block);
    for (auto& [cid, entry] : _entries) {
        if (entry.full) {
            DCHECK(check_and_get_column<ColumnNothing>(block.get_by_position(cid).column.get()));
            block.replace_by_position(cid, entry.full->convert_to_full_column_if_const());
            // Drop our reference before Block::filter_block_internal checks exclusive ownership.
            entry.full.reset();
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
                block.replace_by_position(cid, subset.column->convert_to_full_column_if_const());
                break;
            }
        }
    }
}
} // namespace doris
