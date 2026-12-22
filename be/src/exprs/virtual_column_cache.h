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

// One evaluation of the scan predicates, before the Block is compacted. Column positions
// already identify virtual slots, including references in different conjuncts.
class VirtualColumnCache {
public:
    VirtualColumnCache(const Block* block, size_t rows) : _block(block), _rows(rows) {}

    class Scope {
    public:
        Scope(VExprContext& context, VirtualColumnCache& cache);
        ~Scope();
        Scope(const Scope&) = delete;
        Scope& operator=(const Scope&) = delete;

    private:
        VExprContext& _context;
    };

    bool matches(const Block* block, const IColumn::Selector* selector, size_t count) const {
        return block == _block && (selector != nullptr || count == _rows);
    }

    bool lookup(int cid, const IColumn::Selector* selector, size_t count, ColumnPtr& result) const;
    void store(int cid, const IColumn::Selector* selector, const ColumnPtr& result);

    // Whole input columns must participate in the same compaction as the source columns.
    void publish_full_columns(Block& block, std::vector<uint32_t>& ordinals);
    // A branch result already in the final row order can be installed after compaction.
    void publish_subsets(Block& block, const IColumn::Filter& filter, size_t survivors);

private:
    struct Subset {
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
    DorisMap<int, Entry> _entries;
};
} // namespace doris
