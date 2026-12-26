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
#include <map>

#include "core/column/column.h"
#include "core/custom_allocator.h"

namespace doris {
class Block;
class VExprContext;

// Keep complete virtual columns by Block position for one call to
// SegmentIterator::_execute_common_expr(). The same Block can hold a new batch later.
class ScanBatchVirtualColumns {
public:
    // Block::rows() can be zero when the first column is a placeholder.
    ScanBatchVirtualColumns(const Block* block, size_t rows) : _block(block), _rows(rows) {}

    // Bind these results to one expression context for one execute_filter() call.
    class Scope {
    public:
        Scope(VExprContext& context, ScanBatchVirtualColumns& columns);
        ~Scope();
        Scope(const Scope&) = delete;
        Scope& operator=(const Scope&) = delete;

    private:
        VExprContext& _context;
    };

    bool matches(const Block* block, size_t count) const {
        return block == _block && count == _rows;
    }

    bool lookup(int cid, ColumnPtr& result) const;
    void store(int cid, const ColumnPtr& result);

    // After the last predicate, compact results before filtering the input columns.
    void prepare_output_columns(const IColumn::Filter& filter, size_t survivors);

    // Move results into their placeholders after the input columns have been filtered.
    void publish_columns(Block& block);

private:
    const Block* _block;
    size_t _rows;
    DorisMap<int, ColumnPtr> _columns;
};
} // namespace doris
