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

#include "exprs/scan_batch_virtual_columns.h"

#include <utility>

#include "common/logging.h"
#include "core/block/block.h"
#include "core/column/column_nothing.h"
#include "exprs/vexpr_context.h"

namespace doris {

ScanBatchVirtualColumns::Scope::Scope(VExprContext& context, ScanBatchVirtualColumns& columns)
        : _context(context) {
    DCHECK_EQ(_context._scan_batch_virtual_columns, nullptr);
    _context._scan_batch_virtual_columns = &columns;
}

ScanBatchVirtualColumns::Scope::~Scope() {
    _context._scan_batch_virtual_columns = nullptr;
}

bool ScanBatchVirtualColumns::lookup(int cid, ColumnPtr& result) const {
    auto it = _columns.find(cid);
    if (it == _columns.end()) {
        return false;
    }
    result = it->second;
    return true;
}

void ScanBatchVirtualColumns::store(int cid, const ColumnPtr& result) {
    DCHECK_EQ(result->size(), _rows);
    _columns.emplace(cid, result);
}

void ScanBatchVirtualColumns::prepare_output_columns(const IColumn::Filter& filter,
                                                     size_t survivors) {
    DCHECK_EQ(filter.size(), _rows);
    DCHECK_GT(survivors, 0);
    if (survivors == _rows) {
        return;
    }
    for (auto& [cid, column] : _columns) {
        // ASCII(s) can share the NULL map of s. Filter its small result first
        // so that the scan can filter s in place.
        if (column->is_exclusive()) {
            column->assert_mutable()->filter(filter);
        } else {
            column = column->filter(filter, survivors);
        }
        DCHECK_EQ(column->size(), survivors);
    }
}

void ScanBatchVirtualColumns::publish_columns(Block& block) {
    DCHECK_EQ(_block, &block);
    for (auto& [cid, column] : _columns) {
        DCHECK(check_and_get_column<ColumnNothing>(block.get_by_position(cid).column.get()));
        block.replace_by_position(cid, std::move(column));
    }
}
} // namespace doris
