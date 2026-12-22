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
#include "core/column/column_nullable.h"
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

void ScanBatchVirtualColumns::release_variable_column() {
    if (_variable_cid >= 0) {
        _columns.erase(_variable_cid);
        _variable_cid = -1;
    }
}

void ScanBatchVirtualColumns::store(int cid, const ColumnPtr& result) {
    DCHECK_EQ(result->size(), _rows);
    // A second owner would force functions such as ROUND to clone the entire
    // nested column when normalizing NULL payloads in a mixed batch.
    const auto* nullable = check_and_get_column<ColumnNullable>(result.get());
    if (nullable && nullable->get_nested_column().support_replace_column_null_data() &&
        nullable->is_exclusive()) {
        const auto [has_null, only_null] = nullable->get_null_map_state();
        if (has_null && !only_null) {
            return;
        }
    }
    if (result->is_variable_length()) {
        DCHECK_EQ(_variable_cid, -1);
        _variable_cid = cid;
    }
    _columns.emplace(cid, result);
}

void ScanBatchVirtualColumns::publish_columns(Block& block) {
    DCHECK_EQ(_block, &block);
    for (auto& [cid, column] : _columns) {
        DCHECK(check_and_get_column<ColumnNothing>(block.get_by_position(cid).column.get()));
        block.replace_by_position(cid, std::move(column));
    }
}
} // namespace doris
