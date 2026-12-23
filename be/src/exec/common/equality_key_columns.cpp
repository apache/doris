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

#include "exec/common/equality_key_columns.h"

#include <utility>
#include <vector>

#include "common/logging.h"
#include "core/block/block.h"
#include "core/column/column_vector.h"
#include "util/simd/bits.h"

namespace doris {

void EqualityKeyColumns::_append(const IColumn& input) {
    const auto& key = _columns.emplace_back(input.as_equality_key_column(&_copied_bytes));
    _has_private_columns |= key.get() != &input;
}

ColumnPtr EqualityKeyColumns::owned_single_key() const {
    DCHECK_EQ(size(), 1);
    return _has_private_columns ? _columns.front() : nullptr;
}

EqualityKeyColumns::EqualityKeyColumns(const ColumnRawPtrs& columns) {
    _columns.reserve(columns.size());
    for (const auto* column : columns) {
        _append(*column);
    }
}

EqualityKeyColumns EqualityKeyColumns::for_join(const ColumnRawPtrs& columns,
                                                const uint8_t* null_map) {
    EqualityKeyColumns result(columns);
    // Multi-column layouts encode NULLs themselves. A single fixed-width key
    // borrows its bytes, so replace hidden values on a private copy only.
    if (null_map && columns.size() == 1 && columns.front()->support_replace_column_null_data() &&
        simd::contain_one(null_map, columns.front()->size())) {
        auto& key = result._columns.front();
        auto normalized = IColumn::mutate(std::move(key));
        normalized->replace_column_null_data(null_map);
        result._copied_bytes = normalized->allocated_bytes();
        key = std::move(normalized);
        result._has_private_columns = true;
    }
    return result;
}

EqualityKeyColumns::EqualityKeyColumns(const Block& block, std::span<const int> slots) {
    _columns.reserve(slots.size());
    // Repeated slots must share one copy even when streaming output replaces
    // the first input slot before consuming the second one.
    std::vector<size_t> first;
    if (slots.size() > 1) {
        first.resize(block.columns(), slots.size());
    }
    for (int slot : slots) {
        if (!first.empty()) {
            if (first[slot] != slots.size()) {
                _columns.push_back(_columns[first[slot]]);
                continue;
            }
            first[slot] = _columns.size();
        }
        _append(*block.get_by_position(slot).column);
    }
}

namespace {
size_t estimate_column_copy(const IColumn& column) {
    if (is_column<ColumnFloat32>(column) || is_column<ColumnFloat64>(column)) {
        return column.byte_size();
    }
    size_t bytes = 0;
    column.for_each_subcolumn([&](const IColumn& child) { bytes += estimate_column_copy(child); });
    return bytes;
}
} // namespace

size_t EqualityKeyColumns::estimate_copy_bytes(const ColumnRawPtrs& columns, bool replace_nulls) {
    if (replace_nulls && columns.front()->support_replace_column_null_data()) {
        return columns.front()->byte_size();
    }
    // Estimate before materialization, without scanning values or allocating a copy.
    size_t bytes = 0;
    for (const auto* column : columns) {
        bytes += estimate_column_copy(*column);
    }
    return bytes;
}

} // namespace doris
