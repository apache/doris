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
#include <span>
#include <utility>

#include "common/cast_set.h"
#include "core/column/column.h"

namespace doris {

class Block;

// A batch owns only the pointer list. Source columns and the external row mask
// must outlive all lookups in this batch. A layout owns any transformed keys.
class KeyInput {
public:
    explicit KeyInput(ColumnRawPtrs columns, const uint8_t* outer_nulls = nullptr)
            : _columns(std::move(columns)), _outer_nulls(outer_nulls) {}
    KeyInput(const Block& block, std::span<const int> slots);

    size_t size() const { return _columns.size(); }
    const IColumn* operator[](size_t i) const { return _columns[i]; }
    const IColumn* front() const { return _columns.front(); }
    const uint8_t* outer_nulls() const { return _outer_nulls; }
    uint32_t rows() const { return cast_set<uint32_t>(front()->size()); }

private:
    ColumnRawPtrs _columns;
    const uint8_t* _outer_nulls = nullptr;
};

// Only pass-through needs column-shaped keys. Take all references before
// replacing any slots in the input block (two keys can use the same slot).
Columns materialize_grouping_columns(const Block& block, std::span<const int> slots);

} // namespace doris
