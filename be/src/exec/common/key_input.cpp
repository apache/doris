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

#include "exec/common/key_input.h"

#include <utility>
#include <vector>

#include "core/block/block.h"

namespace doris {

KeyInput::KeyInput(const Block& block, std::span<const int> slots) {
    _columns.reserve(slots.size());
    for (int slot : slots) {
        _columns.push_back(block.get_by_position(slot).column.get());
    }
}

Columns materialize_grouping_columns(const Block& block, std::span<const int> slots) {
    Columns columns;
    columns.reserve(slots.size());
    std::vector<size_t> first;
    if (slots.size() > 1) {
        first.resize(block.columns(), slots.size());
    }
    for (int slot : slots) {
        if (!first.empty()) {
            if (first[slot] != slots.size()) {
                columns.push_back(columns[first[slot]]);
                continue;
            }
            first[slot] = columns.size();
        }
        columns.push_back(block.get_by_position(slot).column->as_equality_key_column());
    }
    return columns;
}

} // namespace doris
