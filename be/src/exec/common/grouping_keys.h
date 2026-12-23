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
#include <span>
#include <vector>

#include "common/status.h"
#include "core/column/column.h"
#include "core/custom_allocator.h"
#include "exec/common/equality_key_columns.h"
#include "exprs/vexpr_fwd.h"

namespace doris {

class Block;
struct AggregateDataContainer;
struct AggregatedDataVariants;

// Hold only slot positions until any ordered-limit filter has replaced columns.
Status evaluate_grouping_exprs(Block& block, const VExprContextSPtrs& expressions,
                               std::vector<int>& slots);

/// Top N over group keys. Only new groups in the table can move the boundary.
/// Rows passed through by streaming aggregation can be filtered against it.
class GroupingLimit {
public:
    GroupingLimit(size_t limit, const std::vector<int>& order, const std::vector<int>& null_order)
            : _limit(limit), _order(order), _null_order(null_order) {}

    bool ready() const { return !_heap.empty(); }
    size_t limit() const { return _limit; }
    void build(AggregatedDataVariants& data, const AggregateDataContainer& states,
               const VExprContextSPtrs& expressions);
    void add_group(size_t row, const EqualityKeyColumns& columns);

    /// Return whether rows were removed. Output blocks have their keys in the leading slots.
    bool filter(Block& block, std::span<const int> slots = {});

private:
    void _build_heap(MutableColumns columns);
    bool _less(size_t lhs, size_t rhs) const;

    size_t _limit;
    std::vector<int> _order;
    std::vector<int> _null_order;
    MutableColumns _keys;
    DorisVector<size_t> _heap;
    IColumn::Filter _keep;
    std::vector<uint8_t> _compared;
};

} // namespace doris
