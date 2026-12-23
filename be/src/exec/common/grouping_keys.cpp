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

#include "exec/common/grouping_keys.h"

#include <algorithm>
#include <utility>

#include "common/cast_set.h"
#include "core/block/block.h"
#include "core/column/column_const.h"
#include "exec/common/agg_utils.h"
#include "exprs/vexpr.h"
#include "exprs/vexpr_context.h"

namespace doris {

Status evaluate_grouping_exprs(Block& block, const VExprContextSPtrs& expressions,
                               std::vector<int>& slots) {
    slots.resize(expressions.size());
    for (size_t i = 0; i < expressions.size(); ++i) {
        RETURN_IF_ERROR(expressions[i]->execute(&block, &slots[i]));
    }
    // Both comparison with an existing boundary and raw numeric lookup need full columns.
    for (int slot : slots) {
        if (is_column_const(*block.get_by_position(slot).column)) {
            block.replace_by_position_if_const(slot);
        }
    }
    return Status::OK();
}

void GroupingLimit::build(AggregatedDataVariants& data, const AggregateDataContainer& states,
                          const VExprContextSPtrs& expressions) {
    MutableColumns columns;
    for (const auto& expr : expressions) {
        columns.emplace_back(expr->root()->data_type()->create_column());
    }
    std::visit(Overload {[](std::monostate&) {
                             throw Exception(ErrorCode::INTERNAL_ERROR, "uninited hash table");
                         },
                         [&](auto& context) {
                             using Key = typename std::decay_t<decltype(context)>::Key;
                             const auto& table = context.table();
                             std::vector<Key> keys;
                             keys.reserve(table.size());
                             for (auto iter = states.begin(); iter != states.end(); ++iter) {
                                 keys.push_back(iter.template get_key<Key>());
                             }
                             context.insert_keys_into_columns(keys, columns,
                                                              cast_set<uint32_t>(keys.size()));
                             if (table.has_null_key_data()) {
                                 columns[0]->insert_data(nullptr, 0);
                             }
                         }},
               data.context);
    _build_heap(std::move(columns));
}

bool GroupingLimit::_less(size_t lhs, size_t rhs) const {
    for (size_t i = 0; i < _keys.size(); ++i) {
        int result = _keys[i]->compare_at(lhs, rhs, *_keys[i], _null_order[i]);
        if (result != 0) {
            return result * _order[i] < 0;
        }
    }
    return false;
}

void GroupingLimit::_build_heap(MutableColumns columns) {
    DCHECK(!ready());
    DCHECK_GT(_limit, 0);
    DCHECK_EQ(columns.size(), _order.size());
    DCHECK_EQ(columns.size(), _null_order.size());
    _keys = std::move(columns);
    const auto groups = _keys[0]->size();
    _heap.reserve(groups);
    auto less = [this](size_t lhs, size_t rhs) { return _less(lhs, rhs); };
    // Feed the existing groups in insertion order, just like subsequent groups.
    for (size_t row = 0; row < groups; ++row) {
        _heap.push_back(row);
        std::ranges::push_heap(_heap, less);
    }
    while (_heap.size() > _limit) {
        std::ranges::pop_heap(_heap, less);
        _heap.pop_back();
    }
}

void GroupingLimit::add_group(size_t row, const EqualityKeyColumns& columns) {
    DCHECK(ready());
    for (size_t i = 0; i < columns.size(); ++i) {
        _keys[i]->insert_from(*columns[i], row);
    }
    auto less = [this](size_t lhs, size_t rhs) { return _less(lhs, rhs); };
    _heap.push_back(_keys[0]->size() - 1);
    std::ranges::push_heap(_heap, less);
    std::ranges::pop_heap(_heap, less);
    _heap.pop_back();
}

bool GroupingLimit::filter(Block& block, std::span<const int> slots) {
    DCHECK(ready());
    const auto rows = block.rows();
    if (rows == 0) {
        return false;
    }
    DCHECK(slots.empty() || slots.size() == _keys.size());
    _compared.assign(rows, 0);
    _keep.assign(rows, uint8_t {0});
    for (size_t i = 0; i < _keys.size(); ++i) {
        const auto& input = block.get_by_position(slots.empty() ? i : slots[i]).column;
        input->compare_internal(_heap.front(), *_keys[i], _null_order[i], _order[i], _compared,
                                _keep.data());
    }
    // Ties still contribute to the group at the boundary.
    for (size_t i = 0; i < rows; ++i) {
        _keep[i] = !_compared[i] || _keep[i];
    }
    if (std::ranges::find(_keep, 0) == _keep.end()) {
        return false;
    }
    Block::filter_block_internal(&block, _keep);
    return true;
}

} // namespace doris
