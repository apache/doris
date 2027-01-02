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

#include "core/column/column.h"
#include "core/custom_allocator.h"
#include "core/pod_array.h"
#include "storage/segment/common.h"

namespace doris::segment_v2 {

class ColumnIterator;

// One batch of a segment scan. A selector indexes candidates, while a range filter
// indexes physical rows starting at first. E.g. candidates [10,12,13] and selector
// [0,2] select rows 10 and 13, so the filter for a read of [10,13] is [1,0,0,1].
class AdaptiveRowSelection {
public:
    enum class ReadPolicy { ROWIDS_ONLY, ADAPTIVE, PREFER_RANGE };
    static ReadPolicy policy_for(PrimitiveType type, const ColumnIterator* iter);

    enum class Mode { EMPTY, RANGE, RANGE_FILTER, ROWIDS };
    struct ReadPlan {
        Mode mode;
        rowid_t first = 0;
        size_t count = 0;
        const IColumn::Filter* filter = nullptr;
        std::span<const rowid_t> rowids;
    };

    // The range iterator supplies strictly increasing, unique rows (even in reverse
    // scans, individual batches are ascending). Its buffer lives until the next reset.
    void reset(std::span<const rowid_t> candidates);
    uint16_t size() const { return _size; }

    // Predicate columns are copied by selector. Convert their vector flags and
    // count survivors in one pass. Short-circuit and delete predicates then
    // compact the same indices. Expressions alone can stay in filter form.
    template <typename Evaluate>
    void evaluate_vector_predicates(Evaluate evaluate) {
        DCHECK(_form == Form::ALL);
        _filter.resize(_size);
        evaluate(reinterpret_cast<bool*>(_filter.data()));
        _select_from_filter();
        _invalidate_reads();
    }

    template <typename Evaluate>
    void refine_selector(Evaluate evaluate) {
        _ensure_selector();
        _size = evaluate(_selector.data(), _size);
        _invalidate_reads();
    }

    const uint16_t* selector() {
        _ensure_selector();
        return _selector.data();
    }

    // Update size() and return the mask over the input rows for Block filtering.
    // We may take ownership of filter. Use the returned reference while both the
    // caller's filter and this selection are alive and before the next mutation.
    const IColumn::Filter& apply_filter(IColumn::Filter& filter, bool can_filter_all = false);
    void keep_slice(size_t offset, size_t count);
    std::span<const rowid_t> rowids();

    // Views remain valid until the selection changes. All columns at this stage
    // can share the mask and/or the gathered physical row IDs.
    ReadPlan plan(ReadPolicy policy);

    template <typename Visit>
    void for_each_rowid(Visit visit) const {
        if (_form == Form::FILTER) {
            for (size_t i = 0; i < _filter.size(); ++i) {
                if (_filter[i]) {
                    visit(_candidates[i]);
                }
            }
        } else {
            for (size_t i = 0; i < _size; ++i) {
                visit(_candidates[_form == Form::ALL ? i : _selector[i]]);
            }
        }
    }

private:
    enum class Form { ALL, FILTER, SELECTOR };
    void _invalidate_reads();
    void _find_range();
    const IColumn::Filter& _range_filter();

    void _ensure_selector();
    void _select_from_filter();

    std::span<const rowid_t> _candidates;
    uint16_t _size = 0;
    Form _form = Form::ALL;
    DorisVector<uint16_t> _selector;
    IColumn::Filter _filter;

    rowid_t _first = 0;
    uint64_t _span = 0;
    IColumn::Filter _mask;
    PaddedPODArray<rowid_t> _rowids;
};

} // namespace doris::segment_v2
