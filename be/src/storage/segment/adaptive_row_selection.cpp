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

#include "storage/segment/adaptive_row_selection.h"

#include <cstring>
#include <limits>
#include <numeric>
#include <utility>

#include "core/data_type/primitive_type.h"
#include "storage/segment/column_reader.h"
#include "util/simd/bits.h"
#include "util/simd/selection.h"

namespace doris::segment_v2 {

void AdaptiveRowSelection::_invalidate_reads() {
    _span = 0;
    _mask.clear();
    _rowids.clear();
}

void AdaptiveRowSelection::reset(std::span<const rowid_t> candidates) {
    DCHECK_LE(candidates.size(), std::numeric_limits<uint16_t>::max());
    _candidates = candidates;
    _size = static_cast<uint16_t>(candidates.size());
    _form = Form::ALL;
    _invalidate_reads();
}

void AdaptiveRowSelection::_ensure_selector() {
    if (_form == Form::ALL) {
        _selector.resize(_size);
        std::iota(_selector.begin(), _selector.end(), uint16_t {0});
        _form = Form::SELECTOR;
    } else if (_form == Form::FILTER) {
        _select_from_filter();
    }
}

void AdaptiveRowSelection::_select_from_filter() {
    _selector.resize(_filter.size());
    _size = simd::filter_to_selector(_filter.data(), static_cast<uint16_t>(_filter.size()),
                                     _selector.data());
    _form = Form::SELECTOR;
}

const IColumn::Filter& AdaptiveRowSelection::apply_filter(IColumn::Filter& filter,
                                                          bool can_filter_all) {
    DCHECK_EQ(filter.size(), _size);
    size_t passed = 0;
    if (!can_filter_all) {
        switch (_form) {
        case Form::ALL:
            passed = filter.size() -
                     simd::count_zero_num(reinterpret_cast<const int8_t*>(filter.data()),
                                          filter.size());
            break;
        case Form::SELECTOR:
            passed = simd::filter_in_place(_selector.data(), filter.data(), filter.size());
            break;
        case Form::FILTER: {
            // Only prior survivors consume an input byte. For [1,0,1] and [0,1],
            // the block needs [0,1] while the candidates need [0,0,1].
            size_t pos = 0;
            for (auto& bit : _filter) {
                if (bit) {
                    bit = filter[pos++];
                    passed += bit != 0;
                }
            }
            DCHECK_EQ(pos, filter.size());
            break;
        }
        }
    }

    if (passed == _size) {
        return filter;
    }
    _invalidate_reads();
    _size = static_cast<uint16_t>(passed);
    if (_size == 0) {
        _form = Form::SELECTOR;
    } else if (_form == Form::ALL) {
        _filter = std::move(filter);
        _form = Form::FILTER;
        return _filter;
    }
    return filter;
}

void AdaptiveRowSelection::keep_slice(size_t offset, size_t count) {
    DCHECK_LE(offset + count, _size);
    if (count == _size) {
        return;
    }
    if (_form == Form::ALL) {
        _candidates = _candidates.subspan(offset, count);
    } else if (_form == Form::SELECTOR) {
        if (offset && count) {
            memmove(_selector.data(), _selector.data() + offset, count * sizeof(uint16_t));
        }
    } else {
        size_t pos = 0;
        for (auto& bit : _filter) {
            if (bit) {
                bit = pos >= offset && pos < offset + count;
                ++pos;
            }
        }
    }
    _size = static_cast<uint16_t>(count);
    _invalidate_reads();
}

std::span<const rowid_t> AdaptiveRowSelection::rowids() {
    if (_form == Form::ALL) {
        return _candidates;
    }
    if (_rowids.empty() && _size) {
        _rowids.resize(_size);
        if (_form == Form::FILTER) {
            const auto written = simd::filter_to(_candidates.data(), _filter.data(), _filter.size(),
                                                 _rowids.data());
            DCHECK_EQ(written, _size);
        } else {
            for (size_t i = 0; i < _size; ++i) {
                _rowids[i] = _candidates[_selector[i]];
            }
        }
    }
    return {_rowids.data(), _rowids.size()};
}

void AdaptiveRowSelection::_find_range() {
    size_t first = 0;
    size_t last = _candidates.size() - 1;
    if (_form == Form::SELECTOR) {
        first = _selector[0];
        last = _selector[_size - 1];
    } else if (_form == Form::FILTER) {
        while (!_filter[first]) {
            ++first;
        }
        while (!_filter[last]) {
            --last;
        }
    }
    _first = _candidates[first];
    _span = uint64_t(_candidates[last]) - _first + 1;
}

const IColumn::Filter& AdaptiveRowSelection::_range_filter() {
    // Reuse the expression mask only when every candidate position maps to the
    // same physical offset. An index can leave holes even if all predicates pass.
    if (_form == Form::FILTER && _span == _candidates.size() && _first == _candidates.front() &&
        uint64_t(_candidates.back()) - _first + 1 == _span) {
        return _filter;
    }
    if (_mask.empty()) {
        _mask.resize_fill(_span, 0);
        for_each_rowid([&](rowid_t row) { _mask[row - _first] = 1; });
    }
    return _mask;
}

AdaptiveRowSelection::ReadPolicy AdaptiveRowSelection::policy_for(PrimitiveType type,
                                                                  const ColumnIterator* iter) {
    // Over-read only ordinary narrow numeric columns. Nested recovery, metadata-only
    // reads, virtual columns and synthesized defaults retain their iterator semantics.
    const bool narrow = (is_int_or_bool(type) && type != TYPE_LARGEINT) || is_float_or_double(type);
    if (!narrow || dynamic_cast<const FileColumnIterator*>(iter) == nullptr ||
        !iter->need_to_read() || iter->read_null_map_only() || iter->read_offset_only()) {
        return ReadPolicy::ROWIDS_ONLY;
    }
    return ReadPolicy::ADAPTIVE;
}

AdaptiveRowSelection::ReadPlan AdaptiveRowSelection::plan(ReadPolicy policy) {
    if (_size == 0) {
        return {.mode = Mode::EMPTY, .rowids = {}};
    }
    if (policy != ReadPolicy::ROWIDS_ONLY) {
        if (_span == 0) {
            _find_range();
        }
        if (_span == _size) {
            return {.mode = Mode::RANGE, .first = _first, .count = _size, .rowids = {}};
        }
        // Bound over-read for narrow scalar columns to one extra row per seven
        // returned, and never allocate a mask wider than a scan batch.
        if (_span <= std::numeric_limits<uint16_t>::max() &&
            (policy == ReadPolicy::PREFER_RANGE || uint64_t(_size) * 8 >= _span * 7)) {
            return {.mode = Mode::RANGE_FILTER,
                    .first = _first,
                    .count = static_cast<size_t>(_span),
                    .filter = &_range_filter(),
                    .rowids = {}};
        }
    }
    return {.mode = Mode::ROWIDS, .count = _size, .rowids = rowids()};
}

} // namespace doris::segment_v2
