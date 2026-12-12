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

#include "storage/segment/sparse_page.h"

#include <gen_cpp/segment_v2.pb.h>

#include <algorithm>
#include <utility>

#include "common/cast_set.h"
#include "core/column/column_vector.h"
#include "storage/segment/page_decoder.h"
#include "util/coding.h"
#include "util/simd/bits.h"

namespace doris::segment_v2 {

namespace {

// The high 16 bits select a block, the low 16 bits are stored verbatim.
// E.g. [10, 65540, 196610] -> ends [1, 2, 2], offsets [10, 4, 2].
// The repeated end denotes an empty block. The trailer length implies the last end.
constexpr uint32_t BLOCK_ROWS = 1U << 16;
constexpr size_t ROWS_PER_EXCEPTION = 32;

// Stop spending CPU on dense prefixes. Give short prefixes a full block's
// budget so a few early exceptions don't immediately force RLE.
size_t candidate_limit(size_t rows) {
    return std::max<size_t>(BLOCK_ROWS, rows) / ROWS_PER_EXCEPTION;
}

size_t directory_size(uint32_t rows) {
    return rows == 0 ? 0 : ((rows - 1) / BLOCK_ROWS) * sizeof(uint32_t);
}

} // namespace

Status SparsePositions::init(Slice data, uint32_t num_rows) {
    const size_t prefix = directory_size(num_rows);
    if (data.size < prefix || (data.size - prefix) % sizeof(uint16_t) != 0) {
        return Status::Corruption("Invalid sparse position trailer size");
    }
    _num_rows = num_rows;
    _directory = reinterpret_cast<const uint8_t*>(data.data);
    _offsets = _directory + prefix;
    _size = (data.size - prefix) / sizeof(uint16_t);
    size_t start = 0;
    for (uint32_t block = 0; block <= prefix / sizeof(uint32_t); ++block) {
        const auto end = block_end(block);
        if (end < start || end > _size) {
            return Status::Corruption("Invalid sparse block end {} for {} positions", end, _size);
        }
        uint32_t previous = 0;
        for (size_t i = start; i < end; ++i) {
            const auto pos = offset(i);
            if ((i != start && previous >= pos) || block * BLOCK_ROWS + pos >= num_rows) {
                return Status::Corruption(
                        "Sparse positions must be unique, sorted and within the page");
            }
            previous = pos;
        }
        start = end;
    }
    _row = 0;
    _index = 0;
    _block = 0;
    _block_end = block_end(0);
    update_position();
    return Status::OK();
}

size_t SparsePositions::block_end(uint32_t block) const {
    return static_cast<uint64_t>(block + 1) * BLOCK_ROWS < _num_rows
                   ? decode_fixed32_le(_directory + block * sizeof(uint32_t))
                   : _size;
}

uint32_t SparsePositions::offset(size_t index) const {
    return decode_fixed16_le(_offsets + index * sizeof(uint16_t));
}

// Cache the next logical row. Sequential scans touch the directory only when
// they exhaust a block, even for batches spanning many empty blocks.
void SparsePositions::update_position() {
    if (_index == _size) {
        _next = _num_rows;
        return;
    }
    while (_index == _block_end) {
        _block_end = block_end(++_block);
    }
    _next = _block * BLOCK_ROWS + offset(_index);
}

void SparsePositions::advance() {
    ++_index;
    update_position();
}

size_t SparsePositions::seek(uint32_t row) {
    DCHECK_LE(row, _num_rows);
    _block = row / BLOCK_ROWS;
    _block_end = block_end(_block);
    size_t lo = _block == 0 ? 0 : block_end(_block - 1);
    size_t hi = _block_end;
    while (lo < hi) {
        const size_t mid = lo + (hi - lo) / 2;
        if (offset(mid) < row % BLOCK_ROWS) {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    _row = row;
    _index = lo;
    update_position();
    return lo;
}

size_t SparsePositions::next_run(bool* is_default, size_t limit) {
    if (limit == 0 || _row == _num_rows) {
        return 0;
    }
    size_t end = _row + std::min<size_t>(limit, _num_rows - _row);
    *is_default = _next != _row;
    size_t start = _row;
    if (*is_default) {
        _row = cast_set<uint32_t>(std::min<size_t>(end, _next));
    } else {
        do {
            ++_row;
            advance();
        } while (_row < end && _next == _row);
    }
    return _row - start;
}

bool SparsePositions::decode(uint8_t* out, size_t count, bool default_value) {
    DCHECK_LE(count, _num_rows - _row);
    const uint32_t end = _row + cast_set<uint32_t>(count);
    const size_t start = _index;
    memset(out, default_value, count);
    while (_next < end) {
        out[_next - _row] = !default_value;
        advance();
    }
    _row = end;
    return _index - start != count;
}

size_t SparsePositions::gather(const rowid_t* rowids, ordinal_t first, size_t count, uint8_t* out,
                               bool default_value) {
    size_t read = 0;
    while (read < count) {
        const ordinal_t row = rowids[read] - first;
        if (row >= _num_rows) {
            break;
        }
        // Look up the first row once, then merge the two ordered streams.
        if (row < _row || (read == 0 && row != _row)) {
            seek(cast_set<uint32_t>(row));
        } else {
            while (_next < row) {
                advance();
            }
        }
        const bool hit = _next == row;
        out[read++] = hit != default_value;
        if (hit) {
            advance();
        }
        _row = cast_set<uint32_t>(row + 1);
    }
    return read;
}

void SparsePageBuilder::add_non_nulls(size_t first, size_t count) {
    if (_full || first + count > UINT32_MAX ||
        _positions.size() + count > std::min(_limit, candidate_limit(first + count))) {
        _full = true;
        return;
    }
    for (size_t i = 0; i < count; ++i) {
        _positions.push_back(static_cast<uint32_t>(first + i));
    }
}

void SparsePageBuilder::add_bools(size_t first, const uint8_t* data, size_t count) {
    if (_full || first + count > UINT32_MAX) {
        _full = true;
        return;
    }
    constexpr size_t batch = simd::bits_mask_length();
    size_t i = 0;
    for (; i + batch <= count; i += batch) {
        const auto mask = simd::bytes_mask_to_bits_mask(data + i);
        simd::iterate_through_bits_mask(
                [&](int bit) { _positions.push_back(static_cast<uint32_t>(first + i + bit)); },
                mask);
        if (_positions.size() > std::min(_limit, candidate_limit(first + i + batch))) {
            _full = true;
            return;
        }
    }
    for (; i < count; ++i) {
        if (data[i]) {
            _positions.push_back(static_cast<uint32_t>(first + i));
        }
    }
    _full = _positions.size() > std::min(_limit, candidate_limit(first + count));
}

bool SparsePageBuilder::finish(DataPageFooterPB* footer, size_t rle_bytes, bool nullable,
                               OwnedSlice* positions) {
    const size_t count = _positions.size();
    const auto rows = footer->num_values();
    // At most 1/32 exceptions: two bytes per position then cost at most half
    // a bitmap. Long runs (e.g. 100 true rows together) still favor RLE.
    const bool eligible =
            !_full && rows <= UINT32_MAX && count != 0 && count <= rows / ROWS_PER_EXCEPTION;
    _full = false;
    const size_t prefix = eligible ? directory_size(cast_set<uint32_t>(rows)) : 0;
    const size_t bytes = prefix + count * sizeof(uint16_t);
    // Account for the extra page fields and column marker without compressing twice.
    constexpr size_t marker_budget = 16;
    const bool use_sparse = eligible && bytes + marker_budget < rle_bytes;
    if (use_sparse) {
        OwnedSlice buffer(bytes);
        auto* data = reinterpret_cast<uint8_t*>(buffer.data());
        auto it = _positions.begin();
        for (size_t i = 0; i < prefix / sizeof(uint32_t); ++i) {
            it = std::lower_bound(it, _positions.end(), (i + 1) * BLOCK_ROWS);
            encode_fixed32_le(data + i * sizeof(uint32_t),
                              cast_set<uint32_t>(it - _positions.begin()));
        }
        auto* offsets = data + prefix;
        for (size_t i = 0; i < count; ++i) {
            encode_fixed16_le(offsets + i * sizeof(uint16_t), static_cast<uint16_t>(_positions[i]));
        }
        *positions = std::move(buffer);
        footer->set_sparse_layout(nullable ? DataPageFooterPB::SPARSE_NULL
                                           : DataPageFooterPB::SPARSE_BOOL);
        footer->set_sparse_positions_size(cast_set<uint32_t>(bytes));
        footer->set_nullmap_size(0);
    }
    _positions.clear();
    return use_sparse;
}

namespace {

class SparseBoolPageDecoder final : public PageDecoder {
public:
    SparseBoolPageDecoder(Slice data, uint32_t rows) : _data(data), _rows(rows) {}
    Status init() override { return _positions.init(_data, _rows); }

    Status seek_to_position_in_page(size_t pos) override {
        _positions.seek(cast_set<uint32_t>(pos));
        return Status::OK();
    }

    Status next_batch(size_t* n, MutableColumnPtr& dst) override {
        *n = std::min<size_t>(*n, _rows - current_index());
        auto& values = assert_cast<ColumnUInt8&>(*dst).get_data();
        size_t start = values.size();
        values.resize(start + *n);
        _positions.decode(values.data() + start, *n, false);
        return Status::OK();
    }

    Status read_by_rowids(const rowid_t* rowids, ordinal_t first, size_t* n,
                          MutableColumnPtr& dst) override {
        auto& values = assert_cast<ColumnUInt8&>(*dst).get_data();
        size_t start = values.size();
        values.resize(start + *n);
        *n = _positions.gather(rowids, first, *n, values.data() + start, false);
        values.resize(start + *n);
        return Status::OK();
    }

    size_t count() const override { return _rows; }
    size_t current_index() const override { return _positions.row(); }

private:
    Slice _data;
    uint32_t _rows;
    SparsePositions _positions;
};

} // namespace

Status create_sparse_bool_decoder(Slice positions, uint32_t num_rows,
                                  std::unique_ptr<PageDecoder>* decoder) {
    *decoder = std::make_unique<SparseBoolPageDecoder>(positions, num_rows);
    return (*decoder)->init();
}

} // namespace doris::segment_v2
