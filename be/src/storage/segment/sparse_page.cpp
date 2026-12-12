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

#include <algorithm>

#include "common/cast_set.h"
#include "core/column/column_vector.h"
#include "storage/segment/page_decoder.h"
#include "storage/segment/page_io.h"
#include "storage/segment/rle_page.h"
#include "util/coding.h"
#include "util/faststring.h"
#include "util/rle_encoding.h"

namespace doris::segment_v2 {

Status SparsePositions::init(Slice data, uint32_t num_rows) {
    _data = data;
    _num_rows = num_rows;
    _width = width(num_rows);
    _row = 0;
    _index = 0;
    if (data.size % _width != 0) {
        return Status::Corruption("Sparse position trailer is not aligned to its element width");
    }
    _size = data.size / _width;
    uint32_t previous = 0;
    for (size_t i = 0; i < size(); ++i) {
        uint32_t position = at(i);
        if (position >= num_rows || (i != 0 && previous >= position)) {
            return Status::Corruption(
                    "Sparse positions must be unique, sorted and within the page");
        }
        previous = position;
    }
    return Status::OK();
}

uint32_t SparsePositions::at(size_t index) const {
    DCHECK_LT(index, size());
    const auto* p = reinterpret_cast<const uint8_t*>(_data.data) + index * _width;
    return _width == 2 ? decode_fixed16_le(p) : decode_fixed32_le(p);
}

size_t SparsePositions::seek(uint32_t row) {
    DCHECK_LE(row, _num_rows);
    size_t lo = 0;
    size_t hi = size();
    while (lo < hi) {
        size_t mid = lo + (hi - lo) / 2;
        if (at(mid) < row) {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    _row = row;
    _index = lo;
    return lo;
}

size_t SparsePositions::next_run(bool* is_default, size_t limit) {
    if (limit == 0 || _row == _num_rows) {
        return 0;
    }
    size_t end = _row + std::min<size_t>(limit, _num_rows - _row);
    uint32_t next = _index < size() ? at(_index) : _num_rows;
    *is_default = next != _row;
    size_t start = _row;
    if (*is_default) {
        _row = cast_set<uint32_t>(std::min<size_t>(end, next));
    } else {
        do {
            ++_row;
            ++_index;
        } while (_row < end && _index < size() && at(_index) == _row);
    }
    return _row - start;
}

bool SparsePositions::decode(uint8_t* out, size_t count, bool default_value) {
    DCHECK_LE(count, _num_rows - _row);
    const uint32_t end = _row + cast_set<uint32_t>(count);
    const size_t start = _index;
    memset(out, default_value, count);
    while (_index < _size) {
        const uint32_t pos = at(_index);
        if (pos >= end) {
            break;
        }
        out[pos - _row] = !default_value;
        ++_index;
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
            while (_index < _size && at(_index) < row) {
                ++_index;
            }
        }
        const bool hit = _index < _size && at(_index) == row;
        out[read++] = hit != default_value;
        _index += hit;
        _row = cast_set<uint32_t>(row + 1);
    }
    return read;
}

Status build_sparse_positions(Slice rle, uint32_t num_rows, bool default_value,
                              OwnedSlice* positions, bool* candidate) {
    *candidate = false;
    RleDecoder<bool> decoder(reinterpret_cast<const uint8_t*>(rle.data), cast_set<int>(rle.size),
                             1);
    faststring buffer;
    const size_t width = SparsePositions::width(num_rows);
    const size_t max_positions = num_rows / (8 * width);
    size_t count = 0;
    uint32_t row = 0;
    while (row < num_rows) {
        bool value = false;
        size_t run = decoder.GetNextRun(&value, num_rows - row);
        if (run == 0) {
            return Status::Corruption("Truncated RLE stream while building sparse positions");
        }
        if (value != default_value) {
            if (run > max_positions - count) {
                return Status::OK();
            }
            size_t old_size = buffer.size();
            count += run;
            buffer.resize(count * width);
            for (size_t i = 0; i < run; ++i) {
                auto* p = buffer.data() + old_size + i * width;
                if (width == 2) {
                    encode_fixed16_le(p, static_cast<uint16_t>(row + i));
                } else {
                    encode_fixed32_le(p, static_cast<uint32_t>(row + i));
                }
            }
        }
        row += cast_set<uint32_t>(run);
    }
    *positions = buffer.build();
    *candidate = true;
    return Status::OK();
}

Status try_encode_sparse_page(Slice values, Slice nullmap, size_t non_null_rows,
                              BlockCompressionCodec* codec, double min_space_saving,
                              PageFooterPB* footer, OwnedSlice* compressed_body,
                              OwnedSlice* positions) {
    // Nested columns can have more items than fit in a 32-bit page offset.
    if (footer->data_page_footer().num_values() > UINT32_MAX) {
        return Status::OK();
    }
    const auto rows = cast_set<uint32_t>(footer->data_page_footer().num_values());
    const bool sparse_bool = nullmap.empty();
    const size_t width = SparsePositions::width(rows);
    // The marker adds a three-byte field to ColumnMetaPB. Allow eight bytes per
    // page for it and for possible growth of enclosing length prefixes.
    constexpr size_t marker_budget = 8;
    Slice rle = sparse_bool ? Slice(values.data + RLE_PAGE_HEADER_SIZE,
                                    values.size - RLE_PAGE_HEADER_SIZE)
                            : nullmap;
    // Use the flushed RLE size as a cheap density estimate. When compression
    // already helped, skip the second pass above 3/4 of a packed bitmap: at
    // 5% scattered exceptions both LZ4F and ZSTD favor the ordinary page.
    const size_t bitmap_bytes = rows / 8;
    const size_t rle_limit = compressed_body->slice().empty() ? bitmap_bytes : bitmap_bytes * 3 / 4;
    if (rle.size <= marker_budget || rle.size >= rle_limit) {
        return Status::OK();
    }
    // Nullable writers know the exact exception count without scanning the map.
    if (!sparse_bool && (non_null_rows == 0 || non_null_rows * width >= rle.size)) {
        return Status::OK();
    }

    OwnedSlice candidate;
    bool eligible;
    RETURN_IF_ERROR(build_sparse_positions(rle, rows, !sparse_bool, &candidate, &eligible));
    if (!eligible || candidate.slice().empty() || candidate.slice().size >= rle.size) {
        return Status::OK();
    }

    std::vector<Slice> body;
    if (!sparse_bool) {
        body.emplace_back(values);
    }
    body.emplace_back(candidate.slice());
    PageFooterPB sparse_footer = *footer;
    sparse_footer.set_uncompressed_size(cast_set<uint32_t>(Slice::compute_total_size(body)));
    auto* data = sparse_footer.mutable_data_page_footer();
    data->set_nullmap_size(0);
    data->set_sparse_layout(sparse_bool ? DataPageFooterPB::SPARSE_BOOL
                                        : DataPageFooterPB::SPARSE_NULL);
    data->set_sparse_positions_size(cast_set<uint32_t>(candidate.slice().size));
    OwnedSlice compressed;
    RETURN_IF_ERROR(PageIO::compress_page_body(codec, min_space_saving, body, &compressed));
    auto page_bytes = [](const PageFooterPB& meta, const OwnedSlice& stored) {
        return meta.ByteSizeLong() +
               (stored.slice().empty() ? meta.uncompressed_size() : stored.slice().size);
    };
    if (page_bytes(sparse_footer, compressed) + marker_budget <
        page_bytes(*footer, *compressed_body)) {
        *footer = std::move(sparse_footer);
        *compressed_body = std::move(compressed);
        *positions = std::move(candidate);
    }
    return Status::OK();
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
