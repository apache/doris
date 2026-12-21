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
#include <memory>
#include <optional>

#include "common/status.h"
#include "core/custom_allocator.h"
#include "storage/segment/common.h"
#include "util/slice.h"

namespace doris::segment_v2 {

class PageDecoder;
class DataPageFooterPB;

// A view into a page-owned position trailer. The cursor translates logical rows
// into payload ordinals: positions [2, 5] map row 5 to payload ordinal 1.
class SparsePositions {
public:
    Status init(Slice data, uint32_t num_rows);
    size_t seek(uint32_t row);
    size_t next_run(bool* is_default, size_t limit);
    // Fill a dense batch or gather selected rows without expanding intervening runs.
    // The default is false for BOOL values and true for NULL flags.
    // decode returns whether the batch contained any default rows.
    bool decode(uint8_t* out, size_t count, bool default_value);
    size_t gather(const rowid_t* rowids, ordinal_t first, size_t count, uint8_t* out,
                  bool default_value);
    // Visit the packed values in [row(), row() + count) without expanding zeros.
    template <typename Visitor>
    void visit(size_t count, Visitor&& visitor) {
        const auto end = _row + count;
        while (_next < end) {
            visitor(_next - _row, _index);
            advance();
        }
        _row = static_cast<uint32_t>(end);
    }
    size_t size() const { return _size; }
    uint32_t row() const { return _row; }

private:
    template <typename Visitor>
    size_t gather_impl(const rowid_t* rowids, ordinal_t first, size_t count, Visitor&& visitor);
    friend class SparseSmallintPageDecoder;
    size_t block_end(uint32_t block) const;
    uint32_t offset(size_t index) const;
    void advance();
    void update_position();

    const uint8_t* _directory = nullptr;
    const uint8_t* _offsets = nullptr;
    size_t _size = 0;
    uint32_t _num_rows = 0;
    uint32_t _row = 0;
    size_t _index = 0;
    uint32_t _block = 0;
    size_t _block_end = 0;
    uint32_t _next = 0;
};

// Collect only true / non-NULL row numbers during append. The ordinary page
// builder still controls page boundaries and is the fallback for dense runs.
class SparsePageBuilder {
public:
    explicit SparsePageBuilder(size_t page_size) : _limit(page_size / sizeof(uint16_t)) {}
    void add_bools(size_t first, const uint8_t* data, size_t count);
    void add_non_nulls(size_t first, size_t count);
    // Select before compression, then reset for the next page even on fallback.
    bool finish(DataPageFooterPB* footer, size_t rle_bytes, bool nullable, OwnedSlice* positions);
    bool finish_smallint(DataPageFooterPB* footer, OwnedSlice* plain);
    size_t size() const { return _positions.size() * sizeof(uint32_t); }

private:
    bool finish_page(DataPageFooterPB* footer, size_t original_bytes, bool nullable,
                     OwnedSlice* stream, const uint8_t* smallints);
    size_t _limit;
    bool _full = false;
    DorisVector<uint32_t> _positions;
};

Status create_sparse_bool_decoder(Slice positions, uint32_t num_rows,
                                  std::unique_ptr<PageDecoder>* decoder);

Status create_sparse_smallint_decoder(Slice values, Slice positions, uint32_t num_rows,
                                      std::unique_ptr<PageDecoder>* decoder);

// The decoder is positioned at rowids[0]. Compact matching segment rowids in place.
std::optional<uint16_t> select_sparse_smallint(PageDecoder* decoder, rowid_t* rowids,
                                               uint16_t count, int16_t* out);

} // namespace doris::segment_v2
