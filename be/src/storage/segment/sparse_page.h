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

#include "common/status.h"
#include "storage/segment/common.h"
#include "util/slice.h"

namespace doris {
class BlockCompressionCodec;
} // namespace doris

namespace doris::segment_v2 {

class PageDecoder;
class PageFooterPB;

// A view into a page-owned position trailer. The cursor translates logical rows
// into payload ordinals: positions [2, 5] map row 5 to payload ordinal 1.
class SparsePositions {
public:
    Status init(Slice data, uint32_t num_rows);
    uint32_t at(size_t index) const;
    size_t seek(uint32_t row);
    size_t next_run(bool* is_default, size_t limit);
    // Fill a dense batch or gather selected rows without expanding intervening runs.
    // The default is false for BOOL values and true for NULL flags.
    // decode returns whether the batch contained any default rows.
    bool decode(uint8_t* out, size_t count, bool default_value);
    size_t gather(const rowid_t* rowids, ordinal_t first, size_t count, uint8_t* out,
                  bool default_value);
    size_t size() const { return _size; }
    uint32_t row() const { return _row; }
    static size_t width(uint32_t num_rows) { return num_rows <= 65536 ? 2 : 4; }

private:
    Slice _data;
    size_t _width = 2;
    size_t _size = 0;
    uint32_t _num_rows = 0;
    uint32_t _row = 0;
    size_t _index = 0;
};

// Consume the existing one-bit RLE stream only at page flush. Stop collecting
// once positions would cost more than a bit-packed map (1/16 or 1/32 of rows).
Status build_sparse_positions(Slice rle, uint32_t num_rows, bool default_value,
                              OwnedSlice* positions, bool* candidate);

// Called after ordinary compression. With no nullmap, values must be a BOOL RLE page.
// Leave the original body and footer intact unless the complete sparse page wins.
Status try_encode_sparse_page(Slice values, Slice nullmap, size_t non_null_rows,
                              BlockCompressionCodec* codec, double min_space_saving,
                              PageFooterPB* footer, OwnedSlice* compressed_body,
                              OwnedSlice* positions);

Status create_sparse_bool_decoder(Slice positions, uint32_t num_rows,
                                  std::unique_ptr<PageDecoder>* decoder);

} // namespace doris::segment_v2
