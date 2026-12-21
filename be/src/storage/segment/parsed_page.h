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

#include <gen_cpp/segment_v2.pb.h>

#include <cstddef>
#include <cstdint>
#include <memory>

#include "common/status.h"
#include "storage/segment/common.h"
#include "storage/segment/dense_nullmap.h"
#include "storage/segment/options.h"
#include "storage/segment/page_decoder.h"
#include "storage/segment/page_handle.h"
#include "storage/segment/page_pointer.h"
#include "storage/segment/sparse_page.h"
#include "util/rle_encoding.h"
#include "util/slice.h"

namespace doris {
namespace segment_v2 {

class EncodingInfo;

// This contains information when one page is loaded, and ready for read
// This struct can be reused, client should call reset first before reusing
// this object
struct ParsedPage {
    // An eligible nullable column passes the bitmap prepared by PageIO for this read;
    // create takes its reusable storage. Other columns must pass nullptr.
    static Status create(PageHandle handle, const Slice& body, const DataPageFooterPB& footer,
                         const EncodingInfo* encoding, const PagePointer& page_pointer,
                         uint32_t page_index, ParsedPage* result,
                         PageDecoderOptions opts = PageDecoderOptions(),
                         DenseNullBitmapView* prepared_bitmap = nullptr);

    ~ParsedPage() = default;

    // Seek within this page to `target_offset`. For dense pages in null_map_only
    // mode, value decoder seeking is skipped because values are never read.
    Status seek(ordinal_t target_offset, bool null_map_only = false);

    // Read `count` rows (count <= remaining()) from the current position into `dst`.
    // In null_map_only mode, appends `count` null flags to `dst`'s null map (caller
    // inserts nested defaults after finishing the batch). Sets `*has_null = true` if
    // any read row is NULL; does not clear `*has_null`.
    Status read_batch(size_t count, MutableColumnPtr& dst, bool* has_null, bool null_map_only);

    // Read rows identified by `rowids[0..*count-1]` starting from `rowids[0]` (which
    // must lie within this page; caller has already sought to `rowids[0]`). Updates
    // `*count` to the number of rows consumed from this page. When `null_only_output`
    // is non-null, writes 0/1 NULL flags there instead of decoding values into `dst`.
    Status read_by_rowids(const rowid_t* rowids, size_t* count, MutableColumnPtr& dst,
                          uint8_t* null_only_output);

    PageHandle page_handle;

    bool has_null = false;
    bool dense_nulls = false;
    Slice null_bitmap;
    RleDecoder<bool> null_decoder;
    bool sparse_null = false;
    SparsePositions sparse_positions;
    DenseNullBitmapView dense_null_view;
    std::unique_ptr<PageDecoder> data_decoder;

    size_t next_null_run(bool* is_null, size_t limit) {
        return sparse_null ? sparse_positions.next_run(is_null, limit)
                           : null_decoder.GetNextRun(is_null, limit);
    }

    // ordinal of the first value in this page
    ordinal_t first_ordinal = 0;
    // number of rows including nulls and not-nulls
    ordinal_t num_rows = 0;
    // record it to get the last array element's size
    // should be none zero if set in page
    ordinal_t next_array_item_ordinal = 0;

    PagePointer page_pointer;
    uint32_t page_index = 0;

    // current offset when read this page
    // this means next row we will read
    ordinal_t offset_in_page = 0;

    bool is_dict_encoding = false;

    bool contains(ordinal_t ord) const {
        return ord >= first_ordinal && ord < (first_ordinal + num_rows);
    }

    operator bool() const { return data_decoder != nullptr; }

    bool has_remaining() const { return offset_in_page < num_rows; }

    size_t remaining() const { return num_rows - offset_in_page; }

private:
    Status _read_dense_batch(size_t count, MutableColumnPtr& dst, bool* has_null,
                             bool null_map_only);
    Status _read_dense_by_rowids(const rowid_t* rowids, size_t* count, MutableColumnPtr& dst,
                                 uint8_t* null_only_output);
};

} // namespace segment_v2
} // namespace doris
