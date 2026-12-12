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

#include <memory>

#include "common/status.h"
#include "storage/segment/binary_dict_page.h"
#include "storage/segment/common.h"
#include "storage/segment/encoding_info.h"
#include "storage/segment/options.h"
#include "storage/segment/page_decoder.h"
#include "storage/segment/page_handle.h"
#include "storage/segment/page_pointer.h"
#include "storage/segment/sparse_page.h"
#include "util/rle_encoding.h"

namespace doris {
namespace segment_v2 {

// This contains information when one page is loaded, and ready for read
// This struct can be reused, client should call reset first before reusing
// this object
struct ParsedPage {
    static Status create(PageHandle handle, const Slice& body, const DataPageFooterPB& footer,
                         const EncodingInfo* encoding, const PagePointer& page_pointer,
                         uint32_t page_index, ParsedPage* result,
                         PageDecoderOptions opts = PageDecoderOptions()) {
        result->~ParsedPage();
        ParsedPage* page = new (result)(ParsedPage);
        page->page_handle = std::move(handle);

        auto null_size = footer.nullmap_size();
        auto positions_size = footer.sparse_positions_size();
        const auto layout = footer.sparse_layout();
        if (static_cast<uint64_t>(null_size) + positions_size > body.size ||
            (layout != DataPageFooterPB::NO_SPARSE_LAYOUT &&
             (null_size != 0 || footer.num_values() > UINT32_MAX)) ||
            (layout == DataPageFooterPB::NO_SPARSE_LAYOUT && positions_size != 0)) {
            return Status::Corruption("Invalid sparse page footer");
        }
        page->has_null = null_size > 0;
        page->null_bitmap = Slice(body.data + body.size - null_size, null_size);

        if (page->has_null) {
            page->null_decoder =
                    RleDecoder<bool>((const uint8_t*)page->null_bitmap.data, null_size, 1);
        }

        Slice positions(body.data + body.size - positions_size, positions_size);
        Slice data_slice(body.data, body.size - null_size - positions_size);
        if (layout == DataPageFooterPB::SPARSE_BOOL) {
            if (encoding->type() != FieldType::OLAP_FIELD_TYPE_BOOL || !data_slice.empty()) {
                return Status::Corruption("Sparse BOOL page has an unexpected type or payload");
            }
            RETURN_IF_ERROR(create_sparse_bool_decoder(
                    positions, cast_set<uint32_t>(footer.num_values()), &page->data_decoder));
        } else {
            RETURN_IF_ERROR(encoding->create_page_decoder(data_slice, opts, page->data_decoder));
            RETURN_IF_ERROR(page->data_decoder->init());
        }
        if (layout == DataPageFooterPB::SPARSE_NULL) {
            page->sparse_null = true;
            RETURN_IF_ERROR(page->sparse_positions.init(positions,
                                                        cast_set<uint32_t>(footer.num_values())));
            if (page->data_decoder->count() != page->sparse_positions.size()) {
                return Status::Corruption("Sparse non-NULL position count differs from payload");
            }
            page->has_null = page->sparse_positions.size() != footer.num_values();
        }

        if (encoding->encoding() == DICT_ENCODING) {
            auto dict_decoder = static_cast<BinaryDictPageDecoder*>(page->data_decoder.get());
            page->is_dict_encoding = dict_decoder->is_dict_encoding();
        }

        page->first_ordinal = footer.first_ordinal();
        page->num_rows = footer.num_values();

        page->page_pointer = page_pointer;
        page->page_index = page_index;

        page->next_array_item_ordinal = footer.next_array_item_ordinal();

        return Status::OK();
    }

    ~ParsedPage() { data_decoder = nullptr; }

    PageHandle page_handle;

    bool has_null;
    Slice null_bitmap;
    RleDecoder<bool> null_decoder;
    bool sparse_null = false;
    SparsePositions sparse_positions;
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

    bool contains(ordinal_t ord) {
        return ord >= first_ordinal && ord < (first_ordinal + num_rows);
    }

    operator bool() const { return data_decoder != nullptr; }

    bool has_remaining() const { return offset_in_page < num_rows; }

    size_t remaining() const { return num_rows - offset_in_page; }
};

} // namespace segment_v2
} // namespace doris
