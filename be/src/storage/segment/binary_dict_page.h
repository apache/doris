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

#include <parallel_hashmap/phmap.h>
#include <stddef.h>
#include <stdint.h>

#include <memory>

#include "common/status.h"
#include "core/arena.h"
#include "core/custom_allocator.h"
#include "core/data_type/data_type.h"
#include "core/string_ref.h"
#include "storage/olap_common.h"
#include "storage/segment/binary_plain_page.h"
#include "storage/segment/common.h"
#include "storage/segment/options.h"
#include "storage/segment/page_builder.h"
#include "storage/segment/page_decoder.h"
#include "util/slice.h"

namespace doris {
struct StringRef;

namespace segment_v2 {
enum EncodingTypePB : int;
static constexpr size_t BINARY_DICT_PAGE_HEADER_SIZE = 4;

// A column shares one dictionary word page across its data pages.
// DICT_ENCODING: [encoding: u32][ID width: u32][raw IDs: 1, 2 or 4 bytes each].
// The width depends on the maximum ID referenced by this page. A later page
// containing only IDs 0 and 1 can use one byte even after the dictionary grows.
// Once the dictionary fills, pages contain [encoding: u32][binary plain page]
// using the same plain encoding as the dictionary word page.
class BinaryDictPageBuilder : public PageBuilderHelper<BinaryDictPageBuilder> {
public:
    using Self = BinaryDictPageBuilder;
    friend class PageBuilderHelper<Self>;

    Status init() override;

    bool is_page_full() override;

    Status add(const uint8_t* vals, size_t* count) override;

    Status finish(OwnedSlice* slice) override;
    Status finish_with_payload(OwnedSlice* slice, DorisVector<OwnedSlice>* payloads) override;

    Status reset() override;

    size_t count() const override;

    uint64_t size() const override;

    Status get_dictionary_page(OwnedSlice* dictionary_page, OwnedSlice* payload = nullptr) override;

    Status get_dictionary_page_encoding(EncodingTypePB* encoding) const override;

    uint64_t get_raw_data_size() const override;

private:
    BinaryDictPageBuilder(const PageBuilderOptions& options);

    PageBuilderOptions _options;
    bool _finished;

    DorisVector<uint32_t> _dict_ids;
    uint32_t _max_dict_id = 0;
    std::unique_ptr<PageBuilder> _plain_builder;

    std::unique_ptr<PageBuilder> _dict_builder = nullptr;

    EncodingTypePB _encoding_type;

    // On-disk binary plain encoding (PLAIN_ENCODING / PLAIN_ENCODING_V2 / PLAIN_ENCODING_V3)
    // used both for the dictionary word page and for the dict-overflow data page. Copied
    // verbatim from PageBuilderOptions::dict_binary_plain_encoding.
    const EncodingTypePB _binary_plain_encoding_type;

    struct HashOfSlice {
        size_t operator()(const Slice& slice) const { return crc32_hash(slice.data, slice.size); }
    };
    // query for dict item -> dict id
    phmap::flat_hash_map<Slice, uint32_t, HashOfSlice> _dictionary;
    // TODO(zc): rethink about this arena
    Arena _arena;
    uint64_t _raw_data_size = 0;

    bool _has_empty = false;
    uint32_t _empty_code = 0;
};

class BinaryDictPageDecoder : public PageDecoder {
public:
    BinaryDictPageDecoder(Slice data, const PageDecoderOptions& options);

    Status init() override;

    Status seek_to_position_in_page(size_t pos) override;

    Status next_batch(size_t* n, MutableColumnPtr& dst) override;

    Status read_by_rowids(const rowid_t* rowids, ordinal_t page_first_ordinal, size_t* n,
                          MutableColumnPtr& dst) override;

    size_t count() const override {
        return is_dict_encoding() ? _num_ids : _plain_decoder->count();
    }

    size_t current_index() const override {
        return is_dict_encoding() ? _cur_index : _plain_decoder->current_index();
    }

    bool is_dict_encoding() const { return _encoding_type == DICT_ENCODING; }

    void set_dict_decoder(uint32_t num_dict_items, StringRef* dict_word_info);

private:
    Slice _data;
    PageDecoderOptions _options;
    std::unique_ptr<PageDecoder> _plain_decoder;
    uint32_t _id_width = 0;
    size_t _num_ids = 0;
    size_t _cur_index = 0;
    bool _parsed;
    EncodingTypePB _encoding_type;

    StringRef* _dict_word_info = nullptr;
    uint32_t _num_dict_items = 0;

    DorisVector<int32_t> _buffer;
};

} // namespace segment_v2
} // namespace doris
