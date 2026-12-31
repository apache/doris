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

#include "storage/segment/binary_dict_page.h"

#include <gen_cpp/olap_file.pb.h>
#include <gen_cpp/segment_v2.pb.h>

#include <algorithm>
#include <cstring>
#include <ostream>
#include <utility>

#include "common/cast_set.h"
#include "common/compiler_util.h" // IWYU pragma: keep
#include "common/logging.h"
#include "common/status.h"
#include "core/assert_cast.h"
#include "core/column/column.h"
#include "core/column/column_dictionary.h"
#include "core/column/column_string.h"
#include "storage/segment/binary_plain_page_v2.h"
#include "storage/segment/binary_plain_page_v3.h"
#include "storage/segment/encoding_info.h"
#include "storage/segment/page_gather_scratch.h"
#include "util/coding.h"
#include "util/slice.h" // for Slice

namespace doris {
struct StringRef;

namespace segment_v2 {
namespace {

constexpr size_t DICT_ID_HEADER_SIZE = BINARY_DICT_PAGE_HEADER_SIZE + sizeof(uint32_t);

// Select once per page write or batch read, outside the loop over IDs.
template <typename Func>
void visit_id_width(uint32_t width, Func&& func) {
    switch (width) {
    case 1:
        return func.template operator()<uint8_t>();
    case 2:
        return func.template operator()<uint16_t>();
    default:
        DCHECK_EQ(width, 4);
        return func.template operator()<uint32_t>();
    }
}

} // namespace

BinaryDictPageBuilder::BinaryDictPageBuilder(const PageBuilderOptions& options)
        : _options(options),
          _finished(false),
          _encoding_type(DICT_ENCODING),
          _binary_plain_encoding_type(options.dict_binary_plain_encoding) {}

Status BinaryDictPageBuilder::init() {
    // Keep page boundaries independent of the width chosen at finish().
    RETURN_IF_CATCH_EXCEPTION({ _dict_ids.reserve(_options.data_page_size / sizeof(uint32_t)); });
    PageBuilderOptions dict_builder_options;
    // here the binary plain page is used to store the dictionary items so
    // the data page size is set to the same as the dict page size
    dict_builder_options.data_page_size = _options.dict_page_size;
    dict_builder_options.dict_page_size = _options.dict_page_size;
    dict_builder_options.is_dict_page = true;

    const EncodingInfo* encoding_info;
    RETURN_IF_ERROR(EncodingInfo::get(FieldType::OLAP_FIELD_TYPE_VARCHAR,
                                      _binary_plain_encoding_type, &encoding_info));
    RETURN_IF_ERROR(encoding_info->create_page_builder(dict_builder_options, _dict_builder));
    return reset();
}

bool BinaryDictPageBuilder::is_page_full() {
    if (_encoding_type == DICT_ENCODING) {
        return _dict_ids.size() == _options.data_page_size / sizeof(uint32_t) ||
               _dict_builder->is_page_full();
    }
    return _plain_builder->is_page_full();
}

Status BinaryDictPageBuilder::add(const uint8_t* vals, size_t* count) {
    if (_encoding_type == DICT_ENCODING) {
        DCHECK(!_finished);
        DCHECK_GT(*count, 0);
        const Slice* src = reinterpret_cast<const Slice*>(vals);
        size_t num_added = 0;
        uint32_t value_code = -1;

        for (size_t i = 0; i < *count; ++i, ++src) {
            if (is_page_full()) {
                break;
            }

            if (src->empty() && _has_empty) {
                value_code = _empty_code;
            } else if (auto iter = _dictionary.find(*src); iter != _dictionary.end()) {
                value_code = iter->second;
            } else {
                Slice dict_item(src->data, src->size);
                if (src->size > 0) {
                    char* item_mem = _arena.alloc(src->size);
                    if (item_mem == nullptr) {
                        return Status::MemoryAllocFailed("memory allocate failed, size:{}",
                                                         src->size);
                    }
                    dict_item.relocate(item_mem);
                }
                value_code = cast_set<uint32_t>(_dictionary.size());
                size_t add_count = 1;
                RETURN_IF_ERROR(_dict_builder->add(reinterpret_cast<const uint8_t*>(&dict_item),
                                                   &add_count));
                if (add_count == 0) {
                    // current dict page is full, stop processing remaining inputs
                    break;
                }
                _dictionary.emplace(dict_item, value_code);
                if (src->empty()) {
                    _has_empty = true;
                    _empty_code = value_code;
                }
            }
            _dict_ids.push_back(value_code);
            _max_dict_id = std::max(_max_dict_id, value_code);
            // Track raw data size: the original string size
            _raw_data_size += src->size;
            num_added += 1;
        }
        *count = num_added;
        return Status::OK();
    } else {
        DCHECK(_encoding_type == PLAIN_ENCODING || _encoding_type == PLAIN_ENCODING_V2 ||
               _encoding_type == PLAIN_ENCODING_V3);
        RETURN_IF_ERROR(_plain_builder->add(vals, count));
        // For plain encoding, track raw data size from the input
        const Slice* src = reinterpret_cast<const Slice*>(vals);
        for (size_t i = 0; i < *count; ++i) {
            _raw_data_size += src[i].size;
        }
        return Status::OK();
    }
}

Status BinaryDictPageBuilder::finish(OwnedSlice* slice) {
    return finish_with_payload(slice, nullptr);
}

Status BinaryDictPageBuilder::finish_with_payload(OwnedSlice* slice,
                                                  DorisVector<OwnedSlice>* payloads) {
    if (VLOG_DEBUG_IS_ON && _encoding_type == DICT_ENCODING) {
        VLOG_DEBUG << "dict page size:" << _dict_builder->size();
    }

    DCHECK(!_finished);
    _finished = true;

    if (_encoding_type == DICT_ENCODING) {
        uint32_t width = sizeof(uint32_t);
        if (_max_dict_id <= UINT8_MAX) {
            width = sizeof(uint8_t);
        } else if (_max_dict_id <= UINT16_MAX) {
            width = sizeof(uint16_t);
        }
        RETURN_IF_CATCH_EXCEPTION(
                { *slice = OwnedSlice(DICT_ID_HEADER_SIZE + _dict_ids.size() * width); });
        auto* data = reinterpret_cast<uint8_t*>(slice->data());
        encode_fixed32_le(data, DICT_ENCODING);
        encode_fixed32_le(data + BINARY_DICT_PAGE_HEADER_SIZE, width);
        visit_id_width(width, [&]<typename T>() {
            std::copy(_dict_ids.begin(), _dict_ids.end(),
                      reinterpret_cast<T*>(data + DICT_ID_HEADER_SIZE));
        });
        return Status::OK();
    }

    OwnedSlice data_slice;
    RETURN_IF_ERROR(_plain_builder->finish_with_payload(&data_slice, payloads));
    // An old reader must reject a lengths-only fallback, even if the column
    // started with ordinary dictionary IDs.
    const auto encoding = payloads && !payloads->empty() ? SPLIT_BINARY_ENCODING : _encoding_type;
    // The outer page is assembled only once, after the encoded length is known.
    // Allocate it directly rather than retaining a full data_page_size per queued page.
    RETURN_IF_CATCH_EXCEPTION({
        *slice = OwnedSlice(BINARY_DICT_PAGE_HEADER_SIZE + data_slice.slice().size);
        encode_fixed32_le(reinterpret_cast<uint8_t*>(slice->data()), encoding);
        memcpy(slice->data() + BINARY_DICT_PAGE_HEADER_SIZE, data_slice.data(),
               data_slice.slice().size);
    });
    return Status::OK();
}

Status BinaryDictPageBuilder::reset() {
    RETURN_IF_CATCH_EXCEPTION({
        _finished = false;
        _raw_data_size = 0;

        if (_encoding_type != DICT_ENCODING) {
            return _plain_builder->reset();
        }
        _dict_ids.clear();
        _max_dict_id = 0;
        if (_dict_builder->is_page_full()) {
            // All subsequent pages use the plain builder.
            DorisVector<uint32_t>().swap(_dict_ids);
            const EncodingInfo* encoding_info;
            RETURN_IF_ERROR(EncodingInfo::get(FieldType::OLAP_FIELD_TYPE_VARCHAR,
                                              _binary_plain_encoding_type, &encoding_info));
            RETURN_IF_ERROR(encoding_info->create_page_builder(_options, _plain_builder));
            _encoding_type = _binary_plain_encoding_type;
        }
    });
    return Status::OK();
}

size_t BinaryDictPageBuilder::count() const {
    return _encoding_type == DICT_ENCODING ? _dict_ids.size() : _plain_builder->count();
}

uint64_t BinaryDictPageBuilder::size() const {
    const size_t data_size = _encoding_type == DICT_ENCODING
                                     ? DICT_ID_HEADER_SIZE + _dict_ids.size() * sizeof(uint32_t)
                                     : BINARY_DICT_PAGE_HEADER_SIZE + _plain_builder->size();
    return _dict_builder->size() + data_size;
}

Status BinaryDictPageBuilder::get_dictionary_page(OwnedSlice* dictionary_page,
                                                  OwnedSlice* payload) {
    DorisVector<OwnedSlice> pages;
    RETURN_IF_ERROR(
            _dict_builder->finish_with_payload(dictionary_page, payload ? &pages : nullptr));
    if (!pages.empty()) {
        DORIS_CHECK_EQ(pages.size(), 1);
        *payload = std::move(pages.front());
    }
    return Status::OK();
}

Status BinaryDictPageBuilder::get_dictionary_page_encoding(EncodingTypePB* encoding) const {
    *encoding = _binary_plain_encoding_type;
    return Status::OK();
}

uint64_t BinaryDictPageBuilder::get_raw_data_size() const {
    return _raw_data_size;
}

BinaryDictPageDecoder::BinaryDictPageDecoder(Slice data, const PageDecoderOptions& options)
        : _data(data),
          _options(options),
          _plain_decoder(nullptr),
          _parsed(false),
          _encoding_type(UNKNOWN_ENCODING) {}

// The pre-decoder produces the same cumulative offsets as a single payload.
// Rebase each run to its pinned character page before appending it to the result.
class MultiPayloadPageDecoder final
        : public BinaryPlainPageDecoder<FieldType::OLAP_FIELD_TYPE_VARCHAR> {
public:
    using BinaryPlainPageDecoder::BinaryPlainPageDecoder;

    Status init() override { return init_split(); }

    Status next_batch(size_t* n, MutableColumnPtr& dst) override {
        *n = std::min(*n, static_cast<size_t>(_num_elems - _cur_idx));
        const size_t stop = _cur_idx + *n;
        _offsets.resize(*n + 1);
        while (_cur_idx < stop) {
            const auto begin = offset(_cur_idx);
            if (begin == offset(stop)) {
                dst->insert_many_defaults(stop - _cur_idx);
                _cur_idx = stop;
                break;
            }
            uint32_t base;
            Slice chars;
            RETURN_IF_ERROR(_options.payload_reader->seek(begin, _offsets_pos, &base, &chars));
            size_t rows = 0;
            _offsets[0] = begin - base;
            while (_cur_idx < stop && offset(_cur_idx + 1) - base <= chars.size) {
                _offsets[++rows] = offset(++_cur_idx) - base;
            }
            if (rows == 0) {
                return Status::Corruption("String crosses payload boundary at byte {}", begin);
            }
            dst->insert_many_continuous_binary_data(chars.data, _offsets.data(), rows);
        }
        return Status::OK();
    }

    Status read_by_rowids(const rowid_t* rowids, ordinal_t first, size_t* n,
                          MutableColumnPtr& dst) override {
        PageGatherScratch<StringRef> scratch;
        auto* strings = scratch.prepare(rowids, *n, first, _num_elems, _binary_data);
        Slice chars;
        uint32_t base = 0;
        size_t buffered = 0;
        size_t i = 0;
        for (; i < *n && rowids[i] - first < _num_elems; ++i) {
            const auto pos = rowids[i] - first;
            const auto begin = offset(pos);
            const auto end = offset(pos + 1);
            if (begin == end) {
                strings[buffered++] = StringRef("", 0);
                continue;
            }
            if (begin < base || begin - base >= chars.size) {
                // The next seek can release the page backing the buffered StringRefs.
                if (buffered) {
                    dst->insert_many_strings(strings, buffered);
                    buffered = 0;
                }
                RETURN_IF_ERROR(_options.payload_reader->seek(begin, _offsets_pos, &base, &chars));
            }
            if (end - base > chars.size) {
                return Status::Corruption("String crosses payload boundary at byte {}", begin);
            }
            strings[buffered++] = StringRef(chars.data + (begin - base), end - begin);
        }
        if (buffered) {
            dst->insert_many_strings(strings, buffered);
        }
        *n = i;
        return Status::OK();
    }
};

Status BinaryDictPageDecoder::init() {
    CHECK(!_parsed);
    if (_data.size < BINARY_DICT_PAGE_HEADER_SIZE) {
        return Status::Corruption("invalid data size:{}, header size:{}", _data.size,
                                  BINARY_DICT_PAGE_HEADER_SIZE);
    }
    size_t type = decode_fixed32_le((const uint8_t*)&_data.data[0]);
    _encoding_type = static_cast<EncodingTypePB>(type);
    _data.remove_prefix(BINARY_DICT_PAGE_HEADER_SIZE);
    if (_encoding_type == DICT_ENCODING) {
        if (_data.size < sizeof(uint32_t)) {
            return Status::Corruption("Missing dictionary ID width");
        }
        _id_width = decode_fixed32_le(reinterpret_cast<const uint8_t*>(_data.data));
        _data.remove_prefix(sizeof(uint32_t));
        if ((_id_width != 1 && _id_width != 2 && _id_width != 4) || _data.size % _id_width != 0) {
            return Status::Corruption("Invalid dictionary ID width {} or payload size {}",
                                      _id_width, _data.size);
        }
        _num_ids = _data.size / _id_width;
        _parsed = true;
        return Status::OK();
    }
    if (_encoding_type == PLAIN_ENCODING) {
        _plain_decoder =
                std::make_unique<BinaryPlainPageDecoder<FieldType::OLAP_FIELD_TYPE_VARCHAR>>(
                        _data, _options);
    } else if (_encoding_type == PLAIN_ENCODING_V2) {
        _plain_decoder =
                std::make_unique<BinaryPlainPageV2Decoder<FieldType::OLAP_FIELD_TYPE_VARCHAR>>(
                        _data, _options);
    } else if (_encoding_type == SPLIT_BINARY_ENCODING) {
        if (_options.payload_reader) {
            _plain_decoder = std::make_unique<MultiPayloadPageDecoder>(_data, _options);
        } else {
            _plain_decoder = std::make_unique<SplitBinaryPageDecoder>(_data, _options);
        }
    } else if (_encoding_type == PLAIN_ENCODING_V3) {
        // The V3 pre-decoder has already rewritten the inner page into the V1 layout, so the
        // V3 decoder (a BinaryPlainPageDecoder subclass) reads it like V1.
        _plain_decoder =
                std::make_unique<BinaryPlainPageV3Decoder<FieldType::OLAP_FIELD_TYPE_VARCHAR>>(
                        _data, _options);
    } else {
        LOG(WARNING) << "invalid encoding type:" << _encoding_type;
        return Status::Corruption("invalid encoding type:{}", _encoding_type);
    }

    RETURN_IF_ERROR(_plain_decoder->init());
    _parsed = true;
    return Status::OK();
}

Status BinaryDictPageDecoder::seek_to_position_in_page(size_t pos) {
    if (!is_dict_encoding()) {
        return _plain_decoder->seek_to_position_in_page(pos);
    }
    if (pos > _num_ids) {
        return Status::InvalidArgument("Dictionary page seek {} exceeds {} IDs", pos, _num_ids);
    }
    _cur_index = pos;
    return Status::OK();
}

void BinaryDictPageDecoder::set_dict_decoder(uint32_t num_dict_items, StringRef* dict_word_info) {
    _num_dict_items = num_dict_items;
    _dict_word_info = dict_word_info;
}

Status BinaryDictPageDecoder::next_batch(size_t* n, MutableColumnPtr& dst) {
    if (!is_dict_encoding()) {
        dst = dst->convert_to_predicate_column_if_dictionary();
        return _plain_decoder->next_batch(n, dst);
    }
    DCHECK(_parsed);
    DCHECK(_dict_word_info != nullptr) << "_dict_word_info is nullptr";

    *n = std::min(*n, _num_ids - _cur_index);
    if (*n == 0) {
        return Status::OK();
    }

    const char* data = _data.data + _cur_index * _id_width;
    if (_options.only_read_offsets) {
        dst = dst->convert_to_predicate_column_if_dictionary();
        visit_id_width(_id_width, [&]<typename T>() {
            const auto* ids = reinterpret_cast<const T*>(data);
            auto length_at = [&](size_t i) { return _dict_word_info[ids[i]].size; };
            if (!append_direct_string_lengths(*dst, *n, length_at)) {
                _buffer.resize(*n);
                auto* lengths = reinterpret_cast<uint32_t*>(_buffer.data());
                for (size_t i = 0; i < *n; ++i) {
                    lengths[i] = cast_set<uint32_t>(length_at(i));
                }
                dst->insert_offsets_from_lengths(lengths, *n);
            }
        });
    } else if (_id_width == sizeof(int32_t)) {
        dst->insert_many_dict_data(reinterpret_cast<const int32_t*>(data), 0, _dict_word_info, *n,
                                   _num_dict_items);
    } else {
        // Widen directly into the predicate column. Other columns consume
        // int32_t codes through insert_many_dict_data.
        const bool is_dictionary = dst->is_column_dictionary();
        int32_t* output;
        if (is_dictionary) {
            auto& column = assert_cast<ColumnDictI32&>(*dst);
            if (column.dict_size() == 0) {
                column.insert_many_dict_data(_dict_word_info, _num_dict_items);
            }
            auto& codes = column.get_data();
            const size_t offset = codes.size();
            RETURN_IF_CATCH_EXCEPTION({ codes.resize(offset + *n); });
            output = codes.data() + offset;
        } else {
            RETURN_IF_CATCH_EXCEPTION({ _buffer.resize(*n); });
            output = _buffer.data();
        }
        visit_id_width(_id_width, [&]<typename T>() {
            std::copy_n(reinterpret_cast<const T*>(data), *n, output);
        });
        if (!is_dictionary) {
            dst->insert_many_dict_data(output, 0, _dict_word_info, *n, _num_dict_items);
        }
    }
    _cur_index += *n;
    return Status::OK();
}

Status BinaryDictPageDecoder::read_by_rowids(const rowid_t* rowids, ordinal_t page_first_ordinal,
                                             size_t* n, MutableColumnPtr& dst) {
    if (!is_dict_encoding()) {
        dst = dst->convert_to_predicate_column_if_dictionary();
        return _plain_decoder->read_by_rowids(rowids, page_first_ordinal, n, dst);
    }
    DCHECK(_parsed);
    DCHECK(_dict_word_info != nullptr) << "_dict_word_info is nullptr";

    if (*n == 0) [[unlikely]] {
        return Status::OK();
    }

    PageGatherScratch<int32_t> scratch;
    auto* buffer = scratch.prepare(rowids, *n, page_first_ordinal, _num_ids, _buffer);
    size_t read_count = 0;
    visit_id_width(_id_width, [&]<typename T>() {
        const auto* ids = reinterpret_cast<const T*>(_data.data);
        for (; read_count < *n; ++read_count) {
            ordinal_t ord = rowids[read_count] - page_first_ordinal;
            if (ord >= _num_ids) {
                break;
            }
            buffer[read_count] = ids[ord];
        }
    });
    *n = read_count;
    if (read_count == 0) {
        return Status::OK();
    }
    if (_options.only_read_offsets) {
        dst = dst->convert_to_predicate_column_if_dictionary();
        auto length_at = [&](size_t i) { return _dict_word_info[buffer[i]].size; };
        if (!append_direct_string_lengths(*dst, read_count, length_at)) {
            auto* lengths = reinterpret_cast<uint32_t*>(buffer);
            for (size_t i = 0; i < read_count; ++i) {
                lengths[i] = cast_set<uint32_t>(length_at(i));
            }
            dst->insert_offsets_from_lengths(lengths, read_count);
        }
    } else {
        dst->insert_many_dict_data(buffer, 0, _dict_word_info, read_count, _num_dict_items);
    }
    return Status::OK();
}

} // namespace segment_v2
} // namespace doris
