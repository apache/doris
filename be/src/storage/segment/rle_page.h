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

#include "common/cast_set.h"
#include "core/assert_cast.h"
#include "core/column/column_vector.h"
#include "core/data_type/storage_field_type.h"
#include "storage/field_type.h"           // for FieldType
#include "storage/segment/options.h"      // for PageBuilderOptions/PageDecoderOptions
#include "storage/segment/page_builder.h" // for PageBuilder
#include "storage/segment/page_decoder.h" // for PageDecoder
#include "storage/types.h"                // for TypeTraits
#include "util/coding.h"                  // for encode_fixed32_le/decode_fixed32_le
#include "util/defer_op.h"
#include "util/rle_encoding.h" // for RleEncoder/RleDecoder
#include "util/slice.h"        // for OwnedSlice

namespace doris {
namespace segment_v2 {

static constexpr size_t RLE_PAGE_HEADER_SIZE = 4;

template <FieldType Type>
inline constexpr int RLE_PAGE_BIT_WIDTH =
        Type == FieldType::OLAP_FIELD_TYPE_BOOL ? 1 : TypeTraits<Type>::size * 8;

// RLE builder for generic integer and bool types. What is missing is some way
// to enforce that this can only be instantiated for INT and BOOL types.
//
// The page format is as follows:
//
// 1. Header: (4 bytes total)
//
//    <num_elements> [32-bit]
//      The number of elements encoded in the page.
//
//    NOTE: all on-disk ints are encoded little-endian
//
// 2. Element data
//
//    The header is followed by the rle-encoded element data.
//
// This Rle encoding algorithm is only effective for repeated INT type and bool type,
// It is not good for sequence number or random number. BitshufflePage is recommended
// for these case.
//
// TODO(hkp): optimize rle algorithm
template <FieldType Type>
class RlePageBuilder : public PageBuilderHelper<RlePageBuilder<Type> > {
public:
    using Self = RlePageBuilder<Type>;
    friend class PageBuilderHelper<Self>;

    Status init() override {
        _rle_encoder = new RleEncoder<CppType>(&_buf, RLE_PAGE_BIT_WIDTH<Type>);
        return reset();
    }

    ~RlePageBuilder() { delete _rle_encoder; }

    bool is_page_full() override { return _rle_encoder->len() >= _options.data_page_size; }

    Status add(const uint8_t* vals, size_t* count) override {
        DCHECK(!_finished);
        auto new_vals = reinterpret_cast<const CppType*>(vals);
        for (int i = 0; i < *count; ++i) {
            // note: vals is not guaranteed to be aligned for now, thus memcpy here
            CppType value;
            memcpy(&value, &new_vals[i], SIZE_OF_TYPE);
            _rle_encoder->Put(value);
        }

        _count += *count;
        _raw_data_size += *count * SIZE_OF_TYPE;
        return Status::OK();
    }

    Status finish(OwnedSlice* slice) override {
        DCHECK(!_finished);
        _finished = true;
        // here should Flush first and then encode the count header
        // or it will lead to a bug if the header is less than 8 byte and the data is small
        _rle_encoder->Flush();
        encode_fixed32_le(&_buf[0], cast_set<uint32_t>(_count));
        *slice = _buf.build();
        return Status::OK();
    }

    Status reset() override {
        RETURN_IF_CATCH_EXCEPTION({
            _count = 0;
            _finished = false;
            _raw_data_size = 0;
            _rle_encoder->Clear();
            _rle_encoder->Reserve(RLE_PAGE_HEADER_SIZE, 0);
        });
        return Status::OK();
    }

    size_t count() const override { return _count; }

    uint64_t size() const override { return _rle_encoder->len(); }

    uint64_t get_raw_data_size() const override { return _raw_data_size; }

private:
    RlePageBuilder(const PageBuilderOptions& options)
            : _options(options), _count(0), _finished(false), _rle_encoder(nullptr) {}

    typedef typename TypeTraits<Type>::CppType CppType;
    static constexpr size_t SIZE_OF_TYPE = TypeTraits<Type>::size;

    PageBuilderOptions _options;
    size_t _count;
    bool _finished;
    RleEncoder<CppType>* _rle_encoder = nullptr;
    faststring _buf;
    uint64_t _raw_data_size = 0;
};

template <FieldType Type>
class RlePageDecoder : public PageDecoder {
public:
    RlePageDecoder(Slice slice, const PageDecoderOptions& options)
            : _data(slice), _options(options), _parsed(false), _num_elements(0), _cur_index(0) {}

    Status init() override {
        CHECK(!_parsed);

        if (_data.size < RLE_PAGE_HEADER_SIZE) {
            return Status::Corruption("not enough bytes for header in RleBitMapBlockDecoder");
        }
        _num_elements = decode_fixed32_le((const uint8_t*)&_data[0]);

        _parsed = true;

        _rle_decoder = _new_decoder();

        RETURN_IF_ERROR(seek_to_position_in_page(0));
        return Status::OK();
    }

    Status seek_to_position_in_page(size_t pos) override {
        DCHECK(_parsed) << "Must call init()";
        DCHECK_LE(pos, _num_elements)
                << "Tried to seek to " << pos << " which is > number of elements (" << _num_elements
                << ") in the block!";
        // If the block is empty (e.g. the column is filled with nulls), there is no data to seek.
        if (_num_elements == 0) [[unlikely]] {
            if (pos != 0) {
                return Status::Error<ErrorCode::INTERNAL_ERROR, false>(
                        "seek pos {} is larger than total elements  {}", pos, _num_elements);
            } else {
                return Status::OK();
            }
        }
        if (_cur_index == pos) {
            // No need to seek.
            return Status::OK();
        }
        // A skip can consume complete runs before encountering a truncated one.
        auto decoder = _rle_decoder;
        RETURN_IF_CATCH_EXCEPTION({
            if (!_seek(decoder, _cur_index, pos)) [[unlikely]] {
                return Status::Corruption("Truncated RLE page while seeking to position {}", pos);
            }
        });
        _rle_decoder = decoder;
        _cur_index = pos;
        return Status::OK();
    }

    Status next_batch(size_t* n, MutableColumnPtr& dst) override {
        DCHECK(_parsed);
        if (*n == 0 || _cur_index >= _num_elements) [[unlikely]] {
            *n = 0;
            return Status::OK();
        }

        size_t to_fetch = std::min(*n, static_cast<size_t>(_num_elements - _cur_index));
        auto& data = assert_cast<Column&>(*dst).get_data();
        const size_t new_size = data.size() + to_fetch;
        auto decoder = _rle_decoder;
        RETURN_IF_CATCH_EXCEPTION({
            data.reserve(new_size);
            const size_t decoded = decoder.get_values(data.end(), to_fetch);
            if (UNLIKELY(decoded != to_fetch)) {
                return Status::Corruption("Truncated RLE page: expected {} values, got {}",
                                          to_fetch, decoded);
            }
        });
        data.resize_assume_reserved(new_size);
        _rle_decoder = decoder;
        _cur_index += to_fetch;
        *n = to_fetch;
        return Status::OK();
    }

    Status read_by_rowids(const rowid_t* rowids, ordinal_t page_first_ordinal, size_t* n,
                          MutableColumnPtr& dst) override {
        DCHECK(_parsed);
        // A repeated page-tail row ID must still be readable after reaching the end.
        if (*n == 0 || _num_elements == 0) [[unlikely]] {
            *n = 0;
            return Status::OK();
        }

        auto& data = assert_cast<Column&>(*dst).get_data();
        // A later skip, Get or allocation can fail after earlier rows were appended.
        const size_t original_size = data.size();
        bool committed = false;
        Defer rollback([&] {
            if (!committed) {
                data.resize_assume_reserved(original_size);
            }
        });

        auto decoder = _rle_decoder;
        size_t index = _cur_index;
        size_t read_count = 0;
        RETURN_IF_CATCH_EXCEPTION({
            for (; read_count < *n; ++read_count) {
                const ordinal_t ord = rowids[read_count] - page_first_ordinal;
                if (UNLIKELY(ord >= _num_elements)) {
                    break;
                }
                CppType value;
                if (!_seek(decoder, index, ord) || !decoder.Get(&value)) [[unlikely]] {
                    return Status::Corruption("Truncated RLE page at position {}", ord);
                }
                // Short reads from multiple segments share one column. Keep its normal growth policy.
                data.push_back(value);
                index = ord + 1;
            }
        });
        _rle_decoder = decoder;
        _cur_index = index;
        *n = read_count;
        committed = true;
        return Status::OK();
    }

    size_t count() const override { return _num_elements; }

    size_t current_index() const override { return _cur_index; }

private:
    typedef typename TypeTraits<Type>::CppType CppType;
    using Column = ColumnVector<storage_field_type_to_primitive_type(Type)>;

    RleDecoder<CppType> _new_decoder() const {
        return RleDecoder<CppType>(
                reinterpret_cast<const uint8_t*>(_data.data) + RLE_PAGE_HEADER_SIZE,
                cast_set<int>(_data.size - RLE_PAGE_HEADER_SIZE), RLE_PAGE_BIT_WIDTH<Type>);
    }

    // Repeated and backward row IDs rewind the working cursor, never the published one.
    bool _seek(RleDecoder<CppType>& decoder, size_t index, size_t pos) const {
        if (pos < index) [[unlikely]] {
            decoder = _new_decoder();
            index = 0;
        }
        return decoder.SkipValues(pos - index);
    }

    Slice _data;
    PageDecoderOptions _options;
    bool _parsed;
    uint32_t _num_elements;
    size_t _cur_index;
    RleDecoder<CppType> _rle_decoder;
};

} // namespace segment_v2
} // namespace doris
