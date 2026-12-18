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
#include <utility>

#include "common/logging.h"
#include "common/status.h"
#include "core/custom_allocator.h"
#include "storage/field_type.h"
#include "util/slice.h"

namespace doris::segment_v2 {

// Cap dense pages at 65536 rows so RLE (e.g. all-false BOOL) or empty-string pages
// cannot pack millions of rows into one page and inflate the trailing bit-packed nullmap.
// At 65536 rows, the uncompressed bit-packed nullmap is at most 8 KiB.
inline constexpr size_t kMaxDensePageRows = 65536;

// Value encodings supported underneath ADAPTIVE_DENSE_NULLS. All six implement
// next_batch(), read_by_rowids(), and seek_to_position_in_page(). FOR_ENCODING and
// PREFIX_ENCODING are excluded because their decoders do not implement read_by_rowids().
constexpr bool is_supported_adaptive_dense_value_encoding(EncodingTypePB encoding) {
    return encoding == BIT_SHUFFLE || encoding == PLAIN_ENCODING || encoding == PLAIN_ENCODING_V2 ||
           encoding == PLAIN_ENCODING_V3 || encoding == DICT_ENCODING || encoding == RLE;
}

// Scalar FieldTypes supported by ADAPTIVE_DENSE_NULLS: all 24 fixed-width storage
// layouts and all 4 string/JSONB slice layouts. Complex/object/aggregate types
// (BITMAP, HLL, QUANTILE_STATE, AGG_STATE, VARIANT, ARRAY, MAP, STRUCT) are excluded
// because their decoders or columns assume non-empty / fixed-stride binary payloads
// (for example, BitmapTypeCode::validate reads the first byte and ColumnFixedLengthObject
// copies num * item_size contiguously).
constexpr bool is_supported_adaptive_dense_field_type(FieldType type) {
    switch (type) {
    case FieldType::OLAP_FIELD_TYPE_BOOL:
    case FieldType::OLAP_FIELD_TYPE_TINYINT:
    case FieldType::OLAP_FIELD_TYPE_SMALLINT:
    case FieldType::OLAP_FIELD_TYPE_INT:
    case FieldType::OLAP_FIELD_TYPE_BIGINT:
    case FieldType::OLAP_FIELD_TYPE_LARGEINT:
    case FieldType::OLAP_FIELD_TYPE_UNSIGNED_INT:
    case FieldType::OLAP_FIELD_TYPE_UNSIGNED_BIGINT:
    case FieldType::OLAP_FIELD_TYPE_FLOAT:
    case FieldType::OLAP_FIELD_TYPE_DOUBLE:
    case FieldType::OLAP_FIELD_TYPE_DATE:
    case FieldType::OLAP_FIELD_TYPE_DATETIME:
    case FieldType::OLAP_FIELD_TYPE_DECIMAL:
    case FieldType::OLAP_FIELD_TYPE_DATEV2:
    case FieldType::OLAP_FIELD_TYPE_DATETIMEV2:
    case FieldType::OLAP_FIELD_TYPE_TIMESTAMP_NS:
    case FieldType::OLAP_FIELD_TYPE_TIMESTAMPTZ:
    case FieldType::OLAP_FIELD_TYPE_DECIMAL32:
    case FieldType::OLAP_FIELD_TYPE_DECIMAL64:
    case FieldType::OLAP_FIELD_TYPE_DECIMAL128I:
    case FieldType::OLAP_FIELD_TYPE_DECIMAL256:
    case FieldType::OLAP_FIELD_TYPE_IPV4:
    case FieldType::OLAP_FIELD_TYPE_IPV6:
    case FieldType::OLAP_FIELD_TYPE_UUID:
    case FieldType::OLAP_FIELD_TYPE_CHAR:
    case FieldType::OLAP_FIELD_TYPE_VARCHAR:
    case FieldType::OLAP_FIELD_TYPE_STRING:
    case FieldType::OLAP_FIELD_TYPE_JSONB:
        return true;
    default:
        return false;
    }
}

constexpr bool can_write_adaptive_dense_nulls(FieldType type, EncodingTypePB encoding) {
    // CHAR decoding stops at the first NUL. A dense NULL placeholder and a real
    // CHAR(4) value 00 58 00 00 can both decode to '' with different dictionary
    // codes, so a single-code predicate may miss the real row. Keep these writes
    // compact without restricting reads of existing adaptive segments.
    return !(type == FieldType::OLAP_FIELD_TYPE_CHAR && encoding == DICT_ENCODING) &&
           is_supported_adaptive_dense_field_type(type) &&
           is_supported_adaptive_dense_value_encoding(encoding);
}

// Slice-stored types among the supported adaptive dense scalar types.
// Unlike field_is_slice_type(), this includes JSONB because StorageLayout<JSONB>
// stores Slice descriptors just like VARCHAR/STRING.
constexpr bool is_adaptive_dense_slice_type(FieldType type) {
    return type == FieldType::OLAP_FIELD_TYPE_CHAR || type == FieldType::OLAP_FIELD_TYPE_VARCHAR ||
           type == FieldType::OLAP_FIELD_TYPE_STRING || type == FieldType::OLAP_FIELD_TYPE_JSONB;
}

// Packs `num_rows` normalized 0/1 NULL flags into ceil(num_rows / 8) LSB-first bytes
// with zeroed trailing padding bits.
void pack_dense_null_flags(const uint8_t* flags, size_t num_rows, uint8_t* dst);

// Encodes `num_rows` normalized 0/1 NULL flags (with at least one NULL) into the on-disk
// dense nullmap: raw B = ceil(num_rows / 8) bytes when LZ4 does not strictly shrink it,
// otherwise a strictly smaller raw LZ4 block of B bytes.
Status encode_dense_nullmap(const uint8_t* flags, size_t num_rows, OwnedSlice* result);

// Validates a non-empty on-disk dense nullmap before PageCache admission: checks size
// bounds, exact LZ4 decompressed size (when encoded.size < ceil(num_rows/8)), zeroed
// trailing padding bits, and that at least one NULL bit is set.
Status validate_dense_nullmap(Slice encoded, size_t num_rows);

// Read-side view over a dense page's bit-packed nullmap inside ParsedPage.
// Keeps PageCache compact (1 bit/row or LZ4-compressed): raw bit-packed maps
// (encoded.size == ceil(num_rows/8)) are borrowed directly from the cached page with
// zero allocation, while LZ4-compressed maps are decompressed once into a reusable buffer.
class DenseNullBitmapView {
public:
    Status init(Slice encoded, size_t num_rows);

    bool has_null() const { return _packed != nullptr; }

    uint8_t bit_at(size_t ord) const {
        DCHECK(_packed != nullptr);
        DCHECK_LT(ord, _num_rows);
        return static_cast<uint8_t>((_packed[ord >> 3] >> (ord & 7)) & 1U);
    }

    // Expands bits [offset, offset + count) into `dst` (0/1 bytes). Returns true iff
    // at least one bit in the range is 1.
    bool expand_range(size_t offset, size_t count, uint8_t* dst) const;

    // Returns true iff at least one bit in [offset, offset + count) is 1.
    bool has_null_in_range(size_t offset, size_t count) const;

    DorisVector<uint8_t> release_buffer() {
        _packed = nullptr;
        _num_rows = 0;
        return std::move(_decompressed);
    }

    void adopt_buffer(DorisVector<uint8_t>&& buf) {
        _decompressed = std::move(buf);
        _decompressed.clear();
    }

private:
    const uint8_t* _packed = nullptr;
    size_t _num_rows = 0;
    DorisVector<uint8_t> _decompressed;
};

} // namespace doris::segment_v2
