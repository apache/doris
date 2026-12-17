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

#include "storage/segment/dense_nullmap.h"

#include <algorithm>
#include <array>
#include <bit>
#include <cstring>

#include "util/bitmap.h"
#include "util/block_compression.h"
#include "util/coding.h"
#include "util/faststring.h"
#include "util/simd/bits.h"

namespace doris::segment_v2 {

namespace {

static_assert(std::endian::native == std::endian::little,
              "Dense NULL bit-unpack lookup table assumes little-endian byte order");

constexpr std::array<uint64_t, 256> make_byte_to_flags_table() {
    std::array<uint64_t, 256> table {};
    for (size_t byte = 0; byte < 256; ++byte) {
        uint64_t expanded = 0;
        for (size_t bit = 0; bit < 8; ++bit) {
            if ((byte >> bit) & 1U) {
                expanded |= uint64_t {1} << (bit * 8);
            }
        }
        table[byte] = expanded;
    }
    return table;
}

constexpr auto kByteToFlags = make_byte_to_flags_table();

Status decompress_dense_nullmap_lz4(Slice encoded, size_t packed_size, uint8_t* dst) {
    BlockCompressionCodec* codec = nullptr;
    RETURN_IF_ERROR(get_block_compression_codec(LZ4, &codec));
    Slice decoded(dst, packed_size);
    auto st = codec->decompress(encoded, &decoded);
    if (!st.ok()) {
        return Status::Corruption("Invalid dense NULL block: {}", st.to_string());
    }
    if (decoded.size != packed_size) {
        return Status::Corruption("Invalid dense NULL block: decoded {} bytes, expected {}",
                                  decoded.size, packed_size);
    }
    return Status::OK();
}

bool has_invalid_padding_bits(const uint8_t* packed, size_t num_rows) {
    const size_t rem_bits = num_rows & 7;
    if (rem_bits == 0) {
        return false;
    }
    const auto valid_mask = static_cast<uint8_t>((1U << rem_bits) - 1U);
    return (packed[num_rows >> 3] & ~valid_mask) != 0;
}

} // namespace

void pack_dense_null_flags(const uint8_t* flags, size_t num_rows, uint8_t* dst) {
    const size_t packed_size = BitmapSize(num_rows);
    size_t i = 0;
    size_t out = 0;
    for (; i + 32 <= num_rows; i += 32, out += 4) {
        const uint32_t mask = simd::bytes32_mask_to_bits32_mask(flags + i);
        encode_fixed32_le(dst + out, mask);
    }
    for (; i + 8 <= num_rows; i += 8, ++out) {
        uint8_t byte = 0;
        for (size_t b = 0; b < 8; ++b) {
            byte |= static_cast<uint8_t>((flags[i + b] & 1U) << b);
        }
        dst[out] = byte;
    }
    if (i < num_rows) {
        uint8_t byte = 0;
        for (size_t b = 0; i + b < num_rows; ++b) {
            byte |= static_cast<uint8_t>((flags[i + b] & 1U) << b);
        }
        dst[out++] = byte;
    }
    DCHECK_EQ(out, packed_size);
}

Status encode_dense_nullmap(const uint8_t* flags, size_t num_rows, OwnedSlice* result) {
    DCHECK_GT(num_rows, 0);
    const size_t packed_size = BitmapSize(num_rows);
    uint8_t stack_buf[2048];
    DorisVector<uint8_t> heap_buf;
    uint8_t* packed = stack_buf;
    if (packed_size > sizeof(stack_buf)) {
        heap_buf.resize(packed_size);
        packed = heap_buf.data();
    }
    pack_dense_null_flags(flags, num_rows, packed);

    BlockCompressionCodec* codec = nullptr;
    RETURN_IF_ERROR(get_block_compression_codec(LZ4, &codec));
    faststring compressed;
    RETURN_IF_ERROR(codec->compress(Slice(packed, packed_size), &compressed));
    // M == B means raw bit-packed flags; reserve M == 0 for all-valid pages.
    DCHECK_GT(compressed.size(), 0);
    if (compressed.size() < packed_size) {
        *result = compressed.build();
    } else {
        *result = OwnedSlice(packed_size);
        memcpy(result->data(), packed, packed_size);
    }
    return Status::OK();
}

Status validate_dense_nullmap(Slice encoded, size_t num_rows) {
    if (num_rows == 0) {
        return Status::Corruption("Invalid dense NULL block: zero rows");
    }
    const size_t packed_size = BitmapSize(num_rows);
    if (encoded.size == 0 || encoded.size > packed_size) {
        return Status::Corruption("Invalid dense NULL block size {} for {} rows", encoded.size,
                                  num_rows);
    }

    uint8_t stack_buf[2048];
    DorisVector<uint8_t> heap_buf;
    const uint8_t* packed = nullptr;
    if (encoded.size == packed_size) {
        packed = reinterpret_cast<const uint8_t*>(encoded.data);
    } else {
        uint8_t* dst = stack_buf;
        if (packed_size > sizeof(stack_buf)) {
            heap_buf.resize(packed_size);
            dst = heap_buf.data();
        }
        RETURN_IF_ERROR(decompress_dense_nullmap_lz4(encoded, packed_size, dst));
        packed = dst;
    }

    if (has_invalid_padding_bits(packed, num_rows)) {
        return Status::Corruption("Invalid dense NULL padding bits");
    }
    uint8_t any = 0;
    for (size_t i = 0; i < packed_size; ++i) {
        any |= packed[i];
    }
    // An all-valid page must omit the nullmap (nullmap_size == 0).
    if (any == 0) {
        return Status::Corruption("Invalid dense NULL flags");
    }
    return Status::OK();
}

Status DenseNullBitmapView::init(Slice encoded, size_t num_rows) {
    _packed = nullptr;
    _num_rows = num_rows;
    if (encoded.empty()) {
        return Status::OK();
    }
    if (num_rows == 0) {
        return Status::Corruption("Invalid dense NULL block: zero rows");
    }
    const size_t packed_size = BitmapSize(num_rows);
    if (encoded.size > packed_size) {
        return Status::Corruption("Invalid dense NULL block size {} for {} rows", encoded.size,
                                  num_rows);
    }
    if (encoded.size == packed_size) {
        const auto* raw = reinterpret_cast<const uint8_t*>(encoded.data);
        if (has_invalid_padding_bits(raw, num_rows)) {
            return Status::Corruption("Invalid dense NULL padding bits");
        }
        _packed = raw;
        return Status::OK();
    }
    RETURN_IF_CATCH_EXCEPTION({ _decompressed.resize(packed_size); });
    RETURN_IF_ERROR(decompress_dense_nullmap_lz4(encoded, packed_size, _decompressed.data()));
    if (has_invalid_padding_bits(_decompressed.data(), num_rows)) {
        return Status::Corruption("Invalid dense NULL padding bits");
    }
    _packed = _decompressed.data();
    return Status::OK();
}

bool DenseNullBitmapView::expand_range(size_t offset, size_t count, uint8_t* dst) const {
    DCHECK(_packed != nullptr);
    DCHECK_LE(offset + count, _num_rows);
    if (count == 0) {
        return false;
    }
    uint8_t any = 0;
    const size_t bit_off = offset & 7;
    if (bit_off != 0) {
        const size_t lead = std::min(count, 8 - bit_off);
        const uint8_t byte =
                static_cast<uint8_t>((_packed[offset >> 3] >> bit_off) & ((1U << lead) - 1U));
        any |= byte;
        const uint64_t expanded = kByteToFlags[byte];
        memcpy(dst, &expanded, lead);
        offset += lead;
        dst += lead;
        count -= lead;
    }
    const size_t full_bytes = count >> 3;
    const uint8_t* src = _packed + (offset >> 3);
    for (size_t i = 0; i < full_bytes; ++i) {
        const uint8_t byte = src[i];
        any |= byte;
        const uint64_t expanded = kByteToFlags[byte];
        memcpy(dst + i * 8, &expanded, sizeof(expanded));
    }
    offset += full_bytes * 8;
    dst += full_bytes * 8;
    count &= 7;
    if (count != 0) {
        const uint8_t byte = static_cast<uint8_t>(_packed[offset >> 3] & ((1U << count) - 1U));
        any |= byte;
        const uint64_t expanded = kByteToFlags[byte];
        memcpy(dst, &expanded, count);
    }
    return any != 0;
}

bool DenseNullBitmapView::has_null_in_range(size_t offset, size_t count) const {
    DCHECK(_packed != nullptr);
    DCHECK_LE(offset + count, _num_rows);
    if (count == 0) {
        return false;
    }
    const size_t bit_off = offset & 7;
    if (bit_off != 0) {
        const size_t lead = std::min(count, 8 - bit_off);
        const uint8_t byte =
                static_cast<uint8_t>((_packed[offset >> 3] >> bit_off) & ((1U << lead) - 1U));
        if (byte != 0) {
            return true;
        }
        offset += lead;
        count -= lead;
    }
    const size_t full_bytes = count >> 3;
    const uint8_t* src = _packed + (offset >> 3);
    for (size_t i = 0; i < full_bytes; ++i) {
        if (src[i] != 0) {
            return true;
        }
    }
    offset += full_bytes * 8;
    count &= 7;
    if (count != 0) {
        return (_packed[offset >> 3] & static_cast<uint8_t>((1U << count) - 1U)) != 0;
    }
    return false;
}

} // namespace doris::segment_v2
