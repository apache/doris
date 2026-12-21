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

#include "storage/segment/block_for_page.h"

#include <algorithm>
#include <array>
#include <bit>
#include <cstdint>
#include <cstring>
#include <limits>
#include <type_traits>

#include "common/exception.h"
#include "core/wide_integer.h"
#include "util/bit_stream_utils.inline.h"
#include "util/coding.h"

namespace doris::segment_v2 {
namespace {

// LE32 non-null count, one byte for rows per block, then byte-aligned blocks.
// A block is [bit width][full-width base][LSB-first residuals], or [0xff][raw cells].
// Residuals up to 64 bits share the same unpacker for every physical cell size.
constexpr size_t HEADER_SIZE = sizeof(uint32_t) + 1;
constexpr uint8_t BLOCK_ROWS = 64;
constexpr uint8_t MAX_BLOCK_ROWS = 128;
constexpr uint8_t RAW_BLOCK = 0xff;
static_assert(std::endian::native == std::endian::little);

template <size_t Width>
using Word = std::conditional_t<
        (Width <= 8), uint64_t,
        std::conditional_t<(Width <= 16), __uint128_t, wide::integer<256, unsigned>>>;

template <size_t Width>
Word<Width> load_cell(const char* data) {
    Word<Width> word {};
    memcpy(&word, data, Width);
    return word;
}

template <class Fn>
Status with_cell_width(size_t width, Fn&& fn) {
    switch (width) {
    case 1:
        return fn.template operator()<1>();
    case 2:
        return fn.template operator()<2>();
    case 3:
        return fn.template operator()<3>();
    case 4:
        return fn.template operator()<4>();
    case 8:
        return fn.template operator()<8>();
    case 12:
        return fn.template operator()<12>();
    case 16:
        return fn.template operator()<16>();
    case 32:
        return fn.template operator()<32>();
    default:
        return Status::InternalError("Unsupported block FoR cell width {}", width);
    }
}

template <size_t Width>
void encode_block(const char* src, size_t rows, Word<Width> sign_mask, BitWriter& writer) {
    // Flipping the sign bit puts signed cells in numeric order. For example, -1
    // and 0 then need only one residual bit even when the cell occupies 32 bytes.
    auto base = load_cell<Width>(src) ^ sign_mask;
    auto maximum = base;
    for (size_t i = 1; i < rows; ++i) {
        const auto value = load_cell<Width>(src + i * Width) ^ sign_mask;
        base = std::min(base, value);
        maximum = std::max(maximum, value);
    }
    const auto range = maximum - base;
    const auto bits = range > std::numeric_limits<uint64_t>::max()
                              ? 65
                              : std::bit_width(static_cast<uint64_t>(range));
    if (bits > 64 || Width + (rows * bits + 7) / 8 >= rows * Width) {
        writer.PutAligned(RAW_BLOCK, 1);
        memcpy(writer.GetNextBytePtr(static_cast<int>(rows * Width)), src, rows * Width);
        return;
    }
    writer.PutAligned(static_cast<uint8_t>(bits), 1);
    const auto stored_base = base ^ sign_mask;
    memcpy(writer.GetNextBytePtr(Width), &stored_base, Width);
    if (bits > 0) {
        for (size_t i = 0; i < rows; ++i) {
            writer.PutValue(
                    static_cast<uint64_t>((load_cell<Width>(src + i * Width) ^ sign_mask) - base),
                    bits);
        }
        writer.Flush(true);
    }
}

template <size_t Width>
Status decode_blocks(Slice input, size_t count, size_t block_rows, char* dst) {
    std::array<uint64_t, MAX_BLOCK_ROWS> residuals;
    while (count > 0) {
        const size_t rows = std::min(block_rows, count);
        if (input.empty()) {
            return Status::Corruption("Missing block FoR header");
        }
        const auto bits = static_cast<uint8_t>(input[0]);
        input.remove_prefix(1);
        if (bits == RAW_BLOCK) {
            if (input.size < rows * Width) {
                return Status::Corruption("Truncated raw FoR block");
            }
            memcpy(dst, input.data, rows * Width);
            input.remove_prefix(rows * Width);
        } else {
            const size_t packed_size = (rows * bits + 7) / 8;
            if (bits > std::min<size_t>(64, Width * 8) || input.size < Width + packed_size) {
                return Status::Corruption("Invalid block FoR width {} or truncated payload", bits);
            }
            const auto base = load_cell<Width>(input.data);
            input.remove_prefix(Width);
            if (bits == 0) {
                for (size_t i = 0; i < rows; ++i) {
                    memcpy(dst + i * Width, &base, Width);
                }
            } else {
                BitPacking::UnpackValues(bits, reinterpret_cast<const uint8_t*>(input.data),
                                         packed_size, rows, residuals.data());
                for (size_t i = 0; i < rows; ++i) {
                    const auto value = base + residuals[i];
                    memcpy(dst + i * Width, &value, Width);
                }
            }
            input.remove_prefix(packed_size);
        }
        dst += rows * Width;
        count -= rows;
    }
    return input.empty() ? Status::OK() : Status::Corruption("Trailing bytes after FoR blocks");
}

} // namespace

Status encode_block_for_page(const Slice& plain, size_t value_size, bool signed_integer,
                             OwnedSlice* result) {
    const auto count = decode_fixed32_le(reinterpret_cast<const uint8_t*>(plain.data));
    DCHECK_EQ(plain.size, sizeof(count) + count * value_size);
    faststring output;
    BitWriter writer(&output);
    RETURN_IF_CATCH_EXCEPTION({
        memcpy(writer.GetNextBytePtr(sizeof(count)), plain.data, sizeof(count));
        writer.PutAligned(BLOCK_ROWS, 1);
        RETURN_IF_ERROR(with_cell_width(value_size, [&]<size_t Width>() {
            const Word<Width> sign_mask = Word<Width>(signed_integer) << (Width * 8 - 1);
            for (size_t i = 0; i < count; i += BLOCK_ROWS) {
                encode_block<Width>(plain.data + sizeof(count) + i * Width,
                                    std::min<size_t>(BLOCK_ROWS, count - i), sign_mask, writer);
            }
            return Status::OK();
        }));
        *result = output.build();
    });
    return Status::OK();
}

Status BlockForPagePreDecoder::decode(std::unique_ptr<DataPage>* page, Slice* page_slice,
                                      size_t size_of_tail, bool use_cache, PageTypePB page_type,
                                      const std::string& file_path, size_t size_of_prefix) {
    DCHECK_EQ(size_of_prefix, 0);
    if (page_slice->size < size_of_tail || page_slice->size - size_of_tail < HEADER_SIZE) {
        return Status::Corruption("Truncated block FoR page in {}", file_path);
    }
    Slice input(page_slice->data, page_slice->size - size_of_tail);
    const auto count = decode_fixed32_le(reinterpret_cast<const uint8_t*>(input.data));
    const auto rows = static_cast<uint8_t>(input[sizeof(count)]);
    input.remove_prefix(HEADER_SIZE);
    // Even an all-equal block must store a tag and one cell. Bound allocation by
    // the encoded input before trusting the element count.
    if ((rows != 32 && rows != 64 && rows != 128) ||
        (static_cast<size_t>(count) + rows - 1) / rows > input.size / (_value_size + 1)) {
        return Status::Corruption("Invalid block FoR header in {}: count {}, block rows {}",
                                  file_path, count, rows);
    }
    const size_t plain_size = sizeof(count) + static_cast<size_t>(count) * _value_size;
    auto decoded = std::make_unique<DataPage>(plain_size + size_of_tail, use_cache, page_type);
    memcpy(decoded->data(), page_slice->data, sizeof(count));
    auto status = with_cell_width(_value_size, [&]<size_t Width>() {
        return decode_blocks<Width>(input, count, rows, decoded->data() + sizeof(count));
    });
    if (!status.ok()) {
        return status.prepend(fmt::format("FoR page in {}: ", file_path));
    }
    memcpy(decoded->data() + plain_size, input.data + input.size, size_of_tail);
    *page_slice = Slice(decoded->data(), plain_size + size_of_tail);
    *page = std::move(decoded);
    return Status::OK();
}

} // namespace doris::segment_v2
