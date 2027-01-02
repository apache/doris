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
#include <cstring>
#include <type_traits>

#include "common/compiler_util.h"
#include "util/simd/bits.h"

namespace doris::simd {

#if defined(__x86_64__)
namespace detail {
struct alignas(16) SelectionLookupTable {
    uint16_t positions[256][8] {};
    uint8_t counts[256] {};

    constexpr SelectionLookupTable() {
        for (unsigned mask = 0; mask < 256; ++mask) {
            for (unsigned bit = 0; bit < 8; ++bit) {
                if (mask & (1U << bit)) {
                    positions[mask][counts[mask]++] = static_cast<uint16_t>(bit);
                }
            }
        }
    }
};

inline constexpr SelectionLookupTable SELECTION_LOOKUP_TABLE;
} // namespace detail
#endif

// Append base + bit positions in ascending order. The caller must provide room for
// bits_mask_length() entries, and base + bits_mask_length() - 1 must fit in uint16_t.
// Only the returned number of entries are valid; the lookup path can write extra entries.
ALWAYS_INLINE inline uint16_t append_selected_indices(
        decltype(bytes_mask_to_bits_mask(nullptr)) mask, uint16_t base, uint16_t* output) {
    uint16_t count = 0;
#if defined(__x86_64__)
    for (unsigned offset = 0; offset < 32; offset += 8) {
        const auto part = static_cast<uint8_t>(mask >> offset);
        uint16_t indices[8];
        for (unsigned lane = 0; lane < 8; ++lane) {
            indices[lane] = static_cast<uint16_t>(
                    base + offset + detail::SELECTION_LOOKUP_TABLE.positions[part][lane]);
        }
        // count <= offset, so the fixed-width store stays within 32 output entries.
        std::memcpy(output + count, indices, sizeof(indices));
        count += detail::SELECTION_LOOKUP_TABLE.counts[part];
    }
#else
    iterate_through_bits_mask(
            [&](const int bit_pos) { output[count++] = base + static_cast<uint16_t>(bit_pos); },
            mask);
#endif
    return count;
}

// Filters contain one byte (0 or 1) per input. The lookup above can store a
// full group even for a partial mask, so reserve size entries for the selector.
inline uint16_t filter_to_selector(const uint8_t* __restrict filter, uint16_t size,
                                   uint16_t* __restrict selector) {
    constexpr size_t width = bits_mask_length();
    uint16_t out = 0;
    size_t i = 0;
    for (; i + width <= size; i += width) {
        const auto mask = bytes_mask_to_bits_mask(filter + i);
        if (mask == 0) {
            continue;
        }
        if (mask == bits_mask_all()) {
            for (size_t j = 0; j < width; ++j) {
                selector[out++] = static_cast<uint16_t>(i + j);
            }
            continue;
        }
#if defined(__x86_64__)
        // Iterating one or two bits costs fewer stores than the lookup.
        if (__builtin_popcount(mask) > 2) {
            out += append_selected_indices(mask, static_cast<uint16_t>(i), selector + out);
            continue;
        }
#endif
        iterate_through_bits_mask(
                [&](size_t bit) { selector[out++] = static_cast<uint16_t>(i + bit); }, mask);
    }
    for (; i < size; ++i) {
        if (filter[i]) {
            selector[out++] = static_cast<uint16_t>(i);
        }
    }
    return out;
}

namespace detail {
template <bool InPlace, typename T>
inline size_t compact_by_filter(const T* src, const uint8_t* __restrict filter, size_t size,
                                T* dst) {
    static_assert(std::is_trivially_copyable_v<T>);
    constexpr size_t width = bits_mask_length();
    size_t out = 0;
    size_t i = 0;
    for (; i + width <= size; i += width) {
        const auto mask = bytes_mask_to_bits_mask(filter + i);
        if (mask == bits_mask_all()) {
            if constexpr (InPlace) {
                // One miss before a full group shifts it left by just one entry.
                if (out != i) {
                    std::memmove(dst + out, src + i, width * sizeof(T));
                }
            } else {
                std::memcpy(dst + out, src + i, width * sizeof(T));
            }
            out += width;
        } else {
            iterate_through_bits_mask([&](size_t bit) { dst[out++] = src[i + bit]; }, mask);
        }
    }
    for (; i < size; ++i) {
        if (filter[i]) {
            dst[out++] = src[i];
        }
    }
    return out;
}
} // namespace detail

// Preserve order and return the number of entries written. The filter is
// disjoint from the data. Only the first size entries participate.
template <typename T>
inline size_t filter_in_place(T* data, const uint8_t* filter, size_t size) {
    return detail::compact_by_filter<true>(data, filter, size, data);
}

// Source and destination must be disjoint. Space for the survivors suffices.
template <typename T>
inline size_t filter_to(const T* __restrict src, const uint8_t* __restrict filter, size_t size,
                        T* __restrict dst) {
    return detail::compact_by_filter<false>(src, filter, size, dst);
}

} // namespace doris::simd
