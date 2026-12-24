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
// This file is copied from
// https://github.com/ClickHouse/ClickHouse/blob/master/src/Common/findExtreme.cpp
// and modified by Doris

#pragma once

#include <algorithm>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <type_traits>

#include "common/compiler_util.h"
#include "core/types.h"

namespace doris {

// Find the minimum or maximum value in a non-empty slice `[start, end)` of contiguous elements.
// Precondition: `start < end`, and `ptr[start]` is a valid non-NULL element
// (`!has_null || !null_map[start]`).
//
// Floating-point notes (ported from ClickHouse findExtreme.cpp & adapted for Doris):
// - Doris defines `NaN > +Inf` (unlike ClickHouse, which ignores NaN in non-all-NaN MAX).
// - Without `-ffast-math`, compilers cannot auto-vectorize a simple FP min/max loop because
//   reordering can change NaN or `+0.0/-0.0` results. We manually unroll into independent lanes
//   so the compiler emits SIMD min/max, then fix up NaN payload and zero sign on the cold path
//   to stay bitwise-identical to sequential `Compare::less` / `Compare::greater`.
template <bool is_min, bool has_null, typename FloatType>
FloatType find_extreme_float_impl(const FloatType* __restrict ptr, const UInt8* __restrict null_map,
                                  size_t start, size_t end) {
    size_t pos = start;
    if constexpr (is_min) {
        // Skip leading NaNs during initialization so the accumulator starts with a non-NaN value.
        // `std::min` never replaces a NaN accumulator (`x < NaN` is always false), so a NaN seed
        // would stick through the loop. If all valid elements are NaN, return the first valid NaN.
        while (pos < end && ((has_null && null_map[pos]) || std::isnan(ptr[pos]))) {
            ++pos;
        }
        if (UNLIKELY(pos == end)) {
            return ptr[start];
        }
    } else if (UNLIKELY(std::isnan(ptr[start]))) {
        // Doris orders NaN > +Inf, so a leading NaN is immediately the maximum (preserving payload).
        return ptr[start];
    }

    FloatType best = ptr[pos++];
    constexpr size_t unroll_block = 128 / sizeof(FloatType);
    bool any_nan = false;

    // Unroll the loop manually for floating point, since the compiler won't vectorize it without
    // `-ffast-math`. NULL slots are substituted with the non-NaN `best` so the inner loop stays
    // branchless; for MAX, NaN presence is tracked per lane to avoid a cross-lane scalar dependency
    // that would break SIMD vectorization.
    if (end - pos >= unroll_block) {
        using MaskType = std::conditional_t<sizeof(FloatType) == 4, uint32_t, uint64_t>;
        FloatType partial[unroll_block];
        std::fill_n(partial, unroll_block, best);
        MaskType nan_lanes[unroll_block] {};
        for (; end - pos >= unroll_block; pos += unroll_block) {
            for (size_t k = 0; k < unroll_block; ++k) {
                const FloatType val = (has_null && null_map[pos + k]) ? best : ptr[pos + k];
                if constexpr (is_min) {
                    partial[k] = std::min(partial[k], val);
                } else {
                    nan_lanes[k] |= static_cast<MaskType>(std::isnan(val));
                    partial[k] = std::max(partial[k], val);
                }
            }
        }
        MaskType nan_mask = 0;
        for (size_t k = 0; k < unroll_block; ++k) {
            nan_mask |= nan_lanes[k];
            best = is_min ? std::min(best, partial[k]) : std::max(best, partial[k]);
        }
        any_nan = (nan_mask != 0);
    }

    for (; pos < end; ++pos) {
        const FloatType val = (has_null && null_map[pos]) ? best : ptr[pos];
        if constexpr (is_min) {
            best = std::min(best, val);
        } else {
            any_nan |= std::isnan(val);
            best = std::max(best, val);
        }
    }

    // Cold-path fixup (matching ClickHouse arrayAggregation.cpp):
    // - For MAX, if any valid element was NaN, return the first valid NaN payload.
    // - A zero result may be `+0.0` or `-0.0` depending on lane reduction order; return the first
    //   valid zero in the slice to preserve its sign.
    if (UNLIKELY(any_nan || best == FloatType {0})) {
        for (size_t i = start; i < end; ++i) {
            if ((!has_null || !null_map[i]) &&
                (any_nan ? std::isnan(ptr[i]) : ptr[i] == FloatType {0})) {
                return ptr[i];
            }
        }
    }
    return best;
}

template <bool is_min, bool has_null, typename ElementType>
ElementType find_extreme_impl(const ElementType* __restrict ptr, const UInt8* __restrict null_map,
                              size_t start, size_t end) {
    if constexpr (std::is_floating_point_v<ElementType>) {
        return find_extreme_float_impl<is_min, has_null>(ptr, null_map, start, end);
    } else if constexpr (requires(const ElementType& v) { v.to_date_int_val(); } ||
                         (std::is_integral_v<typename NativeType<ElementType>::Type> &&
                          sizeof(typename NativeType<ElementType>::Type) <= 8)) {
        // <= 64-bit integer-ordered types (native ints, Bool, IPv4, Decimal32/64, DateV2/DateTimeV2,
        // TimestampNs/TimestampTz): mask NULL slots with identity so LLVM auto-vectorizes std::min/max.
        auto to_native = [](const ElementType& v) {
            if constexpr (requires { v.to_date_int_val(); }) {
                return v.to_date_int_val();
            } else {
                return typename NativeType<ElementType>::Type(v);
            }
        };
        using Native = decltype(to_native(ptr[start]));
        constexpr Native identity =
                is_min ? std::numeric_limits<Native>::max() : std::numeric_limits<Native>::lowest();
        Native best = to_native(ptr[start]);
        for (size_t pos = start + 1; pos < end; ++pos) {
            Native val = to_native(ptr[pos]);
            if constexpr (has_null) {
                val = null_map[pos] ? identity : val;
            }
            best = is_min ? std::min(best, val) : std::max(best, val);
        }
        return ElementType(best);
    } else {
        // 128/256-bit wide types (Int128, Decimal128I/256, IPv6, UUID) have no SIMD comparison;
        // update behind a branch so wide values are only written when a better extreme is found.
        ElementType best = ptr[start];
        for (size_t pos = start + 1; pos < end; ++pos) {
            if constexpr (has_null) {
                if (null_map[pos]) {
                    continue;
                }
            }
            if (is_min ? ptr[pos] < best : ptr[pos] > best) {
                best = ptr[pos];
            }
        }
        return best;
    }
}

template <typename ElementType>
ElementType find_extreme_min(const ElementType* __restrict ptr, size_t start, size_t end) {
    return find_extreme_impl<true, false>(ptr, nullptr, start, end);
}

template <typename ElementType>
ElementType find_extreme_min_not_null(const ElementType* __restrict ptr,
                                      const UInt8* __restrict null_map, size_t start, size_t end) {
    return find_extreme_impl<true, true>(ptr, null_map, start, end);
}

template <typename ElementType>
ElementType find_extreme_max(const ElementType* __restrict ptr, size_t start, size_t end) {
    return find_extreme_impl<false, false>(ptr, nullptr, start, end);
}

template <typename ElementType>
ElementType find_extreme_max_not_null(const ElementType* __restrict ptr,
                                      const UInt8* __restrict null_map, size_t start, size_t end) {
    return find_extreme_impl<false, true>(ptr, null_map, start, end);
}

} // namespace doris
