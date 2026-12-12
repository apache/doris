// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//   http://www.apache.org/licenses/LICENSE-2.0
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

#pragma once

#include <array>
#include <bit>
#include <cstddef>
#include <cstdint>

#if defined(__x86_64__)
#include <immintrin.h>
#endif

namespace doris::format::parquet::detail {

struct SelectionMaskResult {
    size_t count = 0;
    bool identity = true;
};

inline bool supports_parquet_mask_compress() {
#if defined(__x86_64__)
    return __builtin_cpu_supports("avx512vbmi2") && __builtin_cpu_supports("avx512bw");
#else
    return false;
#endif
}

#if defined(__x86_64__)
__attribute__((target("avx2,avx512f,avx512bw,avx512vbmi2"), noinline))
#endif
inline SelectionMaskResult
compact_parquet_selection_mask(uint16_t* output, const uint16_t* source, const uint8_t* filter,
                               size_t count) {
    SelectionMaskResult result;
    size_t offset = 0;
#if defined(__x86_64__)
    static constexpr auto indexes = [] {
        std::array<uint16_t, 32> result {};
        for (uint16_t i = 0; i < result.size(); ++i) {
            result[i] = i;
        }
        return result;
    }();
    const auto iota = _mm512_loadu_si512(indexes.data());
    for (; count - offset >= 32; offset += 32) {
        const auto bytes = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(filter + offset));
        const uint32_t keep = ~static_cast<uint32_t>(
                _mm256_movemask_epi8(_mm256_cmpeq_epi8(bytes, _mm256_setzero_si256())));
        if (keep == 0) {
            continue;
        }
        // Load the whole source group before writing an overlapping output prefix.
        const auto rows =
                source ? _mm512_loadu_si512(source + offset)
                       : _mm512_add_epi16(iota, _mm512_set1_epi16(static_cast<int16_t>(offset)));
        const auto packed = _mm512_maskz_compress_epi16(keep, rows);
        const size_t size = std::popcount(keep);
        const auto prefix = static_cast<uint32_t>((uint64_t {1} << size) - 1);
        _mm512_mask_storeu_epi16(output + result.count, prefix, packed);
        if (result.identity) {
            const auto identity =
                    _mm512_add_epi16(iota, _mm512_set1_epi16(static_cast<int16_t>(result.count)));
            result.identity = (_mm512_cmpeq_epi16_mask(packed, identity) & prefix) == prefix;
        }
        result.count += size;
    }
#endif
    for (; offset < count; ++offset) {
        if (filter[offset] != 0) {
            const auto row = source ? source[offset] : static_cast<uint16_t>(offset);
            output[result.count] = row;
            result.identity &= row == result.count;
            ++result.count;
        }
    }
    return result;
}

} // namespace doris::format::parquet::detail
