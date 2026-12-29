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

#include <array>
#include <bit>
#include <cstdint>
#include <cstring>

#if defined(__aarch64__) && defined(__ARM_NEON)
#include <arm_neon.h>
#endif

#include "core/string_ref.h"
#include "exec/common/hash_table/hash_crc32_return32.h"
#include "exec/common/hash_table/packed_string_key.h"

namespace doris {

// Block::check_no_column_string64() rejects ColumnString64 at operator boundaries.
// BucketedAgg reads ColumnString with 32-bit offsets, so the length and cached
// content hash fit alongside the pointer in the same 16 bytes as StringRef.
struct BucketedStringKey {
    const char* data = nullptr;
    uint32_t size = 0;
    uint32_t hash = 0;

    BucketedStringKey() = default;
    BucketedStringKey(const uint8_t* chars, uint32_t length)
            : data(reinterpret_cast<const char*>(chars)),
              size(length),
              hash(compute_hash(chars, length)) {}

    // The output batch only needs a view of the persisted key.
    operator StringRef() const { return {data, size}; }

    bool operator==(const BucketedStringKey& rhs) const {
        return size_and_hash() == rhs.size_and_hash() &&
               (size == 0 || memequal_wide(data, rhs.data, size));
    }

    struct Hash {
        size_t operator()(const BucketedStringKey& key) const { return key.hash; }
    };

private:
    // Compare both fields in one word without reading an inactive union member.
    uint64_t size_and_hash() const { return std::bit_cast<uint64_t>(std::array {size, hash}); }

    static bool memequal_wide(const char* lhs, const char* rhs, size_t len) {
#if defined(__aarch64__) && defined(__ARM_NEON)
        if (len <= 16) {
            return memequalSSE2Wide(lhs, rhs, len);
        }
        const auto* a = reinterpret_cast<const uint8_t*>(lhs);
        const auto* b = reinterpret_cast<const uint8_t*>(rhs);
        auto diff16 = [](const uint8_t* x, const uint8_t* y) {
            return veorq_u8(vld1q_u8(x), vld1q_u8(y));
        };
        auto diff32 = [&](const uint8_t* x, const uint8_t* y) {
            return vorrq_u8(diff16(x, y), diff16(x + 16, y + 16));
        };
        // Leave 17..80 bytes for the final comparison. Overlap the last
        // vectors so unaligned keys need no padding or out-of-bounds loads.
        while (len > 80) {
            if (vmaxvq_u8(vorrq_u8(diff32(a, b), diff32(a + 32, b + 32))) != 0) {
                return false;
            }
            a += 64;
            b += 64;
            len -= 64;
        }
        if (len <= 32) {
            return vmaxvq_u8(vorrq_u8(diff16(a, b), diff16(a + len - 16, b + len - 16))) == 0;
        }
        auto diff = vorrq_u8(diff32(a, b), diff32(a + len - 32, b + len - 32));
        if (len > 64) {
            diff = vorrq_u8(diff, diff16(a + 32, b + 32));
        }
        return vmaxvq_u8(diff) == 0;
#elif defined(__SSE2__)
        return memequalSSE2Wide(lhs, rhs, len);
#else
        return std::memcmp(lhs, rhs, len) == 0;
#endif
    }

    static uint32_t compute_hash(const uint8_t* chars, uint32_t length) {
        if (length == 0) return 0;
        if (length < sizeof(UInt64)) {
            return HashCRC32Return32<UInt64>()(packed_string_key::pack<UInt64>(chars, 0, length));
        }
        return HashCRC32Return32<StringRef>()(StringRef(chars, length));
    }
};

static_assert(sizeof(BucketedStringKey) == sizeof(StringRef));

} // namespace doris
