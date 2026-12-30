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
#include <cstring>

#include "core/column/column.h"
#include "util/unaligned.h"

namespace doris {

// A packed field must never lend a T& to an operator or a buffer helper: e.g. the
// Int128 sum of the second AVG row starts at byte 24, not a multiple of 16.
template <typename T>
class PackedStateField {
public:
    T load() const { return unaligned_load<T>(_bytes); }
    void store(const T& value) { unaligned_store<T>(_bytes, value); }

private:
    char _bytes[sizeof(T)] {};
};

// These states have two fields, in the same order and with the same scalar
// representation in both formats. Only the gap and/or tail padding differ.
struct FixedObjectLayout {
    size_t legacy_size;
    size_t packed_size;
    size_t first_size;
    size_t second_offset;

    template <typename First, typename Second, typename Packed>
    static const FixedObjectLayout* get() {
        struct Legacy {
            First first;
            Second second;
        };
        static_assert(sizeof(Packed) == sizeof(First) + sizeof(Second));
        static_assert(alignof(Packed) == 1);
        if constexpr (sizeof(Legacy) == sizeof(Packed)) {
            return nullptr;
        }
        static constexpr FixedObjectLayout layout {sizeof(Legacy), sizeof(Packed), sizeof(First),
                                                   offsetof(Legacy, second)};
        return &layout;
    }

    // Only old query protocols need column temporaries. Segment readers convert
    // from the page directly into the destination using the byte overloads.
    MutableColumnPtr to_legacy_column(const IColumn& column) const;
    MutableColumnPtr to_packed_column(const IColumn& column) const;

    void to_packed(const char* src, char* dst, size_t rows) const {
        // AVG(Int64) loses only its tail padding, so copy both fields at once.
        if (second_offset == first_size) {
            for (size_t i = 0; i < rows; ++i) {
                memcpy(dst + i * packed_size, src + i * legacy_size, packed_size);
            }
        } else {
            for (size_t i = 0; i < rows; ++i) {
                memcpy(dst, src, first_size);
                memcpy(dst + first_size, src + second_offset, packed_size - first_size);
                dst += packed_size;
                src += legacy_size;
            }
        }
    }

    void to_legacy(const char* src, char* dst, size_t rows) const {
        for (size_t i = 0; i < rows; ++i) {
            memset(dst, 0, legacy_size);
            memcpy(dst, src, first_size);
            memcpy(dst + second_offset, src + first_size, packed_size - first_size);
            dst += legacy_size;
            src += packed_size;
        }
    }
};

} // namespace doris
