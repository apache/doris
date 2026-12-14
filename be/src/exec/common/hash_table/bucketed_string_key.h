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

#include <cstdint>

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
        return hash == rhs.hash && StringRef(data, size) == StringRef(rhs.data, rhs.size);
    }

    struct Hash {
        size_t operator()(const BucketedStringKey& key) const { return key.hash; }
    };

private:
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
