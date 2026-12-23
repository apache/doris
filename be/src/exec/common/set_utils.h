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

#include <variant>
#include <vector>

#include "exec/common/hash_table/hash_map_util.h"

namespace doris {

struct RowRefWithFlag {
    bool visited;
    uint32_t row_num = 0;
    RowRefWithFlag() = default;
#include "common/compile_check_avoid_begin.h"
    //To consider performance, checks are avoided here.
    RowRefWithFlag(size_t row_num_count, bool is_visited = false)
            : visited(is_visited), row_num(row_num_count) {}
#include "common/compile_check_avoid_end.h"

    // INTERSECT retains matches, EXCEPT retains unmatched rows.
    bool is_result(bool is_intersect) const { return visited == is_intersect; }
};

template <typename T>
using SetData = PHHashMap<T, RowRefWithFlag, HashCRC32<T>>;

template <typename T>
using SetPackedKeyContext = PackedKeyContext<SetData<T>>;

template <typename T>
using SetFixedKeyContext = SingleFixedKeyContext<SetData<T>>;

template <typename T>
using NullableSetFixedKeyContext = SingleFixedKeyContext<DataWithNullKey<SetData<T>>>;

using SetSerializedKeyContext = SerializedKeyContext<PHHashMap<StringRef, RowRefWithFlag>>;
using SetStringKeyContext = StringKeyContext<PHHashMap<StringRef, RowRefWithFlag>>;
using NullableSetStringKeyContext =
        StringKeyContext<DataWithNullKey<PHHashMap<StringRef, RowRefWithFlag>>>;

using SetContextVariant = std::variant<
        std::monostate, SetSerializedKeyContext, SetStringKeyContext, NullableSetStringKeyContext,
        NullableSetFixedKeyContext<UInt8>, NullableSetFixedKeyContext<UInt16>,
        NullableSetFixedKeyContext<UInt32>, NullableSetFixedKeyContext<UInt64>,
        NullableSetFixedKeyContext<UInt128>, NullableSetFixedKeyContext<UInt256>,
        SetFixedKeyContext<UInt8>, SetFixedKeyContext<UInt16>, SetFixedKeyContext<UInt32>,
        SetFixedKeyContext<UInt64>, SetFixedKeyContext<UInt128>, SetFixedKeyContext<UInt256>,
        SetPackedKeyContext<UInt64>, SetPackedKeyContext<UInt72>, SetPackedKeyContext<UInt96>,
        SetPackedKeyContext<UInt104>, SetPackedKeyContext<UInt128>, SetPackedKeyContext<UInt256>,
        SetPackedKeyContext<UInt136>>;

struct SetDataVariants : public DataVariants<SetContextVariant> {
    void init(const std::vector<DataTypePtr>& data_types, HashKeyType type) {
        bool nullable = data_types.size() == 1 && data_types[0]->is_nullable();
        switch (type) {
        case HashKeyType::serialized:
            context.emplace<SetSerializedKeyContext>();
            break;
        case HashKeyType::int8_key:
            emplace_single_fixed<SetData<UInt8>>(nullable);
            break;
        case HashKeyType::int16_key:
            emplace_single_fixed<SetData<UInt16>>(nullable);
            break;
        case HashKeyType::int32_key:
            emplace_single_fixed<SetData<UInt32>>(nullable);
            break;
        case HashKeyType::int64_key:
            emplace_single_fixed<SetData<UInt64>>(nullable);
            break;
        case HashKeyType::int128_key:
            emplace_single_fixed<SetData<UInt128>>(nullable);
            break;
        case HashKeyType::int256_key:
            emplace_single_fixed<SetData<UInt256>>(nullable);
            break;
        case HashKeyType::string_key:
            if (nullable) {
                context.emplace<NullableSetStringKeyContext>();
            } else {
                context.emplace<SetStringKeyContext>();
            }
            break;
        case HashKeyType::fixed64:
            context.emplace<SetPackedKeyContext<UInt64>>(get_key_sizes(data_types));
            break;
        case HashKeyType::fixed72:
            context.emplace<SetPackedKeyContext<UInt72>>(get_key_sizes(data_types));
            break;
        case HashKeyType::fixed96:
            context.emplace<SetPackedKeyContext<UInt96>>(get_key_sizes(data_types));
            break;
        case HashKeyType::fixed104:
            context.emplace<SetPackedKeyContext<UInt104>>(get_key_sizes(data_types));
            break;
        case HashKeyType::fixed128:
            context.emplace<SetPackedKeyContext<UInt128>>(get_key_sizes(data_types));
            break;
        case HashKeyType::fixed136:
            context.emplace<SetPackedKeyContext<UInt136>>(get_key_sizes(data_types));
            break;
        case HashKeyType::fixed256:
            context.emplace<SetPackedKeyContext<UInt256>>(get_key_sizes(data_types));
            break;
        default:
            throw Exception(ErrorCode::INTERNAL_ERROR,
                            "SetDataVariants meet invalid key type, type={}", type);
        }
    }
};

} // namespace doris
