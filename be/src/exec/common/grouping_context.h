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

#include "exec/common/hash_table/hash.h"
#include "exec/common/hash_table/hash_map_context.h"
#include "exec/common/hash_table/hash_map_util.h"

namespace doris {

enum class GroupingHash { Default, Mixed };

constexpr GroupingHash grouping_hash_for_phase(bool is_first_phase) {
    // Partial groups can arrive in hash-table iteration order. Reusing the same
    // probe starts can crowd one part of the merge table while it grows.
    return is_first_phase ? GroupingHash::Default : GroupingHash::Mixed;
}

template <typename Table>
using NullableFixedKeyContext = SingleFixedKeyContext<DataWithNullKey<Table>>;

template <typename Table>
using NullableStringKeyContext = StringKeyContext<DataWithNullKey<Table>>;

template <template <typename Key, typename = HashCRC32<Key>> class Data, typename Serialized,
          typename StringData>
using GroupingContextVariant =
        std::variant<std::monostate, SerializedKeyContext<Serialized>,
                     SingleFixedKeyContext<Data<UInt8>>, SingleFixedKeyContext<Data<UInt16>>,
                     SingleFixedKeyContext<Data<UInt32>>, SingleFixedKeyContext<Data<UInt64>>,
                     StringKeyContext<StringData>, SingleFixedKeyContext<Data<UInt128>>,
                     SingleFixedKeyContext<Data<UInt256>>,
                     SingleFixedKeyContext<Data<UInt32, HashMixWrapper<UInt32>>>,
                     SingleFixedKeyContext<Data<UInt64, HashMixWrapper<UInt64>>>,
                     NullableFixedKeyContext<Data<UInt8>>, NullableFixedKeyContext<Data<UInt16>>,
                     NullableFixedKeyContext<Data<UInt32>>, NullableFixedKeyContext<Data<UInt64>>,
                     NullableFixedKeyContext<Data<UInt32, HashMixWrapper<UInt32>>>,
                     NullableFixedKeyContext<Data<UInt64, HashMixWrapper<UInt64>>>,
                     NullableFixedKeyContext<Data<UInt128>>, NullableFixedKeyContext<Data<UInt256>>,
                     NullableStringKeyContext<StringData>, PackedKeyContext<Data<UInt64>>,
                     PackedKeyContext<Data<UInt72>>, PackedKeyContext<Data<UInt96>>,
                     PackedKeyContext<Data<UInt104>>, PackedKeyContext<Data<UInt128>>,
                     PackedKeyContext<Data<UInt136>>, PackedKeyContext<Data<UInt256>>>;

template <template <typename Key, typename = HashCRC32<Key>> class Data, typename Serialized,
          typename StringData>
struct GroupingDataVariants : DataVariants<GroupingContextVariant<Data, Serialized, StringData>> {
    void init(const std::vector<DataTypePtr>& data_types, HashKeyType type, GroupingHash hash) {
        const bool nullable = data_types.size() == 1 && data_types[0]->is_nullable();

        switch (type) {
        case HashKeyType::serialized:
            this->context.template emplace<SerializedKeyContext<Serialized>>();
            break;
        case HashKeyType::int8_key:
            this->template emplace_single_fixed<Data<UInt8>>(nullable);
            break;
        case HashKeyType::int16_key:
            this->template emplace_single_fixed<Data<UInt16>>(nullable);
            break;
        case HashKeyType::int32_key:
            _emplace_with_hash<UInt32>(nullable, hash);
            break;
        case HashKeyType::int64_key:
            _emplace_with_hash<UInt64>(nullable, hash);
            break;
        case HashKeyType::int128_key:
            this->template emplace_single_fixed<Data<UInt128>>(nullable);
            break;
        case HashKeyType::int256_key:
            this->template emplace_single_fixed<Data<UInt256>>(nullable);
            break;
        case HashKeyType::string_key:
            if (nullable) {
                this->context.template emplace<NullableStringKeyContext<StringData>>();
            } else {
                this->context.template emplace<StringKeyContext<StringData>>();
            }
            break;
        case HashKeyType::fixed64:
            this->context.template emplace<PackedKeyContext<Data<UInt64>>>(
                    get_key_sizes(data_types));
            break;
        case HashKeyType::fixed72:
            this->context.template emplace<PackedKeyContext<Data<UInt72>>>(
                    get_key_sizes(data_types));
            break;
        case HashKeyType::fixed96:
            this->context.template emplace<PackedKeyContext<Data<UInt96>>>(
                    get_key_sizes(data_types));
            break;
        case HashKeyType::fixed104:
            this->context.template emplace<PackedKeyContext<Data<UInt104>>>(
                    get_key_sizes(data_types));
            break;
        case HashKeyType::fixed128:
            this->context.template emplace<PackedKeyContext<Data<UInt128>>>(
                    get_key_sizes(data_types));
            break;
        case HashKeyType::fixed136:
            this->context.template emplace<PackedKeyContext<Data<UInt136>>>(
                    get_key_sizes(data_types));
            break;
        case HashKeyType::fixed256:
            this->context.template emplace<PackedKeyContext<Data<UInt256>>>(
                    get_key_sizes(data_types));
            break;
        default:
            throw Exception(ErrorCode::INTERNAL_ERROR, "meet invalid agg key type, type={}", type);
        }
    }

private:
    // Only single 32/64-bit keys use the alternate hash. Two packed INTs also
    // occupy 64 bits, but keep the same hash in both phases.
    template <typename Key>
    void _emplace_with_hash(bool nullable, GroupingHash hash) {
        if (hash == GroupingHash::Mixed) {
            this->template emplace_single_fixed<Data<Key, HashMixWrapper<Key>>>(nullable);
        } else {
            this->template emplace_single_fixed<Data<Key>>(nullable);
        }
    }
};

} // namespace doris
