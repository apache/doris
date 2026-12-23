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

#include "core/column/column.h"
#include "core/data_type/data_type.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_string.h"
#include "exec/common/hash_table/hash.h"
#include "exec/common/hash_table/hash_map_context.h"
#include "exec/common/hash_table/hash_map_util.h"
#include "exec/common/hash_table/ph_hash_map.h"
#include "exec/common/hash_table/string_hash_map.h"

namespace doris {

// key -> column index
template <typename KeyType>
using DictHashMap = PHHashMap<KeyType, IColumn::ColumnIndex, HashCRC32<KeyType>>;

using DictionaryContextVariant = std::variant<
        std::monostate,

        SerializedKeyContext<StringHashMap<IColumn::ColumnIndex>>,
        StringKeyContext<StringHashMap<IColumn::ColumnIndex>>,

        SingleFixedKeyContext<DictHashMap<UInt8>>, SingleFixedKeyContext<DictHashMap<UInt16>>,
        SingleFixedKeyContext<DictHashMap<UInt32>>, SingleFixedKeyContext<DictHashMap<UInt64>>,
        SingleFixedKeyContext<DictHashMap<UInt128>>, SingleFixedKeyContext<DictHashMap<UInt256>>,

        PackedKeyContext<DictHashMap<UInt64>>, PackedKeyContext<DictHashMap<UInt72>>,
        PackedKeyContext<DictHashMap<UInt96>>, PackedKeyContext<DictHashMap<UInt104>>,
        PackedKeyContext<DictHashMap<UInt128>>, PackedKeyContext<DictHashMap<UInt136>>,
        PackedKeyContext<DictHashMap<UInt256>>>;

struct DictionaryDataVariants : public DataVariants<DictionaryContextVariant> {
    void init(const std::vector<DataTypePtr>& data_types, HashKeyType type) {
        switch (type) {
        case HashKeyType::serialized:
            context.emplace<SerializedKeyContext<StringHashMap<IColumn::ColumnIndex>>>();
            break;
        // Here we do not call emplace_single_fixed because we do not have a corresponding nullable type
        case HashKeyType::int8_key:
            context.emplace<SingleFixedKeyContext<DictHashMap<UInt8>>>();
            break;
        case HashKeyType::int16_key:
            context.emplace<SingleFixedKeyContext<DictHashMap<UInt16>>>();
            break;
        case HashKeyType::int32_key:
            context.emplace<SingleFixedKeyContext<DictHashMap<UInt32>>>();
            break;
        case HashKeyType::int64_key:
            context.emplace<SingleFixedKeyContext<DictHashMap<UInt64>>>();
            break;
        case HashKeyType::int128_key:
            context.emplace<SingleFixedKeyContext<DictHashMap<UInt128>>>();
            break;
        case HashKeyType::int256_key:
            context.emplace<SingleFixedKeyContext<DictHashMap<UInt256>>>();
            break;
        case HashKeyType::string_key:
            context.emplace<StringKeyContext<StringHashMap<IColumn::ColumnIndex>>>();
            break;
        case HashKeyType::fixed64:
            context.emplace<PackedKeyContext<DictHashMap<UInt64>>>(get_key_sizes(data_types));
            break;
        case HashKeyType::fixed72:
            context.emplace<PackedKeyContext<DictHashMap<UInt72>>>(get_key_sizes(data_types));
            break;
        case HashKeyType::fixed96:
            context.emplace<PackedKeyContext<DictHashMap<UInt96>>>(get_key_sizes(data_types));
            break;
        case HashKeyType::fixed104:
            context.emplace<PackedKeyContext<DictHashMap<UInt104>>>(get_key_sizes(data_types));
            break;
        case HashKeyType::fixed128:
            context.emplace<PackedKeyContext<DictHashMap<UInt128>>>(get_key_sizes(data_types));
            break;
        case HashKeyType::fixed136:
            context.emplace<PackedKeyContext<DictHashMap<UInt136>>>(get_key_sizes(data_types));
            break;
        case HashKeyType::fixed256:
            context.emplace<PackedKeyContext<DictHashMap<UInt256>>>(get_key_sizes(data_types));
            break;
        default:
            throw Exception(ErrorCode::INTERNAL_ERROR,
                            "DictionaryDataVariants meet invalid key type, type={}", type);
        }
    }
};

} // namespace doris