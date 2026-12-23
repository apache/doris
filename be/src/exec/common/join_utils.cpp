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

#include "exec/common/join_utils.h"

#include <algorithm>
#include <limits>
#include <type_traits>

#include "common/cast_set.h"
#include "common/exception.h"
#include "common/logging.h"
#include "core/data_type/primitive_type.h"
#include "exec/common/columns_hashing.h"

namespace doris {
namespace {

// A direct table and a chained table are alternatives for the same single fixed key.
template <typename Key>
void init_fixed_join_key(JoinContextVariant& context, const EqualityKeyColumns& columns,
                         const uint8_t* nulls) {
    Key max_key = std::numeric_limits<Key>::min();
    Key min_key = std::numeric_limits<Key>::max();
    // Single-key JOIN extracts the NULL map before choosing a layout. Only
    // non-NULL keys occupy the direct range. NULL has its own bucket.
    DCHECK(!columns.front()->is_nullable());
    const auto rows = cast_set<uint32_t>(columns.front()->size());
    BorrowedKeyBuffer buffer;
    const auto* keys = SingleFixedKeyLayout<Key> {}.read(columns, rows, nulls, buffer);
    // Row zero is the build sentinel.
    for (uint32_t row = 1; row < rows; ++row) {
        if (nulls && nulls[row]) {
            continue;
        }
        max_key = std::max(max_key, keys[row]);
        min_key = std::min(min_key, keys[row]);
    }

    constexpr auto MAX_MAPPING_RANGE = 1 << 23;
    if (max_key >= min_key && max_key - min_key < MAX_MAPPING_RANGE - 1) {
        context.emplace<DirectJoinContext<Key>>(max_key, min_key);
    } else {
        context.emplace<SingleFixedJoinContext<Key>>();
    }
}

void init_string_join_key(JoinContextVariant& context, const IColumn& column, PrimitiveType type) {
    // Other variable-width keys, such as JSONB, use the ordinary StringRef layout.
    size_t max_length = 0;
    if (is_string_type(type)) {
        max_length = with_string_key_column(column, [](const auto& strings) {
            return packed_string_join::max_build_key_length(
                    strings.get_chars().data(), strings.get_offsets().data() - 1, strings.size());
        });
    }
    if (max_length == 0) {
        context.emplace<StringJoinContext>();
    } else if (max_length <= sizeof(UInt32)) {
        context.emplace<PackedStringJoinContext<UInt32>>(max_length);
    } else if (max_length <= sizeof(UInt64)) {
        context.emplace<PackedStringJoinContext<UInt64>>(max_length);
    } else {
        context.emplace<PackedStringJoinContext<UInt128>>(max_length);
    }
}

} // namespace

void JoinDataVariants::init(const std::vector<DataTypePtr>& data_types, HashKeyType type,
                            const EqualityKeyColumns& columns, const uint8_t* nulls) {
    switch (type) {
    case HashKeyType::serialized:
        context.emplace<SerializedJoinContext>();
        break;
    case HashKeyType::int8_key:
        init_fixed_join_key<UInt8>(context, columns, nulls);
        break;
    case HashKeyType::int16_key:
        init_fixed_join_key<UInt16>(context, columns, nulls);
        break;
    case HashKeyType::int32_key:
        init_fixed_join_key<UInt32>(context, columns, nulls);
        break;
    case HashKeyType::int64_key:
        init_fixed_join_key<UInt64>(context, columns, nulls);
        break;
    case HashKeyType::int128_key:
        init_fixed_join_key<UInt128>(context, columns, nulls);
        break;
    case HashKeyType::int256_key:
        context.emplace<SingleFixedJoinContext<UInt256>>();
        break;
    case HashKeyType::string_key:
        init_string_join_key(context, *columns.front(), data_types.front()->get_primitive_type());
        break;
    case HashKeyType::fixed64:
        context.emplace<PackedJoinContext<UInt64>>(get_key_sizes(data_types));
        break;
    case HashKeyType::fixed72:
        context.emplace<PackedJoinContext<UInt72>>(get_key_sizes(data_types));
        break;
    case HashKeyType::fixed96:
        context.emplace<PackedJoinContext<UInt96>>(get_key_sizes(data_types));
        break;
    case HashKeyType::fixed104:
        context.emplace<PackedJoinContext<UInt104>>(get_key_sizes(data_types));
        break;
    case HashKeyType::fixed128:
        context.emplace<PackedJoinContext<UInt128>>(get_key_sizes(data_types));
        break;
    case HashKeyType::fixed136:
        context.emplace<PackedJoinContext<UInt136>>(get_key_sizes(data_types));
        break;
    case HashKeyType::fixed256:
        context.emplace<PackedJoinContext<UInt256>>(get_key_sizes(data_types));
        break;
    default:
        throw Exception(ErrorCode::INTERNAL_ERROR, "Invalid hash join key type: {}", type);
    }
}

Status JoinDataVariants::init_probe(const JoinDataVariants& builder) {
    return std::visit(
            [this]<typename Context>(const Context& source) -> Status {
                if constexpr (std::is_same_v<Context, std::monostate>) {
                    return Status::InternalError("Uninitialized broadcast join table");
                } else {
                    context.emplace<Context>(typename Context::ProbeFrom {source});
                    return Status::OK();
                }
            },
            builder.context);
}

} // namespace doris
