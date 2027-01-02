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
#include "runtime/thread_context.h"

namespace doris {
namespace {

// A direct table and a chained table are alternatives for the same single fixed key.
bool reserve_direct_buckets(size_t rows, uint32_t direct) {
    const auto hashed = hash_join_table_calc_bucket_size(rows + 1);
    if (direct <= hashed) {
        return true;
    }
    SCOPED_INIT_THREAD_CONTEXT();
    auto& mgr = *thread_context()->thread_mem_tracker_mgr;
    // Only extend an active pipeline reservation. The hashed table is already budgeted.
    return mgr.reserved_mem() == 0 || mgr.try_reserve((direct - hashed) * sizeof(uint32_t)).ok();
}

template <typename Key>
void init_fixed_join_key(JoinContextVariant& context, const KeyInput& columns, bool keep_null) {
    const auto* nulls = columns.outer_nulls();
    Key max_key = std::numeric_limits<Key>::min();
    Key min_key = std::numeric_limits<Key>::max();
    // Single-key JOIN extracts the NULL map before choosing a layout. Only
    // non-NULL keys occupy the direct range. NULL has its own bucket.
    DCHECK(!columns.front()->is_nullable());
    const auto rows = cast_set<uint32_t>(columns.front()->size());
    FixedKeyBuffer buffer;
    const auto* keys =
            SingleFixedKeyLayout<Key> {}.read(columns, rows, keep_null ? nulls : nullptr, buffer);
    if (!buffer.owner) {
        buffer.owner = columns.front()->get_ptr();
    }
    // Row zero is the build sentinel.
    for (uint32_t row = 1; row < rows; ++row) {
        if (nulls && nulls[row]) {
            continue;
        }
        max_key = std::max(max_key, keys[row]);
        min_key = std::min(min_key, keys[row]);
    }

    // An all-NULL build uses a separate NULL bucket. Reserve an empty bucket
    // for zero so a non-NULL probe cannot hit the NULL group.
    if (rows > 1 && max_key < min_key) {
        min_key = 0;
        max_key = 0;
    }

    constexpr uint32_t MAX_MAPPING_RANGE = 1 << 23;
    // Skipping a masked outlier can bring a very sparse range just below the cap.
    // For wide nullable keys, never exceed the ordinary hash directory in that case.
    uint32_t limit = MAX_MAPPING_RANGE;
    if (nulls && sizeof(Key) > sizeof(UInt16)) {
        limit = std::min(limit, hash_join_table_calc_bucket_size(rows + 1));
    }
    if (max_key >= min_key && max_key - min_key <= limit - 2 &&
        reserve_direct_buckets(rows, static_cast<uint32_t>(max_key - min_key + 2))) {
        context.emplace<DirectJoinContext<Key>>(max_key, min_key).bind_fixed(std::move(buffer));
    } else {
        context.emplace<SingleFixedJoinContext<Key>>().bind_fixed(std::move(buffer));
    }
}

void init_string_join_key(JoinContextVariant& context, const KeyInput& columns,
                          PrimitiveType type) {
    // Other variable-width keys, such as JSONB, use the ordinary StringRef layout.
    size_t max_length = 0;
    if (is_string_type(type)) {
        max_length = with_string_key_column(*columns.front(), [&](const auto& strings) {
            return packed_string_join::max_build_key_length(strings.get_chars().data(),
                                                            strings.get_offsets().data() - 1,
                                                            strings.size(), columns.outer_nulls());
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

JoinBuildResult JoinDataVariants::build(const KeyLayoutSpec& spec, const KeyInput& columns,
                                        JoinBuildOptions options) {
    switch (const auto type = spec.kind(); type) {
    case HashKeyType::serialized:
        context.emplace<SerializedJoinContext>();
        break;
    case HashKeyType::int8_key:
        init_fixed_join_key<UInt8>(context, columns, options.keep_null);
        break;
    case HashKeyType::int16_key:
        init_fixed_join_key<UInt16>(context, columns, options.keep_null);
        break;
    case HashKeyType::int32_key:
        init_fixed_join_key<UInt32>(context, columns, options.keep_null);
        break;
    case HashKeyType::int64_key:
        init_fixed_join_key<UInt64>(context, columns, options.keep_null);
        break;
    case HashKeyType::int128_key:
        init_fixed_join_key<UInt128>(context, columns, options.keep_null);
        break;
    case HashKeyType::int256_key: {
        FixedKeyBuffer fixed;
        const auto* values = fixed.prepare(*columns.front(),
                                           options.keep_null ? columns.outer_nulls() : nullptr);
        if (!fixed.owner) {
            fixed.owner = values->get_ptr();
        }
        context.emplace<SingleFixedJoinContext<UInt256>>().bind_fixed(std::move(fixed));
        break;
    }
    case HashKeyType::string_key:
        init_string_join_key(context, columns, spec.single_type());
        break;
    case HashKeyType::fixed64:
        context.emplace<PackedJoinContext<UInt64>>(spec.packed_fields());
        break;
    case HashKeyType::fixed72:
        context.emplace<PackedJoinContext<UInt72>>(spec.packed_fields());
        break;
    case HashKeyType::fixed96:
        context.emplace<PackedJoinContext<UInt96>>(spec.packed_fields());
        break;
    case HashKeyType::fixed104:
        context.emplace<PackedJoinContext<UInt104>>(spec.packed_fields());
        break;
    case HashKeyType::fixed128:
        context.emplace<PackedJoinContext<UInt128>>(spec.packed_fields());
        break;
    case HashKeyType::fixed136:
        context.emplace<PackedJoinContext<UInt136>>(spec.packed_fields());
        break;
    case HashKeyType::fixed256:
        context.emplace<PackedJoinContext<UInt256>>(spec.packed_fields());
        break;
    default:
        throw Exception(ErrorCode::INTERNAL_ERROR, "Invalid hash join key type: {}", type);
    }
    return std::visit(
            [&]<typename Context>(Context& builder) -> JoinBuildResult {
                if constexpr (std::is_same_v<Context, std::monostate>) {
                    throw Exception(ErrorCode::INTERNAL_ERROR, "Uninitialized join hash table");
                } else {
                    return builder.build(columns, options);
                }
            },
            context);
}

size_t JoinDataVariants::table_bytes() const {
    return std::visit(
            []<typename Context>(const Context& ctx) -> size_t {
                if constexpr (std::is_same_v<Context, std::monostate>) {
                    return 0;
                } else {
                    return ctx.table().get_byte_size();
                }
            },
            context);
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
