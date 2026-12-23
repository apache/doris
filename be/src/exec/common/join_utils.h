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

#include <concepts>
#include <memory>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>

#include "common/status.h"
#include "exec/common/columns_hashing.h"
#include "exec/common/equality_key_columns.h"
#include "exec/common/hash_table/hash_crc32_return32.h"
#include "exec/common/hash_table/hash_key_type.h"
#include "exec/common/hash_table/join_hash_table.h"
#include "exec/common/hash_table/key_layout.h"
#include "exec/common/hash_table/packed_string_join_key.h"
#include "exec/common/join_op_utils.h" // IWYU pragma: export (JoinOpVariants/AsofIndexGroup moved there)

namespace doris {

template <typename ColumnType>
struct AsofColumnIntType {
    using type = typename ColumnType::value_type::underlying_value;
};

template <>
struct AsofColumnIntType<ColumnTimeStampNs> {
    using type = int64_t;
};

// Devirtualize compare_at for ASOF JOIN supported column types.
// ASOF JOIN only supports DateV2, DateTimeV2, TimestampNs, and TimestampTZ.
// Dispatches to the concrete ColumnVector<T> once so that all compare_at
// calls inside `func` are direct (non-virtual) calls.
// `func` receives a single argument: a const pointer to the concrete column
// (or const IColumn* as fallback for unexpected types).
template <typename Func>
decltype(auto) asof_column_dispatch(const IColumn* col, Func&& func) {
    if (const auto* c_dv2 = check_and_get_column<ColumnDateV2>(col)) {
        return std::forward<Func>(func)(c_dv2);
    } else if (const auto* c_dtv2 = check_and_get_column<ColumnDateTimeV2>(col)) {
        return std::forward<Func>(func)(c_dtv2);
    } else if (const auto* c_tsns = check_and_get_column<ColumnTimeStampNs>(col)) {
        return std::forward<Func>(func)(c_tsns);
    } else if (const auto* c_tstz = check_and_get_column<ColumnTimeStampTz>(col)) {
        return std::forward<Func>(func)(c_tstz);
    } else {
        return std::forward<Func>(func)(col);
    }
}
enum class JoinSide { Build, Probe };

template <typename Layout>
struct HashedJoinKeys {
    using Key = typename Layout::Key;
    using Buffer = typename Layout::Buffer;
    [[no_unique_address]] Layout layout;
    HashedJoinKeys() = default;
    explicit HashedJoinKeys(Sizes sizes)
        requires std::constructible_from<Layout, Sizes>
            : layout(std::move(sizes)) {}

    const Key* prepare(JoinSide, const EqualityKeyColumns& columns, uint32_t rows,
                       const uint8_t* null_map, uint32_t bucket_size, Buffer& buffer,
                       uint32_t* buckets, const auto& table) const {
        const auto* keys = layout.read(columns, rows, null_map, buffer);
        for (uint32_t i = 0; i < rows; ++i) {
            buckets[i] =
                    null_map && null_map[i] ? bucket_size : table.hash(keys[i]) & (bucket_size - 1);
        }
        return keys;
    }
};

template <typename K>
struct DirectJoinKeys {
    using Key = K;
    using Buffer = BorrowedKeyBuffer;
    DirectJoinKeys(Key max_key, Key min_key) : _max_key(max_key), _min_key(min_key) {}

    uint32_t direct_mapping_range() const { return static_cast<uint32_t>(_max_key - _min_key + 2); }

    const Key* prepare(JoinSide side, const EqualityKeyColumns& key_columns, uint32_t num_rows,
                       const uint8_t* null_map, uint32_t bucket_size, Buffer& buffer,
                       uint32_t* buckets, const auto&) const {
        const auto* keys =
                SingleFixedKeyLayout<Key> {}.read(key_columns, num_rows, null_map, buffer);
        CHECK_EQ(bucket_size, direct_mapping_range());
        // Build row zero is the join sentinel. Probe keys outside the
        // observed build range go to the no-match bucket (zero).
        const bool build = side == JoinSide::Build;
        for (uint32_t i = build ? 1 : 0; i < num_rows; ++i) {
            if (null_map && null_map[i]) {
                buckets[i] = bucket_size;
            } else if (!build && (keys[i] < _min_key || keys[i] > _max_key)) {
                buckets[i] = 0;
            } else {
                buckets[i] = static_cast<uint32_t>(keys[i] - _min_key + 1);
            }
        }

        return keys;
    }

private:
    Key _max_key;
    Key _min_key;
};

template <typename K>
struct ShortStringJoinKeys {
    using Key = K;
    using Buffer = KeyVectorBuffer<Key>;
    explicit ShortStringJoinKeys(size_t max_length) : _max_length(max_length) {}

    const Key* prepare(JoinSide side, const EqualityKeyColumns& key_columns, uint32_t rows,
                       const uint8_t* null_map, uint32_t bucket_size, Buffer& buffer,
                       uint32_t* buckets, const auto& table) const {
        auto& keys = buffer.keys;
        keys.resize(rows);
        with_string_key_column(*key_columns[0], [&](const auto& column) {
            const auto* offsets = column.get_offsets().data() - 1;
            const auto* chars = column.get_chars().data();
            auto pack = [&]<bool Build>() {
                packed_string_join::prepare<Build>(offsets, chars, null_map, rows, bucket_size,
                                                   table.no_match_bucket(bucket_size), _max_length,
                                                   keys.data(), buckets, HashCRC32Return32<Key> {});
            };
            if (side == JoinSide::Build) {
                pack.template operator()<true>();
            } else {
                pack.template operator()<false>();
            }
        });

        return keys.data();
    }

private:
    size_t _max_length;
};

template <typename Table, typename Preparation>
struct JoinTableContext {
    using Key = typename Table::key_type;
    using Mapped = typename Table::mapped_type;
    using TableType = Table;
    static_assert(std::is_same_v<Key, typename Preparation::Key>);
    using Buffer = typename Preparation::Buffer;

    Table& table() & { return _build->table; }
    const Table& table() const& { return _build->table; }

    const Key* join_keys = nullptr;
    DorisVector<uint32_t> bucket_nums;

    // A broadcast probe inherits the build's exact layout and hash table.
    // Its probe buffers and bucket numbers start empty.
    struct ProbeFrom {
        const JoinTableContext& builder;
    };
    explicit JoinTableContext(ProbeFrom source) : _build(source.builder._build) {}

    JoinTableContext(const JoinTableContext&) = delete;
    JoinTableContext& operator=(const JoinTableContext&) = delete;
    template <typename... Args>
        requires std::constructible_from<Preparation, Args...>
    explicit JoinTableContext(Args&&... args)
            : _build(std::make_shared<BuildState>(std::forward<Args>(args)...)) {}

    size_t estimated_build_size(const ColumnRawPtrs& columns, uint32_t rows) const {
        return rows * sizeof(uint32_t) + Buffer::estimate(columns, rows);
    }

    uint32_t direct_mapping_range() const {
        if constexpr (requires { _build->preparation.direct_mapping_range(); }) {
            return _build->preparation.direct_mapping_range();
        } else {
            return 0;
        }
    }

    // Return peak key memory including temporary copies consumed by packed layouts.
    size_t prepare_join_keys(JoinSide side, const EqualityKeyColumns& columns, uint32_t rows,
                             const uint8_t* null_map, uint32_t bucket_size) & {
        bucket_nums.resize(rows);
        auto& storage = side == JoinSide::Build ? _build->keys : _probe;
        if constexpr (std::is_same_v<Buffer, BorrowedKeyBuffer>) {
            // The build survives every probe, including probes sharing the broadcast table.
            // Do not pin an unmodified input here: probe output can take ownership of it.
            storage.owner = columns.owned_single_key();
        }
        join_keys = _build->preparation.prepare(side, columns, rows, null_map, bucket_size, storage,
                                                bucket_nums.data(), table());
        return storage.bytes() + columns.copied_bytes();
    }

    void prepare_join_keys(JoinSide, const EqualityKeyColumns&&, uint32_t, const uint8_t*,
                           uint32_t) & = delete;

private:
    struct BuildState {
        template <typename... Args>
        explicit BuildState(Args&&... args) : preparation(std::forward<Args>(args)...) {}

        [[no_unique_address]] const Preparation preparation;
        [[no_unique_address]] Buffer keys;
        Table table;
    };

    std::shared_ptr<BuildState> _build;
    [[no_unique_address]] Buffer _probe;
};

template <typename K>
using ChainedJoinTable = JoinHashMap<K, HashCRC32Return32<K>, false>;

template <typename K>
using SingleFixedJoinContext =
        JoinTableContext<ChainedJoinTable<K>, HashedJoinKeys<SingleFixedKeyLayout<K>>>;

template <typename K>
using DirectJoinContext =
        JoinTableContext<JoinHashMap<K, HashCRC32Return32<K>, true>, DirectJoinKeys<K>>;

template <typename K>
using PackedJoinContext = JoinTableContext<ChainedJoinTable<K>, HashedJoinKeys<PackedKeyLayout<K>>>;

using SerializedJoinContext =
        JoinTableContext<ChainedJoinTable<StringRef>, HashedJoinKeys<SerializedKeyLayout>>;

using StringJoinContext =
        JoinTableContext<ChainedJoinTable<StringRef>, HashedJoinKeys<StringKeyLayout>>;

template <typename K>
using PackedStringJoinContext = JoinTableContext<ChainedJoinTable<K>, ShortStringJoinKeys<K>>;

using JoinContextVariant = std::variant<
        std::monostate, SerializedJoinContext, SingleFixedJoinContext<UInt8>,
        SingleFixedJoinContext<UInt16>, SingleFixedJoinContext<UInt32>,
        SingleFixedJoinContext<UInt64>, SingleFixedJoinContext<UInt128>,
        SingleFixedJoinContext<UInt256>, DirectJoinContext<UInt8>, DirectJoinContext<UInt16>,
        DirectJoinContext<UInt32>, DirectJoinContext<UInt64>, DirectJoinContext<UInt128>,
        PackedJoinContext<UInt64>, PackedJoinContext<UInt72>, PackedJoinContext<UInt96>,
        PackedJoinContext<UInt104>, PackedJoinContext<UInt128>, PackedJoinContext<UInt136>,
        PackedJoinContext<UInt256>, StringJoinContext, PackedStringJoinContext<UInt32>,
        PackedStringJoinContext<UInt64>, PackedStringJoinContext<UInt128>>;

struct JoinDataVariants {
    JoinContextVariant context;

    void init(const std::vector<DataTypePtr>& data_types, HashKeyType type,
              const EqualityKeyColumns& columns, const uint8_t* nulls);
    Status init_probe(const JoinDataVariants& builder);
};

} // namespace doris
