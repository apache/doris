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
#include <span>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>

#include "common/status.h"
#include "exec/common/columns_hashing.h"
#include "exec/common/hash_table/hash_crc32_return32.h"
#include "exec/common/hash_table/hash_key_type.h"
#include "exec/common/hash_table/join_hash_table.h"
#include "exec/common/hash_table/key_layout.h"
#include "exec/common/hash_table/packed_string_join_key.h"
#include "exec/common/join_op_utils.h" // IWYU pragma: export (JoinOpVariants/AsofIndexGroup moved there)
#include "exec/common/key_input.h"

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
// A single null-safe key uses an external bucket. In a composite key each
// null-safe component carries its own flag on both sides of the join.
inline bool null_safe_join_key(const TEqJoinCondition& condition) {
    return condition.__isset.opcode && condition.opcode == TExprOpcode::EQ_FOR_NULL &&
           (condition.right.nodes.front().is_nullable || condition.left.nodes.front().is_nullable);
}

enum class JoinSide { Build, Probe };

struct JoinBuildOptions {
    TJoinOp::type op;
    int batch_size;
    bool has_null;
    bool keep_null;
};

// Only ASOF needs the per-row buckets after key preparation. The builder
// consumes them before publishing the table to any broadcast readers.
struct JoinBuildResult {
    size_t key_bytes;
    DorisVector<uint32_t> asof_buckets;
};

template <typename Layout>
struct HashedJoinKeys {
    using Key = typename Layout::Key;
    using Buffer = typename Layout::Buffer;
    [[no_unique_address]] Layout layout;
    HashedJoinKeys() = default;
    explicit HashedJoinKeys(PackedFields fields)
        requires std::constructible_from<Layout, PackedFields>
            : layout(std::move(fields)) {}

    const Key* prepare(JoinSide side, const KeyInput& columns, uint32_t rows,
                       const uint8_t* null_map, uint32_t bucket_size, Buffer& buffer,
                       uint32_t* buckets, const auto& table) const {
        const auto* keys = [&] {
            if constexpr (std::is_same_v<Buffer, FixedKeyBuffer>) {
                if (side == JoinSide::Build) {
                    return reinterpret_cast<const Key*>(buffer.owner->get_raw_data().data);
                }
                return layout.read(columns, rows, table.keep_null_key() ? null_map : nullptr,
                                   buffer);
            } else {
                return layout.read(columns, rows, null_map, buffer);
            }
        }();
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
    using Buffer = FixedKeyBuffer;
    DirectJoinKeys(Key max_key, Key min_key) : _max_key(max_key), _min_key(min_key) {}

    uint32_t direct_mapping_range() const { return static_cast<uint32_t>(_max_key - _min_key + 2); }

    const Key* prepare(JoinSide side, const KeyInput& key_columns, uint32_t num_rows,
                       const uint8_t* null_map, uint32_t bucket_size, Buffer& buffer,
                       uint32_t* buckets, const auto& table) const {
        const auto* keys = side == JoinSide::Build
                                   ? reinterpret_cast<const Key*>(buffer.owner->get_raw_data().data)
                                   : SingleFixedKeyLayout<Key> {}.read(
                                             key_columns, num_rows,
                                             table.keep_null_key() ? null_map : nullptr, buffer);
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

    const Key* prepare(JoinSide side, const KeyInput& key_columns, uint32_t rows,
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

template <typename Table, typename KeyPreparation>
struct JoinHashTableContext {
    using Key = typename Table::key_type;
    using Mapped = typename Table::mapped_type;
    using TableType = Table;
    static_assert(std::is_same_v<Key, typename KeyPreparation::Key>);
    using Buffer = typename KeyPreparation::Buffer;

    Table& table() & { return _build->table; }
    const Table& table() const& { return _build->table; }

    std::span<const Key> probe_keys() const& { return {_probe_keys, _candidates.size()}; }
    std::span<const uint32_t> candidates() const& { return _candidates; }

    // A broadcast probe inherits the build's exact layout and hash table.
    // Its probe buffers and bucket numbers start empty.
    struct ProbeFrom {
        const JoinHashTableContext& builder;
    };
    explicit JoinHashTableContext(ProbeFrom source) : _build(source.builder._build) {}

    JoinHashTableContext(const JoinHashTableContext&) = delete;
    JoinHashTableContext& operator=(const JoinHashTableContext&) = delete;
    template <typename... Args>
        requires std::constructible_from<KeyPreparation, Args...>
    explicit JoinHashTableContext(Args&&... args)
            : _build(std::make_shared<BuildState>(std::forward<Args>(args)...)) {}

    // Range selection already read this column. Transfer that exact representation.
    void bind_fixed(FixedKeyBuffer keys)
        requires std::same_as<Buffer, FixedKeyBuffer>
    {
        _build->keys = std::move(keys);
    }

    uint32_t direct_mapping_range() const {
        if constexpr (requires { _build->preparation.direct_mapping_range(); }) {
            return _build->preparation.direct_mapping_range();
        } else {
            return 0;
        }
    }

    JoinBuildResult build(const KeyInput& input, JoinBuildOptions options) & {
        auto rows = input.rows();
        auto size = JoinTableSize::for_build(rows, options.op, direct_mapping_range());
        table().prepare_build(size, options.batch_size, options.has_null);
        DorisVector<uint32_t> buckets(rows);
        if constexpr (std::is_same_v<Key, StringRef> &&
                      std::is_same_v<Buffer, KeyVectorBuffer<Key>>) {
            // Descriptors borrow bytes even if the build block prunes the column.
            _build->strings = input.front()->get_ptr();
        }
        auto* keys =
                _build->preparation.prepare(JoinSide::Build, input, rows, input.outer_nulls(),
                                            size.buckets, _build->keys, buckets.data(), table());
        if (size.asof) {
            table().init_asof_build(keys, options.keep_null);
            return {_build->keys.bytes(), std::move(buckets)};
        }
        table().build(keys, buckets.data(), rows, options.keep_null);
        return {_build->keys.bytes(), {}};
    }

    // Convert buckets to chain heads once, even when the batch spans several pulls.
    size_t begin_probe(const KeyInput& input) & {
        _candidates.resize(input.rows());
        _probe_keys = _build->preparation.prepare(JoinSide::Probe, input, input.rows(),
                                                  input.outer_nulls(), table().get_bucket_size(),
                                                  _probe, _candidates.data(), table());
        table().pre_build_idxs(_candidates);
        return _probe.bytes();
    }
    void begin_probe(const KeyInput&&) & = delete;

private:
    struct BuildState {
        template <typename... Args>
        explicit BuildState(Args&&... args) : preparation(std::forward<Args>(args)...) {}

        [[no_unique_address]] const KeyPreparation preparation;
        Buffer keys;
        ColumnPtr strings;
        Table table;
    };

    std::shared_ptr<BuildState> _build;
    Buffer _probe;
    const Key* _probe_keys = nullptr;
    DorisVector<uint32_t> _candidates;
};

template <typename K>
using ChainedJoinTable = JoinHashMap<K, HashCRC32Return32<K>, false>;

template <typename K>
using SingleFixedJoinContext =
        JoinHashTableContext<ChainedJoinTable<K>, HashedJoinKeys<SingleFixedKeyLayout<K>>>;

template <typename K>
using DirectJoinContext =
        JoinHashTableContext<JoinHashMap<K, HashCRC32Return32<K>, true>, DirectJoinKeys<K>>;

template <typename K>
using PackedJoinContext =
        JoinHashTableContext<ChainedJoinTable<K>, HashedJoinKeys<PackedKeyLayout<K>>>;

using SerializedJoinContext =
        JoinHashTableContext<ChainedJoinTable<StringRef>, HashedJoinKeys<SerializedKeyLayout>>;

using StringJoinContext =
        JoinHashTableContext<ChainedJoinTable<StringRef>, HashedJoinKeys<StringKeyLayout>>;

template <typename K>
using PackedStringJoinContext = JoinHashTableContext<ChainedJoinTable<K>, ShortStringJoinKeys<K>>;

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

    JoinBuildResult build(const KeyLayoutSpec& spec, const KeyInput& columns,
                          JoinBuildOptions options);
    size_t table_bytes() const;
    Status init_probe(const JoinDataVariants& builder);
};

} // namespace doris
