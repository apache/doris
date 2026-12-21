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

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <optional>
#include <variant>

#include "exec/common/hash_table/hash_crc32_return32.h"
#include "exec/common/hash_table/hash_key_type.h"
#include "exec/common/hash_table/hash_map_context.h"
#include "exec/common/hash_table/join_hash_table.h"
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
template <class T>
using PrimaryTypeHashTableContext = MethodOneNumber<T, JoinHashMap<T, HashCRC32Return32<T>, false>>;

template <class T>
using DirectPrimaryTypeHashTableContext =
        MethodOneNumberDirect<T, JoinHashMap<T, HashCRC32Return32<T>, true>>;

template <class Key>
using FixedKeyHashTableContext = MethodKeysFixed<JoinHashMap<Key, HashCRC32Return32<Key>, false>>;

using SerializedHashTableContext =
        MethodSerialized<JoinHashMap<StringRef, HashCRC32Return32<StringRef>, false>>;
using MethodOneString =
        MethodStringNoCache<JoinHashMap<StringRef, HashCRC32Return32<StringRef>, false>>;

template <typename F>
decltype(auto) with_join_string_column(const IColumn& column, F&& f) {
    const auto& nested = is_column_nullable(column)
                                 ? assert_cast<const ColumnNullable&>(column).get_nested_column()
                                 : column;
    if (nested.is_column_string64()) {
        return f(assert_cast<const ColumnString64&>(nested));
    }
    return f(assert_cast<const ColumnString&>(nested));
}

template <typename Key>
class PackedStringJoinContext : public PrimaryTypeHashTableContext<Key> {
    using Base = PrimaryTypeHashTableContext<Key>;
    using Table = typename Base::HashMapType;

public:
    explicit PackedStringJoinContext(size_t max_length) : _max_length(max_length) {}

    size_t serialized_keys_size(bool is_build) const override {
        return (is_build ? _build_keys.size() : _probe_keys.size()) * sizeof(Key);
    }

    size_t estimated_size(const ColumnRawPtrs& key_columns, uint32_t rows, bool is_join,
                          bool is_build, uint32_t bucket_size) override {
        return sizeof(Key) * rows +
               Base::estimated_size(key_columns, rows, is_join, is_build, bucket_size);
    }

    void init_serialized_keys(const ColumnRawPtrs& key_columns, uint32_t rows,
                              const uint8_t* null_map, bool is_join, bool is_build,
                              uint32_t bucket_size) override {
        DCHECK(is_join);
        auto& keys = is_build ? _build_keys : _probe_keys;
        keys.resize(rows);
        Base::keys = keys.data();
        Base::bucket_nums.resize(rows);

        with_join_string_column(*key_columns[0], [&](const auto& column) {
            const auto* offsets = column.get_offsets().data() - 1;
            const auto* chars = column.get_chars().data();
            auto prepare = [&]<bool Build>() {
                packed_string_join::prepare<Build>(offsets, chars, null_map, rows, bucket_size,
                                                   Table::no_match_bucket(bucket_size), _max_length,
                                                   keys.data(), Base::bucket_nums.data(),
                                                   HashCRC32Return32<Key> {});
            };
            if (is_build) {
                prepare.template operator()<true>();
            } else {
                prepare.template operator()<false>();
            }
        });
    }

private:
    size_t _max_length;
    DorisVector<Key> _build_keys;
    DorisVector<Key> _probe_keys;
};

using HashTableVariants = std::variant<
        std::monostate, SerializedHashTableContext, PrimaryTypeHashTableContext<UInt8>,
        PrimaryTypeHashTableContext<UInt16>, PrimaryTypeHashTableContext<UInt32>,
        PrimaryTypeHashTableContext<UInt64>, PrimaryTypeHashTableContext<UInt128>,
        PrimaryTypeHashTableContext<UInt256>, DirectPrimaryTypeHashTableContext<UInt8>,
        DirectPrimaryTypeHashTableContext<UInt16>, DirectPrimaryTypeHashTableContext<UInt32>,
        DirectPrimaryTypeHashTableContext<UInt64>, DirectPrimaryTypeHashTableContext<UInt128>,
        FixedKeyHashTableContext<UInt64>, FixedKeyHashTableContext<UInt72>,
        FixedKeyHashTableContext<UInt96>, FixedKeyHashTableContext<UInt104>,
        FixedKeyHashTableContext<UInt128>, FixedKeyHashTableContext<UInt136>,
        FixedKeyHashTableContext<UInt256>, MethodOneString, PackedStringJoinContext<UInt32>,
        PackedStringJoinContext<UInt64>, PackedStringJoinContext<UInt128>>;

struct JoinDataVariants {
    HashTableVariants method_variant;

    void init(const std::vector<DataTypePtr>& data_types, HashKeyType type) {
        switch (type) {
        case HashKeyType::serialized:
            method_variant.emplace<SerializedHashTableContext>();
            break;
        case HashKeyType::int8_key:
            method_variant.emplace<PrimaryTypeHashTableContext<UInt8>>();
            break;
        case HashKeyType::int16_key:
            method_variant.emplace<PrimaryTypeHashTableContext<UInt16>>();
            break;
        case HashKeyType::int32_key:
            method_variant.emplace<PrimaryTypeHashTableContext<UInt32>>();
            break;
        case HashKeyType::int64_key:
            method_variant.emplace<PrimaryTypeHashTableContext<UInt64>>();
            break;
        case HashKeyType::int128_key:
            method_variant.emplace<PrimaryTypeHashTableContext<UInt128>>();
            break;
        case HashKeyType::int256_key:
            method_variant.emplace<PrimaryTypeHashTableContext<UInt256>>();
            break;
        case HashKeyType::string_key:
            method_variant.emplace<MethodOneString>();
            break;
        case HashKeyType::fixed64:
            method_variant.emplace<FixedKeyHashTableContext<UInt64>>(get_key_sizes(data_types));
            break;
        case HashKeyType::fixed72:
            method_variant.emplace<FixedKeyHashTableContext<UInt72>>(get_key_sizes(data_types));
            break;
        case HashKeyType::fixed96:
            method_variant.emplace<FixedKeyHashTableContext<UInt96>>(get_key_sizes(data_types));
            break;
        case HashKeyType::fixed104:
            method_variant.emplace<FixedKeyHashTableContext<UInt104>>(get_key_sizes(data_types));
            break;
        case HashKeyType::fixed128:
            method_variant.emplace<FixedKeyHashTableContext<UInt128>>(get_key_sizes(data_types));
            break;
        case HashKeyType::fixed136:
            method_variant.emplace<FixedKeyHashTableContext<UInt136>>(get_key_sizes(data_types));
            break;
        case HashKeyType::fixed256:
            method_variant.emplace<FixedKeyHashTableContext<UInt256>>(get_key_sizes(data_types));
            break;
        default:
            throw Exception(ErrorCode::INTERNAL_ERROR,
                            "JoinDataVariants meet invalid key type, type={}", type);
        }
    }
};

// Maximum inclusive key range for direct mapping of keys wider than UInt16.
inline constexpr size_t MAX_DIRECT_MAPPING_RANGE = (1U << 23) - 1;

template <typename FieldType>
struct PrimaryKeyBounds {
    FieldType min_key = std::numeric_limits<FieldType>::max();
    FieldType max_key = std::numeric_limits<FieldType>::min();
    // Exclusive upper bound of rows already reflected in [min_key, max_key].
    // 0 means uninitialized so the first call starts from `first_row` (1 for a
    // build block with a mock row, 0 for a recovered spill block); later calls
    // extend only [scanned_rows, num_rows).
    size_t scanned_rows = 0;
    // Number of non-NULL keys observed in [first_row, scanned_rows).
    size_t non_null_rows = 0;

    bool empty() const { return max_key < min_key; }

    // Distinct unsigned key span in [min_key, max_key], capped before adding 1
    // because a 64-bit/128-bit column can span all of uint64_t/UInt128.
    // Returns 0 when no non-NULL keys were observed.
    size_t capped_range() const {
        if (empty()) {
            return 0;
        }
        const FieldType span = max_key - min_key;
        if constexpr (sizeof(FieldType) <= sizeof(uint32_t)) {
            return static_cast<size_t>(span) + 1;
        } else {
            constexpr FieldType max_span =
                    static_cast<FieldType>(std::numeric_limits<uint32_t>::max());
            return static_cast<size_t>(span < max_span ? span : max_span) + 1;
        }
    }

    bool allow_direct_mapping() const {
        if (empty()) {
            return false;
        }
        if constexpr (sizeof(FieldType) <= sizeof(UInt16)) {
            return true;
        } else {
            return max_key - min_key < static_cast<FieldType>(MAX_DIRECT_MAPPING_RANGE);
        }
    }
};

using PrimaryKeyBoundsVariant =
        std::variant<std::monostate, PrimaryKeyBounds<UInt8>, PrimaryKeyBounds<UInt16>,
                     PrimaryKeyBounds<UInt32>, PrimaryKeyBounds<UInt64>, PrimaryKeyBounds<UInt128>>;

inline void reset_primary_key_bounds_cursor(PrimaryKeyBoundsVariant& bounds) {
    std::visit(
            [](auto& b) {
                if constexpr (!std::is_same_v<std::decay_t<decltype(b)>, std::monostate>) {
                    b.scanned_rows = 0;
                }
            },
            bounds);
}

inline void shift_primary_key_bounds_for_mock_row(PrimaryKeyBoundsVariant& bounds,
                                                  size_t expected_rows) {
    std::visit(
            [expected_rows](auto& b) {
                if constexpr (!std::is_same_v<std::decay_t<decltype(b)>, std::monostate>) {
                    DORIS_CHECK(b.scanned_rows == expected_rows);
                    ++b.scanned_rows;
                }
            },
            bounds);
}

// Scan unsigned primary join keys in [start, num_rows) and widen `bounds`.
// Reused across ASOF EOS reservation (which scans the accumulated prefix, e.g.
// rows [1, N)) and direct-mapping selection (which extends only the appended
// final batch [N, N + K)) so both paths agree on unsigned keys, NULLs and row 0.
template <typename FieldType>
void update_primary_key_bounds(const IColumn& column, size_t first_row, const uint8_t* null_map,
                               PrimaryKeyBounds<FieldType>& bounds) {
    const size_t num_rows = column.size();
    const size_t start = bounds.scanned_rows == 0 ? first_row : bounds.scanned_rows;
    DORIS_CHECK(start <= num_rows);
    if (start == num_rows) {
        bounds.scanned_rows = num_rows;
        return;
    }

    if (const auto* const_col = check_and_get_column<ColumnConst>(&column)) {
        // A recovered spill block can hold an unmaterialized constant slot before
        // _do_evaluate() expands it; all rows share element 0 (or are NULL).
        DORIS_CHECK(null_map == nullptr);
        if (!const_col->is_null_at(0)) {
            const IColumn* nested = &const_col->get_data_column();
            if (const auto* nullable = check_and_get_column<ColumnNullable>(nested)) {
                nested = &nullable->get_nested_column();
            }
            const auto elem = nested->get_data_at(0);
            DORIS_CHECK(elem.size == sizeof(FieldType));
            FieldType value {};
            std::memcpy(&value, elem.data, sizeof(FieldType));
            bounds.min_key = std::min(bounds.min_key, value);
            bounds.max_key = std::max(bounds.max_key, value);
            bounds.non_null_rows += num_rows - start;
        }
        bounds.scanned_rows = num_rows;
        return;
    }

    const IColumn* nested = &column;
    if (const auto* nullable = check_and_get_column<ColumnNullable>(nested)) {
        nested = &nullable->get_nested_column();
        if (null_map == nullptr) {
            null_map = nullable->get_null_map_data().data();
        }
    }

    const auto raw = nested->get_raw_data();
    // ColumnVector::get_raw_data() and ColumnDecimal::get_raw_data() store
    // element count (not bytes) in StringRef::size; get_data_at(0) checks byte width.
    DORIS_CHECK(raw.size == num_rows);
    DORIS_CHECK(nested->get_data_at(0).size == sizeof(FieldType));
    const auto* input_keys = reinterpret_cast<const FieldType*>(raw.data);
    FieldType min_key = bounds.min_key;
    FieldType max_key = bounds.max_key;
    size_t non_null = 0;
    if (null_map != nullptr) {
        for (size_t i = start; i < num_rows; ++i) {
            if (null_map[i]) {
                continue;
            }
            ++non_null;
            min_key = std::min(min_key, input_keys[i]);
            max_key = std::max(max_key, input_keys[i]);
        }
    } else {
        for (size_t i = start; i < num_rows; ++i) {
            min_key = std::min(min_key, input_keys[i]);
            max_key = std::max(max_key, input_keys[i]);
        }
        non_null = num_rows - start;
    }
    bounds.min_key = min_key;
    bounds.max_key = max_key;
    bounds.non_null_rows += non_null;
    bounds.scanned_rows = num_rows;
}

struct PrimaryKeyRangeStats {
    size_t range = 0;
    size_t non_null_rows = 0;
    bool allow_direct_mapping = false;
};

// Both the observed-key scan and the upper bound for unseen keys must
// exclude types dispatched to serialized or string hash methods.
inline size_t primary_key_width(const DataTypePtr& data_type) {
    auto t = remove_nullable(data_type);
    if (is_complex_type(t->get_primitive_type()) || t->get_primitive_type() == TYPE_VARIANT ||
        !t->have_maximum_size_of_value()) {
        return 0;
    }
    return t->get_size_of_value_in_memory();
}

// Dispatch a single build key type matching get_hash_key_type() for direct-mapping
// candidates (1/2/4/8/16-byte fixed-width keys). Returns std::nullopt otherwise.
inline std::optional<PrimaryKeyRangeStats> update_primary_key_bounds_for_type(
        const DataTypePtr& data_type, const IColumn& column, size_t first_row,
        PrimaryKeyBoundsVariant& cached_bounds) {
    auto scan = [&]<typename FieldType>() -> PrimaryKeyRangeStats {
        auto* bounds = std::get_if<PrimaryKeyBounds<FieldType>>(&cached_bounds);
        if (bounds == nullptr) {
            bounds = &cached_bounds.emplace<PrimaryKeyBounds<FieldType>>();
        }
        update_primary_key_bounds(column, first_row, nullptr, *bounds);
        return {bounds->capped_range(), bounds->non_null_rows, bounds->allow_direct_mapping()};
    };
    switch (primary_key_width(data_type)) {
    case sizeof(UInt8):
        return scan.template operator()<UInt8>();
    case sizeof(UInt16):
        return scan.template operator()<UInt16>();
    case sizeof(UInt32):
        return scan.template operator()<UInt32>();
    case sizeof(UInt64):
        return scan.template operator()<UInt64>();
    case sizeof(UInt128):
        return scan.template operator()<UInt128>();
    default:
        return std::nullopt;
    }
}

template <typename Method>
void primary_to_direct_mapping(Method* context, const ColumnRawPtrs& key_columns,
                               const std::vector<std::shared_ptr<JoinDataVariants>>& variant_ptrs,
                               const uint8_t* null_map = nullptr,
                               PrimaryKeyBoundsVariant* cached_bounds = nullptr) {
    using FieldType = typename Method::Base::Key;
    PrimaryKeyBounds<FieldType> local_bounds;
    auto* bounds = &local_bounds;
    if (cached_bounds != nullptr) {
        if (auto* existing = std::get_if<PrimaryKeyBounds<FieldType>>(cached_bounds)) {
            bounds = existing;
        } else {
            bounds = &cached_bounds->emplace<PrimaryKeyBounds<FieldType>>();
        }
    }
    // Skip first mocked row.
    update_primary_key_bounds(*key_columns[0], 1, null_map, *bounds);

    if (bounds->allow_direct_mapping()) {
        for (const auto& variant_ptr : variant_ptrs) {
            variant_ptr->method_variant.emplace<DirectPrimaryTypeHashTableContext<FieldType>>(
                    bounds->max_key, bounds->min_key);
        }
    }
}

template <typename Method>
void try_convert_to_direct_mapping(
        Method* method, const ColumnRawPtrs& key_columns,
        const std::vector<std::shared_ptr<JoinDataVariants>>& variant_ptrs,
        const uint8_t* null_map = nullptr, PrimaryKeyBoundsVariant* cached_bounds = nullptr) {}

inline void try_convert_to_direct_mapping(
        PrimaryTypeHashTableContext<UInt8>* context, const ColumnRawPtrs& key_columns,
        const std::vector<std::shared_ptr<JoinDataVariants>>& variant_ptrs,
        const uint8_t* null_map = nullptr, PrimaryKeyBoundsVariant* cached_bounds = nullptr) {
    primary_to_direct_mapping(context, key_columns, variant_ptrs, null_map, cached_bounds);
}

inline void try_convert_to_direct_mapping(
        PrimaryTypeHashTableContext<UInt16>* context, const ColumnRawPtrs& key_columns,
        const std::vector<std::shared_ptr<JoinDataVariants>>& variant_ptrs,
        const uint8_t* null_map = nullptr, PrimaryKeyBoundsVariant* cached_bounds = nullptr) {
    primary_to_direct_mapping(context, key_columns, variant_ptrs, null_map, cached_bounds);
}

inline void try_convert_to_direct_mapping(
        PrimaryTypeHashTableContext<UInt32>* context, const ColumnRawPtrs& key_columns,
        const std::vector<std::shared_ptr<JoinDataVariants>>& variant_ptrs,
        const uint8_t* null_map = nullptr, PrimaryKeyBoundsVariant* cached_bounds = nullptr) {
    primary_to_direct_mapping(context, key_columns, variant_ptrs, null_map, cached_bounds);
}

inline void try_convert_to_direct_mapping(
        PrimaryTypeHashTableContext<UInt64>* context, const ColumnRawPtrs& key_columns,
        const std::vector<std::shared_ptr<JoinDataVariants>>& variant_ptrs,
        const uint8_t* null_map = nullptr, PrimaryKeyBoundsVariant* cached_bounds = nullptr) {
    primary_to_direct_mapping(context, key_columns, variant_ptrs, null_map, cached_bounds);
}

inline void try_convert_to_direct_mapping(
        PrimaryTypeHashTableContext<UInt128>* context, const ColumnRawPtrs& key_columns,
        const std::vector<std::shared_ptr<JoinDataVariants>>& variant_ptrs,
        const uint8_t* null_map = nullptr, PrimaryKeyBoundsVariant* cached_bounds = nullptr) {
    primary_to_direct_mapping(context, key_columns, variant_ptrs, null_map, cached_bounds);
}

} // namespace doris
