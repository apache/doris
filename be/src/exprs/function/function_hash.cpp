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
// This file is copied from
// https://github.com/ClickHouse/ClickHouse/blob/master/src/Functions/FunctionHash.cpp
// and modified by Doris

#include "exprs/function/function_hash.h"

#include <xxhash.h>

#include <bit>
#include <cstdint>

#include "common/compare.h"
#include "common/status.h"
#include "core/assert_cast.h"
#include "core/column/column.h"
#include "core/column/column_const.h"
#include "core/column/column_decimal.h"
#include "core/column/column_nullable.h"
#include "core/column/column_string.h"
#include "core/column/column_varbinary.h"
#include "core/column/column_vector.h"
#include "core/custom_allocator.h"
#include "core/data_type/data_type.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_string.h"
#include "core/field.h"
#include "core/value/large_int_value.h"
#include "exec/common/template_helpers.hpp"
#include "exprs/function/function_helpers.h"
#include "exprs/function/function_variadic_arguments.h"
#include "exprs/function/simple_function_factory.h"
#include "util/hash/murmur_hash3.h"
#include "util/hash_util.hpp"

namespace doris {
constexpr uint64_t emtpy_value = 0xe28dbde7fe22e41c;

namespace {

__int128_t pack_murmur_hash3_128(uint64_t h1, uint64_t h2) {
    static_assert(sizeof(__int128_t) == sizeof(uint64_t) * 2);
    // Store the two MurmurHash3 x64 128-bit lanes in a single LARGEINT value. Keep h1 in the
    // low 64 bits and h2 in the high 64 bits to match murmur_hash3_x64_128's out[0]/out[1].
    const auto value =
            (static_cast<unsigned __int128>(h2) << 64) | static_cast<unsigned __int128>(h1);
    return static_cast<__int128_t>(value);
}

void unpack_murmur_hash3_128(__int128_t value, uint64_t& h1, uint64_t& h2) {
    static_assert(sizeof(__int128_t) == sizeof(uint64_t) * 2);
    const auto unsigned_value = static_cast<unsigned __int128>(value);
    h1 = static_cast<uint64_t>(unsigned_value);
    h2 = static_cast<uint64_t>(unsigned_value >> 64);
}

void init_murmur_hash3_128(__int128_t& value, const void* data, size_t size) {
    uint64_t hash[2] = {0, 0};
    murmur_hash3_x64_128(data, size, 0, hash);
    value = pack_murmur_hash3_128(hash[0], hash[1]);
}

void update_murmur_hash3_128(__int128_t& value, const void* data, size_t size) {
    uint64_t h1 = 0;
    uint64_t h2 = 0;
    unpack_murmur_hash3_128(value, h1, h2);
    murmur_hash3_x64_process(data, size, h1, h2);
    value = pack_murmur_hash3_128(h1, h2);
}

template <bool first, typename StateContainer>
Status execute_murmur_hash3_128_column(const IColumn* column, size_t input_rows_count,
                                       StateContainer& state, const char* function_name) {
    if (const auto* col_from = check_and_get_column<ColumnString>(column)) {
        const typename ColumnString::Chars& data = col_from->get_chars();
        const typename ColumnString::Offsets& offsets = col_from->get_offsets();
        size_t size = offsets.size();
        ColumnString::Offset current_offset = 0;
        for (size_t i = 0; i < size; ++i) {
            if constexpr (first) {
                init_murmur_hash3_128(state[i],
                                      reinterpret_cast<const char*>(&data[current_offset]),
                                      offsets[i] - current_offset);
            } else {
                update_murmur_hash3_128(state[i],
                                        reinterpret_cast<const char*>(&data[current_offset]),
                                        offsets[i] - current_offset);
            }
            current_offset = offsets[i];
        }
    } else if (const ColumnConst* col_from_const =
                       check_and_get_column_const_string_or_fixedstring(column)) {
        auto value = col_from_const->get_value<TYPE_STRING>();
        for (size_t i = 0; i < input_rows_count; ++i) {
            if constexpr (first) {
                init_murmur_hash3_128(state[i], value.data(), value.size());
            } else {
                update_murmur_hash3_128(state[i], value.data(), value.size());
            }
        }
    } else {
        DCHECK(false);
        return Status::NotSupported("Illegal column {} of argument of function {}",
                                    column->get_name(), function_name);
    }
    return Status::OK();
}

constexpr uint64_t HASH_128_INIT_H1 = 0x9e3779b97f4a7c15ULL;
constexpr uint64_t HASH_128_INIT_H2 = 0xbf58476d1ce4e5b9ULL;
constexpr uint64_t HASH_128_FINAL_TAG = 0x6a09e667f3bcc908ULL;

// Distinct domain tags per logical type family (hex digits of pi) so cross-type zero/default
// values never collide, while same-family width widening (TINYINT..LARGEINT, Decimal32..128/V2,
// CHAR/VARCHAR/STRING/VARBINARY) preserves identical hashes.
constexpr uint64_t HASH_128_TAG_BOOLEAN = 0x243f6a8885a308d3ULL;
constexpr uint64_t HASH_128_TAG_SIGNED_INT = 0x13198a2e03707344ULL;
constexpr uint64_t HASH_128_TAG_FLOAT = 0xa4093822299f31d0ULL;
constexpr uint64_t HASH_128_TAG_DOUBLE = 0x082efa98ec4e6c89ULL;
constexpr uint64_t HASH_128_TAG_TIMEV2 = 0x452821e638d01377ULL;
constexpr uint64_t HASH_128_TAG_DATEV2 = 0xbe5466cf34e90c6cULL;
constexpr uint64_t HASH_128_TAG_DATETIMEV2 = 0xc0ac29b7c97c50ddULL;
constexpr uint64_t HASH_128_TAG_TIMESTAMPTZ = 0x3f84d5b5b5470917ULL;
constexpr uint64_t HASH_128_TAG_TIMESTAMP_NS = 0x9216d5d98979fb1bULL;
constexpr uint64_t HASH_128_TAG_DECIMAL = 0xd1310ba698dfb5acULL;
constexpr uint64_t HASH_128_TAG_DECIMAL256 = 0x2ffd72dbd01adfb7ULL;
constexpr uint64_t HASH_128_TAG_IPV4 = 0xb8e1afed6a267e96ULL;
constexpr uint64_t HASH_128_TAG_IPV6 = 0xba7c9045f12c7f99ULL;
constexpr uint64_t HASH_128_TAG_UUID = 0x24a19947b3916cf7ULL;
constexpr uint64_t HASH_128_TAG_BYTES = 0x0801f2e2858efc16ULL;

struct Hash128State {
    uint64_t h1 = HASH_128_INIT_H1;
    uint64_t h2 = HASH_128_INIT_H2;
};

inline uint64_t hash_128_rotl64(uint64_t x, int r) {
    return (x << r) | (x >> (64 - r));
}

inline uint64_t hash_128_fmix64(uint64_t k) {
    k ^= k >> 33;
    k *= 0xff51afd7ed558ccdULL;
    k ^= k >> 33;
    k *= 0xc4ceb9fe1a85ec53ULL;
    k ^= k >> 33;
    return k;
}

inline void hash_128_absorb(Hash128State& state, uint64_t k1, uint64_t k2) {
    constexpr uint64_t C1 = 0x87c37b91114253d5ULL;
    constexpr uint64_t C2 = 0x4cf5ad432745937fULL;

    k1 *= C1;
    k1 = hash_128_rotl64(k1, 31);
    k1 *= C2;
    state.h1 ^= k1;
    state.h1 = hash_128_rotl64(state.h1, 27);
    state.h1 += state.h2;
    state.h1 = state.h1 * 5 + 0x52dce729ULL;

    k2 *= C2;
    k2 = hash_128_rotl64(k2, 33);
    k2 *= C1;
    state.h2 ^= k2;
    state.h2 = hash_128_rotl64(state.h2, 31);
    state.h2 += state.h1;
    state.h2 = state.h2 * 5 + 0x38495ab5ULL;
}

inline __int128_t hash_128_finalize(Hash128State state) {
    state.h1 += state.h2;
    state.h2 += state.h1;
    state.h1 = hash_128_fmix64(state.h1);
    state.h2 = hash_128_fmix64(state.h2);
    state.h1 += state.h2;
    state.h2 += state.h1;
    return pack_murmur_hash3_128(state.h1, state.h2);
}

inline std::pair<uint64_t, uint64_t> split_int128(__int128_t value) {
    const auto u = static_cast<unsigned __int128>(value);
    return {static_cast<uint64_t>(u), static_cast<uint64_t>(u >> 64)};
}

inline std::pair<uint64_t, uint64_t> split_uint128(unsigned __int128 value) {
    return {static_cast<uint64_t>(value), static_cast<uint64_t>(value >> 64)};
}

struct Hash128ColumnContext {
    DorisVector<Hash128State>& states;
    DorisVector<uint64_t>& null_words;
    size_t num_null_words;
    size_t col_idx;
    size_t input_rows_count;
    bool is_const;
    const uint8_t* null_map;
};

template <typename ExtractBlockFn>
void apply_hash_128_single_block(const Hash128ColumnContext& ctx, uint64_t domain_tag,
                                 ExtractBlockFn&& extract_block) {
    const auto col_idx = static_cast<uint64_t>(ctx.col_idx);
    if (ctx.is_const) {
        const auto [k1, k2] = extract_block(0);
        for (size_t i = 0; i < ctx.input_rows_count; ++i) {
            hash_128_absorb(ctx.states[i], domain_tag, col_idx);
            hash_128_absorb(ctx.states[i], k1, k2);
        }
        return;
    }

    if (ctx.null_map == nullptr) {
        for (size_t i = 0; i < ctx.input_rows_count; ++i) {
            const auto [k1, k2] = extract_block(i);
            hash_128_absorb(ctx.states[i], domain_tag, col_idx);
            hash_128_absorb(ctx.states[i], k1, k2);
        }
        return;
    }

    const size_t word_idx = ctx.col_idx >> 6;
    const uint64_t bit = uint64_t(1) << (ctx.col_idx & 63);
    for (size_t i = 0; i < ctx.input_rows_count; ++i) {
        if (ctx.null_map[i]) {
            ctx.null_words[i * ctx.num_null_words + word_idx] |= bit;
        } else {
            const auto [k1, k2] = extract_block(i);
            hash_128_absorb(ctx.states[i], domain_tag, col_idx);
            hash_128_absorb(ctx.states[i], k1, k2);
        }
    }
}

template <PrimitiveType PType>
Status apply_hash_128_signed_int(const IColumn* column, const Hash128ColumnContext& ctx) {
    const auto& data = assert_cast<const ColumnVector<PType>&>(*column).get_data();
    apply_hash_128_single_block(ctx, HASH_128_TAG_SIGNED_INT, [&data](size_t row) {
        return split_int128(static_cast<__int128_t>(data[row]));
    });
    return Status::OK();
}

template <PrimitiveType PType, typename ExtractU64Fn>
Status apply_hash_128_u64(const IColumn* column, const Hash128ColumnContext& ctx,
                          uint64_t domain_tag, ExtractU64Fn&& extract_u64) {
    const auto& data = assert_cast<const ColumnVector<PType>&>(*column).get_data();
    apply_hash_128_single_block(ctx, domain_tag,
                                [&data, &extract_u64](size_t row) -> std::pair<uint64_t, uint64_t> {
                                    return {extract_u64(data[row]), 0ULL};
                                });
    return Status::OK();
}

template <PrimitiveType PType>
Status apply_hash_128_u128(const IColumn* column, const Hash128ColumnContext& ctx,
                           uint64_t domain_tag) {
    const auto& data = assert_cast<const ColumnVector<PType>&>(*column).get_data();
    apply_hash_128_single_block(ctx, domain_tag,
                                [&data](size_t row) { return split_uint128(data[row]); });
    return Status::OK();
}

template <typename ColumnDecType>
Status apply_hash_128_decimal_v3(const IColumn* column, const Hash128ColumnContext& ctx) {
    const auto& data = assert_cast<const ColumnDecType&>(*column).get_data();
    apply_hash_128_single_block(ctx, HASH_128_TAG_DECIMAL, [&data](size_t row) {
        return split_int128(static_cast<__int128_t>(data[row].value));
    });
    return Status::OK();
}

Status apply_hash_128_decimal256(const IColumn* column, const Hash128ColumnContext& ctx) {
    static_assert(sizeof(wide::Int256) == 32 &&
                  sizeof(wide::Int256::base_type) == sizeof(uint64_t) &&
                  wide::Int256::item_count == 4);
    const auto& data = assert_cast<const ColumnDecimal256&>(*column).get_data();
    const auto col_idx = static_cast<uint64_t>(ctx.col_idx);
    if (ctx.is_const) {
        const auto& v = data[0].value;
        for (size_t i = 0; i < ctx.input_rows_count; ++i) {
            hash_128_absorb(ctx.states[i], HASH_128_TAG_DECIMAL256, col_idx);
            hash_128_absorb(ctx.states[i], v.items[0], v.items[1]);
            hash_128_absorb(ctx.states[i], v.items[2], v.items[3]);
        }
    } else if (ctx.null_map == nullptr) {
        for (size_t i = 0; i < ctx.input_rows_count; ++i) {
            const auto& v = data[i].value;
            hash_128_absorb(ctx.states[i], HASH_128_TAG_DECIMAL256, col_idx);
            hash_128_absorb(ctx.states[i], v.items[0], v.items[1]);
            hash_128_absorb(ctx.states[i], v.items[2], v.items[3]);
        }
    } else {
        const size_t word_idx = ctx.col_idx >> 6;
        const uint64_t bit = uint64_t(1) << (ctx.col_idx & 63);
        for (size_t i = 0; i < ctx.input_rows_count; ++i) {
            if (ctx.null_map[i]) {
                ctx.null_words[i * ctx.num_null_words + word_idx] |= bit;
            } else {
                const auto& v = data[i].value;
                hash_128_absorb(ctx.states[i], HASH_128_TAG_DECIMAL256, col_idx);
                hash_128_absorb(ctx.states[i], v.items[0], v.items[1]);
                hash_128_absorb(ctx.states[i], v.items[2], v.items[3]);
            }
        }
    }
    return Status::OK();
}

template <typename ColumnStrType>
void apply_hash_128_string_column(const ColumnStrType& col, const Hash128ColumnContext& ctx) {
    const auto& chars = col.get_chars();
    const auto& offsets = col.get_offsets();
    apply_hash_128_single_block(ctx, HASH_128_TAG_BYTES,
                                [&chars, &offsets](size_t row) -> std::pair<uint64_t, uint64_t> {
                                    const auto prev = offsets[static_cast<ssize_t>(row) - 1];
                                    const auto len = static_cast<size_t>(offsets[row] - prev);
                                    const XXH128_hash_t h = XXH3_128bits(chars.data() + prev, len);
                                    return {h.low64, h.high64};
                                });
}

Status apply_hash_128_bytes(const IColumn* column, PrimitiveType primitive_type,
                            const Hash128ColumnContext& ctx, const char* function_name) {
    if (primitive_type == PrimitiveType::TYPE_VARBINARY) {
        const auto& data = assert_cast<const ColumnVarbinary&>(*column).get_data();
        apply_hash_128_single_block(
                ctx, HASH_128_TAG_BYTES, [&data](size_t row) -> std::pair<uint64_t, uint64_t> {
                    const XXH128_hash_t h = XXH3_128bits(data[row].data(), data[row].size());
                    return {h.low64, h.high64};
                });
        return Status::OK();
    }
    if (const auto* col_str = check_and_get_column<ColumnString>(column)) {
        apply_hash_128_string_column(*col_str, ctx);
        return Status::OK();
    }
    if (const auto* col_str64 = check_and_get_column<ColumnString64>(column)) {
        apply_hash_128_string_column(*col_str64, ctx);
        return Status::OK();
    }
    return Status::NotSupported("Illegal string column {} of argument of function {}",
                                column->get_name(), function_name);
}

Status execute_hash_128_column(const IColumn* column, PrimitiveType primitive_type,
                               const Hash128ColumnContext& ctx, const char* function_name) {
    switch (primitive_type) {
    case PrimitiveType::TYPE_BOOLEAN:
        return apply_hash_128_u64<TYPE_BOOLEAN>(column, ctx, HASH_128_TAG_BOOLEAN,
                                                [](UInt8 v) { return v != 0 ? 1ULL : 0ULL; });
    case PrimitiveType::TYPE_TINYINT:
        return apply_hash_128_signed_int<TYPE_TINYINT>(column, ctx);
    case PrimitiveType::TYPE_SMALLINT:
        return apply_hash_128_signed_int<TYPE_SMALLINT>(column, ctx);
    case PrimitiveType::TYPE_INT:
        return apply_hash_128_signed_int<TYPE_INT>(column, ctx);
    case PrimitiveType::TYPE_BIGINT:
        return apply_hash_128_signed_int<TYPE_BIGINT>(column, ctx);
    case PrimitiveType::TYPE_LARGEINT:
        return apply_hash_128_signed_int<TYPE_LARGEINT>(column, ctx);
    case PrimitiveType::TYPE_FLOAT:
        return apply_hash_128_u64<TYPE_FLOAT>(column, ctx, HASH_128_TAG_FLOAT, [](Float32 v) {
            NormalizeFloat(v);
            return static_cast<uint64_t>(std::bit_cast<uint32_t>(v));
        });
    case PrimitiveType::TYPE_DOUBLE:
        return apply_hash_128_u64<TYPE_DOUBLE>(column, ctx, HASH_128_TAG_DOUBLE, [](Float64 v) {
            NormalizeFloat(v);
            return std::bit_cast<uint64_t>(v);
        });
    case PrimitiveType::TYPE_TIMEV2:
        return apply_hash_128_u64<TYPE_TIMEV2>(column, ctx, HASH_128_TAG_TIMEV2, [](Float64 v) {
            NormalizeFloat(v);
            return std::bit_cast<uint64_t>(v);
        });
    case PrimitiveType::TYPE_DATEV2:
        return apply_hash_128_u64<TYPE_DATEV2>(column, ctx, HASH_128_TAG_DATEV2, [](auto v) {
            return static_cast<uint64_t>(v.to_date_int_val());
        });
    case PrimitiveType::TYPE_DATETIMEV2:
        return apply_hash_128_u64<TYPE_DATETIMEV2>(
                column, ctx, HASH_128_TAG_DATETIMEV2,
                [](auto v) { return static_cast<uint64_t>(v.to_date_int_val()); });
    case PrimitiveType::TYPE_TIMESTAMPTZ:
        return apply_hash_128_u64<TYPE_TIMESTAMPTZ>(
                column, ctx, HASH_128_TAG_TIMESTAMPTZ,
                [](auto v) { return static_cast<uint64_t>(v.to_date_int_val()); });
    case PrimitiveType::TYPE_TIMESTAMP_NS:
        return apply_hash_128_u64<TYPE_TIMESTAMP_NS>(
                column, ctx, HASH_128_TAG_TIMESTAMP_NS,
                [](auto v) { return static_cast<uint64_t>(v.epoch_nanos()); });
    case PrimitiveType::TYPE_DECIMAL32:
        return apply_hash_128_decimal_v3<ColumnDecimal32>(column, ctx);
    case PrimitiveType::TYPE_DECIMAL64:
        return apply_hash_128_decimal_v3<ColumnDecimal64>(column, ctx);
    case PrimitiveType::TYPE_DECIMAL128I:
        return apply_hash_128_decimal_v3<ColumnDecimal128V3>(column, ctx);
    case PrimitiveType::TYPE_DECIMALV2: {
        const auto& data = assert_cast<const ColumnDecimal128V2&>(*column).get_data();
        apply_hash_128_single_block(ctx, HASH_128_TAG_DECIMAL, [&data](size_t row) {
            return split_int128(data[row].value());
        });
        return Status::OK();
    }
    case PrimitiveType::TYPE_DECIMAL256:
        return apply_hash_128_decimal256(column, ctx);
    case PrimitiveType::TYPE_IPV4:
        return apply_hash_128_u64<TYPE_IPV4>(column, ctx, HASH_128_TAG_IPV4,
                                             [](IPv4 v) { return static_cast<uint64_t>(v); });
    case PrimitiveType::TYPE_IPV6:
        return apply_hash_128_u128<TYPE_IPV6>(column, ctx, HASH_128_TAG_IPV6);
    case PrimitiveType::TYPE_UUID:
        return apply_hash_128_u128<TYPE_UUID>(column, ctx, HASH_128_TAG_UUID);
    case PrimitiveType::TYPE_CHAR:
    case PrimitiveType::TYPE_VARCHAR:
    case PrimitiveType::TYPE_STRING:
    case PrimitiveType::TYPE_VARBINARY:
        return apply_hash_128_bytes(column, primitive_type, ctx, function_name);
    default:
        return Status::NotSupported("Unsupported type {} for column {} in function {}",
                                    type_to_string(primitive_type), column->get_name(),
                                    function_name);
    }
}

void finalize_hash_128_column(DorisVector<Hash128State>& states,
                              const DorisVector<uint64_t>& const_null_words,
                              const DorisVector<uint64_t>& null_words, bool has_row_nulls,
                              size_t num_null_words, size_t arity, ColumnInt128& result_column) {
    const size_t rows = states.size();
    result_column.resize(rows);
    auto& out_data = result_column.get_data();
    for (size_t i = 0; i < rows; ++i) {
        const size_t base = i * num_null_words;
        for (size_t w = 0; w < num_null_words; ++w) {
            const uint64_t mask = has_row_nulls ? (null_words[base + w] | const_null_words[w])
                                                : const_null_words[w];
            hash_128_absorb(states[i], mask, w);
        }
        hash_128_absorb(states[i], arity, HASH_128_FINAL_TAG);
        out_data[i] = hash_128_finalize(states[i]);
    }
}

} // namespace

template <PrimitiveType ReturnType, bool is_mmh64_v2 = false>
struct MurmurHash3Impl {
    static constexpr auto get_name() {
        if constexpr (ReturnType == TYPE_INT) {
            return "murmur_hash3_32";
        } else if constexpr (ReturnType == TYPE_LARGEINT) {
            return "murmur_hash3_u64_v2";
        } else if constexpr (is_mmh64_v2) {
            return "murmur_hash3_64_v2";
        } else {
            return "murmur_hash3_64";
        }
    }
    static constexpr auto name = get_name();

    static Status empty_apply(IColumn& icolumn, size_t input_rows_count) {
        ColumnVector<ReturnType>& vec_to = assert_cast<ColumnVector<ReturnType>&>(icolumn);
        vec_to.get_data().assign(
                input_rows_count,
                static_cast<typename PrimitiveTypeTraits<ReturnType>::CppType>(emtpy_value));
        return Status::OK();
    }

    static Status first_apply(const IDataType* type, const IColumn* column, size_t input_rows_count,
                              IColumn& icolumn) {
        return execute<true>(type, column, input_rows_count, icolumn);
    }

    static Status combine_apply(const IDataType* type, const IColumn* column,
                                size_t input_rows_count, IColumn& icolumn) {
        return execute<false>(type, column, input_rows_count, icolumn);
    }

    template <bool first>
    static Status execute(const IDataType* type, const IColumn* column, size_t input_rows_count,
                          IColumn& col_to) {
        auto& to_column = assert_cast<ColumnVector<ReturnType>&>(col_to);
        if constexpr (first) {
            if constexpr (ReturnType == TYPE_INT) {
                to_column.insert_many_vals(static_cast<Int32>(HashUtil::MURMUR3_32_SEED),
                                           input_rows_count);
            } else {
                to_column.insert_many_defaults(input_rows_count);
            }
        }
        auto& col_to_data = to_column.get_data();
        if (const auto* col_from = check_and_get_column<ColumnString>(column)) {
            const typename ColumnString::Chars& data = col_from->get_chars();
            const typename ColumnString::Offsets& offsets = col_from->get_offsets();
            size_t size = offsets.size();
            ColumnString::Offset current_offset = 0;
            for (size_t i = 0; i < size; ++i) {
                if constexpr (ReturnType == TYPE_INT) {
                    col_to_data[i] = HashUtil::murmur_hash3_32(
                            reinterpret_cast<const char*>(&data[current_offset]),
                            offsets[i] - current_offset, col_to_data[i]);
                } else {
                    col_to_data[i] = HashUtil::murmur_hash3_64<is_mmh64_v2>(
                            reinterpret_cast<const char*>(&data[current_offset]),
                            offsets[i] - current_offset, static_cast<uint64_t>(col_to_data[i]));
                }
                current_offset = offsets[i];
            }
        } else if (const ColumnConst* col_from_const =
                           check_and_get_column_const_string_or_fixedstring(column)) {
            auto value = col_from_const->get_value<TYPE_STRING>();
            for (size_t i = 0; i < input_rows_count; ++i) {
                if constexpr (ReturnType == TYPE_INT) {
                    col_to_data[i] =
                            HashUtil::murmur_hash3_32(value.data(), value.size(), col_to_data[i]);
                } else {
                    col_to_data[i] = HashUtil::murmur_hash3_64<is_mmh64_v2>(
                            value.data(), value.size(), static_cast<uint64_t>(col_to_data[i]));
                }
            }
        } else {
            DCHECK(false);
            return Status::NotSupported("Illegal column {} of argument of function {}",
                                        column->get_name(), name);
        }
        return Status::OK();
    }
};

using FunctionMurmurHash3_32 =
        FunctionVariadicArgumentsBase<DataTypeInt32, MurmurHash3Impl<TYPE_INT>>;
using FunctionMurmurHash3_64 =
        FunctionVariadicArgumentsBase<DataTypeInt64, MurmurHash3Impl<TYPE_BIGINT>>;
using FunctionMurmurHash3_64_V2 =
        FunctionVariadicArgumentsBase<DataTypeInt64, MurmurHash3Impl<TYPE_BIGINT, true>>;
using FunctionMurmurHash3U64V2 =
        FunctionVariadicArgumentsBase<DataTypeInt128, MurmurHash3Impl<TYPE_LARGEINT, true>>;

struct MurmurHash3128Impl {
    static constexpr auto name = "murmur_hash3_128";

    static Status empty_apply(IColumn& /*icolumn*/, size_t /*input_rows_count*/) {
        return Status::InvalidArgument("Function {} requires at least one argument", name);
    }

    static Status first_apply(const IDataType* type, const IColumn* column, size_t input_rows_count,
                              IColumn& icolumn) {
        return execute<true>(type, column, input_rows_count, icolumn);
    }

    static Status combine_apply(const IDataType* type, const IColumn* column,
                                size_t input_rows_count, IColumn& icolumn) {
        return execute<false>(type, column, input_rows_count, icolumn);
    }

    template <bool first>
    static Status execute(const IDataType* type, const IColumn* column, size_t input_rows_count,
                          IColumn& col_to) {
        auto& to_column = assert_cast<ColumnVector<TYPE_LARGEINT>&>(col_to);
        if constexpr (first) {
            // The first argument initializes one 128-bit hash state per row. Later arguments reuse
            // the same result column and update the saved state in place.
            to_column.insert_many_defaults(input_rows_count);
        }
        auto& col_to_data = to_column.get_data();
        return execute_murmur_hash3_128_column<first>(column, input_rows_count, col_to_data, name);
    }
};

using FunctionMurmurHash3_128 = FunctionVariadicArgumentsBase<DataTypeInt128, MurmurHash3128Impl>;

class FunctionMurmurHash3U128 : public IFunction {
public:
    static constexpr auto name = "murmur_hash3_u128";

    static FunctionPtr create() { return std::make_shared<FunctionMurmurHash3U128>(); }

    String get_name() const override { return name; }

    bool is_variadic() const override { return true; }

    size_t get_number_of_arguments() const override { return 0; }

    DataTypePtr get_return_type_impl(const ColumnsWithTypeAndName& /*arguments*/) const override {
        return std::make_shared<DataTypeString>();
    }

    Status execute_impl(FunctionContext* /*context*/, Block& block, const ColumnNumbers& arguments,
                        uint32_t result, size_t input_rows_count) const override {
        if (arguments.empty()) {
            return Status::InvalidArgument("Function {} requires at least one argument", name);
        }

        std::vector<__int128_t> state(input_rows_count);
        const ColumnWithTypeAndName& first_col = block.get_by_position(arguments[0]);
        RETURN_IF_ERROR(execute_murmur_hash3_128_column<true>(first_col.column.get(),
                                                              input_rows_count, state, name));

        for (size_t i = 1; i < arguments.size(); ++i) {
            const ColumnWithTypeAndName& col = block.get_by_position(arguments[i]);
            RETURN_IF_ERROR(execute_murmur_hash3_128_column<false>(col.column.get(),
                                                                   input_rows_count, state, name));
        }

        auto result_column = ColumnString::create();
        result_column->reserve(input_rows_count);
        for (const auto value : state) {
            auto unsigned_value = static_cast<__uint128_t>(value);
            std::string value_str = LargeIntValue::to_string(unsigned_value);
            result_column->insert_data(value_str.data(), value_str.size());
        }
        block.get_by_position(result).column = std::move(result_column);
        return Status::OK();
    }
};

#ifdef BE_TEST
const char* murmur_hash3_get_name_type_int_for_test() {
    return MurmurHash3Impl<TYPE_INT>::get_name();
}

const char* murmur_hash3_get_name_type_bigint_for_test() {
    return MurmurHash3Impl<TYPE_BIGINT>::get_name();
}

const char* murmur_hash3_get_name_type_bigint_v2_for_test() {
    return MurmurHash3Impl<TYPE_BIGINT, true>::get_name();
}
#endif

template <PrimitiveType ReturnType>
struct XxHashImpl {
    static constexpr auto name = ReturnType == TYPE_INT ? "xxhash_32" : "xxhash_64";

    static Status empty_apply(IColumn& icolumn, size_t input_rows_count) {
        ColumnVector<ReturnType>& vec_to = assert_cast<ColumnVector<ReturnType>&>(icolumn);
        vec_to.get_data().assign(
                input_rows_count,
                static_cast<typename PrimitiveTypeTraits<ReturnType>::CppType>(emtpy_value));
        return Status::OK();
    }

    static Status first_apply(const IDataType* type, const IColumn* column, size_t input_rows_count,
                              IColumn& icolumn) {
        return execute<true>(type, column, input_rows_count, icolumn);
    }

    static Status combine_apply(const IDataType* type, const IColumn* column,
                                size_t input_rows_count, IColumn& icolumn) {
        return execute<false>(type, column, input_rows_count, icolumn);
    }

    template <bool first>
    static Status execute(const IDataType* type, const IColumn* column, size_t input_rows_count,
                          IColumn& col_to) {
        auto& to_column = assert_cast<ColumnVector<ReturnType>&>(col_to);
        if constexpr (first) {
            to_column.insert_many_defaults(input_rows_count);
        }
        auto& col_to_data = to_column.get_data();
        if (const auto* col_from = check_and_get_column<ColumnString>(column)) {
            const typename ColumnString::Chars& data = col_from->get_chars();
            const typename ColumnString::Offsets& offsets = col_from->get_offsets();
            size_t size = offsets.size();
            ColumnString::Offset current_offset = 0;
            for (size_t i = 0; i < size; ++i) {
                if constexpr (ReturnType == TYPE_INT) {
                    col_to_data[i] = HashUtil::xxHash32WithSeed(
                            reinterpret_cast<const char*>(&data[current_offset]),
                            offsets[i] - current_offset, col_to_data[i]);
                } else {
                    col_to_data[i] = HashUtil::xxHash64WithSeed(
                            reinterpret_cast<const char*>(&data[current_offset]),
                            offsets[i] - current_offset, col_to_data[i]);
                }
                current_offset = offsets[i];
            }
        } else if (const ColumnConst* col_from_const =
                           check_and_get_column_const_string_or_fixedstring(column)) {
            auto value = col_from_const->get_value<TYPE_STRING>();
            for (size_t i = 0; i < input_rows_count; ++i) {
                if constexpr (ReturnType == TYPE_INT) {
                    col_to_data[i] =
                            HashUtil::xxHash32WithSeed(value.data(), value.size(), col_to_data[i]);
                } else {
                    col_to_data[i] =
                            HashUtil::xxHash64WithSeed(value.data(), value.size(), col_to_data[i]);
                }
            }
        } else if (const auto* vb_col = check_and_get_column<ColumnVarbinary>(column)) {
            for (size_t i = 0; i < input_rows_count; ++i) {
                auto data_ref = vb_col->get_data_at(i);
                if constexpr (ReturnType == TYPE_INT) {
                    col_to_data[i] = HashUtil::xxHash32WithSeed(data_ref.data, data_ref.size,
                                                                col_to_data[i]);
                } else {
                    col_to_data[i] = HashUtil::xxHash64WithSeed(data_ref.data, data_ref.size,
                                                                col_to_data[i]);
                }
            }
        } else {
            DCHECK(false);
            return Status::NotSupported("Illegal column {} of argument of function {}",
                                        column->get_name(), name);
        }
        return Status::OK();
    }
};

using FunctionXxHash_32 = FunctionVariadicArgumentsBase<DataTypeInt32, XxHashImpl<TYPE_INT>>;
using FunctionXxHash_64 = FunctionVariadicArgumentsBase<DataTypeInt64, XxHashImpl<TYPE_BIGINT>>;

class FunctionHash128 : public IFunction {
public:
    static constexpr auto name = "hash_128";

    static FunctionPtr create() { return std::make_shared<FunctionHash128>(); }

    String get_name() const override { return name; }

    bool is_variadic() const override { return true; }

    size_t get_number_of_arguments() const override { return 0; }

    bool use_default_implementation_for_nulls() const override { return false; }

    bool use_default_implementation_for_constants() const override { return true; }

    DataTypePtr get_return_type_impl(const ColumnsWithTypeAndName& /*arguments*/) const override {
        return std::make_shared<DataTypeInt128>();
    }

    Status execute_impl(FunctionContext* /*context*/, Block& block, const ColumnNumbers& arguments,
                        uint32_t result, size_t input_rows_count) const override {
        const size_t arity = arguments.size();
        if (arity == 0) {
            return Status::InvalidArgument("Function {} requires at least one argument", name);
        }

        auto result_column = ColumnInt128::create();
        if (input_rows_count == 0) {
            block.get_by_position(result).column = std::move(result_column);
            return Status::OK();
        }

        const size_t num_null_words = (arity + 63) >> 6;
        DorisVector<Hash128State> states(input_rows_count);
        DorisVector<uint64_t> const_null_words(num_null_words, 0);
        DorisVector<uint64_t> null_words;
        bool has_row_nulls = false;

        for (size_t col_idx = 0; col_idx < arity; ++col_idx) {
            const ColumnWithTypeAndName& arg = block.get_by_position(arguments[col_idx]);
            const PrimitiveType primitive_type = remove_nullable(arg.type)->get_primitive_type();

            if (primitive_type == PrimitiveType::TYPE_NULL) {
                const_null_words[col_idx >> 6] |= (uint64_t(1) << (col_idx & 63));
                continue;
            }

            const IColumn* col = arg.column.get();
            bool is_const = false;
            if (const auto* col_const = check_and_get_column<ColumnConst>(col)) {
                if (col_const->is_null_at(0)) {
                    const_null_words[col_idx >> 6] |= (uint64_t(1) << (col_idx & 63));
                    continue;
                }
                is_const = true;
                col = col_const->get_data_column_ptr().get();
            }

            const uint8_t* null_map = nullptr;
            if (const auto* col_nullable = check_and_get_column<ColumnNullable>(col)) {
                if (!is_const && col_nullable->only_null()) {
                    const_null_words[col_idx >> 6] |= (uint64_t(1) << (col_idx & 63));
                    continue;
                }
                if (!is_const && col_nullable->has_null()) {
                    if (!has_row_nulls) {
                        null_words.assign(input_rows_count * num_null_words, 0);
                        has_row_nulls = true;
                    }
                    null_map = col_nullable->get_null_map_data().data();
                }
                col = col_nullable->get_nested_column_ptr().get();
            }

            const Hash128ColumnContext col_ctx {states,  null_words,       num_null_words,
                                                col_idx, input_rows_count, is_const,
                                                null_map};
            RETURN_IF_ERROR(execute_hash_128_column(col, primitive_type, col_ctx, name));
        }

        finalize_hash_128_column(states, const_null_words, null_words, has_row_nulls,
                                 num_null_words, arity, *result_column);
        block.get_by_position(result).column = std::move(result_column);
        return Status::OK();
    }
};

void register_function_hash(SimpleFunctionFactory& factory) {
    factory.register_function<FunctionMurmurHash3_32>();
    factory.register_function<FunctionMurmurHash3_64>();
    factory.register_function<FunctionMurmurHash3_64_V2>();
    factory.register_function<FunctionMurmurHash3U64V2>();
    factory.register_function<FunctionMurmurHash3_128>();
    factory.register_function<FunctionMurmurHash3U128>();
    factory.register_function<FunctionHash128>();
    factory.register_function<FunctionXxHash_32>();
    factory.register_function<FunctionXxHash_64>();
    factory.register_alias("xxhash_64", "xxhash3_64");
}
} // namespace doris
