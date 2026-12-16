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
// https://github.com/ClickHouse/ClickHouse/blob/master/src/AggregateFunctions/AggregateFunctionUniq.h
// and modified by Doris

#pragma once

#include <cstddef>
#include <memory>
#include <type_traits>
#include <vector>

#include "common/compiler_util.h" // IWYU pragma: keep
#include "core/arena.h"
#include "core/assert_cast.h"
#include "core/column/column.h"
#include "core/column/column_decimal.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/primitive_type.h"
#include "core/string_buffer.hpp"
#include "core/string_ref.h"
#include "core/types.h"
#include "core/uint128.h"
#include "exec/common/hash_table/hash.h"
#include "exec/common/hash_table/phmap_fwd_decl.h"
#include "exprs/aggregate/aggregate_function.h"
#include "util/defer_op.h"

template <typename T>
struct HashCRC32;

namespace doris {

class Arena;
class BufferReadable;
class BufferWritable;

namespace detail {

// Both distinct aggregates read the same keys, but keep different merge states.
template <PrimitiveType T>
struct UniqKeyReader {
    static constexpr bool is_collection = T == TYPE_ARRAY || T == TYPE_MAP || T == TYPE_STRUCT;
    static constexpr bool uses_fingerprint = is_string_type(T) || is_varbinary(T) || is_collection;
    using Key =
            std::conditional_t<uses_fingerprint, UInt128, typename PrimitiveTypeTraits<T>::CppType>;

    static Key read(const IColumn& column, size_t row, Arena& arena) {
        if constexpr (is_collection) {
            // Preserve NULL positions and normalize floats without modifying the input.
            // Only the fingerprint outlives this call, even on the first occurrence.
            const size_t size = column.serialize_size_at(row);
            char* pos = arena.alloc(size);
            DEFER({ arena.rollback(size); });
            const size_t written = column.serialize_key(pos, row);
            DCHECK_EQ(written, size);
            return fingerprint({pos, written});
        } else if constexpr (uses_fingerprint) {
            return fingerprint(column.get_data_at(row));
        } else {
            return assert_cast<const typename PrimitiveTypeTraits<T>::ColumnType&,
                               TypeCheckOnRelease::DISABLE>(column)
                    .get_data()[row];
        }
    }

    static const Key* read_batch(std::vector<Key>& keys, const IColumn& column, size_t rows,
                                 Arena& arena) {
        if constexpr (uses_fingerprint) {
            keys.resize(rows);
            for (size_t row = 0; row < rows; ++row) {
                keys[row] = read(column, row, arena);
            }
            return keys.data();
        } else {
            return assert_cast<const typename PrimitiveTypeTraits<T>::ColumnType&>(column)
                    .get_data()
                    .data();
        }
    }

private:
    static UInt128 fingerprint(StringRef value) {
        const auto hash = XXH_INLINE_XXH128(value.data, value.size, 0);
        return UInt128 {hash.high64, hash.low64};
    }
};

} // namespace detail

template <PrimitiveType T>
struct AggregateFunctionUniqExactData {
    using Key = typename detail::UniqKeyReader<T>::Key;
    using Set = flat_hash_set<Key, HashCRC32<Key>>;

    Set set;

    static String get_name() { return "multi_distinct"; }

    void reset() { set.clear(); }
};

struct AggregateFunctionUniqVariantData {
    using Set = flat_hash_set<StringRef, StringRefHash>;

    Set set;

    static String get_name() { return "multi_distinct"; }

    void reset() { set.clear(); }

    void insert_borrowed(StringRef key, Arena& arena) {
        if (set.contains(key)) {
            return;
        }
        key.data = arena.insert(key.data, key.size);
        set.emplace(key);
    }
};

/// Calculates the number of different values approximately or exactly.
template <PrimitiveType T, typename Data>
class AggregateFunctionUniq final
        : public IAggregateFunctionDataHelper<Data, AggregateFunctionUniq<T, Data>>,
          VarargsExpression,
          NotNullableAggregateFunction {
public:
    using KeyReader = detail::UniqKeyReader<T>;
    using KeyType = typename Data::Key;

    AggregateFunctionUniq(const DataTypes& argument_types_)
            : IAggregateFunctionDataHelper<Data, AggregateFunctionUniq<T, Data>>(argument_types_) {}

    String get_name() const override { return Data::get_name(); }

    DataTypePtr get_return_type() const override { return std::make_shared<DataTypeInt64>(); }

    void reset(AggregateDataPtr __restrict place) const override { this->data(place).reset(); }

    void add(AggregateDataPtr __restrict place, const IColumn** columns, ssize_t row_num,
             Arena& arena) const override {
        this->data(place).set.insert(KeyReader::read(*columns[0], row_num, arena));
    }

    void add_batch(size_t batch_size, AggregateDataPtr* places, size_t place_offset,
                   const IColumn** columns, Arena& arena, bool /*agg_many*/) const override {
        std::vector<KeyType> keys_container;
        const KeyType* keys = KeyReader::read_batch(keys_container, *columns[0], batch_size, arena);

        std::vector<typename Data::Set*> array_of_data_set(batch_size);

        for (size_t i = 0; i != batch_size; ++i) {
            array_of_data_set[i] = &(this->data(places[i] + place_offset).set);
        }

        // Precompute hash values to avoid double computation in prefetch + insert
        std::vector<size_t> hash_values(batch_size);
        for (size_t i = 0; i < batch_size; ++i) {
            hash_values[i] = array_of_data_set[i]->hash(keys[i]);
        }

        for (size_t i = 0; i != batch_size; ++i) {
            if (i + HASH_MAP_PREFETCH_DIST < batch_size) {
                array_of_data_set[i + HASH_MAP_PREFETCH_DIST]->prefetch_hash(
                        hash_values[i + HASH_MAP_PREFETCH_DIST]);
            }

            array_of_data_set[i]->emplace_with_hash(hash_values[i], keys[i]);
        }
    }

    void merge(AggregateDataPtr __restrict place, ConstAggregateDataPtr rhs,
               Arena&) const override {
        auto& rhs_set = this->data(rhs).set;
        if (rhs_set.empty()) {
            return;
        }

        auto& set = this->data(place).set;
        set.rehash(set.size() + rhs_set.size());

        for (auto elem : rhs_set) {
            set.insert(elem);
        }
    }

    void add_batch_single_place(size_t batch_size, AggregateDataPtr place, const IColumn** columns,
                                Arena& arena) const override {
        std::vector<KeyType> keys_container;
        const KeyType* keys = KeyReader::read_batch(keys_container, *columns[0], batch_size, arena);
        auto& set = this->data(place).set;

        // Precompute hash values to avoid double computation in prefetch + insert
        std::vector<size_t> hash_values(batch_size);
        for (size_t i = 0; i < batch_size; ++i) {
            hash_values[i] = set.hash(keys[i]);
        }

        for (size_t i = 0; i != batch_size; ++i) {
            if (i + HASH_MAP_PREFETCH_DIST < batch_size) {
                set.prefetch_hash(hash_values[i + HASH_MAP_PREFETCH_DIST]);
            }
            set.emplace_with_hash(hash_values[i], keys[i]);
        }
    }

    void serialize(ConstAggregateDataPtr __restrict place, BufferWritable& buf) const override {
        auto& set = this->data(place).set;
        if constexpr (KeyReader::is_collection) {
            buf.write_char(COLLECTION_FORMAT_V1);
            buf.write_binary(static_cast<UInt64>(set.size()));
        } else {
            buf.write_var_uint(set.size());
        }
        for (const auto& elem : set) {
            buf.write_binary(elem);
        }
    }

    void deserialize_and_merge(AggregateDataPtr __restrict place, AggregateDataPtr /*rhs*/,
                               BufferReadable& buf, Arena& arena) const override {
        deserialize(place, buf, arena);
    }

    void deserialize(AggregateDataPtr __restrict place, BufferReadable& buf,
                     Arena&) const override {
        auto& set = this->data(place).set;
        UInt64 size;
        if constexpr (KeyReader::is_collection) {
            // Old arrays only stored 64-bit hashes. They cannot be upgraded without the input.
            if (buf.remaining() < 1 + sizeof(size) || *buf.data() != COLLECTION_FORMAT_V1) {
                throw Exception(ErrorCode::INVALID_ARGUMENT,
                                "Unsupported collection multi_distinct_count state format. "
                                "Rebuild the state from the original values.");
            }
            buf.add_offset(1);
            buf.read_binary(size);
            // FOREACH can concatenate several nested states in the same buffer.
            if (size > buf.remaining() / sizeof(KeyType)) {
                throw Exception(ErrorCode::INVALID_ARGUMENT,
                                "Truncated collection multi_distinct_count state");
            }
        } else {
            buf.read_var_uint(size);
        }

        set.rehash(size + set.size());

        for (size_t i = 0; i < size; ++i) {
            KeyType ref;
            buf.read_binary(ref);
            set.insert(ref);
        }
    }

    void insert_result_into(ConstAggregateDataPtr __restrict place, IColumn& to) const override {
        assert_cast<ColumnInt64&, TypeCheckOnRelease::DISABLE>(to).get_data().push_back(
                this->data(place).set.size());
    }

private:
    // Previous states start with a VarUInt byte count (1-9) or 'K' for full array keys.
    static constexpr char COLLECTION_FORMAT_V1 = 'F';
};

class AggregateFunctionUniqVariant final
        : public IAggregateFunctionDataHelper<AggregateFunctionUniqVariantData,
                                              AggregateFunctionUniqVariant>,
          UnaryExpression,
          NotNullableAggregateFunction {
public:
    using Base = IAggregateFunctionDataHelper<AggregateFunctionUniqVariantData,
                                              AggregateFunctionUniqVariant>;

    explicit AggregateFunctionUniqVariant(const DataTypes& argument_types_)
            : Base(argument_types_) {}

    String get_name() const override { return AggregateFunctionUniqVariantData::get_name(); }

    DataTypePtr get_return_type() const override { return std::make_shared<DataTypeInt64>(); }

    void reset(AggregateDataPtr __restrict place) const override { Base::data(place).reset(); }

    void add(AggregateDataPtr __restrict place, const IColumn** columns, ssize_t row_num,
             Arena& arena) const override {
        const char* begin = nullptr;
        const StringRef key = columns[0]->serialize_value_into_arena(row_num, arena, begin);
        const auto [unused, inserted] = Base::data(place).set.emplace(key);
        static_cast<void>(unused);
        if (!inserted) {
            const auto* rolled_back = static_cast<const char*>(arena.rollback(key.size));
            DCHECK_EQ(rolled_back, key.data);
        }
    }

    void merge(AggregateDataPtr __restrict place, ConstAggregateDataPtr rhs,
               Arena& arena) const override {
        auto& destination = Base::data(place);
        const auto& source = Base::data(rhs);
        destination.set.reserve(destination.set.size() + source.set.size());
        for (const StringRef key : source.set) {
            destination.insert_borrowed(key, arena);
        }
    }

    void serialize(ConstAggregateDataPtr __restrict place, BufferWritable& buf) const override {
        const auto& set = Base::data(place).set;
        buf.write_var_uint(set.size());
        for (const StringRef key : set) {
            buf.write_binary(key);
        }
    }

    void deserialize_and_merge(AggregateDataPtr __restrict place, AggregateDataPtr __restrict rhs,
                               BufferReadable& buf, Arena& arena) const override {
        static_cast<void>(rhs);
        deserialize(place, buf, arena);
    }

    void deserialize(AggregateDataPtr __restrict place, BufferReadable& buf,
                     Arena& arena) const override {
        auto& data = Base::data(place);
        UInt64 size = 0;
        buf.read_var_uint(size);
        data.set.reserve(data.set.size() + size);
        for (size_t index = 0; index < size; ++index) {
            StringRef borrowed;
            buf.read_binary(borrowed);
            data.insert_borrowed(borrowed, arena);
        }
    }

    void insert_result_into(ConstAggregateDataPtr __restrict place, IColumn& to) const override {
        assert_cast<ColumnInt64&, TypeCheckOnRelease::DISABLE>(to).get_data().push_back(
                Base::data(place).set.size());
    }
};

} // namespace doris
