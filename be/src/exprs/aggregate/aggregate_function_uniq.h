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

#include <stddef.h>

#include <boost/iterator/iterator_facade.hpp>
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
#include "util/var_int.h"

template <typename T>
struct HashCRC32;

namespace doris {

class Arena;
class BufferReadable;
class BufferWritable;
template <PrimitiveType T>
class ColumnDecimal;
/// uniqExact

template <PrimitiveType T>
struct AggregateFunctionUniqExactData {
    static constexpr bool is_string_key = is_string_type(T) || is_varbinary(T);
    using Key = std::conditional_t<
            is_string_key, UInt128,
            std::conditional_t<T == TYPE_ARRAY, UInt64,
                               std::conditional_t<T == TYPE_BOOLEAN, UInt8,
                                                  typename PrimitiveTypeTraits<T>::CppType>>>;
    using Hash = HashCRC32<Key>;

    using Set = flat_hash_set<Key, Hash>;

    static UInt128 ALWAYS_INLINE get_key(const StringRef& value) {
        auto hash_value = XXH_INLINE_XXH128(value.data, value.size, 0);
        return UInt128 {hash_value.high64, hash_value.low64};
    }
    static UInt64 ALWAYS_INLINE get_key(const IColumn& column, size_t row_num) {
        UInt64 hash_value = 0;
        column.update_xxHash_with_value(row_num, row_num + 1, hash_value, nullptr);
        return hash_value;
    }

    Set set;

    static String get_name() { return "multi_distinct"; }

    void reset() { set.clear(); }
};

struct AggregateFunctionUniqVariantData {
    using Set = flat_hash_set<StringRef, StringRefHash>;

    explicit AggregateFunctionUniqVariantData(bool is_window_function = false) {
        if (is_window_function) {
            // Several DISTINCT windows can grow together. Switch to 1 MiB chunks early
            // so each state does not independently double its capacity for large frames.
            window_arena = std::make_unique<Arena>(/*initial_size=*/4096, /*growth_factor=*/2,
                                                   /*linear_growth_threshold=*/1024 * 1024);
        }
    }

    // Window frames are recomputed after reset. Their keys must not accumulate in
    // the shared arena, which also owns the live aggregate states.
    std::unique_ptr<Arena> window_arena;
    Set set;

    Arena& key_arena(Arena& arena) const { return window_arena ? *window_arena : arena; }

    static String get_name() { return "multi_distinct"; }

    void reset() {
        set.clear();
        if (window_arena) {
            window_arena->clear();
        }
    }

    void insert_borrowed(StringRef key, Arena& arena) {
        if (set.contains(key)) {
            return;
        }
        key.data = key_arena(arena).insert(key.data, key.size);
        set.emplace(key);
    }
};

namespace detail {

/** The structure for the delegation work to add one element to the `uniq` aggregate functions.
  * Used for partial specialization to add strings.
  */
template <PrimitiveType T, typename Data>
struct OneAdder {
    static void ALWAYS_INLINE add(Data& data, const IColumn& column, size_t row_num) {
        if constexpr (is_string_type(T) || is_varbinary(T)) {
            StringRef value = column.get_data_at(row_num);
            data.set.insert(Data::get_key(value));
        } else if constexpr (T == TYPE_ARRAY) {
            data.set.insert(Data::get_key(column, row_num));
        } else {
            data.set.insert(assert_cast<const typename PrimitiveTypeTraits<T>::ColumnType&,
                                        TypeCheckOnRelease::DISABLE>(column)
                                    .get_data()[row_num]);
        }
    }
};

} // namespace detail

/// Calculates the number of different values approximately or exactly.
template <PrimitiveType T, typename Data>
class AggregateFunctionUniq final
        : public IAggregateFunctionDataHelper<Data, AggregateFunctionUniq<T, Data>>,
          VarargsExpression,
          NotNullableAggregateFunction {
public:
    using KeyType = std::conditional_t<
            is_string_type(T) || is_varbinary(T), UInt128,
            std::conditional_t<T == TYPE_ARRAY, UInt64, typename PrimitiveTypeTraits<T>::CppType>>;
    AggregateFunctionUniq(const DataTypes& argument_types_)
            : IAggregateFunctionDataHelper<Data, AggregateFunctionUniq<T, Data>>(argument_types_) {}

    String get_name() const override { return Data::get_name(); }

    DataTypePtr get_return_type() const override { return std::make_shared<DataTypeInt64>(); }

    void reset(AggregateDataPtr __restrict place) const override { this->data(place).reset(); }

    void add(AggregateDataPtr __restrict place, const IColumn** columns, ssize_t row_num,
             Arena&) const override {
        detail::OneAdder<T, Data>::add(this->data(place), *columns[0], row_num);
    }

    static ALWAYS_INLINE const KeyType* get_keys(std::vector<KeyType>& keys_container,
                                                 const IColumn& column, size_t batch_size) {
        if constexpr (is_string_type(T) || is_varbinary(T)) {
            keys_container.resize(batch_size);
            for (size_t i = 0; i != batch_size; ++i) {
                StringRef value = column.get_data_at(i);
                keys_container[i] = Data::get_key(value);
            }
            return keys_container.data();
        } else if constexpr (T == TYPE_ARRAY) {
            keys_container.resize(batch_size);
            for (size_t i = 0; i != batch_size; ++i) {
                keys_container[i] = Data::get_key(column, i);
            }
            return keys_container.data();
        } else {
            return assert_cast<const typename PrimitiveTypeTraits<T>::ColumnType&>(column)
                    .get_data()
                    .data();
        }
    }

    void add_batch(size_t batch_size, AggregateDataPtr* places, size_t place_offset,
                   const IColumn** columns, Arena&, bool /*agg_many*/) const override {
        std::vector<KeyType> keys_container;
        const KeyType* keys = get_keys(keys_container, *columns[0], batch_size);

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
        if (rhs_set.size() == 0) return;

        auto& set = this->data(place).set;
        set.rehash(set.size() + rhs_set.size());

        for (auto elem : rhs_set) {
            set.insert(elem);
        }
    }

    void add_batch_single_place(size_t batch_size, AggregateDataPtr place, const IColumn** columns,
                                Arena&) const override {
        std::vector<KeyType> keys_container;
        const KeyType* keys = get_keys(keys_container, *columns[0], batch_size);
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
        buf.write_var_uint(set.size());
        for (const auto& elem : set) {
            buf.write_binary(elem);
        }
    }

    void deserialize_and_merge(AggregateDataPtr __restrict place, AggregateDataPtr __restrict rhs,
                               BufferReadable& buf, Arena&) const override {
        auto& set = this->data(place).set;
        UInt64 size;
        buf.read_var_uint(size);

        set.rehash(size + set.size());

        for (size_t i = 0; i < size; ++i) {
            KeyType ref;
            buf.read_binary(ref);
            set.insert(ref);
        }
    }

    void deserialize(AggregateDataPtr __restrict place, BufferReadable& buf,
                     Arena&) const override {
        auto& set = this->data(place).set;
        UInt64 size;
        buf.read_var_uint(size);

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
            : AggregateFunctionUniqVariant(false, argument_types_) {}

    AggregateFunctionUniqVariant(bool is_window_function, const DataTypes& argument_types_)
            : Base(argument_types_), _is_window_function(is_window_function) {}

    void create(AggregateDataPtr __restrict place) const override {
        new (place) AggregateFunctionUniqVariantData(_is_window_function);
    }

    String get_name() const override { return AggregateFunctionUniqVariantData::get_name(); }

    DataTypePtr get_return_type() const override { return std::make_shared<DataTypeInt64>(); }

    void reset(AggregateDataPtr __restrict place) const override { Base::data(place).reset(); }

    void add(AggregateDataPtr __restrict place, const IColumn** columns, ssize_t row_num,
             Arena& shared_arena) const override {
        auto& data = Base::data(place);
        Arena& arena = data.key_arena(shared_arena);
        const char* begin = nullptr;
        const StringRef key = columns[0]->serialize_value_into_arena(row_num, arena, begin);
        const auto [unused, inserted] = data.set.emplace(key);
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

private:
    const bool _is_window_function;
};

} // namespace doris
