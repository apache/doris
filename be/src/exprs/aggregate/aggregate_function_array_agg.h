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

#include "common/check.h"
#include "common/compiler_util.h"
#include "core/assert_cast.h"
#include "core/column/column.h"
#include "core/column/column_array.h"
#include "core/column/column_decimal.h"
#include "core/column/column_nullable.h"
#include "core/column/column_string.h"
#include "core/data_type/data_type.h"
#include "core/data_type/data_type_array.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/primitive_type.h"
#include "core/string_buffer.hpp"
#include "core/string_ref.h"
#include "core/types.h"
#include "exprs/aggregate/aggregate_function.h"
#include "exprs/aggregate/aggregate_function_collect_reserve_helper.h"

namespace doris {
class Arena;

template <PrimitiveType T>
struct AggregateFunctionArrayAggData {
    static constexpr PrimitiveType PType = T;
    static constexpr bool use_native_serde = false;
    using ElementType = typename PrimitiveTypeTraits<T>::CppType;
    using ColVecType = typename PrimitiveTypeTraits<T>::ColumnType;
    using Self = AggregateFunctionArrayAggData<T>;
    MutableColumnPtr column_data;
    ColVecType* nested_column = nullptr;
    NullMap* null_map = nullptr;

    AggregateFunctionArrayAggData(const DataTypes& argument_types) {
        DataTypePtr column_type = make_nullable(argument_types[0]);
        column_data = column_type->create_column();
        null_map = &(assert_cast<ColumnNullable&>(*column_data).get_null_map_data());
        nested_column = assert_cast<ColVecType*>(
                assert_cast<ColumnNullable&>(*column_data).get_nested_column_ptr().get());
    }

    NO_INLINE void reserve_for_first_row() {
        null_map->reserve(1);
        nested_column->get_data().reserve(1);
    }

    void add(const IColumn& column, size_t row_num) {
        // Reserve both the nullable value and null-map leaves before a small group's first row.
        if (UNLIKELY(null_map->capacity() == 0)) {
            reserve_for_first_row();
        }
        DCHECK_GT(nested_column->get_data().capacity(), 0);
        const auto& col = assert_cast<const ColumnNullable&, TypeCheckOnRelease::DISABLE>(column);
        const auto& vec =
                assert_cast<const ColVecType&, TypeCheckOnRelease::DISABLE>(col.get_nested_column())
                        .get_data();
        null_map->push_back(col.get_null_map_data()[row_num]);
        nested_column->get_data().push_back(vec[row_num]);
        DCHECK(null_map->size() == nested_column->size());
    }

    void deserialize_and_merge(const IColumn& column, size_t row_num) {
        const auto& to_arr = assert_cast<const ColumnArray&, TypeCheckOnRelease::DISABLE>(column);
        const auto& offsets = to_arr.get_offsets();
        const auto start = offsets[static_cast<ssize_t>(row_num) - 1];
        const auto length = offsets[row_num] - start;
        if (length == 0) {
            return;
        }
        const auto& col_null =
                assert_cast<const ColumnNullable&, TypeCheckOnRelease::DISABLE>(to_arr.get_data());
        const auto& src_null = col_null.get_null_map_data();
        const auto& src_vec = assert_cast<const ColVecType&, TypeCheckOnRelease::DISABLE>(
                                      col_null.get_nested_column())
                                      .get_data();
        DCHECK_LE(start + length, src_null.size());
        DCHECK_EQ(src_null.size(), src_vec.size());
        if (length == 1) {
            if (UNLIKELY(null_map->capacity() == 0)) {
                reserve_for_first_row();
            }
            DCHECK_GT(nested_column->get_data().capacity(), 0);
            null_map->push_back(src_null[start]);
            nested_column->get_data().push_back(src_vec[start]);
            return;
        }
        null_map->reserve(null_map->size() + length);
        null_map->insert_assume_reserved(src_null.begin() + start,
                                         src_null.begin() + start + length);
        auto& dst_vec = nested_column->get_data();
        dst_vec.reserve(dst_vec.size() + length);
        dst_vec.insert_assume_reserved(src_vec.begin() + start, src_vec.begin() + start + length);
    }

    void reset() {
        null_map->clear();
        nested_column->clear();
    }

    void insert_result_into(IColumn& to) const {
        auto& to_arr = assert_cast<ColumnArray&, TypeCheckOnRelease::DISABLE>(to);
        auto& to_nested_col = to_arr.get_data();
        auto* col_null = assert_cast<ColumnNullable*, TypeCheckOnRelease::DISABLE>(&to_nested_col);
        auto& vec =
                assert_cast<ColVecType&, TypeCheckOnRelease::DISABLE>(col_null->get_nested_column())
                        .get_data();
        size_t num_rows = null_map->size();
        auto& nested_column_data = nested_column->get_data();
        for (size_t i = 0; i < num_rows; ++i) {
            col_null->get_null_map_data().push_back((*null_map)[i]);
            vec.push_back(nested_column_data[i]);
        }
        to_arr.get_offsets().push_back(to_nested_col.size());
    }

    void write(BufferWritable& buf) const {
        const size_t size = null_map->size();
        buf.write_binary(size);

        for (size_t i = 0; i < size; i++) {
            buf.write_binary(null_map->data()[i]);
        }

        for (size_t i = 0; i < size; i++) {
            buf.write_binary(nested_column->get_data()[i]);
        }
    }

    void read(BufferReadable& buf) {
        DCHECK(null_map);
        DCHECK(null_map->empty());
        size_t size = 0;
        buf.read_binary(size);
        null_map->resize(size);
        nested_column->reserve(size);
        for (size_t i = 0; i < size; i++) {
            buf.read_binary(null_map->data()[i]);
        }

        ElementType data_value;
        for (size_t i = 0; i < size; i++) {
            buf.read_binary(data_value);
            nested_column->get_data().push_back(data_value);
        }
    }

    void merge(const Self& rhs) {
        const size_t rows = rhs.null_map->size();
        if (rows != 0) {
            column_data->insert_range_from(*rhs.column_data, 0, rows);
        }
    }
};

template <PrimitiveType T>
    requires(is_string_type(T))
struct AggregateFunctionArrayAggData<T> {
    static constexpr PrimitiveType PType = T;
    static constexpr bool use_native_serde = false;
    using ElementType = StringRef;
    using ColVecType = ColumnString;
    using Self = AggregateFunctionArrayAggData<T>;
    MutableColumnPtr column_data;
    ColVecType* nested_column = nullptr;
    NullMap* null_map = nullptr;

    AggregateFunctionArrayAggData(const DataTypes& argument_types) {
        DataTypePtr column_type = make_nullable(argument_types[0]);
        column_data = column_type->create_column();
        null_map = &(assert_cast<ColumnNullable&>(*column_data).get_null_map_data());
        nested_column = assert_cast<ColVecType*>(
                assert_cast<ColumnNullable&>(*column_data).get_nested_column_ptr().get());
    }

    void reserve_offsets_for_first_append(size_t rows) {
        // Empty strings need offsets but no chars. Reserving offsets before insert_range_from
        // also prevents ColumnString::insert_range_from -> offsets.assign from rounding the row
        // count up before accounting for padding when offsets is empty.
        auto& offsets = nested_column->get_offsets();
        if (rows != 0 && offsets.empty()) {
            offsets.reserve(rows);
        }
    }

    NO_INLINE void reserve_for_first_row() {
        null_map->reserve(1);
        nested_column->get_offsets().reserve(1);
    }

    void add(const IColumn& column, size_t row_num) {
        if (UNLIKELY(null_map->capacity() == 0)) {
            reserve_for_first_row();
        }
        DCHECK_GT(nested_column->get_offsets().capacity(), 0);
        const auto& col = assert_cast<const ColumnNullable&, TypeCheckOnRelease::DISABLE>(column);
        const auto& vec = assert_cast<const ColVecType&, TypeCheckOnRelease::DISABLE>(
                col.get_nested_column());
        null_map->push_back(col.get_null_map_data()[row_num]);
        nested_column->insert_from(vec, row_num);
        DCHECK(null_map->size() == nested_column->size());
    }

    void deserialize_and_merge(const IColumn& column, size_t row_num) {
        const auto& to_arr = assert_cast<const ColumnArray&, TypeCheckOnRelease::DISABLE>(column);
        const auto& offsets = to_arr.get_offsets();
        const auto start = offsets[static_cast<ssize_t>(row_num) - 1];
        const auto length = offsets[row_num] - start;
        if (length == 0) {
            return;
        }
        const auto& col_null =
                assert_cast<const ColumnNullable&, TypeCheckOnRelease::DISABLE>(to_arr.get_data());
        const auto& src_null = col_null.get_null_map_data();
        DCHECK_LE(start + length, src_null.size());
        if (length == 1) {
            if (UNLIKELY(null_map->capacity() == 0)) {
                reserve_for_first_row();
            }
            DCHECK_GT(nested_column->get_offsets().capacity(), 0);
            null_map->push_back(src_null[start]);
            nested_column->insert_from(col_null.get_nested_column(), start);
            return;
        }
        null_map->reserve(null_map->size() + length);
        null_map->insert_assume_reserved(src_null.begin() + start,
                                         src_null.begin() + start + length);
        reserve_offsets_for_first_append(length);
        nested_column->insert_range_from(col_null.get_nested_column(), start, length);
    }

    void reset() {
        null_map->clear();
        nested_column->clear();
    }

    void insert_result_into(IColumn& to) const {
        auto& to_arr = assert_cast<ColumnArray&, TypeCheckOnRelease::DISABLE>(to);
        auto& to_nested_col = to_arr.get_data();
        auto* col_null = assert_cast<ColumnNullable*, TypeCheckOnRelease::DISABLE>(&to_nested_col);
        auto& vec = assert_cast<ColVecType&, TypeCheckOnRelease::DISABLE>(
                col_null->get_nested_column());
        size_t num_rows = null_map->size();
        for (size_t i = 0; i < num_rows; ++i) {
            col_null->get_null_map_data().push_back((*null_map)[i]);
            vec.insert_from(*nested_column, i);
        }
        to_arr.get_offsets().push_back(to_nested_col.size());
    }

    void write(BufferWritable& buf) const {
        const size_t size = null_map->size();
        buf.write_binary(size);
        for (size_t i = 0; i < size; i++) {
            buf.write_binary(null_map->data()[i]);
        }
        for (size_t i = 0; i < size; i++) {
            buf.write_binary(nested_column->get_data_at(i));
        }
    }

    void read(BufferReadable& buf) {
        DCHECK(null_map);
        DCHECK(null_map->empty());
        size_t size = 0;
        buf.read_binary(size);
        null_map->resize(size);
        nested_column->get_offsets().reserve(size);
        for (size_t i = 0; i < size; i++) {
            buf.read_binary(null_map->data()[i]);
        }

        StringRef s;
        for (size_t i = 0; i < size; i++) {
            buf.read_binary(s);
            nested_column->insert_data(s.data, s.size);
        }
    }

    void merge(const Self& rhs) {
        const size_t rows = rhs.null_map->size();
        if (rows == 0) {
            return;
        }
        reserve_offsets_for_first_append(rows);
        column_data->insert_range_from(*rhs.column_data, 0, rows);
    }
};

template <PrimitiveType T>
    requires(!is_string_type(T) && !is_int_or_bool(T) && !is_float_or_double(T) && !is_decimal(T) &&
             !is_date_type(T) && !is_timestamp_ns_type(T) && !is_ip(T))
struct AggregateFunctionArrayAggData<T> {
    static constexpr PrimitiveType PType = T;
    static constexpr bool use_native_serde = true;
    using ElementType = StringRef;
    using Self = AggregateFunctionArrayAggData<T>;
    MutableColumnPtr column_data;

    AggregateFunctionArrayAggData(const DataTypes& argument_types)
            : column_data(argument_types[0]->create_column()) {}

    void add(const IColumn& column, size_t row_num) {
        reserve_generic_collect_column_for_first_append<T, true>(*column_data, 1);
        column_data->insert_from(column, row_num);
    }

    void deserialize_and_merge(const IColumn& column, size_t row_num) {
        const auto& to_arr = assert_cast<const ColumnArray&, TypeCheckOnRelease::DISABLE>(column);
        const auto& to_nested_col = to_arr.get_data();
        const auto start = to_arr.get_offsets()[static_cast<ssize_t>(row_num) - 1];
        const auto length = to_arr.get_offsets()[row_num] - start;
        if (length != 0) {
            column_data->insert_range_from(to_nested_col, start, length);
        }
    }

    void reset() { column_data->clear(); }

    void insert_result_into(IColumn& to) const {
        auto& to_arr = assert_cast<ColumnArray&, TypeCheckOnRelease::DISABLE>(to);
        auto& to_nested_col = to_arr.get_data();
        to_nested_col.insert_range_from(*column_data, 0, column_data->size());
        to_arr.get_offsets().push_back(to_nested_col.size());
    }

    void write(BufferWritable& buf, const IDataType& column_type, int be_exec_version) const {
        const auto max_serialized_bytes = cast_set<size_t>(
                column_type.get_uncompressed_serialized_bytes(*column_data, be_exec_version));
        buf.resize(sizeof(UInt64) + max_serialized_bytes);
        auto* serialized_data = buf.data() + sizeof(UInt64);
        const char* end = nullptr;
        try {
            end = column_type.serialize(*column_data, serialized_data, be_exec_version);
        } catch (...) {
            buf.resize(0);
            throw;
        }
        DORIS_CHECK_LE(end, serialized_data + max_serialized_bytes);
        const auto serialized_bytes = static_cast<UInt64>(end - serialized_data);
        memcpy(buf.data(), &serialized_bytes, sizeof(serialized_bytes));
        const auto frame_bytes = sizeof(serialized_bytes) + cast_set<size_t>(serialized_bytes);
        buf.resize(frame_bytes);
        buf.add_offset(frame_bytes);
    }

    void read(BufferReadable& buf, const IDataType& column_type, int be_exec_version) {
        DORIS_CHECK(column_data->empty());
        UInt64 serialized_bytes = 0;
        buf.read_binary(serialized_bytes);
        const auto* serialized_data = buf.data();
        const auto* end = column_type.deserialize(serialized_data, &column_data, be_exec_version);
        DORIS_CHECK_EQ(end, serialized_data + serialized_bytes);
        buf.add_offset(serialized_bytes);
    }

    void merge(const Self& rhs) {
        const size_t rows = rhs.column_data->size();
        if (rows != 0) {
            column_data->insert_range_from(*rhs.column_data, 0, rows);
        }
    }
};

//ShowNull is just used to support array_agg because array_agg needs to display NULL
//todo: Supports order by sorting for array_agg
template <typename Data>
class AggregateFunctionArrayAgg final
        : public IAggregateFunctionDataHelper<Data, AggregateFunctionArrayAgg<Data>, true>,
          UnaryExpression,
          NotNullableAggregateFunction {
public:
    using Base = IAggregateFunctionDataHelper<Data, AggregateFunctionArrayAgg<Data>, true>;

    AggregateFunctionArrayAgg(const DataTypes& argument_types_)
            : Base({argument_types_}),
              return_type(std::make_shared<DataTypeArray>(make_nullable(argument_types_[0]))) {}

    std::string get_name() const override { return "array_agg"; }

    DataTypePtr get_return_type() const override { return return_type; }

    void add(AggregateDataPtr __restrict place, const IColumn** columns, ssize_t row_num,
             Arena& arena) const override {
        this->data(place).add(*columns[0], row_num);
    }

    void merge(AggregateDataPtr __restrict place, ConstAggregateDataPtr rhs,
               Arena& arena) const override {
        this->data(place).merge(this->data(rhs));
    }

    void serialize(ConstAggregateDataPtr __restrict place, BufferWritable& buf) const override {
        if constexpr (Data::use_native_serde) {
            this->data(place).write(buf, *this->argument_types[0], this->version);
        } else {
            this->data(place).write(buf);
        }
    }

    void deserialize(AggregateDataPtr __restrict place, BufferReadable& buf,
                     Arena&) const override {
        if constexpr (Data::use_native_serde) {
            this->data(place).read(buf, *this->argument_types[0], this->version);
        } else {
            this->data(place).read(buf);
        }
    }

    void insert_result_into(ConstAggregateDataPtr __restrict place, IColumn& to) const override {
        auto& to_arr = assert_cast<ColumnArray&, TypeCheckOnRelease::DISABLE>(to);
        auto& to_nested_col = to_arr.get_data();
        DCHECK(to_nested_col.is_nullable());
        this->data(place).insert_result_into(to);
    }

    void serialize_without_key_to_column(ConstAggregateDataPtr __restrict place,
                                         IColumn& to) const override {
        this->data(place).insert_result_into(to);
    }

    bool needs_deserialize_and_merge_scratch() const override { return false; }

    void deserialize_and_merge_vec(const AggregateDataPtr* places, size_t offset,
                                   AggregateDataPtr rhs, const IColumn* column, Arena& arena,
                                   const size_t num_rows) const override {
        for (size_t i = 0; i != num_rows; ++i) {
            this->data(places[i] + offset).deserialize_and_merge(*column, i);
        }
    }

    void deserialize_from_column_row(AggregateDataPtr __restrict place, const IColumn& column,
                                     size_t row, Arena&) const override {
        DCHECK_LT(row, column.size());
        this->data(place).deserialize_and_merge(column, row);
    }

    void deserialize_and_merge_from_column_range(AggregateDataPtr __restrict place,
                                                 const IColumn& column, size_t begin, size_t end,
                                                 Arena& arena) const override {
        DCHECK(end <= column.size() && begin <= end)
                << ", begin:" << begin << ", end:" << end << ", column.size():" << column.size();
        for (size_t i = begin; i <= end; ++i) {
            this->data(place).deserialize_and_merge(column, i);
        }
    }

    void deserialize_and_merge_vec_selected(const AggregateDataPtr* places, size_t offset,
                                            AggregateDataPtr rhs, const IColumn* column,
                                            Arena& arena, const size_t num_rows) const override {
        for (size_t i = 0; i != num_rows; ++i) {
            if (places[i]) {
                this->data(places[i] + offset).deserialize_and_merge(*column, i);
            }
        }
    }

    void serialize_to_column(const std::vector<AggregateDataPtr>& places, size_t offset,
                             MutableColumnPtr& dst, const size_t num_rows) const override {
        for (size_t i = 0; i != num_rows; ++i) {
            Data& data_ = this->data(places[i] + offset);
            data_.insert_result_into(*dst);
        }
    }

    void streaming_agg_serialize_to_column(const IColumn** columns, MutableColumnPtr& dst,
                                           const size_t num_rows, Arena& arena) const override {
        if constexpr (is_string_type(Data::PType)) {
            check_array_nullable_string_column_type(*dst, true);
        }
        auto& to_arr = assert_cast<ColumnArray&>(*dst);
        auto& to_nested_col = to_arr.get_data();
        DCHECK(num_rows == columns[0]->size());
        auto* col_null = assert_cast<ColumnNullable*>(&to_nested_col);
        const auto& col_src = assert_cast<const ColumnNullable&>(*(columns[0]));

        for (size_t i = 0; i < num_rows; ++i) {
            col_null->get_null_map_data().push_back(col_src.get_null_map_data()[i]);
            if constexpr (is_string_type(Data::PType)) {
                auto& vec = assert_cast<ColumnString&, TypeCheckOnRelease::DISABLE>(
                        col_null->get_nested_column());
                const auto& vec_src = assert_cast<const ColumnString&, TypeCheckOnRelease::DISABLE>(
                        col_src.get_nested_column());
                vec.insert_from(vec_src, i);
            } else if constexpr (!is_string_type(Data::PType) && !is_int_or_bool(Data::PType) &&
                                 !is_float_or_double(Data::PType) && !is_decimal(Data::PType) &&
                                 !is_date_type(Data::PType) && !is_timestamp_ns_type(Data::PType) &&
                                 !is_ip(Data::PType)) {
                auto& vec = col_null->get_nested_column();
                vec.insert_from(col_src.get_nested_column(), i);
            } else {
                using ColVecType = typename PrimitiveTypeTraits<Data::PType>::ColumnType;
                auto& vec = assert_cast<ColVecType&, TypeCheckOnRelease::DISABLE>(
                                    col_null->get_nested_column())
                                    .get_data();
                auto& vec_src = assert_cast<const ColVecType&, TypeCheckOnRelease::DISABLE>(
                                        col_src.get_nested_column())
                                        .get_data();
                vec.push_back(vec_src[i]);
            }
            to_arr.get_offsets().push_back(to_nested_col.size());
        }
    }

    MutableColumnPtr create_serialize_column() const override {
        return get_serialized_type()->create_column();
    }

    DataTypePtr get_serialized_type() const override { return return_type; }

    void check_input_columns_type(const IColumn** columns) const override {
        IAggregateFunction::check_input_columns_type(columns);
        if constexpr (is_string_type(Data::PType)) {
            const auto* nullable_column = check_and_get_column<ColumnNullable>(*columns[0]);
            if (UNLIKELY(nullable_column == nullptr)) {
                throw doris::Exception(Status::InternalError(
                        "Aggregate function {} argument 0 type check failed: Column type {} is "
                        "not ColumnNullable",
                        get_name(), columns[0]->get_name()));
            }
            this->template check_argument_column_type<ColumnString>(
                    &nullable_column->get_nested_column());
        }
    }

    void check_result_column_type(const IColumn& to) const override {
        IAggregateFunction::check_result_column_type(to);
        if constexpr (is_string_type(Data::PType)) {
            check_array_nullable_string_column_type(to, true);
        }
    }

private:
    void check_array_nullable_string_column_type(const IColumn& column,
                                                 bool is_result_column) const {
        const auto* array_column = check_and_get_column<ColumnArray>(column);
        if (UNLIKELY(array_column == nullptr)) {
            throw doris::Exception(Status::InternalError(
                    "Aggregate function {} {} type check failed: Column type {} is not "
                    "ColumnArray",
                    get_name(), is_result_column ? "result" : "argument", column.get_name()));
        }

        const auto& nested_column = array_column->get_data();
        const auto* nullable_column = check_and_get_column<ColumnNullable>(nested_column);
        if (UNLIKELY(nullable_column == nullptr)) {
            throw doris::Exception(Status::InternalError(
                    "Aggregate function {} {} type check failed: Column type {} is not "
                    "ColumnNullable",
                    get_name(), is_result_column ? "result" : "argument",
                    nested_column.get_name()));
        }
        this->template check_result_column_type_as<ColumnString>(
                nullable_column->get_nested_column());
    }

    DataTypePtr return_type;
};

} // namespace doris
