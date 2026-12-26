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

#include <glog/logging.h>

#include <boost/iterator/iterator_facade.hpp>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
#include <string_view>
#include <type_traits>

#include "core/column/column_complex.h"
#include "core/column/column_nullable.h"
#include "core/column/column_string.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_bitmap.h"
#include "core/data_type/data_type_number.h"
#include "core/types.h"
#include "core/value/bitmap_value.h"
#include "exprs/aggregate/aggregate_function.h"
#include "util/bitmap_expr_calculation.h"
#include "util/bitmap_intersect.h"

namespace doris {
class Arena;
class BufferReadable;
class BufferWritable;
class IColumn;

template <PrimitiveType T>
struct AggOrthBitmapBaseData {
public:
    using ColVecData =
            std::conditional_t<is_int_or_bool(T) || is_float_or_double(T),
                               typename PrimitiveTypeTraits<T>::ColumnType, ColumnString>;
    static constexpr bool has_key_columns = true;

    void reset() {
        bitmap = {};
        first_init = true;
    }

    void add(const IColumn** columns, size_t row_num) {
        const auto& bitmap_col =
                assert_cast<const ColumnBitmap&, TypeCheckOnRelease::DISABLE>(*columns[0]);
        const auto& data_col =
                assert_cast<const ColVecData&, TypeCheckOnRelease::DISABLE>(*columns[1]);
        const auto& bitmap_value = bitmap_col.get_element(row_num);

        if constexpr (is_int_or_bool(T) || is_float_or_double(T)) {
            bitmap.update(data_col.get_element(row_num), bitmap_value);
        } else {
            // TODO: rethink here we really need to do a virtual function call
            auto sr = data_col.get_data_at(row_num);
            bitmap.update(std::string_view {sr.data, sr.size}, bitmap_value);
        }
    }

    void init_add_key(const IColumn** columns, size_t row_num, int argument_size) {
        if (first_init) {
            DCHECK(argument_size > 1);
            for (int idx = 2; idx < argument_size; ++idx) {
                const auto& col =
                        assert_cast<const ColVecData&, TypeCheckOnRelease::DISABLE>(*columns[idx]);
                if constexpr (is_int_or_bool(T) || is_float_or_double(T)) {
                    bitmap.add_key(col.get_element(row_num));
                } else {
                    auto sr = col.get_data_at(row_num);
                    bitmap.add_key(std::string_view {sr.data, sr.size});
                }
            }
            first_init = false;
        }
    }

protected:
    doris::BitmapIntersect<
            std::conditional_t<is_int_or_bool(T) || is_float_or_double(T),
                               typename PrimitiveTypeTraits<T>::CppType, std::string_view>>
            bitmap;
    bool first_init = true;
};

template <PrimitiveType T>
struct AggOrthBitMapIntersect : public AggOrthBitmapBaseData<T> {
public:
    static constexpr auto name = "orthogonal_bitmap_intersect";

    static DataTypePtr get_return_type() { return std::make_shared<DataTypeBitMap>(); }

    void reset() {
        AggOrthBitmapBaseData<T>::reset();
        result.reset();
    }

    void merge(const AggOrthBitMapIntersect& rhs) {
        if (rhs.first_init) {
            return;
        }
        result |= rhs.result;
        AggOrthBitmapBaseData<T>::first_init = false;
    }

    void write(BufferWritable& buf) {
        buf.write_binary(AggOrthBitmapBaseData<T>::first_init);
        // After read() or merge() the local map is empty and result already holds
        // the restored bitmap. Recomputing intersect() on that empty map would
        // serialize an empty bitmap.
        if (!AggOrthBitmapBaseData<T>::bitmap.empty()) {
            result = AggOrthBitmapBaseData<T>::bitmap.intersect();
        }
        DataTypeBitMap::serialize_as_stream(result, buf);
    }

    void read(BufferReadable& buf) {
        buf.read_binary(AggOrthBitmapBaseData<T>::first_init);
        DataTypeBitMap::deserialize_as_stream(result, buf);
    }

    void get(IColumn& to) const {
        auto& column = assert_cast<ColumnBitmap&, TypeCheckOnRelease::DISABLE>(to);
        // A finished two-phase state keeps the merged bitmap and has no local keys.
        // result.empty() cannot tell that empty bitmap from a one-phase state that
        // has not computed the intersection yet.
        column.get_data().emplace_back(AggOrthBitmapBaseData<T>::bitmap.empty()
                                               ? result
                                               : AggOrthBitmapBaseData<T>::bitmap.intersect());
    }

private:
    BitmapValue result;
};

template <PrimitiveType T>
struct AggIntersectCount : public AggOrthBitmapBaseData<T> {
public:
    static constexpr auto name = "intersect_count";

    static DataTypePtr get_return_type() { return std::make_shared<DataTypeInt64>(); }

    void merge(const AggIntersectCount& rhs) {
        if (rhs.first_init) {
            return;
        }
        if (!AggOrthBitmapBaseData<T>::first_init) {
            if (UNLIKELY(!AggOrthBitmapBaseData<T>::bitmap.has_same_keys(rhs.bitmap))) {
                throw Exception(ErrorCode::INVALID_ARGUMENT,
                                "intersect_count aggregate states have incompatible filter values");
            }
        }
        AggOrthBitmapBaseData<T>::bitmap.merge(rhs.bitmap);
        AggOrthBitmapBaseData<T>::first_init = false;
    }

    void write(BufferWritable& buf) {
        buf.write_binary(AggOrthBitmapBaseData<T>::first_init);
        std::string data;
        data.resize(AggOrthBitmapBaseData<T>::bitmap.size());
        AggOrthBitmapBaseData<T>::bitmap.serialize(data.data());
        buf.write_binary(data);
    }

    void read(BufferReadable& buf) {
        buf.read_binary(AggOrthBitmapBaseData<T>::first_init);
        std::string data;
        buf.read_binary(data);
        AggOrthBitmapBaseData<T>::bitmap.deserialize(data.data());
    }

    void get(IColumn& to) const {
        auto& column = assert_cast<ColumnInt64&, TypeCheckOnRelease::DISABLE>(to);
        column.get_data().emplace_back(AggOrthBitmapBaseData<T>::bitmap.intersect_count());
    }
};

template <PrimitiveType T>
struct AggOrthBitMapIntersectCount : public AggOrthBitmapBaseData<T> {
public:
    static constexpr auto name = "orthogonal_bitmap_intersect_count";

    static DataTypePtr get_return_type() { return std::make_shared<DataTypeInt64>(); }

    void reset() {
        AggOrthBitmapBaseData<T>::reset();
        result = 0;
    }

    void merge(const AggOrthBitMapIntersectCount& rhs) {
        if (rhs.first_init) {
            return;
        }
        result += rhs.result;
        AggOrthBitmapBaseData<T>::first_init = false;
    }

    void write(BufferWritable& buf) {
        buf.write_binary(AggOrthBitmapBaseData<T>::first_init);
        // After read() or merge() the local map is empty and result already holds
        // the restored count. Recomputing intersect_count() on that empty map
        // would serialize 0.
        if (!AggOrthBitmapBaseData<T>::bitmap.empty()) {
            result = AggOrthBitmapBaseData<T>::bitmap.intersect_count();
        }
        buf.write_binary(result);
    }

    void read(BufferReadable& buf) {
        buf.read_binary(AggOrthBitmapBaseData<T>::first_init);
        buf.read_binary(result);
    }

    void get(IColumn& to) const {
        auto& column = assert_cast<ColumnInt64&, TypeCheckOnRelease::DISABLE>(to);
        column.get_data().emplace_back(result ? result
                                              : AggOrthBitmapBaseData<T>::bitmap.intersect_count());
    }

private:
    Int64 result = 0;
};

template <PrimitiveType T>
struct AggOrthBitmapExprCalBaseData {
public:
    using ColVecData =
            std::conditional_t<is_int_or_bool(T) || is_float_or_double(T),
                               typename PrimitiveTypeTraits<T>::ColumnType, ColumnString>;
    static constexpr bool has_key_columns = true;
    static constexpr bool requires_non_null_formula = true;

    void add(const IColumn** columns, size_t row_num) {
        const auto& bitmap_col =
                assert_cast<const ColumnBitmap&, TypeCheckOnRelease::DISABLE>(*columns[0]);
        const auto& data_col =
                assert_cast<const ColVecData&, TypeCheckOnRelease::DISABLE>(*columns[1]);
        const auto& bitmap_value = bitmap_col.get_element(row_num);
        std::string update_key = data_col.get_data_at(row_num).to_string();
        bitmap_expr_cal.update(update_key, bitmap_value);
    }

    void init_add_key(const IColumn** columns, size_t row_num, int argument_size) {
        if (first_init) {
            DCHECK(argument_size > 1);
            const auto& col =
                    assert_cast<const ColumnString&, TypeCheckOnRelease::DISABLE>(*columns[2]);
            std::string expr = col.get_data_at(row_num).to_string();
            bitmap_expr_cal.bitmap_calculation_init(expr);
            first_init = false;
        }
    }

    void reset() {
        bitmap_expr_cal = {};
        first_init = true;
    }

protected:
    doris::BitmapExprCalculation bitmap_expr_cal;
    bool first_init = true;
};

template <PrimitiveType T>
struct AggOrthBitMapExprCal : public AggOrthBitmapExprCalBaseData<T> {
public:
    static constexpr auto name = "orthogonal_bitmap_expr_calculate";

    static DataTypePtr get_return_type() { return std::make_shared<DataTypeBitMap>(); }

    void merge(const AggOrthBitMapExprCal& rhs) {
        if (rhs.first_init) {
            return;
        }
        result |= rhs.result;
    }

    void write(BufferWritable& buf) {
        buf.write_binary(AggOrthBitmapExprCalBaseData<T>::first_init);
        // After read() or merge() the formula and key map are gone. result already
        // holds the restored bitmap. bitmap_calculate() would read a missing key.
        if (!this->bitmap_expr_cal.empty()) {
            result = AggOrthBitmapExprCalBaseData<T>::bitmap_expr_cal.bitmap_calculate();
        }
        DataTypeBitMap::serialize_as_stream(result, buf);
    }

    void read(BufferReadable& buf) {
        buf.read_binary(AggOrthBitmapExprCalBaseData<T>::first_init);
        DataTypeBitMap::deserialize_as_stream(result, buf);
    }

    void get(IColumn& to) const {
        auto& column = assert_cast<ColumnBitmap&, TypeCheckOnRelease::DISABLE>(to);
        // After read(), the formula and key map are gone. result.empty() is not a
        // reliable "not computed yet" flag for an empty merged bitmap.
        column.get_data().emplace_back(
                this->bitmap_expr_cal.empty() ? result : this->bitmap_expr_cal.bitmap_calculate());
    }

    void reset() {
        AggOrthBitmapExprCalBaseData<T>::reset();
        result.reset();
    }

private:
    BitmapValue result;
};

template <PrimitiveType T>
struct AggOrthBitMapExprCalCount : public AggOrthBitmapExprCalBaseData<T> {
public:
    static constexpr auto name = "orthogonal_bitmap_expr_calculate_count";

    static DataTypePtr get_return_type() { return std::make_shared<DataTypeInt64>(); }

    void merge(const AggOrthBitMapExprCalCount& rhs) {
        if (rhs.first_init) {
            return;
        }
        result += rhs.result;
    }

    void write(BufferWritable& buf) {
        buf.write_binary(AggOrthBitmapExprCalBaseData<T>::first_init);
        // After read() or merge() the formula and key map are gone. result already
        // holds the restored count. Recomputing on that empty map would serialize 0.
        if (!this->bitmap_expr_cal.empty()) {
            result = AggOrthBitmapExprCalBaseData<T>::bitmap_expr_cal.bitmap_calculate_count();
        }
        buf.write_binary(result);
    }

    void read(BufferReadable& buf) {
        buf.read_binary(AggOrthBitmapExprCalBaseData<T>::first_init);
        buf.read_binary(result);
    }

    void get(IColumn& to) const {
        auto& column = assert_cast<ColumnInt64&, TypeCheckOnRelease::DISABLE>(to);
        column.get_data().emplace_back(result ? result
                                              : this->bitmap_expr_cal.bitmap_calculate_count());
    }

    void reset() {
        AggOrthBitmapExprCalBaseData<T>::reset();
        result = 0;
    }

private:
    int64_t result = 0;
};

struct OrthBitmapUnionCountData {
    static constexpr auto name = "orthogonal_bitmap_union_count";
    static constexpr bool has_key_columns = false;

    static DataTypePtr get_return_type() { return std::make_shared<DataTypeInt64>(); }
    // Here no need doing anything, so only given an function declaration
    void init_add_key(const IColumn** columns, size_t row_num, int argument_size) {}

    void add(const IColumn** columns, size_t row_num) {
        const auto& column =
                assert_cast<const ColumnBitmap&, TypeCheckOnRelease::DISABLE>(*columns[0]);
        value |= column.get_data()[row_num];
    }
    void merge(const OrthBitmapUnionCountData& rhs) { result += rhs.result; }

    void write(BufferWritable& buf) {
        result = value.cardinality();
        buf.write_binary(result);
    }

    void read(BufferReadable& buf) { buf.read_binary(result); }

    void get(IColumn& to) const {
        auto& column = assert_cast<ColumnInt64&, TypeCheckOnRelease::DISABLE>(to);
        column.get_data().emplace_back(result ? result : value.cardinality());
    }

    void reset() {
        value.reset();
        result = 0;
    }

private:
    BitmapValue value;
    int64_t result = 0;
};

template <typename Impl, typename ExprTag = VarargsExpression>
class AggFunctionOrthBitmapFunc final
        : public IAggregateFunctionDataHelper<Impl, AggFunctionOrthBitmapFunc<Impl, ExprTag>>,
          ExprTag,
          NullableAggregateFunction {
public:
    String get_name() const override { return Impl::name; }

    AggFunctionOrthBitmapFunc(const DataTypes& argument_types_)
            : IAggregateFunctionDataHelper<Impl, AggFunctionOrthBitmapFunc<Impl, ExprTag>>(
                      argument_types_),
              // The number of arguments will not exceed the size of an int
              _argument_size(int(argument_types_.size())) {}

    DataTypePtr get_return_type() const override { return Impl::get_return_type(); }

    void check_nullable_input_columns(const IColumn** columns) const {
        if constexpr (requires { Impl::requires_non_null_formula; }) {
            // The formula is constant, so its first value represents the entire input block.
            const auto* formula = check_and_get_column<ColumnNullable>(*columns[2]);
            if (formula != nullptr && !formula->empty() && formula->is_null_at(0)) {
                throw Exception(Status::InvalidArgument("The third argument of {} must not be null",
                                                        get_name()));
            }
        }
    }

    void reset(AggregateDataPtr __restrict place) const override { this->data(place).reset(); }

    void add(AggregateDataPtr __restrict place, const IColumn** columns, ssize_t row_num,
             Arena&) const override {
        this->data(place).init_add_key(columns, row_num, _argument_size);
        this->data(place).add(columns, row_num);
    }

    void check_input_columns_type(const IColumn** columns) const override {
        this->template check_argument_column_type<ColumnBitmap>(columns[0]);
        if constexpr (Impl::has_key_columns) {
            if (UNLIKELY(_argument_size < 2)) {
                throw doris::Exception(Status::InternalError(
                        "Aggregate function {} input type check failed: expected at least 2 "
                        "arguments, but got {}",
                        get_name(), _argument_size));
            }
            for (int i = 1; i < _argument_size; ++i) {
                this->template check_argument_column_type<typename Impl::ColVecData>(columns[i]);
            }
        }
    }

    void merge(AggregateDataPtr __restrict place, ConstAggregateDataPtr rhs,
               Arena&) const override {
        this->data(place).merge(this->data(rhs));
    }

    void serialize(ConstAggregateDataPtr __restrict place, BufferWritable& buf) const override {
        // place is essentially an AggregateDataPtr, passed as a ConstAggregateDataPtr.
        // todo: rethink the write method to determine whether const_cast is necessary.
        this->data(const_cast<AggregateDataPtr>(place)).write(buf);
    }

    void deserialize(AggregateDataPtr __restrict place, BufferReadable& buf,
                     Arena&) const override {
        this->data(place).read(buf);
    }

    void insert_result_into(ConstAggregateDataPtr __restrict place, IColumn& to) const override {
        this->data(place).get(to);
    }

private:
    int _argument_size;
};
} // namespace doris
