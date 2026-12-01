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

#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
#include <unordered_map>

#include "core/column/column_decimal.h"
#include "core/column/column_string.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_decimal.h"
#include "core/types.h"
#include "core/wide_integer.h"
#include "exprs/aggregate/aggregate_function.h"
#include "exprs/aggregate/aggregate_function_simple_factory.h"

// TODO: optimize count=0
// TODO: support datetime
// TODO: support foreach

namespace doris {

struct LinearHistogramNumber {
    wide::Int256 unscaled = 0;
    UInt32 scale = 0;
    double floating = 0;
    bool is_floating = false;
    bool operator==(const LinearHistogramNumber&) const = default;
};

LinearHistogramNumber read_linear_histogram_number(const IColumn& column, size_t row,
                                                   PrimitiveType type, UInt32 scale);
void check_linear_histogram_column(const IColumn& column, PrimitiveType type);

class LinearHistogramData {
public:
    void reset();
    void set_parameters(const LinearHistogramNumber& interval, const LinearHistogramNumber& offset);
    void add_fixed(const wide::Int256& value, UInt32 scale);
    void add_floating(double value, bool is_float32);
    void merge(const LinearHistogramData& rhs);
    void write(BufferWritable& buf) const;
    void read(BufferReadable& buf);
    void insert_result_into(IColumn& to) const;

private:
    // Decimal256 rescaling needs up to 152 digits, plus 10 for the bucket key.
    // For example, an integral DECIMAL(76,0) width can meet a DECIMAL(76,76) value.
    using Wide = wide::integer<1024, signed>;
    static Wide power_of_ten(UInt32 scale);
    static std::string decimal_text(Wide value, UInt32 scale);
    static void check_key(const Wide& key);
    Wide exact_boundary(int64_t key) const;
    template <typename Float>
    Float floating_boundary(int64_t key) const;
    template <typename Float>
    int32_t floating_key(Float value) const;
    bool same_parameters(const LinearHistogramData& rhs) const;

    bool parameters_cached = false;
    LinearHistogramNumber cached_interval;
    LinearHistogramNumber cached_offset;
    bool initialized = false;
    bool exact = false;
    UInt32 boundary_scale = 0;
    Wide exact_interval = 0;
    Wide exact_offset = 0;
    double interval = 0;
    double offset = 0;
    std::unordered_map<int32_t, size_t,
                       decltype([](int32_t key) { return static_cast<size_t>(key); })>
            buckets;
};

template <PrimitiveType T>
struct AggregateFunctionLinearHistogramData : LinearHistogramData {};

class AggregateFunctionLinearHistogramConsts {
public:
    const static std::string NAME;
};

template <PrimitiveType T, typename Data, bool has_offset>
class AggregateFunctionLinearHistogram final
        : public IAggregateFunctionDataHelper<
                  Data, AggregateFunctionLinearHistogram<T, Data, has_offset>>,
          MultiExpression,
          NotNullableAggregateFunction {
public:
    using ColVecType = typename PrimitiveTypeTraits<T>::ColumnType;

    AggregateFunctionLinearHistogram(const DataTypes& argument_types_)
            : IAggregateFunctionDataHelper<Data,
                                           AggregateFunctionLinearHistogram<T, Data, has_offset>>(
                      argument_types_),
              scale(get_decimal_scale(*argument_types_[0])),
              interval_type(argument_types_[1]->get_primitive_type()),
              interval_scale(get_decimal_scale(*argument_types_[1])) {
        if constexpr (has_offset) {
            offset_type = argument_types_[2]->get_primitive_type();
            offset_scale = get_decimal_scale(*argument_types_[2]);
        }
    }

    std::string get_name() const override { return AggregateFunctionLinearHistogramConsts::NAME; }
    DataTypePtr get_return_type() const override { return std::make_shared<DataTypeString>(); }

    void add(AggregateDataPtr __restrict place, const IColumn** columns, ssize_t row_num,
             Arena&) const override {
        auto width =
                read_linear_histogram_number(*columns[1], row_num, interval_type, interval_scale);
        LinearHistogramNumber origin;
        if constexpr (has_offset) {
            origin = read_linear_histogram_number(*columns[2], row_num, offset_type, offset_scale);
        }
        auto& data = this->data(place);
        data.set_parameters(width, origin);
        const auto& value = assert_cast<const ColVecType&, TypeCheckOnRelease::DISABLE>(*columns[0])
                                    .get_data()[row_num];
        // The input's result type controls comparison; do not infer a decimal
        // scale from its floating value (0.3 and the preceding ULP are distinct).
        if constexpr (T == TYPE_FLOAT || T == TYPE_DOUBLE) {
            data.add_floating(value, T == TYPE_FLOAT);
        } else if constexpr (T == TYPE_DECIMALV2) {
            data.add_fixed(wide::Int256(value.value()), scale);
        } else if constexpr (is_decimal(T)) {
            data.add_fixed(wide::Int256(value.value), scale);
        } else {
            data.add_fixed(wide::Int256(value), 0);
        }
    }

    void check_input_columns_type(const IColumn** columns) const override {
        this->template check_argument_column_type<ColVecType>(columns[0]);
        check_linear_histogram_column(*columns[1], interval_type);
        if constexpr (has_offset) {
            check_linear_histogram_column(*columns[2], offset_type);
        }
    }

    void reset(AggregateDataPtr place) const override { this->data(place).reset(); }
    void merge(AggregateDataPtr __restrict place, ConstAggregateDataPtr rhs,
               Arena&) const override {
        this->data(place).merge(this->data(rhs));
    }
    void serialize(ConstAggregateDataPtr __restrict place, BufferWritable& buf) const override {
        this->data(place).write(buf);
    }
    void deserialize(AggregateDataPtr __restrict place, BufferReadable& buf,
                     Arena&) const override {
        this->data(place).read(buf);
    }
    void insert_result_into(ConstAggregateDataPtr __restrict place, IColumn& to) const override {
        this->data(place).insert_result_into(to);
    }
    void check_result_column_type(const IColumn& to) const override {
        IAggregateFunction::check_result_column_type(to);
        this->template check_result_column_type_as<ColumnString>(to);
    }

private:
    UInt32 scale;
    PrimitiveType interval_type;
    UInt32 interval_scale;
    PrimitiveType offset_type = TYPE_INT;
    UInt32 offset_scale = 0;
};

} // namespace doris
