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

#include <rapidjson/encodings.h>
#include <rapidjson/prettywriter.h>
#include <rapidjson/stringbuffer.h>
#include <rapidjson/writer.h>

#include <cstdint>
#include <string>

#include "vec/aggregate_functions/aggregate_function.h"
#include "vec/aggregate_functions/aggregate_function_approx_top.h"
#include "vec/columns/column.h"
#include "vec/columns/column_array.h"
#include "vec/columns/column_string.h"
#include "vec/columns/column_struct.h"
#include "vec/columns/column_vector.h"
#include "vec/columns/columns_number.h"
#include "vec/common/assert_cast.h"
#include "vec/common/space_saving.h"
#include "vec/common/string_ref.h"
#include "vec/core/types.h"
#include "vec/data_types/data_type_array.h"
#include "vec/data_types/data_type_ipv4.h"
#include "vec/data_types/data_type_struct.h"
#include "vec/io/io_helper.h"

namespace doris::vectorized {

template <typename T, typename TResult, typename Data>
class AggregateFunctionApproxTopSum final
        : public IAggregateFunctionDataHelper<Data,
                                              AggregateFunctionApproxTopSum<T, TResult, Data>>,
          AggregateFunctionApproxTop {
private:
    using ColVecType = ColumnVector<T>;

public:
    AggregateFunctionApproxTopSum(const std::vector<std::string>& column_names,
                                  const DataTypes& argument_types_)
            : IAggregateFunctionDataHelper<Data, AggregateFunctionApproxTopSum<T, TResult, Data>>(
                      argument_types_),
              AggregateFunctionApproxTop(column_names, argument_types_.size()) {}

    String get_name() const override { return "approx_top_sum"; }

    DataTypePtr get_return_type() const override { return std::make_shared<DataTypeString>(); }

    void serialize(ConstAggregateDataPtr __restrict place, BufferWritable& buf) const override {
        this->data(place).write(buf);
    }

    void deserialize(AggregateDataPtr __restrict place, BufferReadable& buf,
                     Arena*) const override {
        this->data(place).read(buf);
    }

    void add(AggregateDataPtr __restrict place, const IColumn** columns, ssize_t row_num,
             Arena* arena) const override {
        auto& state = this->data(place);
        init_state_if_needed(state, columns, row_num, this->get_argument_types());

        StringRef str_serialized = serialize_keys(columns, row_num, arena);
        // The last key is the value to sum.
        const auto& column = assert_cast<const ColVecType&, TypeCheckOnRelease::DISABLE>(
                *columns[_keys_size - 1]);
        state.value.insert(str_serialized, TResult(column.get_data()[row_num]));
        arena->rollback(str_serialized.size);
    }

    void add_many(AggregateDataPtr __restrict place, const IColumn** columns,
                  std::vector<int>& rows, Arena* arena) const override {
        for (auto row : rows) {
            add(place, columns, row, arena);
        }
    }

    void reset(AggregateDataPtr __restrict place) const override { this->data(place).reset(); }

    void merge(AggregateDataPtr __restrict place, ConstAggregateDataPtr rhs,
               Arena*) const override {
        this->data(place).merge(this->data(rhs));
    }

    void insert_result_into(ConstAggregateDataPtr __restrict place, IColumn& to) const override {
        this->data(place).insert_result_into(to, this->get_argument_types(), "sum");
    }
};

template <typename T>
struct TopSumSimple {
    using ResultType = T;
    using AggregateDataType = AggregateFunctionTopKGenericData;
    using Function = AggregateFunctionApproxTopSum<T, ResultType, AggregateDataType>;
};

template <typename T>
using AggregateFunctionApproxTopSumSimple = typename TopSumSimple<T>::Function;

} // namespace doris::vectorized