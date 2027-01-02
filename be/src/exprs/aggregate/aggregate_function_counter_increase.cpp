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

#include "exprs/aggregate/aggregate_function_counter_increase.h"

#include <string>

#include "core/data_type/data_type.h"
#include "exprs/aggregate/aggregate_function_simple_factory.h"
#include "exprs/aggregate/helpers.h"

namespace doris {

AggregateFunctionPtr create_aggregate_function_counter_increase(const std::string& name,
                                                                const DataTypes& argument_types,
                                                                const DataTypePtr& result_type,
                                                                const bool result_is_nullable,
                                                                const AggregateFunctionAttr& attr) {
    switch (argument_types[1]->get_primitive_type()) {
    case TYPE_DATETIMEV2:
        return creator_without_type::create<AggregateFunctionCounterIncrease<TYPE_DATETIMEV2>>(
                argument_types, result_is_nullable, attr);
    case TYPE_TIMESTAMP_NS:
        return creator_without_type::create<AggregateFunctionCounterIncrease<TYPE_TIMESTAMP_NS>>(
                argument_types, result_is_nullable, attr);
    case TYPE_TIMESTAMPTZ:
        return creator_without_type::create<AggregateFunctionCounterIncrease<TYPE_TIMESTAMPTZ>>(
                argument_types, result_is_nullable, attr);
    default:
        return nullptr;
    }
}

void register_aggregate_function_counter_increase(AggregateFunctionSimpleFactory& factory) {
    factory.register_function_both("counter_increase", create_aggregate_function_counter_increase);
}

} // namespace doris
