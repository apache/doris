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

#include "testutil/percentile_approx.h"

#include "agent/be_exec_version_manager.h"
#include "common/logging.h"
#include "core/arena.h"
#include "core/column/column_string.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_agg_state.h"
#include "core/data_type/data_type_number.h"
#include "core/string_buffer.hpp"
#include "exprs/aggregate/aggregate_function.h"
#include "exprs/aggregate/aggregate_function_simple_factory.h"
#include "exprs/aggregate/aggregate_function_state_union.h"

namespace doris::testutil {

static AggregateFunctionPtr make_percentile_approx() {
    auto double_type = std::make_shared<DataTypeFloat64>();
    auto fn = AggregateFunctionSimpleFactory::instance().get(
            "percentile_approx", {double_type, double_type}, double_type, false,
            BeExecVersionManager::get_newest_version(), {.column_names = {}});
    DCHECK(fn != nullptr);
    fn->set_version(BeExecVersionManager::get_newest_version());
    return fn;
}

AggregateFunctionPtr make_percentile_approx_union() {
    auto double_type = std::make_shared<DataTypeFloat64>();
    auto state_type = std::make_shared<DataTypeAggState>(
            DataTypes {double_type, double_type}, false, "percentile_approx",
            BeExecVersionManager::get_newest_version(), double_type);
    return AggregateStateUnion::create(make_percentile_approx(), {state_type}, state_type);
}

std::string serialize_percentile_approx_partial(double start_value, size_t count) {
    auto fn = make_percentile_approx();
    auto values = ColumnFloat64::create();
    auto quantiles = ColumnFloat64::create();
    for (size_t i = 0; i < count; ++i) {
        values->insert_value(start_value + static_cast<double>(i));
        quantiles->insert_value(0.5);
    }
    const IColumn* cols[] = {values.get(), quantiles.get()};
    Arena arena;
    AggregateFunctionGuard state(fn.get());
    fn->add_batch_single_place(count, state.data(), cols, arena);
    auto out = ColumnString::create();
    fn->serialize_without_key_to_column(state.data(), *out);
    return out->get_data_at(0).to_string();
}

double read_serialized_percentile_approx(StringRef serialized) {
    auto fn = make_percentile_approx();
    Arena arena;
    AggregateFunctionGuard state(fn.get());
    VectorBufferReader reader(serialized);
    fn->deserialize(state.data(), reader, arena);
    auto res_col = ColumnFloat64::create();
    fn->insert_result_into(state.data(), *res_col);
    return res_col->get_element(0);
}

} // namespace doris::testutil
