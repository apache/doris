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

#include "common/status.h"
#include "core/column/column.h"
#include "core/data_type/data_type.h"
#include "core/types.h"
#include "exprs/aggregate/aggregate_function.h"
#include "udf/python/python_env.h"
#include "udf/python/python_udaf_client.h"
#include "udf/python/python_udf_meta.h"

namespace doris {
class PythonFunctionRuntime;
class RuntimeState;
struct UserFunctionCacheEntry;

/**
 * Aggregate state data for Python UDAF
 *
 * Python UDAF state is managed remotely (in Python server).
 * We cache serialized state for shuffle/merge operations (similar to Java UDAF).
 */
struct AggregatePythonUDAFData {
    std::string serialize_data;

    AggregatePythonUDAFData() = default;
    ~AggregatePythonUDAFData() = default;

    void read(BufferReadable& buf);
};

/**
 * Python UDAF Aggregate Function
 *
 * Implements Snowflake-style UDAF pattern:
 * - __init__(): Initialize aggregate state
 * - aggregate_state: Property returning serializable state
 * - accumulate(*args): Add input to state
 * - merge(other_state): Combine two states
 * - finish(): Get final result
 *
 * Communication with Python server via PythonUDAFClient using Arrow Flight.
 * Each cloned task instance owns a single PythonUDAFClient shared by all groups in that task.
 */
class AggregatePythonUDAF final
        : public IAggregateFunctionDataHelper<AggregatePythonUDAFData, AggregatePythonUDAF>,
          VarargsExpression,
          NullableAggregateFunction {
public:
    ENABLE_FACTORY_CREATOR(AggregatePythonUDAF);

    AggregatePythonUDAF(const TFunction& fn, const DataTypes& argument_types_,
                        const DataTypePtr& return_type)
            : IAggregateFunctionDataHelper(argument_types_), _fn(fn), _return_type(return_type) {}

    ~AggregatePythonUDAF() override = default;

    static AggregateFunctionPtr create(const TFunction& fn, const DataTypes& argument_types_,
                                       const DataTypePtr& return_type) {
        return std::make_shared<AggregatePythonUDAF>(fn, argument_types_, return_type);
    }

    String get_name() const override { return _fn.name.function_name; }

    DataTypePtr get_return_type() const override { return _return_type; }

    /**
     * Initialize function metadata, runtime handle, and Arrow Flight schema on the template instance.
     */
    Status open(RuntimeState* state);

    /**
     * Clone an opened template instance for a pipeline task and acquire its dedicated client.
     *
     * Each cloned task instance acquires its own PythonUDAFClient from _runtime so concurrent
     * pipeline tasks can spread across different workers in the process pool instead of
     * serializing on a single client's gRPC stream and mutex.
     */
    Status clone(AggregateFunctionPtr* out) const;

    /**
     * Create aggregate state in Python server
     */
    void create(AggregateDataPtr __restrict place) const override;

    /**
     * Destroy aggregate state in Python server
     */
    void destroy(AggregateDataPtr __restrict place) const noexcept override;

    /**
     * Add single row to aggregate state
     */
    void add(AggregateDataPtr __restrict place, const IColumn** columns, ssize_t row_num,
             Arena&) const override;

    /**
     * Add batch of rows to multiple aggregate states (GROUP BY)
     */
    void add_batch(size_t batch_size, AggregateDataPtr* places, size_t place_offset,
                   const IColumn** columns, Arena&, bool /*agg_many*/) const override;

    /**
     * Add batch of rows to single aggregate state (no GROUP BY)
     */
    void add_batch_single_place(size_t batch_size, AggregateDataPtr place, const IColumn** columns,
                                Arena&) const override;

    /**
     * Add range of rows to single place (for window functions)
     */
    void add_range_single_place(int64_t partition_start, int64_t partition_end, int64_t frame_start,
                                int64_t frame_end, AggregateDataPtr place, const IColumn** columns,
                                Arena& arena, UInt8* current_window_empty,
                                UInt8* current_window_has_inited) const override;

    /**
     * Reset aggregate state to initial value
     */
    void reset(AggregateDataPtr place) const override;

    /**
     * Merge two aggregate states
     */
    void merge(AggregateDataPtr __restrict place, ConstAggregateDataPtr rhs, Arena&) const override;

    /**
     * Serialize aggregate state for shuffle
     */
    void serialize(ConstAggregateDataPtr __restrict place, BufferWritable& buf) const override;

    /**
     * Deserialize aggregate state from shuffle
     */
    void deserialize(AggregateDataPtr __restrict place, BufferReadable& buf, Arena&) const override;

    /**
     * Get final result and insert into output column
     */
    void insert_result_into(ConstAggregateDataPtr __restrict place, IColumn& to) const override;

private:
    Status _init_schema();

    Status _accumulate(int64_t place_id, const IColumn** columns, int64_t row_num_start,
                       int64_t row_num_end, AggregateDataPtr* places = nullptr,
                       size_t place_offset = 0) const;

    TFunction _fn;
    DataTypePtr _return_type;
    PythonUDFMeta _func_meta;
    PythonVersion _python_version;
    cctz::time_zone _timezone_obj;
    std::shared_ptr<PythonFunctionRuntime> _runtime;
    // Arrow Flight schema: [argument_types..., places: int64, binary_data: binary]
    // Used for all UDAF RPC operations
    // - places column is always present (NULL in single-place mode, actual place_id values in GROUP BY mode)
    // - binary_data column contains serialized data for MERGE operations (NULL for ACCUMULATE)
    std::shared_ptr<arrow::Schema> _schema;
    PythonUDAFClientPtr _client;
};

} // namespace doris
