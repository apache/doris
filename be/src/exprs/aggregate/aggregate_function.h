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
// https://github.com/ClickHouse/ClickHouse/blob/master/src/AggregateFunctions/IAggregateFunction.h
// and modified by Doris

#pragma once

#include <cstdint>
#include <memory>
#include <string>
#include <type_traits>
#include <typeinfo>
#include <utility>
#include <vector>

#include "common/exception.h"
#include "common/status.h"
#include "core/arena.h"
#include "core/assert_cast.h"
#include "core/column/column_complex.h"
#include "core/column/column_fixed_length_object.h"
#include "core/column/column_string.h"
#include "core/data_type/data_type.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_string.h"
#include "core/string_buffer.hpp"
#include "core/types.h"
#include "exec/common/hash_table/phmap_fwd_decl.h"
#include "util/defer_op.h"

namespace doris {

class Arena;
class IColumn;
class IDataType;
class QueryContext;
class AIExecutionStatistics;

struct AggregateFunctionAttr {
    bool is_window_function {false};
    bool is_foreach {false};
    bool new_version_percentile {false};
    std::vector<std::string> column_names;
    // Negotiated execution version propagated to nested aggregate function creators.
    int be_exec_version {-1};
};

template <bool nullable, typename ColVecType>
class AggregateFunctionBitmapCount;
template <typename Op>
class AggregateFunctionBitmapOp;
struct AggregateFunctionBitmapUnionOp;
class IAggregateFunction;
using AggregateFunctionPtr = std::shared_ptr<IAggregateFunction>;

AggregateFunctionPtr make_agg_state_compatible_function(AggregateFunctionPtr function);
AggregateFunctionPtr make_nullable_wire_compatible_function(AggregateFunctionPtr function,
                                                            int be_exec_version,
                                                            bool legacy_unary_v2);

using DataTypePtr = std::shared_ptr<const IDataType>;
using DataTypes = std::vector<DataTypePtr>;

using AggregateDataPtr = char*;
using ConstAggregateDataPtr = const char*;

enum class WindowSpillStrategy : uint8_t {
    UNSUPPORTED,
    PARTITION_REDUCE,
    // NTILE-specific replay: one constant bucket count plus partition size and row position.
    NTILE,
    PEER_GROUP,
};

enum class WindowSpillPeerFunction : uint8_t {
    NONE,
    PERCENT_RANK,
    CUME_DIST,
};

// Own raw state storage with the aggregate's alignment; construction/destruction remain
// the caller's responsibility. Byte allocation alone does not guarantee alignas(64) states.
class AlignedAggregateData {
public:
    AlignedAggregateData(size_t size, size_t alignment) : _storage(size + alignment - 1) {
        void* pointer = _storage.data();
        size_t space = _storage.size();
        _data = static_cast<AggregateDataPtr>(std::align(alignment, size, pointer, space));
        DCHECK(_data != nullptr);
    }
    AlignedAggregateData(const AlignedAggregateData&) = delete;
    AlignedAggregateData& operator=(const AlignedAggregateData&) = delete;
    AggregateDataPtr data() const { return _data; }

private:
    std::vector<char> _storage;
    AggregateDataPtr _data;
};

#define SAFE_CREATE(create, destroy) \
    do {                             \
        try {                        \
            create;                  \
        } catch (...) {              \
            destroy;                 \
            throw;                   \
        }                            \
    } while (0)

/** Aggregate functions interface.
  * Instances of classes with this interface do not contain the data itself for aggregation,
  *  but contain only metadata (description) of the aggregate function,
  *  as well as methods for creating, deleting and working with data.
  * The data resulting from the aggregation (intermediate computing states) is stored in other objects
  *  (which can be created in some memory pool),
  *  and IAggregateFunction is the external interface for manipulating them.
  */
class IAggregateFunction {
public:
    IAggregateFunction(DataTypes argument_types_) : argument_types(std::move(argument_types_)) {}

    /// Get main function name.
    virtual String get_name() const = 0;

    /// Get the result type.
    virtual DataTypePtr get_return_type() const = 0;

    virtual ~IAggregateFunction() = default;

    /** Create empty data for aggregation with `placement new` at the specified location.
      * You will have to destroy them using the `destroy` method.
      */
    virtual void create(AggregateDataPtr __restrict place) const = 0;

    /// Delete data for aggregation.
    virtual void destroy(AggregateDataPtr __restrict place) const noexcept = 0;

    virtual void destroy_vec(AggregateDataPtr __restrict place,
                             const size_t num_rows) const noexcept = 0;

    /// Reset aggregation state
    virtual void reset(AggregateDataPtr place) const = 0;

    /// Indicates that the aggregate state can be safely zero-initialized (memset to 0) instead of
    /// calling create(). When true, callers may skip create() and destroy() for the state.
    /// This is only valid when zero-initialized memory is a correct initial state for the function.
    /// For example, sum/count/avg can use zero-init (identity element is 0), but min/max cannot
    /// because they require sentinel values (MAX_VALUE for min, MIN_VALUE for max) set by create().
    virtual bool is_trivial() const = 0;

    /// Get `sizeof` of structure with data.
    virtual size_t size_of_data() const = 0;

    /// How the data structure should be aligned. NOTE: Currently not used (structures with aggregation state are put without alignment).
    virtual size_t align_of_data() const = 0;

    /** Adds a value into aggregation data on which place points to.
     *  columns points to columns containing arguments of aggregation function.
     *  row_num is number of row which should be added.
     *  Additional parameter arena should be used instead of standard memory allocator if the addition requires memory allocation.
     */
    virtual void add(AggregateDataPtr __restrict place, const IColumn** columns, ssize_t row_num,
                     Arena&) const = 0;

    virtual void add_many(AggregateDataPtr __restrict place, const IColumn** columns,
                          std::vector<int>& rows, Arena&) const {}

    /// Merges state (on which place points to) with other state of current aggregation function.
    virtual void merge(AggregateDataPtr __restrict place, ConstAggregateDataPtr rhs,
                       Arena&) const = 0;

    virtual void merge_vec(const AggregateDataPtr __restrict* __restrict places, size_t offset,
                           ConstAggregateDataPtr __restrict rhs, Arena&,
                           const size_t num_rows) const = 0;

    // same as merge_vec, but only call "merge" function when place is not nullptr
    virtual void merge_vec_selected(const AggregateDataPtr __restrict* __restrict places,
                                    size_t offset, ConstAggregateDataPtr __restrict rhs, Arena&,
                                    const size_t num_rows) const = 0;

    /// Serializes state (to transmit it over the network, for example).
    virtual void serialize(ConstAggregateDataPtr __restrict place, BufferWritable& buf) const = 0;

    virtual void serialize_vec(const std::vector<AggregateDataPtr>& places, size_t offset,
                               BufferWritable& buf, const size_t num_rows) const = 0;

    virtual void serialize_to_column(const std::vector<AggregateDataPtr>& places, size_t offset,
                                     MutableColumnPtr& dst, const size_t num_rows) const = 0;

    virtual void serialize_without_key_to_column(ConstAggregateDataPtr __restrict place,
                                                 IColumn& to) const = 0;

    /// Deserializes state. This function is called only for empty (just created) states.
    virtual void deserialize(AggregateDataPtr __restrict place, BufferReadable& buf,
                             Arena&) const = 0;

    /// Deserializes one row into an empty, initialized state. The caller owns its lifecycle
    /// and must keep the serialized column alive until the state is destroyed.
    virtual void deserialize_from_column_row(AggregateDataPtr __restrict place,
                                             const IColumn& column, size_t row,
                                             Arena& arena) const = 0;

    virtual void deserialize_vec(AggregateDataPtr places, const ColumnString* column, Arena&,
                                 size_t num_rows) const = 0;

    // Returning false guarantees that both deserialize_and_merge_vec variants accept nullptr
    // for rhs and never access it. Generic readers require storage for temporary states.
    virtual bool needs_deserialize_and_merge_scratch() const { return true; }

    // Storage required by both batch merge variants, aligned to align_of_data().
    // Keep the full-batch contract for specialized readers that first decode all rows.
    virtual size_t deserialize_and_merge_scratch_size(size_t num_rows) const {
        return needs_deserialize_and_merge_scratch() ? num_rows * size_of_data() : 0;
    }

    virtual void deserialize_and_merge_vec(const AggregateDataPtr* places, size_t offset,
                                           AggregateDataPtr rhs, const IColumn* column, Arena&,
                                           const size_t num_rows) const = 0;

    virtual void deserialize_and_merge_vec_selected(const AggregateDataPtr* places, size_t offset,
                                                    AggregateDataPtr rhs, const IColumn* column,
                                                    Arena&, const size_t num_rows) const = 0;

    /// Deserializes state and merge it with current aggregation function.
    virtual void deserialize_and_merge(AggregateDataPtr __restrict place,
                                       AggregateDataPtr __restrict rhs, BufferReadable& buf,
                                       Arena& arena) const = 0;

    virtual void deserialize_and_merge_from_column_range(AggregateDataPtr __restrict place,
                                                         const IColumn& column, size_t begin,
                                                         size_t end, Arena&) const = 0;

    void deserialize_and_merge_from_column(AggregateDataPtr __restrict place, const IColumn& column,
                                           Arena& arena) const {
        deserialize_and_merge_from_column_range(place, column, 0, column.size() - 1, arena);
    }

    /// Inserts results into a column.
    // todo: Consider whether this passes a ConstAggregateDataPtr
    // Hot path. Callers must validate `to` with check_result_column_type() before calling
    // insert_result_into()/insert_result_into_vec()/insert_result_into_range().
    virtual void insert_result_into(ConstAggregateDataPtr __restrict place, IColumn& to) const = 0;

    virtual void insert_result_into_vec(const std::vector<AggregateDataPtr>& places,
                                        const size_t offset, IColumn& to,
                                        const size_t num_rows) const = 0;

    /** Contains a loop with calls to "add" function. You can collect arguments into array "places"
      *  and do a single call to "add_batch" for devirtualization and inlining.
      * This function distributes inputs row to their corresponding aggregation states,
      *  used in handling cases with `GROUP BY`, each place corresponds to a specific grouping key.
      */
    virtual void add_batch(size_t batch_size, AggregateDataPtr* places, size_t place_offset,
                           const IColumn** columns, Arena&, bool agg_many = false) const = 0;

    // Read original input rows without gathering columns into a temporary Block.
    virtual void add_batch_indexed(size_t batch_size, AggregateDataPtr* places, size_t place_offset,
                                   const IColumn** columns, const uint32_t* rows,
                                   Arena& arena) const {
        for (size_t i = 0; i < batch_size; ++i) {
            add(places[i] + place_offset, columns, rows[i], arena);
        }
    }

    // same as add_batch, but only call "add" function when place is not nullptr
    virtual void add_batch_selected(size_t batch_size, AggregateDataPtr* places,
                                    size_t place_offset, const IColumn** columns, Arena&) const = 0;

    /** The same for single place.
      * Used in cases without `GROUP BY`, means all rows are aggregated into a single state.
      */
    virtual void add_batch_single_place(size_t batch_size, AggregateDataPtr place,
                                        const IColumn** columns, Arena&) const = 0;

    // only used at agg reader
    virtual void add_batch_range(size_t batch_begin, size_t batch_end, AggregateDataPtr place,
                                 const IColumn** columns, Arena&, bool has_null = false) = 0;

    // only used at window function
    virtual void add_range_single_place(int64_t partition_start, int64_t partition_end,
                                        int64_t frame_start, int64_t frame_end,
                                        AggregateDataPtr place, const IColumn** columns,
                                        Arena& arena, UInt8* use_null_result,
                                        UInt8* could_use_previous_result) const = 0;

    virtual void streaming_agg_serialize_to_column(const IColumn** columns, MutableColumnPtr& dst,
                                                   const size_t num_rows, Arena&) const = 0;

    virtual void check_input_columns_type(const IColumn** columns) const {
        check_columns_type(argument_types, columns);
    }

    virtual void check_result_column_type(const IColumn& column) const {
        auto status = get_return_type()->check_column(column);
        if (UNLIKELY(!status.ok())) {
            throw doris::Exception(
                    Status::InternalError("Aggregate function {} result type check failed: {}",
                                          get_name(), status.msg()));
        }
    }

    const DataTypes& get_argument_types() const { return argument_types; }

    virtual MutableColumnPtr create_serialize_column() const { return ColumnString::create(); }

    virtual DataTypePtr get_serialized_type() const { return std::make_shared<DataTypeString>(); }

    // COMBINE and UNION use this for native states that track skipped inputs themselves.
    // A single REGR_SLOPE sample is nonempty even though its final slope is NULL.
    virtual bool is_empty_state(ConstAggregateDataPtr /*place*/) const { return false; }

    // AGG_STATE persists the historical nullable flag + nested byte stream, independently
    // of the native intermediate column used by query execution.
    virtual bool has_legacy_nullable_state_format() const { return false; }

    // Construct the codec at the concrete nullable type, preserving static dispatch
    // inside legacy String readers. Only functions advertising that codec call this.
    virtual AggregateFunctionPtr create_legacy_nullable_codec(
            AggregateFunctionPtr /* function */) const {
        throw Exception(ErrorCode::INTERNAL_ERROR,
                        "Aggregate function {} has no legacy nullable codec", get_name());
    }

    virtual void set_version(const int version_) { version = version_; }

    virtual IAggregateFunction* transmit_to_stable() { return nullptr; }

    /// Verify function signature
    virtual Status verify_result_type(const bool without_key, const DataTypes& argument_types,
                                      const DataTypePtr result_type) const = 0;

    // agg function is used result column push_back to insert result,
    // and now want's resize column early and use operator[] to insert result.
    // but like result column is string column, it's can't resize dirctly with operator[]
    // need template specialization agg for the string type in insert_result_into_range
    virtual bool result_column_could_resize() const { return false; }

    virtual void insert_result_into_range(ConstAggregateDataPtr __restrict place, IColumn& to,
                                          const size_t start, const size_t end) const {
        for (size_t i = start; i < end; ++i) {
            insert_result_into(place, to);
        }
    }

    /// some agg function like sum/count/avg/min/max could support incremental mode,
    /// eg sum(col) over (rows between 3 preceding and 3 following), could resue the previous result
    /// sum[i] = sum[i-1] - col[x] + col[y]
    virtual bool supported_incremental_mode() const { return false; }

    /// Describes how this function can be evaluated from a spilled window partition.
    /// Capability alone is not sufficient to enable spill: the analytic operator must also
    /// validate that the window frame matches the strategy.
    virtual WindowSpillStrategy window_spill_strategy() const {
        return WindowSpillStrategy::UNSUPPORTED;
    }

    virtual WindowSpillPeerFunction window_spill_peer_function() const {
        return WindowSpillPeerFunction::NONE;
    }

    virtual void set_query_context(QueryContext* context) {
        throw Exception(ErrorCode::FATAL_ERROR,
                        "set_query_context is not supported by aggregate function '{}'; "
                        "only LLM aggregate functions implement this method",
                        get_name());
    }

    virtual void set_ai_statistics(std::shared_ptr<AIExecutionStatistics> statistics) {}

    virtual bool is_blockable() const { return false; }

    virtual bool is_simple_count() const { return false; }

    /**
    * Executes the aggregate function in incremental mode.
    * This is a virtual function that should be overridden by aggregate functions supporting incremental calculation.
    * 
    * @param partition_start Start position of the current partition (inclusive)
    * @param partition_end End position of the current partition (exclusive)
    * @param frame_start Start position of the current window frame (inclusive)
    * @param frame_end End position of the current window frame (exclusive)
    * @param place Memory location to store aggregation results
    * @param columns Input columns for aggregation
    * @param arena Memory pool for allocations
    * @param previous_is_nul Whether previous value is NULL, if true, no need to subtract previous value
    * @param end_is_nul Whether the end boundary is NULL, if true, no need to add end value
    * @param has_null Whether the current column contains NULL values
    * @param use_null_result Output: whether to use NULL as result when the frame is empty
    * @param could_use_previous_result Output: whether previous result can be reused
    * @throws doris::Exception when called on a function that doesn't support incremental mode
    */
    virtual void execute_function_with_incremental(int64_t partition_start, int64_t partition_end,
                                                   int64_t frame_start, int64_t frame_end,
                                                   AggregateDataPtr place, const IColumn** columns,
                                                   Arena& arena, bool previous_is_nul,
                                                   bool end_is_nul, bool has_null,
                                                   UInt8* use_null_result,
                                                   UInt8* could_use_previous_result) const {
        throw doris::Exception(Status::FatalError(
                "Aggregate function " + get_name() +
                " does not support cumulative mode, but it is called in cumulative mode"));
    }

    // Opt in to first-phase streaming aggregation by run when hash-table insertion is bypassed.
    // A run contains consecutive rows with the same group key. The same key can appear in
    // multiple runs or input blocks, so merging the emitted states must be equivalent to
    // merging the ordinary per-row states, including for all-NULL runs.
    //
    // The evaluator creates one state and shares one Arena across all runs in the input block.
    // reset() must restore the initial state before the next run. serialize_without_key_to_column()
    // must append a partial state that remains valid after the accumulator is reset or destroyed.
    // Temporary state and scratch retained in the Arena must stay bounded regardless of run
    // length or the number of runs.
    virtual bool supports_streaming_agg_run_serialization() const { return false; }

protected:
    void check_columns_type(const DataTypes& types, const IColumn** columns) const {
        for (size_t i = 0; i < types.size(); ++i) {
            auto status = types[i]->check_column(*columns[i]);
            if (UNLIKELY(!status.ok())) {
                throw doris::Exception(Status::InternalError(
                        "Aggregate function {} argument {} type check failed: {}", get_name(), i,
                        status.msg()));
            }
        }
    }

    template <typename ColumnType>
    void check_argument_column_type(const IColumn* column) const {
        if (UNLIKELY(check_and_get_column<ColumnType>(*column) == nullptr)) {
            throw doris::Exception(Status::InternalError(
                    "Aggregate function {} argument type check failed: Column type {} ({}) does "
                    "not match expected physical column type {}",
                    get_name(), column->get_name(), typeid(*column).name(),
                    typeid(ColumnType).name()));
        }
    }

    template <typename ColumnType>
    void check_result_column_type_as(const IColumn& column) const {
        if (UNLIKELY(check_and_get_column<ColumnType>(column) == nullptr)) {
            throw doris::Exception(Status::InternalError(
                    "Aggregate function {} result type check failed: Column type {} ({}) does not "
                    "match expected physical column type {}",
                    get_name(), column.get_name(), typeid(column).name(),
                    typeid(ColumnType).name()));
        }
    }

    DataTypes argument_types;
    int version {};
};

/// Marker base for aggregate function classes that intentionally form an inheritance
/// hierarchy (e.g. AggregateStateUnion -> AggregateStateMerge, or
/// AggregateFunctionForEach -> AggregateFunctionForEachV2) and therefore cannot be
/// marked 'final'. Classes that inherit this marker are exempt from the
/// static_assert in IAggregateFunctionHelper.
struct AggregateFunctionNonFinalBase {};

/// Implement method to obtain an address of 'add' function.
template <typename Derived>
class IAggregateFunctionHelper : public IAggregateFunction {
public:
    IAggregateFunctionHelper(const DataTypes& argument_types_)
            : IAggregateFunction(argument_types_) {
        // NOTE: This static_assert is placed in the constructor body (not at class scope)
        // because at class-scope instantiation time Derived is still an incomplete type,
        // whereas the constructor body is instantiated lazily when a concrete object is
        // constructed, at which point Derived is fully defined.
        //
        // Marking Derived as 'final' is an *optimization hint*, not a correctness
        // requirement. add() is virtual in IAggregateFunction, so subclasses always
        // dispatch correctly through the vtable regardless. However, when Derived is
        // final, the compiler can see that assert_cast<const Derived*>(this)->add(...)
        // inside add_batch() / add_batch_single_place() etc. has no further overrides,
        // allowing it to devirtualize (and potentially inline) the add() call -- which
        // is critical for hot aggregation paths.
        //
        // Classes that intentionally form inheritance hierarchies (and therefore accept
        // the vtable overhead) must inherit AggregateFunctionNonFinalBase to opt out.
        static_assert(
                std::is_final_v<Derived> ||
                        std::is_base_of_v<AggregateFunctionNonFinalBase, Derived>,
                "Derived should be marked 'final' to allow the compiler to devirtualize "
                "add() calls inside add_batch() and related hot paths. "
                "If the class intentionally has subclasses, inherit AggregateFunctionNonFinalBase "
                "to opt out of this check.");
    }

    void destroy_vec(AggregateDataPtr __restrict place,
                     const size_t num_rows) const noexcept override {
        if (is_trivial()) {
            return;
        }
        const size_t size_of_data_ = size_of_data();
        const Derived* derived = assert_cast<const Derived*>(this);
        for (size_t i = 0; i != num_rows; ++i) {
            derived->destroy(place + size_of_data_ * i);
        }
    }

    void add_batch(size_t batch_size, AggregateDataPtr* places, size_t place_offset,
                   const IColumn** columns, Arena& arena, bool agg_many) const override {
        const Derived* derived = assert_cast<const Derived*>(this);

        if constexpr (std::is_same_v<Derived, AggregateFunctionBitmapCount<false, ColumnBitmap>> ||
                      std::is_same_v<Derived, AggregateFunctionBitmapCount<true, ColumnBitmap>> ||
                      std::is_same_v<Derived,
                                     AggregateFunctionBitmapOp<AggregateFunctionBitmapUnionOp>>) {
            if (agg_many) {
                flat_hash_map<AggregateDataPtr, std::vector<int>> place_rows;
                for (int i = 0; i < batch_size; ++i) {
                    auto iter = place_rows.find(places[i] + place_offset);
                    if (iter == place_rows.end()) {
                        std::vector<int> rows;
                        rows.push_back(i);
                        place_rows.emplace(places[i] + place_offset, rows);
                    } else {
                        iter->second.push_back(i);
                    }
                }
                auto iter = place_rows.begin();
                while (iter != place_rows.end()) {
                    derived->add_many(iter->first, columns, iter->second, arena);
                    iter++;
                }
                return;
            }
        }

        for (size_t i = 0; i < batch_size; ++i) {
            derived->add(places[i] + place_offset, columns, i, arena);
        }
    }

    void add_batch_indexed(size_t batch_size, AggregateDataPtr* places, size_t place_offset,
                           const IColumn** columns, const uint32_t* rows,
                           Arena& arena) const override {
        const Derived* derived = assert_cast<const Derived*>(this);
        constexpr size_t prefetch_distance = 16;
        for (size_t i = 0; i < batch_size; ++i) {
            if (i + prefetch_distance < batch_size) {
                __builtin_prefetch(places[i + prefetch_distance] + place_offset, 1, 3);
            }
            derived->add(places[i] + place_offset, columns, rows[i], arena);
        }
    }

    void add_batch_selected(size_t batch_size, AggregateDataPtr* places, size_t place_offset,
                            const IColumn** columns, Arena& arena) const override {
        const Derived* derived = assert_cast<const Derived*>(this);
        for (size_t i = 0; i < batch_size; ++i) {
            if (places[i]) {
                derived->add(places[i] + place_offset, columns, i, arena);
            }
        }
    }

    void add_batch_single_place(size_t batch_size, AggregateDataPtr place, const IColumn** columns,
                                Arena& arena) const override {
        const Derived* derived = assert_cast<const Derived*>(this);
        for (size_t i = 0; i < batch_size; ++i) {
            derived->add(place, columns, i, arena);
        }
    }

    void add_range_single_place(int64_t partition_start, int64_t partition_end, int64_t frame_start,
                                int64_t frame_end, AggregateDataPtr place, const IColumn** columns,
                                Arena& arena, UInt8* use_null_result,
                                UInt8* could_use_previous_result) const override {
        const Derived* derived = assert_cast<const Derived*>(this);
        frame_start = std::max<int64_t>(frame_start, partition_start);
        frame_end = std::min<int64_t>(frame_end, partition_end);
        for (int64_t i = frame_start; i < frame_end; ++i) {
            derived->add(place, columns, i, arena);
        }
        if (frame_start >= frame_end) {
            if (!*could_use_previous_result) {
                *use_null_result = true;
            }
        } else {
            *use_null_result = false;
            *could_use_previous_result = true;
        }
    }

    void add_batch_range(size_t batch_begin, size_t batch_end, AggregateDataPtr place,
                         const IColumn** columns, Arena& arena, bool has_null) override {
        const Derived* derived = assert_cast<const Derived*>(this);
        for (size_t i = batch_begin; i <= batch_end; ++i) {
            derived->add(place, columns, i, arena);
        }
    }

    void insert_result_into_vec(const std::vector<AggregateDataPtr>& places, const size_t offset,
                                IColumn& to, const size_t num_rows) const override {
        const Derived* derived = assert_cast<const Derived*>(this);
        for (size_t i = 0; i != num_rows; ++i) {
            derived->insert_result_into(places[i] + offset, to);
        }
    }

    void serialize_vec(const std::vector<AggregateDataPtr>& places, size_t offset,
                       BufferWritable& buf, const size_t num_rows) const override {
        const Derived* derived = assert_cast<const Derived*>(this);
        for (size_t i = 0; i != num_rows; ++i) {
            derived->serialize(places[i] + offset, buf);
            buf.commit();
        }
    }

    void serialize_to_column(const std::vector<AggregateDataPtr>& places, size_t offset,
                             MutableColumnPtr& dst, const size_t num_rows) const override {
        VectorBufferWriter writer(assert_cast<ColumnString&>(*dst));
        serialize_vec(places, offset, writer, num_rows);
    }

    void streaming_agg_serialize_to_column(const IColumn** columns, MutableColumnPtr& dst,
                                           const size_t num_rows, Arena& arena) const override {
        if (num_rows == 0) {
            return;
        }
        VectorBufferWriter buf(assert_cast<ColumnString&>(*dst));
        const auto* derived = assert_cast<const Derived*>(this);
        AlignedAggregateData storage(derived->size_of_data(), derived->align_of_data());
        auto* place = storage.data();
        Arena row_arena;
        for (size_t i = 0; i != num_rows; ++i) {
            // String rows own their serialized bytes. Reclaim temporary array/key payloads
            // after each state's destruction instead of retaining them in the caller's arena.
            row_arena.clear();
            derived->create(place);
            DEFER({ derived->destroy(place); });
            derived->add(place, columns, i, row_arena);
            derived->serialize(place, buf);
            buf.commit();
        }
    }

    void serialize_without_key_to_column(ConstAggregateDataPtr __restrict place,
                                         IColumn& to) const override {
        VectorBufferWriter writter(assert_cast<ColumnString&>(to));
        assert_cast<const Derived*>(this)->serialize(place, writter);
        writter.commit();
    }

    void deserialize_vec(AggregateDataPtr places, const ColumnString* column, Arena& arena,
                         size_t num_rows) const override {
        const Derived* derived = assert_cast<const Derived*>(this);
        const auto size_of_data = derived->size_of_data();
        size_t created_count = 0;
        try {
            for (size_t i = 0; i != num_rows; ++i) {
                auto place = places + size_of_data * i;
                VectorBufferReader buffer_reader(column->get_data_at(i));
                derived->create(place);
                ++created_count;
                derived->deserialize(place, buffer_reader, arena);
            }
        } catch (...) {
            for (size_t j = 0; j < created_count; ++j) {
                auto place = places + size_of_data * j;
                derived->destroy(place);
            }
            throw;
        }
    }

    static constexpr bool uses_default_string_merge_reader() {
        using Helper = IAggregateFunctionHelper<Derived>;
        return std::is_same_v<decltype(&Derived::deserialize_and_merge_vec),
                              decltype(&Helper::deserialize_and_merge_vec)> &&
               std::is_same_v<decltype(&Derived::deserialize_and_merge_vec_selected),
                              decltype(&Helper::deserialize_and_merge_vec_selected)>;
    }

    size_t deserialize_and_merge_scratch_size(size_t num_rows) const override {
        // For example, 4096 String rows reuse one state; a specialized batch reader
        // still needs 4096 states. The same storage must serve both merge variants.
        const auto states =
                uses_default_string_merge_reader() ? std::min(num_rows, size_t {1}) : num_rows;
        return IAggregateFunction::deserialize_and_merge_scratch_size(states);
    }

    void deserialize_and_merge_vec(const AggregateDataPtr* places, size_t offset,
                                   AggregateDataPtr rhs, const IColumn* column, Arena& arena,
                                   const size_t num_rows) const override {
        deserialize_and_merge_string_vec<false, false>(places, offset, rhs, *column, nullptr, arena,
                                                       num_rows, [](size_t) {});
    }

    void deserialize_and_merge_vec_selected(const AggregateDataPtr* places, size_t offset,
                                            AggregateDataPtr rhs, const IColumn* column,
                                            Arena& arena, const size_t num_rows) const override {
        deserialize_and_merge_string_vec<true, false>(places, offset, rhs, *column, nullptr, arena,
                                                      num_rows, [](size_t) {});
    }

    // Use this helper only for the default String reader. A specialized column reader
    // must keep its own decode method, even if it also uses temporary states.
    template <bool selected, bool nullable, typename MarkValid>
    void deserialize_and_merge_string_vec(const AggregateDataPtr* places, size_t offset,
                                          AggregateDataPtr rhs, const IColumn& column,
                                          const UInt8* null_map, Arena& arena, size_t num_rows,
                                          const MarkValid& mark_valid) const {
        const auto* derived = assert_cast<const Derived*>(this);
        const auto& strings = assert_cast<const ColumnString&>(column);
        for (size_t i = 0; i < num_rows; ++i) {
            if constexpr (nullable) {
                // A NULL partial has no readable payload. For example, its String can be empty.
                if (null_map[i]) {
                    continue;
                }
            }
            if constexpr (selected) {
                // A skipped destination can also have an unreadable payload. Skip it before
                // constructing a temporary state or reading the String.
                if (!places[i]) {
                    continue;
                }
            }
            mark_valid(i);
            // Destruction at iteration exit lets the next row reuse this aligned slot.
            auto* state = rhs;
            derived->create(state);
            DEFER({ derived->destroy(state); });
            VectorBufferReader reader(strings.get_data_at(i));
            derived->deserialize_and_merge(places[i] + offset, state, reader, arena);
        }
    }

    void merge_vec(const AggregateDataPtr __restrict* __restrict places, size_t offset,
                   ConstAggregateDataPtr __restrict rhs, Arena& arena,
                   const size_t num_rows) const override {
        const auto* derived = assert_cast<const Derived*>(this);
        const auto size_of_data = derived->size_of_data();
        for (size_t i = 0; i != num_rows; ++i) {
            derived->merge(places[i] + offset, rhs + size_of_data * i, arena);
        }
    }

    // Native readers can consume a null map directly without materializing selected pointers.
    template <bool selected, typename MarkValid>
    void merge_vec_with_null_map(const AggregateDataPtr* places, size_t offset,
                                 ConstAggregateDataPtr rhs, const UInt8* null_map, Arena& arena,
                                 size_t rows, const MarkValid& mark_valid) const {
        const auto* derived = assert_cast<const Derived*>(this);
        const auto state_size = derived->size_of_data();
        for (size_t row = 0; row < rows; ++row) {
            if (null_map[row]) {
                continue;
            }
            if constexpr (selected) {
                if (!places[row]) {
                    continue;
                }
            }
            mark_valid(row);
            derived->merge(places[row] + offset, rhs + state_size * row, arena);
        }
    }

    void merge_vec_selected(const AggregateDataPtr __restrict* __restrict places, size_t offset,
                            ConstAggregateDataPtr __restrict rhs, Arena& arena,
                            const size_t num_rows) const override {
        const auto* derived = assert_cast<const Derived*>(this);
        const auto size_of_data = derived->size_of_data();
        for (size_t i = 0; i != num_rows; ++i) {
            if (places[i]) {
                derived->merge(places[i] + offset, rhs + size_of_data * i, arena);
            }
        }
    }

    void deserialize_from_column_row(AggregateDataPtr __restrict place, const IColumn& column,
                                     size_t row, Arena& arena) const override {
        DCHECK_LT(row, column.size());
        const auto& strings = assert_cast<const ColumnString&>(column);
        VectorBufferReader reader(strings.get_data_at(row));
        assert_cast<const Derived*>(this)->deserialize(place, reader, arena);
    }

    void deserialize_and_merge_from_column_range(AggregateDataPtr __restrict place,
                                                 const IColumn& column, size_t begin, size_t end,
                                                 Arena& arena) const override {
        DCHECK(end <= column.size() && begin <= end)
                << ", begin:" << begin << ", end:" << end << ", column.size():" << column.size();
        AlignedAggregateData deserialized_data(size_of_data(), align_of_data());
        auto* deserialized_place = deserialized_data.data();
        const ColumnString& column_string = assert_cast<const ColumnString&>(column);
        const Derived* derived = assert_cast<const Derived*>(this);
        for (size_t i = begin; i <= end; ++i) {
            VectorBufferReader buffer_reader(column_string.get_data_at(i));
            derived->create(deserialized_place);

            DEFER({ derived->destroy(deserialized_place); });

            derived->deserialize_and_merge(place, deserialized_place, buffer_reader, arena);
        }
    }

    void deserialize_and_merge(AggregateDataPtr __restrict place, AggregateDataPtr __restrict rhs,
                               BufferReadable& buf, Arena& arena) const override {
        assert_cast<const Derived*, TypeCheckOnRelease::DISABLE>(this)->deserialize(rhs, buf,
                                                                                    arena);
        assert_cast<const Derived*, TypeCheckOnRelease::DISABLE>(this)->merge(place, rhs, arena);
    }

    Status verify_result_type(const bool without_key, const DataTypes& argument_types_with_nullable,
                              const DataTypePtr result_type_with_nullable) const override {
        DataTypePtr function_result_type = assert_cast<const Derived*>(this)->get_return_type();

        if (function_result_type->equals(*result_type_with_nullable)) {
            return Status::OK();
        }

        if (!remove_nullable(function_result_type)
                     ->equals(*remove_nullable(result_type_with_nullable))) {
            return Status::InternalError(
                    "Result type of {} is not matched, planner expect {}, but get {}, with group "
                    "by: "
                    "{}",
                    get_name(), result_type_with_nullable->get_name(),
                    function_result_type->get_name(), !without_key);
        }

        if (without_key == true) {
            if (result_type_with_nullable->is_nullable()) {
                // This branch is decicated for NullableAggregateFunction.
                // When they are executed without group by key, the result from planner will be AlwaysNullable
                // since Planer does not know whether there are any invalid input at runtime, if so, the result
                // should be Null, so the result type must be nullable.
                // Backend will wrap a ColumnNullable in this situation. For example: AggLocalState::_get_without_key_result
                return Status::OK();
            }
        }

        // Executed with group by key, result type must be exactly same with the return type from Planner.
        return Status::InternalError(
                "Result type of {} is not matched, planner expect {}, but get {}, with group by: "
                "{}",
                get_name(), result_type_with_nullable->get_name(), function_result_type->get_name(),
                !without_key);
    }
};

/// Implements several methods for manipulation with data. T - type of structure with data for aggregation.
template <typename T, typename Derived, bool create_with_argument_types = false>
class IAggregateFunctionDataHelper : public IAggregateFunctionHelper<Derived> {
protected:
    using Data = T;

    static Data& data(AggregateDataPtr __restrict place) { return *reinterpret_cast<Data*>(place); }
    static const Data& data(ConstAggregateDataPtr __restrict place) {
        return *reinterpret_cast<const Data*>(place);
    }

public:
    IAggregateFunctionDataHelper(const DataTypes& argument_types_)
            : IAggregateFunctionHelper<Derived>(argument_types_) {}

    void create(AggregateDataPtr __restrict place) const override {
        if constexpr (create_with_argument_types) {
            new (place) Data(IAggregateFunction::argument_types);
        } else {
            new (place) Data;
        }
    }

    void destroy(AggregateDataPtr __restrict place) const noexcept override { data(place).~Data(); }

    bool is_trivial() const override { return false; }

    size_t size_of_data() const override { return sizeof(Data); }

    /// NOTE: Currently not used (structures with aggregation state are put without alignment).
    size_t align_of_data() const override { return alignof(Data); }

    void reset(AggregateDataPtr place) const override {
        destroy(place);
        create(place);
    }
};

class AggregateFunctionGuard {
public:
    using AggregateData = std::remove_pointer_t<AggregateDataPtr>;

    explicit AggregateFunctionGuard(const IAggregateFunction* function)
            : _function(function), _data(function->size_of_data(), function->align_of_data()) {
        _function->create(_data.data());
    }
    ~AggregateFunctionGuard() { _function->destroy(_data.data()); }
    AggregateDataPtr data() { return _data.data(); }

private:
    const IAggregateFunction* _function;
    AlignedAggregateData _data;
};

//Hint information of AggregateFunction signature

struct NullableAggregateFunction {};    // Function's return value can be nullable
struct NotNullableAggregateFunction {}; // Function's return value cannot be nullable

struct UnaryExpression {};   // Can only have one parameter
struct MultiExpression {};   // Must have multiple parameters (more than 1)
struct VarargsExpression {}; // Uncertain number of parameters

} // namespace doris
