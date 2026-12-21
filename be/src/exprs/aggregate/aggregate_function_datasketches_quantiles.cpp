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

#include <bit>
#include <cmath>
#include <limits>
#include <optional>
#include <quantiles_sketch.hpp>

#include "core/column/column_nullable.h"
#include "core/column/column_vector.h"
#include "core/custom_allocator.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/string_buffer.hpp"
#include "exprs/aggregate/aggregate_function.h"
#include "exprs/aggregate/aggregate_function_simple_factory.h"
#include "exprs/aggregate/factory_helpers.h"
#include "exprs/aggregate/helpers.h"
#include "util/unaligned.h"

namespace doris {
namespace {

constexpr auto NAME = "datasketches_quantiles_doubles_union_agg";
using Sketch = datasketches::quantiles_sketch<double, std::less<>, CustomStdAllocator<double>>;

Sketch read_sketch(StringRef bytes) {
    constexpr uint8_t BIG_ENDIAN_FLAG = 1;
    constexpr uint8_t EMPTY = 4;
    constexpr uint8_t COMPACT = 8;
    constexpr uint8_t SORTED = 16;
    constexpr size_t HEADER_SIZE = 8;
    constexpr size_t METADATA_SIZE = 32; // header, n, min, max

    if (bytes.size < HEADER_SIZE) {
        throw Exception(ErrorCode::INVALID_ARGUMENT, "{}: truncated sketch header", NAME);
    }
    const auto* header = reinterpret_cast<const uint8_t*>(bytes.data);
    const uint8_t flags = header[3];
    if (header[0] > 2 || header[1] != 3 || (flags & BIG_ENDIAN_FLAG) || (flags & 0xe0)) {
        throw Exception(ErrorCode::INVALID_ARGUMENT, "{} requires a little-endian SerVer 3 sketch",
                        NAME);
    }
    if (!(flags & EMPTY)) {
        // The native reader also accepts Updatable images, but can read unused slots as samples.
        if (!(flags & COMPACT)) {
            throw Exception(ErrorCode::INVALID_ARGUMENT, "{} requires a Compact sketch", NAME);
        }
        if (bytes.size < METADATA_SIZE) {
            throw Exception(ErrorCode::INVALID_ARGUMENT, "{}: truncated sketch metadata", NAME);
        }
        // The reader reserves level buffers before checking all item bytes. Each occupied
        // level holds k doubles and the base buffer holds the remainder modulo 2k.
        const auto k = unaligned_load<uint16_t>(header + 4);
        const auto n = unaligned_load<uint64_t>(header + HEADER_SIZE);
        if (k == 0 || n == 0) {
            throw Exception(ErrorCode::INVALID_ARGUMENT, "{}: invalid k or sample count", NAME);
        }
        const auto retained = n % (2 * k) + k * std::popcount(n / (2 * k));
        if (bytes.size != METADATA_SIZE + retained * sizeof(double)) {
            throw Exception(ErrorCode::INVALID_ARGUMENT, "{}: inconsistent sketch size", NAME);
        }
    }

    try {
        auto sketch = Sketch::deserialize(bytes.data, bytes.size);
        if (bytes.size != sketch.get_serialized_size_bytes()) {
            throw Exception(ErrorCode::INVALID_ARGUMENT, "{}: inconsistent sketch size", NAME);
        }
        if (!sketch.is_empty()) {
            const double min = sketch.get_min_item();
            const double max = sketch.get_max_item();
            if (std::isnan(min) || std::isnan(max) || min > max) {
                throw Exception(ErrorCode::INVALID_ARGUMENT, "{}: invalid sketch extrema", NAME);
            }
            // Iterate without creating a sorted view. Sorting NaNs violates strict weak ordering.
            uint64_t previous_weight = 0;
            double previous = 0;
            for (const auto& [value, weight] : sketch) {
                if (std::isnan(value) || value < min || value > max) {
                    throw Exception(ErrorCode::INVALID_ARGUMENT, "{}: invalid retained item", NAME);
                }
                if ((weight > 1 || (flags & SORTED)) && weight == previous_weight &&
                    value < previous) {
                    throw Exception(ErrorCode::INVALID_ARGUMENT, "{}: unsorted sketch level", NAME);
                }
                previous = value;
                previous_weight = weight;
            }
        }
        return sketch;
    } catch (const Exception&) {
        throw;
    } catch (const std::exception& e) {
        throw Exception(ErrorCode::INVALID_ARGUMENT, "{}: invalid sketch: {}", NAME, e.what());
    }
}

struct QuantilesState {
    std::optional<Sketch> sketch;
    double rank = 0;
    bool inclusive = true;

    template <typename Input>
    void merge(Input&& input, double input_rank, bool input_inclusive) {
        if (!sketch) {
            // Inherit k and all sample weights from the first non-empty input at this stage.
            sketch.emplace(std::forward<Input>(input));
            rank = input_rank;
            inclusive = input_inclusive;
            return;
        }
        if (rank != input_rank || inclusive != input_inclusive) {
            throw Exception(ErrorCode::INVALID_ARGUMENT, "{}: inconsistent quantile parameters",
                            NAME);
        }
        if (input.get_n() > std::numeric_limits<uint64_t>::max() - sketch->get_n()) {
            throw Exception(ErrorCode::INVALID_ARGUMENT, "{}: sample count overflow", NAME);
        }
        sketch->merge(std::forward<Input>(input));
    }

    double result() const {
        if (rank == 0) {
            return sketch->get_min_item();
        }
        if (rank == 1) {
            return sketch->get_max_item();
        }
        return sketch->get_quantile(rank, inclusive);
    }
};

class AggregateFunctionQuantiles final
        : public IAggregateFunctionDataHelper<QuantilesState, AggregateFunctionQuantiles>,
          public MultiExpression,
          public NullableAggregateFunction {
    static constexpr uint8_t VERSION = 1;
    static constexpr uint8_t HAS_SKETCH = 1;
    static constexpr uint8_t INCLUSIVE = 2;

public:
    using IAggregateFunctionDataHelper::IAggregateFunctionDataHelper;

    String get_name() const override { return NAME; }
    DataTypePtr get_return_type() const override {
        return make_nullable(std::make_shared<DataTypeFloat64>());
    }

    void add(AggregateDataPtr __restrict place, const IColumn** columns, ssize_t row_num,
             Arena&) const override {
        // AggFnEvaluator::_calc_argument_columns materializes constants before add().
        const auto* column = columns[0];
        DCHECK(!is_column_const(*column));
        if (const auto* nullable = check_and_get_column<ColumnNullable>(*column)) {
            if (nullable->is_null_at(row_num)) {
                return;
            }
            column = &nullable->get_nested_column();
        }
        auto input = read_sketch(column->get_data_at(row_num));
        if (input.is_empty()) {
            return;
        }
        // FE folds both parameters to non-null canonical literals.
        const auto rank =
                assert_cast<const ColumnFloat64&, TypeCheckOnRelease::DISABLE>(*columns[1])
                        .get_element(row_num);
        const bool inclusive = argument_types.size() == 2 ||
                               columns[2]->get_data_at(row_num).to_string_view() == "INCLUSIVE";
        data(place).merge(std::move(input), rank, inclusive);
    }

    void merge(AggregateDataPtr __restrict place, ConstAggregateDataPtr rhs,
               Arena&) const override {
        const auto& other = data(rhs);
        if (other.sketch) {
            data(place).merge(*other.sketch, other.rank, other.inclusive);
        }
    }

    void serialize(ConstAggregateDataPtr __restrict place, BufferWritable& buf) const override {
        const auto& state = data(place);
        buf.write_binary(VERSION);
        if (!state.sketch) {
            buf.write_binary(uint8_t {0});
            return;
        }
        const uint8_t flags = HAS_SKETCH | (state.inclusive ? INCLUSIVE : 0);
        buf.write_binary(flags);
        buf.write_binary(state.rank);
        const auto bytes = state.sketch->serialize();
        buf.write_binary(static_cast<uint32_t>(bytes.size()));
        buf.write(reinterpret_cast<const char*>(bytes.data()), bytes.size());
    }

    void deserialize(AggregateDataPtr __restrict place, BufferReadable& buf,
                     Arena&) const override {
        if (buf.remaining() < 2) {
            throw Exception(ErrorCode::CORRUPTION, "{}: truncated state", NAME);
        }
        uint8_t version;
        uint8_t flags;
        buf.read_binary(version);
        buf.read_binary(flags);
        if (version != VERSION ||
            (flags != 0 && flags != HAS_SKETCH && flags != (HAS_SKETCH | INCLUSIVE))) {
            throw Exception(ErrorCode::CORRUPTION, "{}: invalid state header", NAME);
        }
        if (flags == 0) {
            if (buf.has_remaining()) {
                throw Exception(ErrorCode::CORRUPTION, "{}: trailing bytes in empty state", NAME);
            }
            reset(place);
            return;
        }
        double rank;
        uint32_t size;
        if (buf.remaining() < sizeof(rank) + sizeof(size)) {
            throw Exception(ErrorCode::CORRUPTION, "{}: truncated state parameters", NAME);
        }
        buf.read_binary(rank);
        buf.read_binary(size);
        if (!std::isfinite(rank) || rank < 0 || rank > 1 || size != buf.remaining()) {
            throw Exception(ErrorCode::CORRUPTION, "{}: invalid rank or state size", NAME);
        }
        auto sketch = read_sketch(buf.read(size));
        if (sketch.is_empty()) {
            throw Exception(ErrorCode::CORRUPTION, "{}: expected non-empty sketch in state", NAME);
        }
        auto& state = data(place);
        state.sketch.emplace(std::move(sketch));
        state.rank = rank;
        state.inclusive = flags & INCLUSIVE;
    }

    void insert_result_into(ConstAggregateDataPtr __restrict place, IColumn& to) const override {
        const auto& state = data(place);
        if (!state.sketch) {
            to.insert_default();
            return;
        }
        const double value = state.result();
        to.insert_data(reinterpret_cast<const char*>(&value), sizeof(value));
    }
};

} // namespace

void register_aggregate_function_datasketches_quantiles_doubles_union_agg(
        AggregateFunctionSimpleFactory& factory) {
    factory.register_function_both(
            NAME, [](const std::string& name, const DataTypes& argument_types, const DataTypePtr&,
                     bool result_is_nullable, const AggregateFunctionAttr& attr) {
                assert_arity_range(name, argument_types, 2, 3);
                return creator_without_type::create_ignore_nullable<AggregateFunctionQuantiles>(
                        argument_types, result_is_nullable, attr);
            });
    factory.register_alias(NAME, "ds_quantiles_doubles_estimate");
    factory.register_alias(NAME, "datasketches_quantiles_doubles_estimate");
}

} // namespace doris
