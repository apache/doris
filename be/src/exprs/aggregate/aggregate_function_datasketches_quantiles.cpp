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
#include <cstdint>
#include <limits>
#include <optional>
#include <quantiles_sketch.hpp>
#include <string_view>

#include "core/column/column_nullable.h"
#include "core/column/column_string.h"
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

bool equals_ascii_upper(std::string_view input, std::string_view upper) {
    if (input.size() != upper.size()) {
        return false;
    }
    for (size_t i = 0; i < input.size(); ++i) {
        const auto c = static_cast<unsigned char>(input[i]);
        const auto folded = (c >= 'a' && c <= 'z') ? static_cast<char>(c - ('a' - 'A')) : input[i];
        if (folded != upper[i]) {
            return false;
        }
    }
    return true;
}

// Validate Compact SerVer 3 items directly from the serialized bytes before
// Sketch::deserialize(). quantiles_sketch::const_iterator copies the entire sketch
// by value in both begin() and end(), which would triple peak memory on every read.
void validate_serialized_items(const char* data, uint16_t k, uint64_t n, bool base_sorted,
                               int error_code) {
    constexpr size_t METADATA_SIZE = 32;
    const double min = unaligned_load<double>(data + 16);
    const double max = unaligned_load<double>(data + 24);
    if (std::isnan(min) || std::isnan(max) || min > max) {
        throw Exception(error_code, "{}: invalid sketch extrema", NAME);
    }
    const uint64_t bb_items = n % (2 * k);
    const uint64_t bit_pattern = n / (2 * k);
    const uint64_t num_levels = std::popcount(bit_pattern);
    // Exact inputs are replayed item by item on merge. A recorded endpoint
    // absent from the items would be lost, e.g. [10, 20] claiming a minimum of 0.
    // Compaction, on the other hand, can legitimately discard either endpoint.
    const bool exact = bit_pattern == 0;
    bool seen_min = false;
    bool seen_max = false;
    const char* ptr = data + METADATA_SIZE;

    double previous = 0;
    for (uint64_t i = 0; i < bb_items; ++i) {
        const double value = unaligned_load<double>(ptr);
        ptr += sizeof(double);
        if (std::isnan(value) || value < min || value > max) {
            throw Exception(error_code, "{}: invalid retained item", NAME);
        }
        if (base_sorted && i > 0 && value < previous) {
            throw Exception(error_code, "{}: unsorted sketch level", NAME);
        }
        if (exact) {
            seen_min |= value == min;
            seen_max |= value == max;
        }
        previous = value;
    }
    for (uint64_t level = 0; level < num_levels; ++level) {
        for (uint64_t i = 0; i < k; ++i) {
            const double value = unaligned_load<double>(ptr);
            ptr += sizeof(double);
            if (std::isnan(value) || value < min || value > max) {
                throw Exception(error_code, "{}: invalid retained item", NAME);
            }
            if (i > 0 && value < previous) {
                throw Exception(error_code, "{}: unsorted sketch level", NAME);
            }
            previous = value;
        }
    }
    if (exact && (!seen_min || !seen_max)) {
        throw Exception(error_code, "{}: inconsistent exact sketch extrema", NAME);
    }
}

Sketch read_sketch(StringRef bytes, int error_code) {
    constexpr uint8_t BIG_ENDIAN_FLAG = 1;
    constexpr uint8_t EMPTY = 4;
    constexpr uint8_t COMPACT = 8;
    constexpr uint8_t SORTED = 16;
    constexpr size_t HEADER_SIZE = 8;
    constexpr size_t METADATA_SIZE = 32; // header, n, min, max

    if (bytes.size < HEADER_SIZE) {
        throw Exception(error_code, "{}: truncated sketch header", NAME);
    }
    const auto* header = reinterpret_cast<const uint8_t*>(bytes.data);
    const uint8_t flags = header[3];
    if (header[0] > 2 || header[1] != 3 || (flags & BIG_ENDIAN_FLAG) || (flags & 0xe0)) {
        throw Exception(error_code, "{} requires a little-endian SerVer 3 sketch", NAME);
    }
    if (!(flags & EMPTY)) {
        // The native reader also accepts Updatable images, but can read unused slots as samples.
        if (!(flags & COMPACT)) {
            throw Exception(error_code, "{} requires a Compact sketch", NAME);
        }
        if (bytes.size < METADATA_SIZE) {
            throw Exception(error_code, "{}: truncated sketch metadata", NAME);
        }
        // The reader reserves level buffers before checking all item bytes. Each occupied
        // level holds k doubles and the base buffer holds the remainder modulo 2k.
        const auto k = unaligned_load<uint16_t>(header + 4);
        const auto n = unaligned_load<uint64_t>(header + HEADER_SIZE);
        if (k == 0 || n == 0) {
            throw Exception(error_code, "{}: invalid k or sample count", NAME);
        }
        const auto retained = n % (2 * k) + k * std::popcount(n / (2 * k));
        if (bytes.size != METADATA_SIZE + retained * sizeof(double)) {
            throw Exception(error_code, "{}: inconsistent sketch size", NAME);
        }
        validate_serialized_items(bytes.data, k, n, flags & SORTED, error_code);
    }

    try {
        auto sketch = Sketch::deserialize(bytes.data, bytes.size);
        if (bytes.size != sketch.get_serialized_size_bytes()) {
            throw Exception(error_code, "{}: inconsistent sketch size", NAME);
        }
        return sketch;
    } catch (const Exception&) {
        throw;
    } catch (const std::exception& e) {
        throw Exception(error_code, "{}: invalid sketch: {}", NAME, e.what());
    }
}

struct QuantilesState {
    std::optional<Sketch> sketch;
    double rank = 0;
    bool inclusive = true;

    template <typename Input>
    void adopt(Input&& input) {
        // deserialize() reserves 2*k doubles even for four samples at k=4096 (64 KiB).
        // Copy a less-than-half-full base buffer to keep only the live items. All
        // estimation-mode inputs have n >= 2*k and can keep their allocated levels.
        if (input.get_n() < input.get_k()) {
            sketch.emplace(input);
        } else {
            sketch.emplace(std::forward<Input>(input));
        }
    }

    template <typename Input>
    void merge(Input&& input, double input_rank, bool input_inclusive) {
        if (!sketch) {
            // The temporary sorted view used for output assumes a valid rank.
            if (!std::isfinite(input_rank) || input_rank < 0 || input_rank > 1) {
                throw Exception(ErrorCode::INVALID_ARGUMENT, "{}: invalid rank", NAME);
            }
            adopt(std::forward<Input>(input));
            rank = input_rank == 0 ? 0.0 : input_rank;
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
        if (!sketch->is_estimation_mode() && !input.is_estimation_mode() &&
            input.get_k() > sketch->get_k()) {
            Sketch upgraded(input.get_k());
            upgraded.merge(*sketch);
            upgraded.merge(std::forward<Input>(input));
            sketch.emplace(std::move(upgraded));
            return;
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
        // Keep the weighted view only for this lookup. get_quantile() on the sketch
        // caches it until teardown and allocates the view before construction can throw.
        return sketch->get_sorted_view().get_quantile(rank, inclusive);
    }
};

class AggregateFunctionQuantiles final
        : public IAggregateFunctionDataHelper<QuantilesState, AggregateFunctionQuantiles>,
          public MultiExpression {
    static constexpr uint8_t VERSION = 1;
    static constexpr uint8_t HAS_SKETCH = 1;
    static constexpr uint8_t INCLUSIVE = 2;

public:
    using IAggregateFunctionDataHelper::IAggregateFunctionDataHelper;

    String get_name() const override { return NAME; }
    DataTypePtr get_return_type() const override {
        return make_nullable(std::make_shared<DataTypeFloat64>());
    }

    void check_input_columns_type(const IColumn** columns) const override {
        IAggregateFunction::check_input_columns_type(columns);
        check_argument_column_type<ColumnFloat64>(columns[1]);
        if (argument_types.size() == 3) {
            check_argument_column_type<ColumnString>(columns[2]);
        }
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
        auto input = read_sketch(column->get_data_at(row_num), ErrorCode::INVALID_ARGUMENT);
        if (input.is_empty()) {
            return;
        }
        // FE canonicalizes FE-foldable literals; BE-folded literals may retain casing or -0.0.
        const auto rank =
                assert_cast<const ColumnFloat64&, TypeCheckOnRelease::DISABLE>(*columns[1])
                        .get_element(row_num);
        bool inclusive = true;
        if (argument_types.size() == 3) {
            const auto criterion = columns[2]->get_data_at(row_num).to_string_view();
            inclusive = equals_ascii_upper(criterion, "INCLUSIVE");
            // An unknown criterion must not silently select exclusive search.
            if (!inclusive && !equals_ascii_upper(criterion, "EXCLUSIVE")) {
                throw Exception(ErrorCode::INVALID_ARGUMENT, "{}: invalid search criterion", NAME);
            }
        }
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
        auto sketch = read_sketch(buf.read(size), ErrorCode::CORRUPTION);
        if (sketch.is_empty()) {
            throw Exception(ErrorCode::CORRUPTION, "{}: expected non-empty sketch in state", NAME);
        }
        auto& state = data(place);
        state.adopt(std::move(sketch));
        state.rank = rank == 0 ? 0.0 : rank;
        state.inclusive = flags & INCLUSIVE;
    }

    void deserialize_and_merge(AggregateDataPtr __restrict place, AggregateDataPtr __restrict rhs,
                               BufferReadable& buf, Arena& arena) const override {
        // Restore the first partial in place instead of copying its sketch from a temporary state.
        if (!data(place).sketch) {
            deserialize(place, buf, arena);
            return;
        }
        IAggregateFunctionDataHelper::deserialize_and_merge(place, rhs, buf, arena);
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
                if (!result_is_nullable) {
                    throw Exception(ErrorCode::INTERNAL_ERROR, "{} requires a nullable result",
                                    name);
                }
                return creator_without_type::create_ignore_nullable<AggregateFunctionQuantiles>(
                        argument_types, result_is_nullable, attr);
            });
    factory.register_alias(NAME, "ds_quantiles_doubles_estimate");
    factory.register_alias(NAME, "datasketches_quantiles_doubles_estimate");
}

} // namespace doris
