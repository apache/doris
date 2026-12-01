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

#include "exprs/aggregate/aggregate_function_linear_histogram.h"

#include <fast_float/fast_float.h>
#include <glog/logging.h>
#include <rapidjson/stringbuffer.h>
#include <rapidjson/writer.h>

#include <algorithm>
#include <cmath>
#include <limits>
#include <system_error>
#include <utility>
#include <vector>

#include "agent/be_exec_version_manager.h"
#include "common/exception.h"
#include "core/call_on_type_index.h"
#include "exprs/aggregate/helpers.h"

namespace doris {
namespace {
constexpr int64_t MIN_KEY = std::numeric_limits<int32_t>::min();
constexpr int64_t MAX_KEY = std::numeric_limits<int32_t>::max();
constexpr uint32_t STATE_FORMAT = 1;

template <typename F>
void dispatch_histogram_number(PrimitiveType type, F&& f) {
    // A nonnumeric interval/offset can reach the factory through an aggregate-state type.
    if (!dispatch_type_base<F, DispatchDataTypeMask::NUMBER>(type, std::forward<F>(f))) {
        throw Exception(ErrorCode::INVALID_ARGUMENT, "LINEAR_HISTOGRAM requires numeric arguments");
    }
}
} // namespace

LinearHistogramNumber read_linear_histogram_number(const IColumn& column, size_t row,
                                                   PrimitiveType type, UInt32 scale) {
    LinearHistogramNumber result;
    result.scale = scale;
    dispatch_histogram_number(type, [&](auto tag) {
        constexpr auto PT = decltype(tag)::PType;
        using Column = typename decltype(tag)::ColumnType;
        const auto& value =
                assert_cast<const Column&, TypeCheckOnRelease::DISABLE>(column).get_data()[row];
        if constexpr (PT == TYPE_FLOAT || PT == TYPE_DOUBLE) {
            result.is_floating = true;
            result.floating = value;
        } else if constexpr (PT == TYPE_DECIMALV2) {
            result.unscaled = value.value();
        } else if constexpr (is_decimal(PT)) {
            result.unscaled = value.value;
        } else {
            result.unscaled = value;
        }
        return true;
    });
    return result;
}

void check_linear_histogram_column(const IColumn& column, PrimitiveType type) {
    dispatch_histogram_number(type, [&](auto tag) {
        using Column = typename decltype(tag)::ColumnType;
        (void)assert_cast<const Column&>(column);
        return true;
    });
}

LinearHistogramData::Wide LinearHistogramData::power_of_ten(UInt32 scale) {
    // Decimal scales are at most 76, so reuse the existing Int256 power table;
    // widen before multiplying values, not while recomputing powers per input row.
    return Wide(decimal_scale_multiplier<wide::Int256>(scale));
}

std::string LinearHistogramData::decimal_text(Wide value, UInt32 scale) {
    const bool negative = value < 0;
    if (negative) {
        value = -value;
    }
    // The standard decimal formatter supports at most Int256, whereas a boundary
    // may exceed Decimal256 after scale alignment or multiplication by its key.
    std::string text;
    do {
        text.push_back(static_cast<char>('0' + static_cast<int>(value % 10)));
        value /= 10;
    } while (value != 0);
    while (text.size() <= scale) {
        text.push_back('0');
    }
    std::reverse(text.begin(), text.end());
    if (scale != 0) {
        text.insert(text.size() - scale, 1, '.');
    }
    // Preserve the existing JSON number spelling for integral boundaries (1.0),
    // while stripping only redundant fractional zeroes, never significant digits.
    if (scale == 0) {
        text += ".0";
    } else {
        while (text.back() == '0' && text[text.size() - 2] != '.') {
            text.pop_back();
        }
    }
    if (negative) {
        text.insert(text.begin(), '-');
    }
    return text;
}

void LinearHistogramData::reset() {
    parameters_cached = false;
    initialized = false;
    exact = false;
    boundary_scale = 0;
    exact_interval = 0;
    exact_offset = 0;
    interval = 0;
    offset = 0;
    buckets.clear();
}

bool LinearHistogramData::same_parameters(const LinearHistogramData& rhs) const {
    return exact == rhs.exact &&
           (exact ? boundary_scale == rhs.boundary_scale && exact_interval == rhs.exact_interval &&
                            exact_offset == rhs.exact_offset
                  : interval == rhs.interval && offset == rhs.offset);
}

void LinearHistogramData::set_parameters(const LinearHistogramNumber& width,
                                         const LinearHistogramNumber& origin) {
    // Materialized literal columns repeat these values for every input row.
    if (parameters_cached && width == cached_interval && origin == cached_offset) {
        return;
    }
    LinearHistogramData parameters;
    // A DECIMAL column/expression follows the same exact path as a DECIMAL
    // literal; an explicit FLOAT/DOUBLE in either parameter selects floating arithmetic.
    parameters.exact = !width.is_floating && !origin.is_floating;
    if (parameters.exact) {
        parameters.boundary_scale = std::max(width.scale, origin.scale);
        parameters.exact_interval =
                Wide(width.unscaled) * power_of_ten(parameters.boundary_scale - width.scale);
        parameters.exact_offset =
                Wide(origin.unscaled) * power_of_ten(parameters.boundary_scale - origin.scale);
        // Zero/negative widths and offsets outside [0,width) have no valid bucket partition.
        if (parameters.exact_interval <= 0 || parameters.exact_offset < 0 ||
            parameters.exact_offset >= parameters.exact_interval) {
            throw Exception(
                    ErrorCode::INVALID_ARGUMENT,
                    "Invalid LINEAR_HISTOGRAM interval or offset; interval should be larger "
                    "than 0 and offset should be in [0, interval)");
        }
    } else {
        const auto as_double = [](const LinearHistogramNumber& value) {
            return value.is_floating
                           ? value.floating
                           : static_cast<double>(value.unscaled) / std::pow(10.0, value.scale);
        };
        parameters.interval = as_double(width);
        parameters.offset = as_double(origin);
        // NaN bypasses ordinary range comparisons; infinity cannot delimit finite buckets.
        if (!std::isfinite(parameters.interval) || parameters.interval <= 0 ||
            !std::isfinite(parameters.offset) || parameters.offset < 0 ||
            parameters.offset >= parameters.interval) {
            throw Exception(
                    ErrorCode::INVALID_ARGUMENT,
                    "Invalid LINEAR_HISTOGRAM interval or offset; interval should be finite "
                    "and larger than 0 and offset should be in [0, interval)");
        }
    }
    // Varying width/offset within a group would reinterpret already counted keys.
    if (initialized && !same_parameters(parameters)) {
        throw Exception(ErrorCode::INVALID_ARGUMENT,
                        "LINEAR_HISTOGRAM interval and offset must be constant within a group");
    }
    exact = parameters.exact;
    boundary_scale = parameters.boundary_scale;
    exact_interval = parameters.exact_interval;
    exact_offset = parameters.exact_offset;
    interval = parameters.interval;
    offset = parameters.offset;
    initialized = true;
    parameters_cached = true;
    cached_interval = width;
    cached_offset = origin;
}

void LinearHistogramData::check_key(const Wide& key) {
    // Both endpoint keys are excluded: result construction also needs key + 1.
    if (key <= MIN_KEY || key >= MAX_KEY) {
        throw Exception(ErrorCode::INVALID_ARGUMENT,
                        "LINEAR_HISTOGRAM value exceeds the bucket range limit");
    }
}

LinearHistogramData::Wide LinearHistogramData::exact_boundary(int64_t key) const {
    return exact_offset + exact_interval * key;
}

template <typename Float>
Float LinearHistogramData::floating_boundary(int64_t key) const {
    if (!exact) {
        return static_cast<Float>(key * interval + offset);
    }
    const auto text = decimal_text(exact_boundary(key), boundary_scale);
    Float result = 0;
    const auto parsed = fast_float::from_chars(text.data(), text.data() + text.size(), result);
    // fast_float produces signed zero on underflow and infinity on overflow.
    // For example, 1e-76 becomes FLOAT zero; 1e76 becomes FLOAT infinity.
    DCHECK((parsed.ec == std::errc() || parsed.ec == std::errc::result_out_of_range) &&
           parsed.ptr == text.data() + text.size());
    return result;
}

template <typename Float>
int32_t LinearHistogramData::floating_key(Float value) const {
    // Comparisons with NaN are unordered and cannot identify a bucket.
    if (!std::isfinite(value)) {
        throw Exception(ErrorCode::INVALID_ARGUMENT, "LINEAR_HISTOGRAM value should be finite");
    }
    double estimate;
    if (exact) {
        estimate = (static_cast<double>(value) -
                    static_cast<double>(exact_offset) / std::pow(10.0, boundary_scale)) /
                   (static_cast<double>(exact_interval) / std::pow(10.0, boundary_scale));
    } else {
        estimate = (static_cast<double>(value) - offset) / interval;
    }
    // The usual bucket needs two comparisons. Only convert a finite, in-range
    // estimate to an integer; tiny widths can overflow the floating quotient.
    if (std::isfinite(estimate) && estimate >= MIN_KEY + 1 && estimate < MAX_KEY) {
        const int64_t key = static_cast<int64_t>(std::floor(estimate));
        if (value >= floating_boundary<Float>(key) && value < floating_boundary<Float>(key + 1)) {
            return static_cast<int32_t>(key);
        }
    }

    // Adjacent decimal endpoints can collapse to the same FLOAT. For example,
    // near key 1e9 a width of 1 has many equal FLOAT endpoints, not just two.
    // Upper-bound search assigns equality to the last lower endpoint <= value.
    if (value < floating_boundary<Float>(MIN_KEY + 1) ||
        value >= floating_boundary<Float>(MAX_KEY)) {
        throw Exception(ErrorCode::INVALID_ARGUMENT,
                        "LINEAR_HISTOGRAM value exceeds the bucket range limit");
    }
    int64_t lower = MIN_KEY + 1;
    int64_t upper = MAX_KEY;
    while (lower + 1 < upper) {
        const int64_t middle = lower + (upper - lower) / 2;
        if (value >= floating_boundary<Float>(middle)) {
            lower = middle;
        } else {
            upper = middle;
        }
    }
    return static_cast<int32_t>(lower);
}

void LinearHistogramData::add_fixed(const wide::Int256& value, UInt32 scale) {
    if (!exact) {
        add_floating(static_cast<double>(value) / std::pow(10.0, scale), false);
        return;
    }
    const UInt32 common_scale = std::max(boundary_scale, scale);
    const Wide numerator = Wide(value) * power_of_ten(common_scale - scale) -
                           exact_offset * power_of_ten(common_scale - boundary_scale);
    const Wide denominator = exact_interval * power_of_ten(common_scale - boundary_scale);
    Wide key = numerator / denominator;
    // Integer division truncates toward zero. A negative nonmultiple, e.g.
    // (-0.16 - 0.05) / 0.1 = -2.1, belongs to key -3, not key -2.
    if (numerator < 0 && numerator % denominator != 0) {
        --key;
    }
    check_key(key);
    ++buckets[static_cast<int32_t>(key)];
}

void LinearHistogramData::add_floating(double value, bool is_float32) {
    // Fixed-point endpoints must round directly to the column's floating type.
    // Going through DOUBLE first can double-round a FLOAT midpoint.
    const auto key =
            is_float32 && exact ? floating_key(static_cast<float>(value)) : floating_key(value);
    ++buckets[key];
}

void LinearHistogramData::merge(const LinearHistogramData& rhs) {
    if (!rhs.initialized) {
        return;
    }
    // Distinct partial groups must not reinterpret one another's bucket keys.
    if (initialized && !same_parameters(rhs)) {
        throw Exception(ErrorCode::INVALID_ARGUMENT,
                        "LINEAR_HISTOGRAM interval and offset must be constant within a group");
    }
    if (!initialized) {
        initialized = true;
        exact = rhs.exact;
        boundary_scale = rhs.boundary_scale;
        exact_interval = rhs.exact_interval;
        exact_offset = rhs.exact_offset;
        interval = rhs.interval;
        offset = rhs.offset;
    }
    for (const auto& [key, count] : rhs.buckets) {
        buckets[key] += count;
    }
}

void LinearHistogramData::write(BufferWritable& buf) const {
    buf.write_binary(STATE_FORMAT);
    buf.write_binary(initialized);
    buf.write_binary(exact);
    buf.write_binary(boundary_scale);
    buf.write_binary(exact_interval);
    buf.write_binary(exact_offset);
    buf.write_binary(interval);
    buf.write_binary(offset);
    buf.write_binary(buckets.size());
    for (const auto& [key, count] : buckets) {
        buf.write_binary(key);
        buf.write_binary(count);
    }
}

void LinearHistogramData::read(BufferReadable& buf) {
    reset();
    uint32_t format;
    buf.read_binary(format);
    // Never interpret an old double-only state as this version's exact integers.
    if (format != STATE_FORMAT) {
        throw Exception(ErrorCode::INVALID_ARGUMENT, "Unsupported LINEAR_HISTOGRAM state format");
    }
    buf.read_binary(initialized);
    buf.read_binary(exact);
    buf.read_binary(boundary_scale);
    buf.read_binary(exact_interval);
    buf.read_binary(exact_offset);
    buf.read_binary(interval);
    buf.read_binary(offset);
    // Scales above Decimal256's maximum would invalidate the intermediate-width bound.
    if (boundary_scale > BeConsts::MAX_DECIMAL256_PRECISION) {
        throw Exception(ErrorCode::INVALID_ARGUMENT, "Invalid LINEAR_HISTOGRAM state scale");
    }
    size_t size;
    buf.read_binary(size);
    for (size_t i = 0; i < size; ++i) {
        int32_t key;
        size_t count;
        buf.read_binary(key);
        buf.read_binary(count);
        check_key(Wide(key));
        buckets[key] = count;
    }
}

void LinearHistogramData::insert_result_into(IColumn& to) const {
    std::vector<std::pair<int32_t, size_t>> sorted(buckets.begin(), buckets.end());
    std::sort(sorted.begin(), sorted.end(),
              [](const auto& lhs, const auto& rhs) { return lhs.first < rhs.first; });
    rapidjson::StringBuffer buffer;
    rapidjson::Writer<rapidjson::StringBuffer> writer(buffer);
    writer.StartObject();
    writer.Key("num_buckets");
    writer.Uint64(sorted.empty() ? 0 : int64_t(sorted.back().first) - sorted.front().first + 1);
    writer.Key("buckets");
    writer.StartArray();
    size_t accumulated = 0;
    if (!sorted.empty()) {
        int64_t key = sorted.front().first;
        for (const auto& [occupied_key, count] : sorted) {
            for (; key <= occupied_key; ++key) {
                writer.StartObject();
                const auto write_boundary = [&](int64_t boundary_key) {
                    if (exact) {
                        const auto text =
                                decimal_text(exact_boundary(boundary_key), boundary_scale);
                        writer.RawValue(text.data(), text.size(), rapidjson::kNumberType);
                    } else {
                        const double boundary = boundary_key * interval + offset;
                        // A finite width (e.g. 1e308) can overflow at an upper endpoint.
                        if (!std::isfinite(boundary)) {
                            throw Exception(ErrorCode::INVALID_ARGUMENT,
                                            "LINEAR_HISTOGRAM boundary should be finite");
                        }
                        writer.Double(boundary);
                    }
                };
                writer.Key("lower");
                write_boundary(key);
                writer.Key("upper");
                write_boundary(key + 1);
                const size_t bucket_count = key == occupied_key ? count : 0;
                accumulated += bucket_count;
                writer.Key("count");
                writer.Uint64(bucket_count);
                writer.Key("acc_count");
                writer.Uint64(accumulated);
                writer.EndObject();
            }
        }
    }
    writer.EndArray();
    writer.EndObject();
    assert_cast<ColumnString&, TypeCheckOnRelease::DISABLE>(to).insert_data(buffer.GetString(),
                                                                            buffer.GetSize());
}

const std::string AggregateFunctionLinearHistogramConsts::NAME = "linear_histogram";

template <PrimitiveType T, typename Data>
using HistogramWithInputParam = AggregateFunctionLinearHistogram<T, Data, true>;

template <PrimitiveType T, typename Data>
using HistogramNormal = AggregateFunctionLinearHistogram<T, Data, false>;

AggregateFunctionPtr create_aggregate_function_linear_histogram(const std::string& name,
                                                                const DataTypes& argument_types,
                                                                const DataTypePtr& result_type,
                                                                const bool result_is_nullable,
                                                                const AggregateFunctionAttr& attr) {
    // Old plans and persisted aggregate states use the double-only representation.
    // Reject them before interpreting typed columns or decoding the new exact state.
    // State combinators use nested lookup, which skips the factory's top-level
    // restriction check, so the creator must enforce the same capability.
    BeExecVersionManager::check_function_restriction(attr.be_exec_version, name);
    using creator = creator_with_type_list<TYPE_BOOLEAN, TYPE_TINYINT, TYPE_SMALLINT, TYPE_INT,
                                           TYPE_BIGINT, TYPE_LARGEINT, TYPE_FLOAT, TYPE_DOUBLE,
                                           TYPE_DECIMAL32, TYPE_DECIMAL64, TYPE_DECIMAL128I,
                                           TYPE_DECIMALV2, TYPE_DECIMAL256>;
    bool has_offset = (argument_types.size() == 3);
    if (has_offset) {
        return creator::create<HistogramWithInputParam, AggregateFunctionLinearHistogramData>(
                argument_types, result_is_nullable, attr);
    } else {
        return creator::create<HistogramNormal, AggregateFunctionLinearHistogramData>(
                argument_types, result_is_nullable, attr);
    }
}

void register_aggregate_function_linear_histogram(AggregateFunctionSimpleFactory& factory) {
    BeExecVersionManager::registe_restrict_function_compatibility(
            AggregateFunctionLinearHistogramConsts::NAME, SUPPORT_TYPED_LINEAR_HISTOGRAM_VERSION);
    factory.register_function_both(AggregateFunctionLinearHistogramConsts::NAME,
                                   create_aggregate_function_linear_histogram);
}

} // namespace doris
