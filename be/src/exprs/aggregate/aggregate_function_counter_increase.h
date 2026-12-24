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

#include <algorithm>
#include <cmath>
#include <memory>
#include <type_traits>
#include <vector>

#include "core/assert_cast.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_number.h"
#include "core/types.h"
#include "exprs/aggregate/aggregate_function.h"

namespace doris {
class Arena;
class BufferReadable;
class BufferWritable;
class IColumn;

/**
 * How much a counter grew over its samples: counter_increase(value, time).
 *
 * A counter only goes up, except that it restarts from zero when the process that keeps it
 * restarts. A value lower than the one before it therefore means a reset, and counts in full:
 *
 *   samples in time order:  100  150   20   50
 *   growth:                     +50  +20  +30   = 100      (max - min and last - first are wrong)
 *
 * Whether a sample is a reset depends on its neighbour in time, but rows arrive in any order and
 * each partial state holds an arbitrary subset of them. Reducing a state to (first, last, growth)
 * is not possible: from {100, 20} and {150, 50} above, neither state can tell which of its steps
 * survives once the other's samples fall in between. So the state keeps every sample, 16 bytes
 * each, and the result is computed after all states are merged.
 */
template <PrimitiveType T>
struct CounterIncreaseState {
    using TimestampType = std::conditional_t<T == TYPE_TIMESTAMP_NS, Int64, UInt64>;

    struct Sample {
        TimestampType time;
        double value;

        // The value takes part so that the order, and with it the result, does not depend on the
        // order in which samples with the same time arrive.
        bool operator<(const Sample& rhs) const {
            return time != rhs.time ? time < rhs.time : value < rhs.value;
        }
    };

    std::vector<Sample> samples;
    // Rows of a table sorted by time usually arrive in order, and then nothing needs sorting.
    bool sorted = true;

    void reset() {
        samples.clear();
        sorted = true;
    }

    void append(const Sample& sample) {
        sorted = sorted && (samples.empty() || !(sample < samples.back()));
        samples.push_back(sample);
    }

    void add(TimestampType time, double value) {
        // NaN compares false with everything, so it has no place in the order and would hide a
        // reset: in 100, NaN, 20 neither step is a decrease. It carries no count, so skip it.
        if (std::isnan(value)) {
            return;
        }
        append({time, value});
    }

    void merge(const CounterIncreaseState& rhs) {
        for (const auto& sample : rhs.samples) {
            append(sample);
        }
    }

    void write(BufferWritable& buf) const {
        buf.write_var_uint(samples.size());
        for (const auto& sample : samples) {
            buf.write_binary(sample);
        }
    }

    void read(BufferReadable& buf) {
        reset();
        UInt64 size = 0;
        buf.read_var_uint(size);
        samples.reserve(size);
        for (UInt64 i = 0; i < size; ++i) {
            Sample sample;
            buf.read_binary(sample);
            append(sample);
        }
    }

    void sort() {
        if (!sorted) {
            std::sort(samples.begin(), samples.end());
            sorted = true;
        }
    }

    /// Requires sorted samples. Fewer than two samples have no growth between them.
    double get() const {
        // The growth is last - first, plus the value lost at each reset. For 100, 150, 20, 50 that
        // is 50 - 100 + 150. Without a reset this is a single subtraction, so rounding errors do
        // not pile up over many samples.
        double lost = 0;
        const Sample* first = nullptr;
        const Sample* previous = nullptr;
        for (size_t i = 0; i < samples.size(); ++i) {
            // Of samples with the same time only the last, which has the largest value, counts.
            // Otherwise a time reported as both 100 and 150 would grow by 50 within no time.
            if (i + 1 < samples.size() && samples[i + 1].time == samples[i].time) {
                continue;
            }
            const Sample& current = samples[i];
            if (previous == nullptr) {
                first = &current;
            } else if (current.value < previous->value) {
                lost += previous->value;
            }
            previous = &current;
        }
        return previous == nullptr ? 0 : previous->value - first->value + lost;
    }
};

template <PrimitiveType T>
class AggregateFunctionCounterIncrease final
        : public IAggregateFunctionDataHelper<CounterIncreaseState<T>,
                                              AggregateFunctionCounterIncrease<T>>,
          MultiExpression,
          NullableAggregateFunction {
public:
    using TimeColumn = PrimitiveTypeTraits<T>::ColumnType;

    AggregateFunctionCounterIncrease(const DataTypes& argument_types_)
            : IAggregateFunctionDataHelper<CounterIncreaseState<T>,
                                           AggregateFunctionCounterIncrease<T>>(argument_types_) {}

    String get_name() const override { return "counter_increase"; }

    DataTypePtr get_return_type() const override { return std::make_shared<DataTypeFloat64>(); }

    void reset(AggregateDataPtr __restrict place) const override { this->data(place).reset(); }

    void add(AggregateDataPtr __restrict place, const IColumn** columns, ssize_t row_num,
             Arena&) const override {
        const double value =
                assert_cast<const ColumnFloat64&, TypeCheckOnRelease::DISABLE>(*columns[0])
                        .get_data()[row_num];
        const auto time = assert_cast<const TimeColumn&, TypeCheckOnRelease::DISABLE>(*columns[1])
                                  .get_data()[row_num]
                                  .to_date_int_val();
        this->data(place).add(time, value);
    }

    void check_input_columns_type(const IColumn** columns) const override {
        this->template check_argument_column_type<ColumnFloat64>(columns[0]);
        this->template check_argument_column_type<TimeColumn>(columns[1]);
    }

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
        this->data(const_cast<AggregateDataPtr>(place)).sort();
        assert_cast<ColumnFloat64&, TypeCheckOnRelease::DISABLE>(to).get_data().push_back(
                this->data(place).get());
    }
};

} // namespace doris
