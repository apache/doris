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

#include <gtest/gtest.h>

#include <algorithm>
#include <limits>
#include <utility>
#include <vector>

#include "core/data_type/data_type_date_or_datetime_v2.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_timestamp_ns.h"
#include "core/data_type/data_type_timestamptz.h"
#include "core/string_buffer.hpp"
#include "core/value/vdatetime_value.h"
#include "exprs/aggregate/agg_function_test.h"
#include "exprs/aggregate/aggregate_function_counter_increase.h"

namespace doris::counter_increase_test {

using State = CounterIncreaseState<TYPE_DATETIMEV2>;
using Sample = State::Sample;

static double increase(const std::vector<Sample>& samples) {
    State state;
    for (const auto& sample : samples) {
        state.add(sample.time, sample.value);
    }
    state.sort();
    return state.get();
}

TEST(CounterIncreaseStateTest, CountsResetsInFull) {
    EXPECT_EQ(increase({}), 0);
    EXPECT_EQ(increase({{1, 100}}), 0);
    EXPECT_EQ(increase({{1, 100}, {2, 150}}), 50);
    EXPECT_EQ(increase({{1, 100}, {2, 100}}), 0);
    EXPECT_EQ(increase({{1, 100}, {2, 150}, {3, 20}, {4, 50}}), 100);
    // Two resets, the second to exactly zero.
    EXPECT_EQ(increase({{1, 5}, {2, 3}, {3, 0}, {4, 7}}), 3 + 0 + 7);
}

TEST(CounterIncreaseStateTest, NoRoundingErrorWithoutReset) {
    // Adding the two steps up instead gives 9.999999999999998.
    EXPECT_EQ(increase({{1, 0.1}, {2, 0.3}, {3, 10.1}}), 10);
}

TEST(CounterIncreaseStateTest, LargestValueOfATimeCounts) {
    // 100, 150, 20 in time order: the 90 and the 10 are other reports for the same times.
    EXPECT_EQ(increase({{1, 100}, {2, 90}, {2, 150}, {3, 20}, {3, 10}}), 70);
    EXPECT_EQ(increase({{1, 100}, {1, 150}}), 0);
}

TEST(CounterIncreaseStateTest, SkipsNaN) {
    const double nan = std::numeric_limits<double>::quiet_NaN();
    EXPECT_EQ(increase({{1, 100}, {2, nan}, {3, 20}}), 20);
    EXPECT_EQ(increase({{1, nan}}), 0);
}

// Every order of the rows and every split of them into two states has the same result, also when
// the two states cover interleaved times.
TEST(CounterIncreaseStateTest, IndependentOfOrderAndSplit) {
    const std::vector<std::pair<uint64_t, double>> samples {{1, 100}, {2, 150}, {3, 20},
                                                            {3, 25},  {4, 50},  {5, 10}};
    const double expected = 50 + 25 + 25 + 10;
    std::vector<int> order {0, 1, 2, 3, 4, 5};
    do {
        for (size_t split = 0; split <= order.size(); ++split) {
            State states[2];
            for (size_t i = 0; i < order.size(); ++i) {
                const auto& [time, value] = samples[order[i]];
                states[i < split ? 0 : 1].add(time, value);
            }
            ColumnString buf;
            VectorBufferWriter writer(buf);
            states[1].write(writer);
            writer.commit();
            State received;
            VectorBufferReader reader(buf.get_data_at(0));
            received.read(reader);

            states[0].merge(received);
            states[0].sort();
            ASSERT_EQ(states[0].get(), expected);
        }
    } while (std::ranges::next_permutation(order).found);
}

TEST(CounterIncreaseStateTest, SortsOnlyWhenNeeded) {
    State first;
    first.add(1, 100);
    first.add(2, 150);
    State second;
    second.add(3, 20);
    first.merge(second);
    EXPECT_TRUE(first.sorted);
    // Read out in the middle, as a window function does, and continued.
    EXPECT_EQ(first.get(), 70);
    first.add(2, 160);
    EXPECT_FALSE(first.sorted);
    first.sort();
    EXPECT_EQ(first.get(), 80);
    first.reset();
    EXPECT_TRUE(first.sorted);
    EXPECT_EQ(first.get(), 0);
}

struct AggregateFunctionCounterIncreaseTest : public AggregateFunctiontest {
    template <typename TimeType, typename Time>
    void check(const std::vector<Time>& times) {
        create_agg("counter_increase", false,
                   {std::make_shared<DataTypeFloat64>(), std::make_shared<TimeType>()},
                   std::make_shared<DataTypeFloat64>());
        execute(Block({ColumnHelper::create_column_with_name<DataTypeFloat64>({150, 50, 100, 20}),
                       ColumnHelper::create_column_with_name<TimeType>(times)}),
                ColumnHelper::create_column_with_name<DataTypeFloat64>({100}));
    }
};

TEST_F(AggregateFunctionCounterIncreaseTest, DateTimeV2) {
    std::vector<DateV2Value<DateTimeV2ValueType>> times(4);
    const int microseconds[] = {2, 4, 1, 3};
    for (int i = 0; i < 4; ++i) {
        times[i].unchecked_set_time(2026, 1, 1, 0, 0, 0, microseconds[i]);
    }
    check<DataTypeDateTimeV2>(times);

    std::vector<TimestampTzValue> utc_times;
    for (const auto& time : times) {
        utc_times.emplace_back(time.to_date_int_val());
    }
    check<DataTypeTimeStampTz>(utc_times);
}

TEST_F(AggregateFunctionCounterIncreaseTest, TimeStampNs) {
    // Nanoseconds around 1970, where the integer is negative.
    std::vector<TimeStampNsValue> times;
    for (int64_t nanoseconds : {-1, 1, -2, 0}) {
        times.emplace_back(nanoseconds);
    }
    check<DataTypeTimeStampNs>(times);
}

} // namespace doris::counter_increase_test
