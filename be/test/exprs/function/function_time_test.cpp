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

#include <array>
#include <limits>
#include <memory>
#include <string>

#include "cctz/time_zone.h"
#include "core/column/column_const.h"
#include "core/column/column_nullable.h"
#include "core/column/column_string.h"
#include "core/data_type/data_type_date.h"
#include "core/data_type/data_type_date_or_datetime_v2.h"
#include "core/data_type/data_type_date_time.h"
#include "core/data_type/data_type_decimal.h"
#include "core/data_type/data_type_factory.hpp"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_string.h"
#include "core/data_type/data_type_time.h"
#include "core/data_type/data_type_timestamptz.h"
#include "core/types.h"
#include "core/value/time_value.h"
#include "core/value/timestamptz_value.h"
#include "core/value/vdatetime_value.h"
#include "exprs/function/date_time_transforms.h"
#include "exprs/function/function_date_or_datetime_computation.h"
#include "exprs/function/function_test_util.h"
#include "exprs/function/simple_function_factory.h"
#include "testutil/column_helper.h"
#include "testutil/datetime_ut_util.h"
#include "testutil/mock/mock_runtime_state.h"
#include "util/timezone_utils.h"

namespace doris {
using namespace ut_type;

TEST(VTimestampFunctionsTest, timestamptz_calendar_day_dispatch) {
    MockRuntimeState state;
    ASSERT_TRUE(cctz::load_time_zone("America/New_York", &state._timezone_obj));
    FunctionContext context;
    context._state = &state;
    const auto spring = make_timestamptz(2024, 3, 9, 17, 0, 0, 123456);
    const auto autumn = make_timestamptz(2024, 11, 2, 16, 0, 0, 123456);
    using TimestampColumn = ColumnVector<TYPE_TIMESTAMPTZ>;
    FunctionDateOrDateTimeComputation<AddDaysImpl<TYPE_TIMESTAMPTZ>> function;
    // Exercise vector/vector, vector/constant and constant/vector with nullable inputs.
    for (const bool left_const : {false, true}) {
        for (const bool right_const : {false, true}) {
            // The default IFunction wrapper materializes the constant/constant case.
            if (left_const && right_const) {
                continue;
            }
            auto timestamps = TimestampColumn::create();
            timestamps->insert_value(spring);
            timestamps->insert_value(autumn);
            // An invalid nested timestamp must never be evaluated for a NULL row.
            timestamps->insert_value(TimestampTzValue(0));
            auto null_map = ColumnBool::create(3, 0);
            null_map->get_data()[2] = 1;
            ColumnPtr left = ColumnNullable::create(std::move(timestamps), std::move(null_map));
            auto deltas = ColumnInt32::create();
            deltas->insert_value(1);
            deltas->insert_value(-1);
            deltas->insert_value(1);
            ColumnPtr right = deltas->get_ptr();
            if (left_const) {
                left = ColumnConst::create(left->clone_resized(1), 3);
            }
            if (right_const) {
                right = ColumnConst::create(right->clone_resized(1), 3);
            }
            const auto type = make_nullable(std::make_shared<DataTypeTimeStampTz>(6));
            Block block {{left, type, "ts"},
                         {right, std::make_shared<DataTypeInt32>(), "days"},
                         {nullptr, type, "result"}};
            ASSERT_TRUE(function.execute_impl(&context, block, {0, 1}, 2, 3).ok());
            const auto& result =
                    assert_cast<const ColumnNullable&>(*block.get_by_position(2).column);
            const auto& values = assert_cast<const TimestampColumn&>(result.get_nested_column());
            for (size_t row = 0; row < 3; ++row) {
                if (!left_const && row == 2) {
                    EXPECT_TRUE(result.is_null_at(row));
                    continue;
                }
                auto expected = left_const || row == 0 ? spring : autumn;
                ASSERT_TRUE(expected.date_add_days(right_const || row != 1 ? 1 : -1,
                                                   state._timezone_obj));
                EXPECT_EQ(values.get_data()[row], expected);
            }
        }
    }
    EXPECT_EQ(AddHoursImpl<TYPE_TIMESTAMPTZ>::execute(spring, 24, state._timezone_obj),
              make_timestamptz(2024, 3, 10, 17, 0, 0, 123456));
    EXPECT_EQ(SubtractDaysImpl<TYPE_TIMESTAMPTZ>::execute(
                      make_timestamptz(2024, 3, 10, 16, 0, 0, 123456), 1, state._timezone_obj),
              spring);
}

TEST(VTimestampFunctionsTest, iso8601_preserves_negative_subhour_offset) {
    MockRuntimeState state;
    state._timezone_obj = cctz::fixed_time_zone(cctz::seconds(-1800));
    FunctionContext context;
    context._state = &state;

    DateV2Value<DateTimeV2ValueType> utc_datetime;
    utc_datetime.unchecked_set_time(2024, 1, 1, 0, 0, 0, 0);
    TimestampTzValue value(utc_datetime);
    ColumnString::Chars chars;
    chars.resize(ToIso8601Impl<TYPE_TIMESTAMPTZ>::max_size);
    size_t offset = 0;
    ToIso8601Impl<TYPE_TIMESTAMPTZ>::execute(value, chars, offset, nullptr, &context);

    EXPECT_EQ(std::string(reinterpret_cast<const char*>(chars.data()), offset),
              "2023-12-31T23:30:00.000000-00:30");

    state._timezone_obj = cctz::fixed_time_zone(cctz::seconds(8 * 3600 + 5 * 60 + 43));
    offset = 0;
    ToIso8601Impl<TYPE_TIMESTAMPTZ>::execute(value, chars, offset, nullptr, &context);
    EXPECT_EQ(std::string(reinterpret_cast<const char*>(chars.data()), offset),
              "2024-01-01T08:05:43.000000+08:05:43");
}

TEST(VTimestampFunctionsTest, timestamptz_years_use_local_date) {
    MockRuntimeState state;
    state._timezone_obj = cctz::fixed_time_zone(cctz::seconds(8 * 3600));
    FunctionContext context;
    context._state = &state;
    using Add = DateTimeOp<TYPE_TIMESTAMPTZ, TYPE_INT, TimestampTzValue,
                           AddYearsImpl<TYPE_TIMESTAMPTZ>>;
    using Sub = DateTimeOp<TYPE_TIMESTAMPTZ, TYPE_INT, TimestampTzValue,
                           SubtractYearsImpl<TYPE_TIMESTAMPTZ>>;

    // One input is enough to expose the bug. Its local date is February 29,
    // but its UTC date is February 28. Keep a fraction to detect precision loss.
    DateV2Value<DateTimeV2ValueType> local;
    local.unchecked_set_time(2024, 2, 29, 0, 0, 0, 123456);
    TimestampTzValue input;
    ASSERT_TRUE(input.from_datetime(local, state._timezone_obj, 6, 6));
    const struct {
        int delta;
        int year;
        int day;
    } cases[] = {{1, 2025, 28}, {-1, 2023, 28}, {4, 2028, 29},    {-4, 2020, 29},
                 {0, 2024, 29}, {76, 2100, 28}, {-124, 1900, 28}, {-24, 2000, 29}};
    for (const auto& test : cases) {
        SCOPED_TRACE(test.delta);
        local.unchecked_set_time(test.year, 2, test.day, 0, 0, 0, 123456);
        TimestampTzValue expected;
        ASSERT_TRUE(expected.from_datetime(local, state._timezone_obj, 6, 6));
        EXPECT_EQ(Add::execute(input, test.delta, &context), expected);
        EXPECT_EQ(Sub::execute(input, -test.delta, &context), expected);
    }
}

TEST(VTimestampFunctionsTest, timestamptz_years_check_date_range) {
    MockRuntimeState state;
    state._timezone_obj = cctz::fixed_time_zone(cctz::seconds(8 * 3600));
    FunctionContext context;
    context._state = &state;
    using Add = DateTimeOp<TYPE_TIMESTAMPTZ, TYPE_INT, TimestampTzValue,
                           AddYearsImpl<TYPE_TIMESTAMPTZ>>;

    // Local year 0 is valid, but its first eight hours fall in UTC year -1.
    DateV2Value<DateTimeV2ValueType> utc;
    utc.unchecked_set_time(0, 12, 31, 16, 0, 0, 0);
    EXPECT_THROW(Add::execute(TimestampTzValue(utc), -1, &context), Exception);

    // This UTC input is valid, but its local date is in year 10000.
    // Do not allow a year change to hide an invalid local input date.
    utc.unchecked_set_time(9999, 12, 31, 20, 0, 0, 0);
    EXPECT_THROW(Add::execute(TimestampTzValue(utc), -1, &context), Exception);
}

TEST(VTimestampFunctionsTest, timestamptz_years_reject_invalid_utc_source) {
    MockRuntimeState state;
    state._timezone_obj = cctz::fixed_time_zone(cctz::seconds(-8 * 3600));
    FunctionContext context;
    context._state = &state;
    using Add = DateTimeOp<TYPE_TIMESTAMPTZ, TYPE_INT, TimestampTzValue,
                           AddYearsImpl<TYPE_TIMESTAMPTZ>>;
    using Sub = DateTimeOp<TYPE_TIMESTAMPTZ, TYPE_INT, TimestampTzValue,
                           SubtractYearsImpl<TYPE_TIMESTAMPTZ>>;

    // The string parser can produce this invalid UTC date from local
    // 0000-02-28 20:00 in -08:00. A year change must not hide the invalid source.
    DateV2Value<DateTimeV2ValueType> utc;
    utc.unchecked_set_time(0, 2, 29, 4, 0, 0, 123456);
    TimestampTzValue input(utc);
    ASSERT_FALSE(input.is_valid_date());
    for (int years : {0, 1}) {
        SCOPED_TRACE(years);
        EXPECT_THROW(Add::execute(input, years, &context), Exception);
        EXPECT_THROW(Sub::execute(input, -years, &context), Exception);
    }

    // A valid UTC date in year zero still supports both directions and keeps its fraction.
    utc.unchecked_set_time(0, 2, 28, 4, 0, 0, 123456);
    input = TimestampTzValue(utc);
    utc.unchecked_set_time(1, 2, 28, 4, 0, 0, 123456);
    EXPECT_EQ(Add::execute(input, 1, &context), TimestampTzValue(utc));
    EXPECT_EQ(Sub::execute(input, -1, &context), TimestampTzValue(utc));
}

TEST(VTimestampFunctionsTest, timestamptz_years_keep_dst_policy) {
    MockRuntimeState state;
    ASSERT_TRUE(cctz::load_time_zone("America/New_York", &state._timezone_obj));
    FunctionContext context;
    context._state = &state;
    using Add = DateTimeOp<TYPE_TIMESTAMPTZ, TYPE_INT, TimestampTzValue,
                           AddYearsImpl<TYPE_TIMESTAMPTZ>>;
    using Sub = DateTimeOp<TYPE_TIMESTAMPTZ, TYPE_INT, TimestampTzValue,
                           SubtractYearsImpl<TYPE_TIMESTAMPTZ>>;

    // Both occurrences of local 01:30 must retain their input offset for a zero interval.
    DateV2Value<DateTimeV2ValueType> utc;
    for (int hour : {5, 6}) {
        utc.unchecked_set_time(2024, 11, 3, hour, 30, 0, 123456);
        const TimestampTzValue input(utc);
        EXPECT_EQ(Add::execute(input, 0, &context), input);
        EXPECT_EQ(Sub::execute(input, 0, &context), input);
    }

    // Adding from 2023 retains -04:00; subtracting from 2025 retains -05:00.
    utc.unchecked_set_time(2023, 11, 3, 5, 30, 0, 123456);
    TimestampTzValue input(utc);
    utc.unchecked_set_time(2024, 11, 3, 5, 30, 0, 123456);
    EXPECT_EQ(Add::execute(input, 1, &context), TimestampTzValue(utc));
    utc.unchecked_set_time(2025, 11, 3, 6, 30, 0, 123456);
    input = TimestampTzValue(utc);
    utc.unchecked_set_time(2024, 11, 3, 6, 30, 0, 123456);
    EXPECT_EQ(Sub::execute(input, 1, &context), TimestampTzValue(utc));

    // The target 2024-03-10 02:30 does not exist in New York. Move forward by
    // the one-hour gap to 03:30 and keep the fraction, which is 07:30 UTC.
    utc.unchecked_set_time(2023, 3, 10, 7, 30, 0, 123456);
    input = TimestampTzValue(utc);
    utc.unchecked_set_time(2024, 3, 10, 7, 30, 0, 123456);
    EXPECT_EQ(Add::execute(input, 1, &context), TimestampTzValue(utc));
    EXPECT_EQ(Sub::execute(input, -1, &context), TimestampTzValue(utc));
}

template <typename Transform>
void check_quarter_interval_overflow(const typename Transform::InputValueType& date) {
    SCOPED_TRACE(Transform::name);
    SCOPED_TRACE(Transform::ArgPType);
    // Cover small wrapped month offsets and Int32 multiplication/negation boundaries.
    for (Int32 quarters :
         {1431655765, 1431655766, -1431655765, -1431655766, 715827882, 715827883, -715827882,
          -715827883, std::numeric_limits<Int32>::min(), std::numeric_limits<Int32>::max()}) {
        SCOPED_TRACE(quarters);
        EXPECT_THROW(Transform::execute(date, quarters), Exception);
    }
}

template <typename Transform>
void check_quarter_sub_int_min(const typename Transform::InputValueType& date) {
    SCOPED_TRACE(Transform::ArgPType);
    using Op = DateTimeOp<Transform::ArgPType, Transform::IntervalPType,
                          typename Transform::ReturnValueType, Transform>;
    EXPECT_NO_THROW(Op::check_interval(date, std::numeric_limits<Int32>::min()));
    try {
        Transform::execute(date, std::numeric_limits<Int32>::min());
        FAIL() << "Subtracting INT_MIN quarters must report a date-range error";
    } catch (const Exception& e) {
        EXPECT_EQ(e.code(), ErrorCode::OUT_OF_BOUND);
        // Include the delimiter: a negative delta contains the same digits.
        EXPECT_NE(e.to_string().find(", 6442450944 out of range"), std::string::npos)
                << e.to_string();
    }
}

TEST(VTimestampFunctionsTest, quarter_interval_overflow) {
    DateV2Value<DateV2ValueType> date;
    date.unchecked_set_time(2023, 1, 1, 0, 0, 0, 0);
    DateV2Value<DateTimeV2ValueType> datetime;
    datetime.unchecked_set_time(2023, 1, 1, 12, 34, 56, 123456);
    TimestampTzValue timestamptz(datetime);
    TimeStampNsValue timestamp_ns;
    ASSERT_TRUE(timestamp_ns.from_datetime(datetime, 789));
    check_quarter_interval_overflow<AddQuartersImpl<TYPE_DATEV2>>(date);
    check_quarter_interval_overflow<SubtractQuartersImpl<TYPE_DATEV2>>(date);
    check_quarter_interval_overflow<AddQuartersImpl<TYPE_DATETIMEV2>>(datetime);
    check_quarter_interval_overflow<SubtractQuartersImpl<TYPE_DATETIMEV2>>(datetime);
    check_quarter_interval_overflow<AddQuartersImpl<TYPE_TIMESTAMPTZ>>(timestamptz);
    check_quarter_interval_overflow<SubtractQuartersImpl<TYPE_TIMESTAMPTZ>>(timestamptz);
    check_quarter_interval_overflow<AddQuartersImpl<TYPE_TIMESTAMP_NS>>(timestamp_ns);
    check_quarter_interval_overflow<SubtractQuartersImpl<TYPE_TIMESTAMP_NS>>(timestamp_ns);

    // Both signs exceed the date range, so EXPECT_THROW alone cannot detect narrowing.
    check_quarter_sub_int_min<SubtractQuartersImpl<TYPE_DATEV2>>(date);
    check_quarter_sub_int_min<SubtractQuartersImpl<TYPE_DATETIMEV2>>(datetime);
    check_quarter_sub_int_min<SubtractQuartersImpl<TYPE_TIMESTAMPTZ>>(timestamptz);
    check_quarter_sub_int_min<SubtractQuartersImpl<TYPE_TIMESTAMP_NS>>(timestamp_ns);
}

TEST(VTimestampFunctionsTest, current_timestamp_ns_precision_test) {
    TimezoneUtils::load_timezones_to_cache();
    InputTypeSet input_types = {ConstedNotnull {PrimitiveType::TYPE_INT}};
    DataSet data_set = {{{int32_t {9}}, std::string("2019-08-06 01:38:57.805000000")}};

    static_cast<void>(check_function<DataTypeTimeStampNs>("now", input_types, data_set));
}

TEST(VTimestampFunctionsTest, day_of_week_test) {
    std::string func_name = "dayofweek";

    InputTypeSet input_types = {PrimitiveType::TYPE_DATETIMEV2};

    DataSet data_set = {{{std::string("2001-02-03 12:34:56")}, int8_t {7}}};

    static_cast<void>(check_function<DataTypeInt8, true>(func_name, input_types, data_set));
}

TEST(VTimestampFunctionsTest, day_of_month_test) {
    std::string func_name = "dayofmonth";

    InputTypeSet input_types = {PrimitiveType::TYPE_DATETIMEV2};

    DataSet data_set = {{{std::string("2020-01-01 00:00:00")}, int8_t {1}},
                        {{std::string("2020-02-29 00:00:00")}, int8_t {29}}};

    static_cast<void>(check_function<DataTypeInt8, true>(func_name, input_types, data_set));
}

TEST(VTimestampFunctionsTest, day_of_year_test) {
    std::string func_name = "dayofyear";

    InputTypeSet input_types = {PrimitiveType::TYPE_DATETIMEV2};

    DataSet data_set = {{{std::string("2020-02-29 00:00:00")}, int16_t {60}}};

    static_cast<void>(check_function<DataTypeInt16, true>(func_name, input_types, data_set));
}

TEST(VTimestampFunctionsTest, week_of_year_test) {
    std::string func_name = "weekofyear";

    InputTypeSet input_types = {PrimitiveType::TYPE_DATETIMEV2};

    DataSet data_set = {{{std::string("2020-02-29 00:00:00")}, int8_t {9}}};

    static_cast<void>(check_function<DataTypeInt8, true>(func_name, input_types, data_set));
}

TEST(VTimestampFunctionsTest, year_test) {
    std::string func_name = "year";

    InputTypeSet input_types = {PrimitiveType::TYPE_DATETIMEV2};

    DataSet data_set = {{{std::string("2021-01-01 00:00:00")}, int16_t {2021}},
                        {{std::string("2025-05-01 00:00:00")}, int16_t {2025}}};

    static_cast<void>(check_function<DataTypeInt16, true>(func_name, input_types, data_set));
}

TEST(VTimestampFunctionsTest, nanosecond_v2_test) {
    {
        InputTypeSet input_types = {{PrimitiveType::TYPE_DATEV2}};
        DataSet data_set = {{{std::string("0000-01-01")}, int32_t {0}},
                            {{std::string("1970-01-01")}, int32_t {0}},
                            {{std::string("9999-12-31")}, int32_t {0}}};

        static_cast<void>(check_function<DataTypeInt32, true>("nanosecond", input_types, data_set));
    }
    {
        InputTypeSet input_types = {{PrimitiveType::TYPE_DATETIMEV2, 6}};
        DataSet data_set = {{{std::string("0000-01-01 00:00:00.000001")}, int32_t {1000}},
                            {{std::string("1970-01-01 00:00:00.000000")}, int32_t {0}},
                            {{std::string("2026-08-27 17:50:00.123456")}, int32_t {123456000}},
                            {{std::string("9999-12-31 23:59:59.999999")}, int32_t {999999000}}};

        static_cast<void>(check_function<DataTypeInt32, true>("nanosecond", input_types, data_set));
    }
}

TEST(VTimestampFunctionsTest, century_test) {
    std::string func_name = "century";

    InputTypeSet input_types = {PrimitiveType::TYPE_DATETIMEV2};

    DataSet data_set = {{{std::string("2024-01-01 00:00:00")}, int16_t {21}},
                        {{std::string("2000-01-01 00:00:00")}, int16_t {20}},
                        {{std::string("1999-12-31 23:59:59")}, int16_t {20}},
                        {{std::string("1900-01-01 00:00:00")}, int16_t {19}},
                        {{std::string("1800-01-01 00:00:00")}, int16_t {18}},
                        {{std::string("1700-01-01 00:00:00")}, int16_t {17}},
                        {{std::string("1600-01-01 00:00:00")}, int16_t {16}},
                        {{std::string("1500-01-01 00:00:00")}, int16_t {15}},
                        {{std::string("1400-01-01 00:00:00")}, int16_t {14}},
                        {{std::string("1300-01-01 00:00:00")}, int16_t {13}},
                        {{std::string("1200-01-01 00:00:00")}, int16_t {12}},
                        {{std::string("1100-01-01 00:00:00")}, int16_t {11}},
                        {{std::string("1000-01-01 00:00:00")}, int16_t {10}},
                        {{std::string("0900-01-01 00:00:00")}, int16_t {9}},
                        {{std::string("0800-01-01 00:00:00")}, int16_t {8}},
                        {{std::string("0700-01-01 00:00:00")}, int16_t {7}},
                        {{std::string("0600-01-01 00:00:00")}, int16_t {6}},
                        {{std::string("0500-01-01 00:00:00")}, int16_t {5}},
                        {{std::string("0400-01-01 00:00:00")}, int16_t {4}},
                        {{std::string("0300-01-01 00:00:00")}, int16_t {3}},
                        {{std::string("0200-01-01 00:00:00")}, int16_t {2}},
                        {{std::string("0100-01-01 00:00:00")}, int16_t {1}},
                        {{std::string("0001-01-01 00:00:00")}, int16_t {1}}};

    static_cast<void>(check_function<DataTypeInt16, true>(func_name, input_types, data_set));
}

TEST(VTimestampFunctionsTest, century_v2_test) {
    std::string func_name = "century";

    {
        InputTypeSet input_types = {PrimitiveType::TYPE_DATEV2};

        DataSet data_set = {{{std::string("2024-01-01")}, int16_t {21}},
                            {{std::string("2000-01-01")}, int16_t {20}},
                            {{std::string("1900-01-01")}, int16_t {19}},
                            {{std::string("0001-01-01")}, int16_t {1}}};

        static_cast<void>(check_function<DataTypeInt16, true>(func_name, input_types, data_set));
    }

    {
        InputTypeSet input_types = {PrimitiveType::TYPE_DATETIMEV2};

        DataSet data_set = {{{std::string("2024-01-01 12:34:56")}, int16_t {21}},
                            {{std::string("2000-01-01 12:34:56.789")}, int16_t {20}},
                            {{std::string("1900-01-01 12:34:56.123456")}, int16_t {19}},
                            {{std::string("0001-01-01 00:00:00.000001")}, int16_t {1}}};

        static_cast<void>(check_function<DataTypeInt16, true>(func_name, input_types, data_set));
    }
}
TEST(VTimestampFunctionsTest, quarter_test) {
    std::string func_name = "quarter";

    InputTypeSet input_types = {PrimitiveType::TYPE_DATETIMEV2};

    DataSet data_set = {{{std::string("2021-01-01 00:00:00")}, int8_t {1}},
                        {{std::string("2025-10-23 00:00:00")}, int8_t {4}}};

    static_cast<void>(check_function<DataTypeInt8, true>(func_name, input_types, data_set));
}

TEST(VTimestampFunctionsTest, month_test) {
    std::string func_name = "month";

    InputTypeSet input_types = {PrimitiveType::TYPE_DATETIMEV2};

    DataSet data_set = {{{std::string("2021-01-01 00:00:00")}, int8_t {1}},
                        {{std::string("2025-05-23 00:00:00")}, int8_t {5}}};

    static_cast<void>(check_function<DataTypeInt8, true>(func_name, input_types, data_set));
}

TEST(VTimestampFunctionsTest, day_test) {
    std::string func_name = "day";

    InputTypeSet input_types = {PrimitiveType::TYPE_DATETIMEV2};

    DataSet data_set = {{{std::string("2021-01-01 00:00:00")}, int8_t {1}},
                        {{std::string("2025-05-23 00:00:00")}, int8_t {23}}};

    static_cast<void>(check_function<DataTypeInt8, true>(func_name, input_types, data_set));
}

TEST(VTimestampFunctionsTest, hour_test) {
    std::string func_name = "hour";

    InputTypeSet input_types = {PrimitiveType::TYPE_DATETIMEV2};

    DataSet data_set = {{{std::string("2021-01-01 23:59:59")}, int8_t {23}},
                        {{std::string("2021-01-13 16:56:00")}, int8_t {16}}};

    static_cast<void>(check_function<DataTypeInt8, true>(func_name, input_types, data_set));
}

TEST(VTimestampFunctionsTest, minute_test) {
    std::string func_name = "minute";

    InputTypeSet input_types = {PrimitiveType::TYPE_DATETIMEV2};

    DataSet data_set = {{{std::string("2021-01-01 23:59:50")}, int8_t {59}},
                        {{std::string("2021-01-13 16:20:00")}, int8_t {20}}};

    static_cast<void>(check_function<DataTypeInt8, true>(func_name, input_types, data_set));
}

TEST(VTimestampFunctionsTest, second_test) {
    std::string func_name = "second";

    InputTypeSet input_types = {PrimitiveType::TYPE_DATETIMEV2};

    DataSet data_set = {
            {{std::string("2021-01-01 23:50:59")}, int8_t {59}},
            {{std::string("2021-01-13 16:20:00")}, int8_t {0}},
    };

    static_cast<void>(check_function<DataTypeInt8, true>(func_name, input_types, data_set));
}

TEST(VTimestampFunctionsTest, from_unix_test) {
    std::string func_name = "from_unixtime_new";
    TimezoneUtils::load_timezones_to_cache();

    {
        InputTypeSet input_types = {PrimitiveType::TYPE_BIGINT};
        DataSet data_set = {
                {{int64_t(1565080737)}, std::string("2019-08-06 16:38:57")},
                {{int64_t(253402271999)}, std::string("9999-12-31 23:59:59")},
        };
        static_cast<void>(check_function<DataTypeString, true>(func_name, input_types, data_set));
    }
    {
        InputTypeSet input_types = {{PrimitiveType::TYPE_DECIMAL64, 6, 18}};
        DataSet data_set = {
                {{DECIMAL64(1565080737, 999999, 6)}, std::string("2019-08-06 16:38:57.999999")},
                {{DECIMAL64(253402271999, 999999, 6)}, std::string("9999-12-31 23:59:59.999999")},
        };
        static_cast<void>(check_function<DataTypeString, true>(func_name, input_types, data_set));
    }
}

TEST(VTimestampFunctionsTest, from_unixtime_rejects_year_wrap) {
    TimezoneUtils::load_timezones_to_cache();
    // The first two values produce civil years 67506 and 133042 in UTC. Narrowing
    // either year to uint16_t produces 1970, which used to pass date validation.
    const int64_t timestamps[] = {2068116364800LL, 4136232816000LL, 1789000000000000000LL,
                                  std::numeric_limits<int64_t>::max()};
    for (const int64_t seconds : timestamps) {
        SCOPED_TRACE(seconds);
        const DataSet data_set = {{{seconds}, std::string("unused")}};
        EXPECT_FALSE(
                (check_function<DataTypeString, true>(
                         "from_unixtime_new", {PrimitiveType::TYPE_BIGINT}, data_set, -1, -1, true)
                         .ok()));
        EXPECT_FALSE((check_function<DataTypeString>("from_unixtime_new",
                                                     {ConstedNotnull {PrimitiveType::TYPE_BIGINT}},
                                                     data_set, -1, -1, true)
                              .ok()));
    }
}

TEST(VTimestampFunctionsTest, timestamp_units_reject_year_wrap) {
    TimezoneUtils::load_timezones_to_cache();
    for (const int64_t seconds : {2068116364800LL, 4136232816000LL}) {
        SCOPED_TRACE(seconds);
        for (const auto& [name, ratio] : {std::pair {"from_second", int64_t {1}},
                                          std::pair {"from_millisecond", int64_t {1000}},
                                          std::pair {"from_microsecond", int64_t {1000000}}}) {
            SCOPED_TRACE(name);
            const DataSet data_set = {{{seconds * ratio}, std::string("unused")}};
            EXPECT_FALSE((check_function<DataTypeDateTimeV2, true>(
                                  name, {PrimitiveType::TYPE_BIGINT}, data_set, -1, -1, true)
                                  .ok()));
        }
    }
}

TEST(VTimestampFunctionsTest, unix_timestamp_test) {
    std::string func_name = "unix_timestamp_new";
    TimezoneUtils::load_timezones_to_cache();

    {
        InputTypeSet input_types = {PrimitiveType::TYPE_DATEV2};
        DataSet data_set = {
                {{std::string("2022-05-24")}, int64_t {1653321600}},
                {{std::string("9022-05-24")}, int64_t {222551942400}},
        };
        static_cast<void>(check_function<DataTypeInt64, true>(func_name, input_types, data_set));
    }

    {
        InputTypeSet input_types = {{PrimitiveType::TYPE_DATETIMEV2, 3}};
        DataSet data_set = {
                {{std::string("2022-05-24 12:34:56.789")}, DECIMAL64(1653366896, 789, 3)},
        };
        static_cast<void>(
                check_function<DataTypeDecimal64, true>(func_name, input_types, data_set, 3, 15));
    }

    {
        InputTypeSet input_types = {{PrimitiveType::TYPE_DATETIMEV2, 6}};
        DataSet data_set = {
                {{std::string("2022-05-24 12:34:56.789123")}, DECIMAL64(1653366896, 789123, 6)},
                {{std::string("9022-05-24 12:34:56.789123")}, DECIMAL64(222551987696, 789123, 6)},
                {{std::string("9999-12-31 23:59:59.999")}, DECIMAL64(253402271999, 999000, 6)},
        };
        static_cast<void>(
                check_function<DataTypeDecimal64, true>(func_name, input_types, data_set, 6, 18));
    }

    // test out of range
    {
        InputTypeSet input_types = {{PrimitiveType::TYPE_DATETIMEV2, 6}};
        DataSet data_set = {
                {{std::string("1022-05-24 12:34:56.789123")}, DECIMAL64(0, 0, 0)},
        };
        static_cast<void>(
                check_function<DataTypeDecimal64, true>(func_name, input_types, data_set, 0, 1));
    }
    // negative case
    {
        InputTypeSet input_types = {{PrimitiveType::TYPE_DATETIMEV2, 6}};
        DataSet data_set = {
                {{std::string("9999-12-30 23:59:59.999")}, DECIMAL64(0, 999000, 6)},
                {{std::string("9999-12-30 23:59:59.999")}, DECIMAL64(0, 999000, 6)},
        };
        static_cast<void>(check_function<DataTypeDecimal64, true>(func_name, input_types, data_set,
                                                                  6, 18, false, true));
    }
}

TEST(VTimestampFunctionsTest, timediff_test) {
    std::string func_name = "timediff";

    InputTypeSet input_types = {PrimitiveType::TYPE_DATETIMEV2, PrimitiveType::TYPE_DATETIMEV2};

    DataSet data_set = {
            {{std::string("2019-07-18 12:00:00"), std::string("2019-07-18 12:00:00")},
             std::string {"0.0"}},
            {{std::string("2019-07-18 12:00:00"), std::string("2019-07-18 13:01:02")},
             std::string {"-01:01:02"}},
    };

    static_cast<void>(check_function<DataTypeTimeV2, true>(func_name, input_types, data_set));
}

TEST(VTimestampFunctionsTest, convert_tz_test) {
    std::string func_name = "convert_tz";

    TimezoneUtils::clear_timezone_caches();
    TimezoneUtils::load_timezones_to_cache();

    InputTypeSet input_types = {PrimitiveType::TYPE_DATETIMEV2, PrimitiveType::TYPE_VARCHAR,
                                PrimitiveType::TYPE_VARCHAR};

    {
        DataSet data_set = {{{std::string {"2019-08-01 02:18:27"}, std::string {"Asia/Shanghai"},
                              std::string {"UTC"}},
                             std::string("2019-07-31 18:18:27")},
                            {{std::string {"2019-08-01 02:18:27"}, std::string {"Asia/Shanghai"},
                              std::string {"UTC"}},
                             std::string("2019-07-31 18:18:27")},
                            {{std::string {"0000-01-01 00:00:00"}, std::string {"+08:00"},
                              std::string {"+08:00"}},
                             std::string("0000-01-01 00:00:00")}};
        static_cast<void>(
                check_function<DataTypeDateTimeV2, true>(func_name, input_types, data_set));
    }

    {
        InputTypeSet input_types_scale6 = {{PrimitiveType::TYPE_DATETIMEV2, 6},
                                           PrimitiveType::TYPE_VARCHAR,
                                           PrimitiveType::TYPE_VARCHAR};
        DataSet data_set = {{{std::string {"2021-03-28 02:15:30.123456"},
                              std::string {"Europe/Paris"}, std::string {"UTC"}},
                             std::string("2021-03-28 01:15:30.123456")},
                            {{std::string {"2021-03-28 03:00:30.123456"},
                              std::string {"Europe/Paris"}, std::string {"UTC"}},
                             std::string("2021-03-28 01:00:30.123456")},
                            {{std::string {"2021-10-31 02:15:30.123456"},
                              std::string {"Europe/Paris"}, std::string {"UTC"}},
                             std::string("2021-10-31 00:15:30.123456")}};
        static_cast<void>(check_function<DataTypeDateTimeV2, true>(func_name, input_types_scale6,
                                                                   data_set, 6));
    }

    {
        DataSet data_set = {{{std::string {"2019-08-01 02:18:27"}, std::string {"Asia/Shanghai"},
                              std::string {"UTC"}},
                             std::string("2019-07-31 18:18:27")},
                            {{std::string {"2019-08-01 02:18:27"}, std::string {"Asia/Shanghai"},
                              std::string {"Utc"}},
                             std::string("2019-07-31 18:18:27")},
                            {{std::string {"2019-08-01 02:18:27"}, std::string {"Asia/Shanghai"},
                              std::string {"UTC"}},
                             std::string("2019-07-31 18:18:27")},
                            {{std::string {"2019-08-01 02:18:27"}, std::string {"Asia/SHANGHAI"},
                              std::string {"america/Los_angeles"}},
                             std::string("2019-07-31 11:18:27")}};
        static_cast<void>(
                check_function<DataTypeDateTimeV2, true>(func_name, input_types, data_set));
    }
}

TEST(VTimestampFunctionsTest, date_format_test) {
    std::string func_name = "date_format";

    InputTypeSet input_types = {PrimitiveType::TYPE_DATETIMEV2,
                                Consted {PrimitiveType::TYPE_VARCHAR}};
    {
        DataSet data_set = {{{std::string("2009-10-04 22:23:00"), std::string("%W %M %Y")},
                             std::string("Sunday October 2009")}};

        static_cast<void>(check_function<DataTypeString, true>(func_name, input_types, data_set));
    }
    {
        DataSet data_set = {{{std::string("2007-10-04 22:23:00"), std::string("%H:%i:%s")},
                             std::string("22:23:00")}};

        static_cast<void>(check_function<DataTypeString, true>(func_name, input_types, data_set));
    }
    {
        DataSet data_set = {
                {{std::string("1900-10-04 22:23:00"), std::string("%D %y %a %d %m %b %j")},
                 std::string("4th 00 Thu 04 10 Oct 277")}};

        static_cast<void>(check_function<DataTypeString, true>(func_name, input_types, data_set));
    }
    {
        DataSet data_set = {
                {{std::string("1997-10-04 22:23:00"), std::string("%H %k %I %r %T %S %w")},
                 std::string("22 22 10 10:23:00 PM 22:23:00 00 6")}};

        static_cast<void>(check_function<DataTypeString, true>(func_name, input_types, data_set));
    }
    {
        DataSet data_set = {{{std::string("1999-01-01 00:00:00"), std::string("%X %V")},
                             std::string("1998 52")}};

        static_cast<void>(check_function<DataTypeString, true>(func_name, input_types, data_set));
    }
    {
        DataSet data_set = {
                {{std::string("2006-06-01 00:00:00"), std::string("%d")}, std::string("01")}};

        static_cast<void>(check_function<DataTypeString, true>(func_name, input_types, data_set));
    }
    {
        DataSet data_set = {
                {{std::string("2006-06-01 00:00:00"), std::string("%%%d")}, std::string("%01")}};

        static_cast<void>(check_function<DataTypeString, true>(func_name, input_types, data_set));
    }
}

TEST(VTimestampFunctionsTest, date_test) {
    std::string func_name = "date";

    InputTypeSet input_types = {PrimitiveType::TYPE_DATETIMEV2};

    DataSet data_set = {
            {{std::string("2021-01-01 06:00:00")}, std::string("2021-01-01")},
    };

    static_cast<void>(check_function<DataTypeDateV2, true>(func_name, input_types, data_set));
}

TEST(VTimestampFunctionsTest, date_floor_null_period_validation_test) {
    const InputTypeSet input_types = {Nullable {PrimitiveType::TYPE_DATEV2},
                                      Consted {PrimitiveType::TYPE_INT}};

    // NULL input rows must be returned as NULL before validating a constant period.
    const DataSet null_date_data_set = {{{Null(), int32_t {0}}, Null()}};
    static_cast<void>(
            check_function<DataTypeDateV2, true>("month_floor", input_types, null_date_data_set));

    // A non-NULL input row must still reject an invalid constant period.
    const DataSet non_null_date_data_set = {{{std::string("2023-01-01"), int32_t {0}}, Null()}};
    static_cast<void>(check_function<DataTypeDateV2, true>("month_floor", input_types,
                                                           non_null_date_data_set, -1, -1, true));
}

TEST(VTimestampFunctionsTest, week_test) {
    std::string func_name = "week";

    InputTypeSet input_types = {PrimitiveType::TYPE_DATETIMEV2};

    DataSet data_set = {{{std::string("1989-03-21 06:00:00")}, int8_t {12}},
                        {{std::string("9999-12-12 00:00:00")}, int8_t {50}}};

    static_cast<void>(check_function<DataTypeInt8, true>(func_name, input_types, data_set));
}

TEST(VTimestampFunctionsTest, yearweek_test) {
    std::string func_name = "yearweek";

    InputTypeSet input_types = {PrimitiveType::TYPE_DATETIMEV2};

    DataSet data_set = {{{std::string("1989-03-21 06:00:00")}, 198912},
                        {{std::string("9999-12-12 00:00:00")}, 999950}};

    static_cast<void>(check_function<DataTypeInt32, true>(func_name, input_types, data_set));
}

TEST(VTimestampFunctionsTest, makedate_test) {
    std::string func_name = "makedate";

    InputTypeSet input_types = {PrimitiveType::TYPE_INT, PrimitiveType::TYPE_INT};

    DataSet data_set = {
            {{2021, 3}, std::string("2021-01-03")},
            {{2021, 95}, std::string("2021-04-05")},
            {{2021, 400}, std::string("2022-02-04")},
    };

    static_cast<void>(check_function<DataTypeDateV2, true>(func_name, input_types, data_set));
}

TEST(VTimestampFunctionsTest, weekday_test) {
    std::string func_name = "weekday";

    {
        InputTypeSet input_types = {PrimitiveType::TYPE_DATETIMEV2};

        DataSet data_set = {
                {{std::string("2001-02-03 12:34:56")}, int8_t {5}},
                {{std::string("2019-06-25")}, int8_t {1}},
        };

        static_cast<void>(check_function<DataTypeInt8, true>(func_name, input_types, data_set));
    }
}

TEST(VTimestampFunctionsTest, day_of_week_v2_test) {
    std::string func_name = "dayofweek";

    {
        InputTypeSet input_types = {PrimitiveType::TYPE_DATEV2};

        DataSet data_set = {
                {{std::string("2001-02-03")}, int8_t {7}},
        };

        static_cast<void>(check_function<DataTypeInt8, true>(func_name, input_types, data_set));
    }
    {
        InputTypeSet input_types = {PrimitiveType::TYPE_DATETIMEV2};

        DataSet data_set = {
                {{std::string("2001-02-03 01:00:00")}, int8_t {7}},
                {{std::string("2001-02-03 01:00:00.213")}, int8_t {7}},
                {{std::string("2001-02-03 01:00:00.123213")}, int8_t {7}},
                {{std::string("2001-02-03 01:00:00.123123213")}, int8_t {7}},
        };

        static_cast<void>(check_function<DataTypeInt8, true>(func_name, input_types, data_set));
    }
}

TEST(VTimestampFunctionsTest, day_of_month_v2_test) {
    std::string func_name = "dayofmonth";

    {
        InputTypeSet input_types = {PrimitiveType::TYPE_DATEV2};

        DataSet data_set = {{{std::string("2020-01-01")}, int8_t {1}},
                            {{std::string("2020-02-29")}, int8_t {29}}};

        static_cast<void>(check_function<DataTypeInt8, true>(func_name, input_types, data_set));
    }
    {
        InputTypeSet input_types = {PrimitiveType::TYPE_DATETIMEV2};

        DataSet data_set = {{{std::string("2020-01-01 01:00:00")}, int8_t {1}},
                            {{std::string("2020-02-29 01:00:00.123123")}, int8_t {29}}};

        static_cast<void>(check_function<DataTypeInt8, true>(func_name, input_types, data_set));
    }
}

TEST(VTimestampFunctionsTest, day_of_year_v2_test) {
    std::string func_name = "dayofyear";

    {
        InputTypeSet input_types = {PrimitiveType::TYPE_DATEV2};

        DataSet data_set = {{{std::string("2020-02-29")}, int16_t {60}}};

        static_cast<void>(check_function<DataTypeInt16, true>(func_name, input_types, data_set));
    }
    {
        InputTypeSet input_types = {PrimitiveType::TYPE_DATETIMEV2};

        DataSet data_set = {{{std::string("2020-02-29 01:00:00.1232")}, int16_t {60}}};

        static_cast<void>(check_function<DataTypeInt16, true>(func_name, input_types, data_set));
    }
}

TEST(VTimestampFunctionsTest, week_of_year_v2_test) {
    std::string func_name = "weekofyear";

    {
        InputTypeSet input_types = {PrimitiveType::TYPE_DATEV2};

        DataSet data_set = {{{std::string("2020-02-29")}, int8_t {9}}};

        static_cast<void>(check_function<DataTypeInt8, true>(func_name, input_types, data_set));
    }
    {
        InputTypeSet input_types = {PrimitiveType::TYPE_DATETIMEV2};

        DataSet data_set = {{{std::string("2020-02-29 01:00:00")}, int8_t {9}},
                            {{std::string("2020-02-29 01:00:00.12312")}, int8_t {9}}};

        static_cast<void>(check_function<DataTypeInt8, true>(func_name, input_types, data_set));
    }
}

TEST(VTimestampFunctionsTest, year_v2_test) {
    std::string func_name = "year";

    {
        InputTypeSet input_types = {PrimitiveType::TYPE_DATEV2};

        DataSet data_set = {{{std::string("2021-01-01")}, int16_t {2021}},
                            {{std::string("2025-05-01")}, int16_t {2025}}};

        static_cast<void>(check_function<DataTypeInt16, true>(func_name, input_types, data_set));
    }
    {
        InputTypeSet input_types = {PrimitiveType::TYPE_DATETIMEV2};

        DataSet data_set = {{{std::string("2021-01-01 01:00:00")}, int16_t {2021}},
                            {{std::string("2025-05-01 01:00:00.123")}, int16_t {2025}}};

        static_cast<void>(check_function<DataTypeInt16, true>(func_name, input_types, data_set));
    }
}

TEST(VTimestampFunctionsTest, quarter_v2_test) {
    std::string func_name = "quarter";

    {
        InputTypeSet input_types = {PrimitiveType::TYPE_DATEV2};

        DataSet data_set = {{{std::string("2021-01-01")}, int8_t {1}},
                            {{std::string("2025-10-23")}, int8_t {4}}};

        static_cast<void>(check_function<DataTypeInt8, true>(func_name, input_types, data_set));
    }
    {
        InputTypeSet input_types = {PrimitiveType::TYPE_DATETIMEV2};

        DataSet data_set = {{{std::string("2021-01-01 00:00:00")}, int8_t {1}},
                            {{std::string("2025-10-23 00:00:00")}, int8_t {4}}};

        static_cast<void>(check_function<DataTypeInt8, true>(func_name, input_types, data_set));
    }
}

TEST(VTimestampFunctionsTest, month_v2_test) {
    std::string func_name = "month";

    {
        InputTypeSet input_types = {PrimitiveType::TYPE_DATEV2};

        DataSet data_set = {{{std::string("2021-01-01")}, int8_t {1}},
                            {{std::string("2025-05-23")}, int8_t {5}}};

        static_cast<void>(check_function<DataTypeInt8, true>(func_name, input_types, data_set));
    }
    {
        InputTypeSet input_types = {PrimitiveType::TYPE_DATETIMEV2};

        DataSet data_set = {{{std::string("2021-01-01 00:00:00")}, int8_t {1}},
                            {{std::string("2025-05-23 00:00:00")}, int8_t {5}}};

        static_cast<void>(check_function<DataTypeInt8, true>(func_name, input_types, data_set));
    }
}

TEST(VTimestampFunctionsTest, day_v2_test) {
    std::string func_name = "day";

    {
        InputTypeSet input_types = {PrimitiveType::TYPE_DATEV2};

        DataSet data_set = {{{std::string("2021-01-01")}, int8_t {1}},
                            {{std::string("2025-05-23")}, int8_t {23}}};

        static_cast<void>(check_function<DataTypeInt8, true>(func_name, input_types, data_set));
    }
    {
        InputTypeSet input_types = {PrimitiveType::TYPE_DATETIMEV2};

        DataSet data_set = {{{std::string("2021-01-01 00:00:00")}, int8_t {1}},
                            {{std::string("2025-05-23 00:00:00")}, int8_t {23}}};

        static_cast<void>(check_function<DataTypeInt8, true>(func_name, input_types, data_set));
    }
}

TEST(VTimestampFunctionsTest, hour_v2_test) {
    std::string func_name = "hour";

    {
        InputTypeSet input_types = {PrimitiveType::TYPE_DATEV2};

        DataSet data_set = {{{std::string("2021-01-01")}, int8_t {0}},
                            {{std::string("2021-01-13")}, int8_t {0}},
                            {{std::string("2025-05-23")}, int8_t {0}}};
        static_cast<void>(check_function<DataTypeInt8, true>(func_name, input_types, data_set));
    }
    {
        InputTypeSet input_types = {PrimitiveType::TYPE_DATETIMEV2};

        DataSet data_set = {
                {{std::string("2021-01-01 00:00:00.123")}, int8_t {0}},
                {{std::string("2021-01-13 01:00:00.123")}, int8_t {1}},
                {{std::string("2025-05-23 23:00:00.123")}, int8_t {23}},
        };
        static_cast<void>(check_function<DataTypeInt8, true>(func_name, input_types, data_set));
    }
}

TEST(VTimestampFunctionsTest, minute_v2_test) {
    std::string func_name = "minute";

    {
        InputTypeSet input_types = {PrimitiveType::TYPE_DATEV2};

        DataSet data_set = {{{std::string("2021-01-01")}, int8_t {0}},
                            {{std::string("2021-01-13")}, int8_t {0}},
                            {{std::string("2025-05-23")}, int8_t {0}}};

        static_cast<void>(check_function<DataTypeInt8, true>(func_name, input_types, data_set));
    }
    {
        InputTypeSet input_types = {PrimitiveType::TYPE_DATETIMEV2};

        DataSet data_set = {
                {{std::string("2021-01-01 00:00:00.123")}, int8_t {0}},
                {{std::string("2021-01-13 00:11:00.123")}, int8_t {11}},
                {{std::string("2025-05-23 00:22:22.123")}, int8_t {22}},
        };

        static_cast<void>(check_function<DataTypeInt8, true>(func_name, input_types, data_set));
    }
}

TEST(VTimestampFunctionsTest, second_v2_test) {
    std::string func_name = "second";

    {
        InputTypeSet input_types = {PrimitiveType::TYPE_DATEV2};

        DataSet data_set = {{{std::string("2021-01-01")}, int8_t {0}},
                            {{std::string("2021-01-13")}, int8_t {0}},
                            {{std::string("2025-05-23")}, int8_t {0}}};

        static_cast<void>(check_function<DataTypeInt8, true>(func_name, input_types, data_set));
    }
    {
        InputTypeSet input_types = {PrimitiveType::TYPE_DATETIMEV2};

        DataSet data_set = {{{std::string("2021-01-01 00:00:01.123")}, int8_t {1}},
                            {{std::string("2021-01-13 00:00:02.123")}, int8_t {2}},
                            {{std::string("2025-05-23 00:00:00.123")}, int8_t {0}}};

        static_cast<void>(check_function<DataTypeInt8, true>(func_name, input_types, data_set));
    }
}

TEST(VTimestampFunctionsTest, timediff_v2_test) {
    std::string func_name = "timediff";

    {
        InputTypeSet input_types = {PrimitiveType::TYPE_DATEV2, PrimitiveType::TYPE_DATEV2};

        DataSet data_set = {
                {{std::string("2019-07-18"), std::string("2019-07-18")}, std::string {"0.0"}},
                {{std::string("2019-07-18"), std::string("2019-07-18")}, std::string {"-0.0"}},
        };

        static_cast<void>(check_function<DataTypeTimeV2, true>(func_name, input_types, data_set));
    }

    {
        InputTypeSet input_types = {PrimitiveType::TYPE_DATETIMEV2, PrimitiveType::TYPE_DATETIMEV2};

        DataSet data_set = {
                {{std::string("2019-07-18 00:00:00"), std::string("2019-07-18 00:00:00")},
                 std::string {"0.0"}},
                {{std::string("2019-07-18 00:00:10"), std::string("2019-07-18 00:00:00")},
                 std::string {"00:00:10"}},
        };

        static_cast<void>(check_function<DataTypeTimeV2, true>(func_name, input_types, data_set));
    }
}

TEST(VTimestampFunctionsTest, datediff_v2_test) {
    std::string func_name = "datediff";

    {
        InputTypeSet input_types = {PrimitiveType::TYPE_DATEV2, PrimitiveType::TYPE_DATEV2};

        DataSet data_set = {
                {{std::string("2019-07-18"), std::string("2019-07-19")}, -1},
                {{std::string("2019-07-18"), std::string("2019-07-17")}, 1},
        };

        static_cast<void>(check_function<DataTypeInt32, true>(func_name, input_types, data_set));
    }
}

TEST(VTimestampFunctionsTest, date_format_v2_test) {
    std::string func_name = "date_format";

    {
        InputTypeSet input_types = {PrimitiveType::TYPE_DATEV2,
                                    Consted {PrimitiveType::TYPE_VARCHAR}};
        DataSet data_set = {{{std::string("2009-10-04"), std::string("%W %M %Y")},
                             std::string("Sunday October 2009")}};

        static_cast<void>(check_function<DataTypeString, true>(func_name, input_types, data_set));
    }
    {
        InputTypeSet input_types = {PrimitiveType::TYPE_DATEV2,
                                    Consted {PrimitiveType::TYPE_VARCHAR}};
        DataSet data_set = {
                {{std::string("2007-10-04"), std::string("%H:%i:%s")}, std::string("00:00:00")}};

        static_cast<void>(check_function<DataTypeString, true>(func_name, input_types, data_set));
    }
    {
        InputTypeSet input_types = {PrimitiveType::TYPE_DATEV2,
                                    Consted {PrimitiveType::TYPE_VARCHAR}};
        DataSet data_set = {{{std::string("1900-10-04"), std::string("%D %y %a %d %m %b %j")},
                             std::string("4th 00 Thu 04 10 Oct 277")}};

        static_cast<void>(check_function<DataTypeString, true>(func_name, input_types, data_set));
    }
    {
        InputTypeSet input_types = {PrimitiveType::TYPE_DATEV2,
                                    Consted {PrimitiveType::TYPE_VARCHAR}};
        DataSet data_set = {{{std::string("1999-01-01 00:00:00"), std::string("%X %V")},
                             std::string("1998 52")}};

        static_cast<void>(check_function<DataTypeString, true>(func_name, input_types, data_set));
    }
    {
        InputTypeSet input_types = {PrimitiveType::TYPE_DATEV2,
                                    Consted {PrimitiveType::TYPE_VARCHAR}};
        DataSet data_set = {
                {{std::string("2006-06-01 00:00:00"), std::string("%d")}, std::string("01")}};

        static_cast<void>(check_function<DataTypeString, true>(func_name, input_types, data_set));
    }
    {
        InputTypeSet input_types = {PrimitiveType::TYPE_DATEV2,
                                    Consted {PrimitiveType::TYPE_VARCHAR}};
        DataSet data_set = {
                {{std::string("2006-06-01 00:00:00"), std::string("%%%d")}, std::string("%01")}};

        static_cast<void>(check_function<DataTypeString, true>(func_name, input_types, data_set));
    }
    {
        InputTypeSet input_types = {PrimitiveType::TYPE_DATETIMEV2,
                                    Consted {PrimitiveType::TYPE_VARCHAR}};
        DataSet data_set = {{{std::string("2009-10-04 22:23:00"), std::string("%W %M %Y")},
                             std::string("Sunday October 2009")}};

        static_cast<void>(check_function<DataTypeString, true>(func_name, input_types, data_set));
    }
    {
        InputTypeSet input_types = {PrimitiveType::TYPE_DATETIMEV2,
                                    Consted {PrimitiveType::TYPE_VARCHAR}};
        DataSet data_set = {{{std::string("2007-10-04 22:23:00"), std::string("%H:%i:%s")},
                             std::string("22:23:00")}};

        static_cast<void>(check_function<DataTypeString, true>(func_name, input_types, data_set));
    }
    {
        InputTypeSet input_types = {PrimitiveType::TYPE_DATETIMEV2,
                                    Consted {PrimitiveType::TYPE_VARCHAR}};
        DataSet data_set = {
                {{std::string("1900-10-04 22:23:00"), std::string("%D %y %a %d %m %b %j")},
                 std::string("4th 00 Thu 04 10 Oct 277")}};

        static_cast<void>(check_function<DataTypeString, true>(func_name, input_types, data_set));
    }
    {
        InputTypeSet input_types = {PrimitiveType::TYPE_DATETIMEV2,
                                    Consted {PrimitiveType::TYPE_VARCHAR}};
        DataSet data_set = {
                {{std::string("1997-10-04 22:23:00"), std::string("%H %k %I %r %T %S %w")},
                 std::string("22 22 10 10:23:00 PM 22:23:00 00 6")}};

        static_cast<void>(check_function<DataTypeString, true>(func_name, input_types, data_set));
    }
    {
        InputTypeSet input_types = {PrimitiveType::TYPE_DATETIMEV2,
                                    Consted {PrimitiveType::TYPE_VARCHAR}};
        DataSet data_set = {{{std::string("1999-01-01 00:00:00"), std::string("%X %V")},
                             std::string("1998 52")}};

        static_cast<void>(check_function<DataTypeString, true>(func_name, input_types, data_set));
    }
    {
        InputTypeSet input_types = {PrimitiveType::TYPE_DATETIMEV2,
                                    Consted {PrimitiveType::TYPE_VARCHAR}};
        DataSet data_set = {
                {{std::string("2006-06-01 00:00:00"), std::string("%d")}, std::string("01")}};

        static_cast<void>(check_function<DataTypeString, true>(func_name, input_types, data_set));
    }
    {
        InputTypeSet input_types = {PrimitiveType::TYPE_DATETIMEV2,
                                    Consted {PrimitiveType::TYPE_VARCHAR}};
        DataSet data_set = {
                {{std::string("2006-06-01 00:00:00"), std::string("%%%d")}, std::string("%01")}};

        static_cast<void>(check_function<DataTypeString, true>(func_name, input_types, data_set));
    }
}

TEST(VTimestampFunctionsTest, years_add_v2_test) {
    std::string func_name = "years_add";

    {
        InputTypeSet input_types = {PrimitiveType::TYPE_DATEV2, PrimitiveType::TYPE_INT};

        DataSet data_set = {
                {{std::string("2020-05-23"), 5}, std::string("2025-05-23")},
                {{std::string("2020-05-23"), -5}, std::string("2015-05-23")},
        };

        static_cast<void>(check_function<DataTypeDateV2, true>(func_name, input_types, data_set));
    }

    {
        InputTypeSet input_types = {PrimitiveType::TYPE_DATETIMEV2, PrimitiveType::TYPE_INT};

        DataSet data_set = {
                {{std::string("2020-05-23 00:00:11.123"), 5},
                 std::string("2025-05-23 00:00:11.123")},
                {{std::string("2020-05-23 00:00:11.123"), -5},
                 std::string("2015-05-23 00:00:11.123")},
        };

        static_cast<void>(
                check_function<DataTypeDateTimeV2, true>(func_name, input_types, data_set));
    }
}

TEST(VTimestampFunctionsTest, years_sub_v2_test) {
    std::string func_name = "years_sub";

    {
        InputTypeSet input_types = {PrimitiveType::TYPE_DATEV2, PrimitiveType::TYPE_INT};

        DataSet data_set = {
                {{std::string("2020-05-23"), 5}, std::string("2015-05-23")},
                {{std::string("2020-05-23"), -5}, std::string("2025-05-23")},
        };

        static_cast<void>(check_function<DataTypeDateV2, true>(func_name, input_types, data_set));
    }
    {
        InputTypeSet input_types = {PrimitiveType::TYPE_DATETIMEV2, PrimitiveType::TYPE_INT};

        DataSet data_set = {
                {{std::string("2020-05-23 00:00:11.123"), 5},
                 std::string("2015-05-23 00:00:11.123")},
                {{std::string("2020-05-23 00:00:11.123"), -5},
                 std::string("2025-05-23 00:00:11.123")},
        };

        static_cast<void>(
                check_function<DataTypeDateTimeV2, true>(func_name, input_types, data_set));
    }
}

TEST(VTimestampFunctionsTest, months_add_v2_test) {
    std::string func_name = "months_add";

    {
        InputTypeSet input_types = {PrimitiveType::TYPE_DATEV2, PrimitiveType::TYPE_INT};

        DataSet data_set = {
                {{std::string("2020-10-23"), -4}, std::string("2020-06-23")},
                {{std::string("2020-05-23"), 4}, std::string("2020-09-23")},
                {{std::string("2020-05-23"), 10}, std::string("2021-03-23")},
        };

        static_cast<void>(check_function<DataTypeDateV2, true>(func_name, input_types, data_set));
    }
    {
        InputTypeSet input_types = {{PrimitiveType::TYPE_DATETIMEV2, 3}, PrimitiveType::TYPE_INT};

        DataSet data_set = {
                {{std::string("2020-10-23 00:00:11.1234"), -4},
                 std::string("2020-06-23 00:00:11.123")},
                {{std::string("2020-05-23 00:00:11.123"), 4},
                 std::string("2020-09-23 00:00:11.1234")},
                {{std::string("2020-05-23 00:00:11.123"), 10},
                 std::string("2021-03-23 00:00:11.123")},
        };

        static_cast<void>(
                check_function<DataTypeDateTimeV2, true>(func_name, input_types, data_set, 3));
    }

    // eq
    {
        InputTypeSet input_types = {{PrimitiveType::TYPE_DATETIMEV2, 2}, PrimitiveType::TYPE_INT};

        DataSet data_set = {{{std::string("2020-10-23 00:00:11.1234"), -4},
                             std::string("2020-06-23 00:00:11.1200")},
                            {{std::string("2020-05-23 00:00:11.1234"), 4},
                             std::string("2020-09-23 00:00:11.12")}};

        static_cast<void>(
                check_function<DataTypeDateTimeV2, true>(func_name, input_types, data_set, 4));
    }
    // negative case
    {
        InputTypeSet input_types = {{PrimitiveType::TYPE_DATETIMEV2, 2}, PrimitiveType::TYPE_INT};

        DataSet data_set = {
                // input truncated to 2 decimal so output should be .12
                {{std::string("2020-10-23 00:00:11.1234"), -4},
                 std::string("2020-06-23 00:00:11.1234")},
                // output should be .12
                {{std::string("2020-05-23 00:00:11.12"), 4},
                 std::string("2020-09-23 00:00:11.1234")},
        };

        static_cast<void>(check_function<DataTypeDateTimeV2, true>(func_name, input_types, data_set,
                                                                   4, -1, false, true));
    }
}

TEST(VTimestampFunctionsTest, months_sub_v2_test) {
    std::string func_name = "months_sub";

    {
        InputTypeSet input_types = {PrimitiveType::TYPE_DATEV2, PrimitiveType::TYPE_INT};

        DataSet data_set = {
                {{std::string("2020-05-23"), 4}, std::string("2020-01-23")},
                {{std::string("2020-05-23"), -4}, std::string("2020-09-23")},
                {{std::string("2020-05-23"), 10}, std::string("2019-07-23")},
        };

        static_cast<void>(check_function<DataTypeDateV2, true>(func_name, input_types, data_set));
    }
    {
        InputTypeSet input_types = {PrimitiveType::TYPE_DATETIMEV2, PrimitiveType::TYPE_INT};

        DataSet data_set = {
                {{std::string("2020-05-23 00:00:11.123"), 4},
                 std::string("2020-01-23 00:00:11.123")},
                {{std::string("2020-05-23 00:00:11.123"), -4},
                 std::string("2020-09-23 00:00:11.123")},
                {{std::string("2020-05-23 00:00:11.123"), 10},
                 std::string("2019-07-23 00:00:11.123")},
        };

        static_cast<void>(
                check_function<DataTypeDateTimeV2, true>(func_name, input_types, data_set));
    }
}

TEST(VTimestampFunctionsTest, days_add_v2_test) {
    std::string func_name = "days_add";

    {
        InputTypeSet input_types = {PrimitiveType::TYPE_DATEV2, PrimitiveType::TYPE_INT};

        DataSet data_set = {
                {{std::string("2020-10-23"), -4}, std::string("2020-10-19")},
                {{std::string("2020-05-23"), 4}, std::string("2020-05-27")},
                {{std::string("2020-05-23"), 10}, std::string("2020-06-02")},
        };

        static_cast<void>(check_function<DataTypeDateV2, true>(func_name, input_types, data_set));
    }
    {
        InputTypeSet input_types = {PrimitiveType::TYPE_DATETIMEV2, PrimitiveType::TYPE_INT};

        DataSet data_set = {
                {{std::string("2020-10-23 00:00:11.123"), -4},
                 std::string("2020-10-19 00:00:11.123")},
                {{std::string("2020-05-23 00:00:11.123"), 4},
                 std::string("2020-05-27 00:00:11.123")},
                {{std::string("2020-05-23 00:00:11.123"), 10},
                 std::string("2020-06-02 00:00:11.123")},
        };

        static_cast<void>(
                check_function<DataTypeDateTimeV2, true>(func_name, input_types, data_set));
    }
}

TEST(VTimestampFunctionsTest, days_add_v2_boundary_test) {
    std::string func_name = "days_add";
    {
        InputTypeSet input_types = {PrimitiveType::TYPE_DATEV2, PrimitiveType::TYPE_INT};
        DataSet data_set = {
                // leap-day and century rules
                {{std::string("2020-02-28"), 1}, std::string("2020-02-29")},
                {{std::string("2021-02-28"), 1}, std::string("2021-03-01")},
                {{std::string("1900-02-28"), 1}, std::string("1900-03-01")},
                {{std::string("2000-02-28"), 1}, std::string("2000-02-29")},
                {{std::string("2100-02-28"), 1}, std::string("2100-03-01")},
                // month / year boundaries in both directions
                {{std::string("2020-12-31"), 1}, std::string("2021-01-01")},
                {{std::string("2021-01-01"), -1}, std::string("2020-12-31")},
                {{std::string("2020-03-01"), -1}, std::string("2020-02-29")},
                // large deltas
                {{std::string("1970-01-01"), 20000}, std::string("2024-10-04")},
                {{std::string("2024-10-04"), -20000}, std::string("1970-01-01")},
                // domain edges
                {{std::string("9999-12-30"), 1}, std::string("9999-12-31")},
                {{std::string("0001-01-01"), -1}, std::string("0000-12-31")},
                {{std::string("0000-03-01"), 1}, std::string("0000-03-02")},
                // year-0 quirk window keeps the historical (MySQL calc_daynr) behaviour
                {{std::string("0000-03-01"), -1}, std::string("0000-02-28")},
                {{std::string("0000-01-01"), 1}, std::string("0000-01-02")},
                {{Null(), 1}, Null()},
        };
        static_cast<void>(check_function<DataTypeDateV2, true>(func_name, input_types, data_set));
    }
    {
        // the time part is untouched, including the last microsecond of the day
        InputTypeSet input_types = {{PrimitiveType::TYPE_DATETIMEV2, 6}, PrimitiveType::TYPE_INT};
        DataSet data_set = {
                {{std::string("2020-02-28 23:59:59.999999"), 1},
                 std::string("2020-02-29 23:59:59.999999")},
                {{std::string("2021-01-01 00:00:00.000001"), -1},
                 std::string("2020-12-31 00:00:00.000001")},
                {{std::string("9999-12-30 23:59:59.999999"), 1},
                 std::string("9999-12-31 23:59:59.999999")},
        };
        static_cast<void>(
                check_function<DataTypeDateTimeV2, true>(func_name, input_types, data_set, 6));
    }
    {
        // out of range must still raise
        InputTypeSet input_types = {PrimitiveType::TYPE_DATEV2, PrimitiveType::TYPE_INT};
        DataSet data_set = {
                {{std::string("9999-12-31"), 1}, Null()},
        };
        static_cast<void>(check_function<DataTypeDateV2, true>(func_name, input_types, data_set, -1,
                                                               -1, true));
    }
    {
        InputTypeSet input_types = {PrimitiveType::TYPE_DATEV2, PrimitiveType::TYPE_INT};
        DataSet data_set = {
                {{std::string("0000-01-01"), -1}, Null()},
        };
        static_cast<void>(check_function<DataTypeDateV2, true>(func_name, input_types, data_set, -1,
                                                               -1, true));
    }
}

TEST(VTimestampFunctionsTest, weeks_add_v2_boundary_test) {
    std::string func_name = "weeks_add";
    InputTypeSet input_types = {PrimitiveType::TYPE_DATEV2, PrimitiveType::TYPE_INT};
    DataSet data_set = {
            {{std::string("2020-12-31"), 1}, std::string("2021-01-07")},
            {{std::string("2020-02-25"), 1}, std::string("2020-03-03")},
            {{std::string("2021-01-07"), -1}, std::string("2020-12-31")},
            {{std::string("2000-01-01"), 1043}, std::string("2019-12-28")},
    };
    static_cast<void>(check_function<DataTypeDateV2, true>(func_name, input_types, data_set));
}

TEST(VTimestampFunctionsTest, days_sub_v2_test) {
    std::string func_name = "days_sub";

    {
        InputTypeSet input_types = {PrimitiveType::TYPE_DATEV2, PrimitiveType::TYPE_INT};

        DataSet data_set = {
                {{std::string("2020-05-23"), 4}, std::string("2020-05-19")},
                {{std::string("2020-05-23"), -4}, std::string("2020-05-27")},
                {{std::string("2020-05-23"), 31}, std::string("2020-04-22")},
        };

        static_cast<void>(check_function<DataTypeDateV2, true>(func_name, input_types, data_set));
    }
    {
        InputTypeSet input_types = {PrimitiveType::TYPE_DATETIMEV2, PrimitiveType::TYPE_INT};

        DataSet data_set = {
                {{std::string("2020-05-23 00:00:11.123"), 4},
                 std::string("2020-05-19 00:00:11.123")},
                {{std::string("2020-05-23 00:00:11.123"), -4},
                 std::string("2020-05-27 00:00:11.123")},
                {{std::string("2020-05-23 00:00:11.123"), 31},
                 std::string("2020-04-22 00:00:11.123")},
        };

        static_cast<void>(
                check_function<DataTypeDateTimeV2, true>(func_name, input_types, data_set));
    }
}

TEST(VTimestampFunctionsTest, weeks_add_v2_test) {
    std::string func_name = "weeks_add";

    {
        InputTypeSet input_types = {PrimitiveType::TYPE_DATEV2, PrimitiveType::TYPE_INT};

        DataSet data_set = {
                {{std::string("2020-10-23"), 5}, std::string("2020-11-27")},
                {{std::string("2020-05-23"), -5}, std::string("2020-04-18")},
                {{std::string("2020-05-23"), 100}, std::string("2022-04-23")},
        };

        static_cast<void>(check_function<DataTypeDateV2, true>(func_name, input_types, data_set));
    }
    {
        InputTypeSet input_types = {PrimitiveType::TYPE_DATETIMEV2, PrimitiveType::TYPE_INT};

        DataSet data_set = {
                {{std::string("2020-10-23 00:00:11.123"), 5},
                 std::string("2020-11-27 00:00:11.123")},
                {{std::string("2020-05-23 00:00:11.123"), -5},
                 std::string("2020-04-18 00:00:11.123")},
                {{std::string("2020-05-23 00:00:11.123"), 100},
                 std::string("2022-04-23 00:00:11.123")},
        };

        static_cast<void>(
                check_function<DataTypeDateTimeV2, true>(func_name, input_types, data_set));
    }
}

TEST(VTimestampFunctionsTest, weeks_sub_v2_test) {
    std::string func_name = "weeks_sub";

    {
        InputTypeSet input_types = {PrimitiveType::TYPE_DATEV2, PrimitiveType::TYPE_INT};

        DataSet data_set = {
                {{std::string("2020-05-23"), 5}, std::string("2020-04-18")},
                {{std::string("2020-05-23"), -5}, std::string("2020-06-27")},
                {{std::string("2020-05-23"), 100}, std::string("2018-06-23")},
        };

        static_cast<void>(check_function<DataTypeDateV2, true>(func_name, input_types, data_set));
    }
    {
        InputTypeSet input_types = {PrimitiveType::TYPE_DATETIMEV2, PrimitiveType::TYPE_INT};

        DataSet data_set = {
                {{std::string("2020-05-23 00:00:11.123"), 5},
                 std::string("2020-04-18 00:00:11.123")},
                {{std::string("2020-05-23 00:00:11.123"), -5},
                 std::string("2020-06-27 00:00:11.123")},
                {{std::string("2020-05-23 00:00:11.123"), 100},
                 std::string("2018-06-23 00:00:11.123")},
        };

        static_cast<void>(
                check_function<DataTypeDateTimeV2, true>(func_name, input_types, data_set));
    }
}

TEST(VTimestampFunctionsTest, day_second_add_v2_test) {
    std::string func_name = "day_second_add";

    InputTypeSet input_types = {PrimitiveType::TYPE_DATETIMEV2,
                                Consted {PrimitiveType::TYPE_STRING}};

    {
        DataSet data_set = {
                {{std::string("2020-10-23 00:00:11.123"), std::string("1 0:0:1")},
                 std::string("2020-10-24 00:00:12.123")},
        };

        static_cast<void>(
                check_function<DataTypeDateTimeV2, true>(func_name, input_types, data_set));
    }
    {
        DataSet data_set = {
                {{std::string("2020-05-23 00:00:11.123"), std::string("1 10:11:12")},
                 std::string("2020-05-24 10:11:23.123")},
        };

        static_cast<void>(
                check_function<DataTypeDateTimeV2, true>(func_name, input_types, data_set));
    }
    {
        DataSet data_set = {
                {{std::string("2020-05-23 00:00:11.123"), std::string("10 0:0:1")},
                 std::string("2020-06-02 00:00:12.123")},
        };

        static_cast<void>(
                check_function<DataTypeDateTimeV2, true>(func_name, input_types, data_set));
    }
}

TEST(VTimestampFunctionsTest, day_hour_add_v2_test) {
    std::string func_name = "day_hour_add";

    InputTypeSet input_types = {PrimitiveType::TYPE_DATETIMEV2,
                                Consted {PrimitiveType::TYPE_STRING}};

    {
        DataSet data_set = {
                {{std::string("2020-10-23 00:00:11.123"), std::string("1 1")},
                 std::string("2020-10-24 01:00:11.123")},
        };

        static_cast<void>(
                check_function<DataTypeDateTimeV2, true>(func_name, input_types, data_set));
    }
    {
        DataSet data_set = {
                {{std::string("2020-05-23 00:00:11.123"), std::string("1 10")},
                 std::string("2020-05-24 10:00:11.123")},
        };

        static_cast<void>(
                check_function<DataTypeDateTimeV2, true>(func_name, input_types, data_set));
    }
    {
        DataSet data_set = {
                {{std::string("2020-05-23 00:00:11.123"), std::string("5 0")},
                 std::string("2020-05-28 00:00:11.123")},
        };

        static_cast<void>(
                check_function<DataTypeDateTimeV2, true>(func_name, input_types, data_set));
    }
}

TEST(VTimestampFunctionsTest, minute_second_add_v2_test) {
    std::string func_name = "minute_second_add";

    InputTypeSet input_types = {PrimitiveType::TYPE_DATETIMEV2,
                                Consted {PrimitiveType::TYPE_STRING}};

    {
        DataSet data_set = {
                {{std::string("2020-10-23 00:00:11.123"), std::string("1:1")},
                 std::string("2020-10-23 00:01:12.123")},
        };

        static_cast<void>(
                check_function<DataTypeDateTimeV2, true>(func_name, input_types, data_set));
    }
    {
        DataSet data_set = {
                {{std::string("2020-05-23 00:00:11.123"), std::string("1:10")},
                 std::string("2020-05-23 00:01:21.123")},
        };

        static_cast<void>(
                check_function<DataTypeDateTimeV2, true>(func_name, input_types, data_set));
    }
    {
        DataSet data_set = {
                {{std::string("2020-05-23 00:00:11.123"), std::string("5:0")},
                 std::string("2020-05-23 00:05:11.123")},
        };

        static_cast<void>(
                check_function<DataTypeDateTimeV2, true>(func_name, input_types, data_set));
    }
}

TEST(VTimestampFunctionsTest, second_microsecond_add_v2_test) {
    std::string func_name = "second_microsecond_add";

    InputTypeSet input_types = {{PrimitiveType::TYPE_DATETIMEV2, 6},
                                Consted {PrimitiveType::TYPE_STRING}};

    {
        DataSet data_set = {
                {{std::string("2020-10-23 00:00:11.123456"), std::string("1.1")},
                 std::string("2020-10-23 00:00:12.223456")},
        };

        static_cast<void>(
                check_function<DataTypeDateTimeV2, true>(func_name, input_types, data_set, 6));
    }
    {
        DataSet data_set = {
                {{std::string("2020-05-23 00:00:11.123456"), std::string("1.12")},
                 std::string("2020-05-23 00:00:12.243456")},
        };

        static_cast<void>(
                check_function<DataTypeDateTimeV2, true>(func_name, input_types, data_set, 6));
    }
    {
        DataSet data_set = {
                {{std::string("2020-05-23 00:00:11.123456"), std::string("1.123")},
                 std::string("2020-05-23 00:00:12.246456")},
        };

        static_cast<void>(
                check_function<DataTypeDateTimeV2, true>(func_name, input_types, data_set, 6));
    }
}

TEST(VTimestampFunctionsTest, to_days_v2_test) {
    std::string func_name = "to_days";

    {
        InputTypeSet input_types = {PrimitiveType::TYPE_DATEV2};

        DataSet data_set = {{{std::string("2021-01-01")}, 738156},
                            {{std::string("0000-01-01")}, 1}};

        static_cast<void>(check_function<DataTypeInt32, true>(func_name, input_types, data_set));
    }
}

TEST(VTimestampFunctionsTest, date_v2_test) {
    std::string func_name = "date";

    {
        InputTypeSet input_types = {PrimitiveType::TYPE_DATEV2};

        DataSet data_set = {{{std::string("2021-01-01")}, std::string("2021-01-01")},
                            {{std::string("0000-01-01")}, std::string("0000-01-01")}};

        static_cast<void>(check_function<DataTypeDateV2, true>(func_name, input_types, data_set));
    }
    {
        InputTypeSet input_types = {PrimitiveType::TYPE_DATETIMEV2};

        DataSet data_set = {{{std::string("2021-01-01 00:00:11.123")}, std::string("2021-01-01")},
                            {{std::string("0000-01-01 00:00:11.123")}, std::string("0000-01-01")}};

        static_cast<void>(check_function<DataTypeDateV2, true>(func_name, input_types, data_set));
    }
}

TEST(VTimestampFunctionsTest, week_v2_test) {
    std::string func_name = "week";

    {
        InputTypeSet new_input_types = {PrimitiveType::TYPE_DATEV2};
        DataSet new_data_set = {{{std::string("1989-03-21")}, int8_t {12}},
                                {{std::string("9999-12-12")}, int8_t {50}}};

        static_cast<void>(
                check_function<DataTypeInt8, true>(func_name, new_input_types, new_data_set));
    }
    {
        InputTypeSet new_input_types = {PrimitiveType::TYPE_DATETIMEV2};
        DataSet new_data_set = {{{std::string("1989-03-21 00:00:11.123")}, int8_t {12}},
                                {{std::string("9999-12-12 00:00:11.123")}, int8_t {50}}};

        static_cast<void>(
                check_function<DataTypeInt8, true>(func_name, new_input_types, new_data_set));
    }
}

TEST(VTimestampFunctionsTest, yearweek_v2_test) {
    std::string func_name = "yearweek";

    {
        InputTypeSet new_input_types = {PrimitiveType::TYPE_DATEV2};
        DataSet new_data_set = {{{std::string("1989-03-21")}, 198912},
                                {{std::string("9999-12-12")}, 999950}};

        static_cast<void>(
                check_function<DataTypeInt32, true>(func_name, new_input_types, new_data_set));
    }
    {
        InputTypeSet new_input_types = {PrimitiveType::TYPE_DATETIMEV2};
        DataSet new_data_set = {{{std::string("1989-03-21 00:00:11.123")}, 198912},
                                {{std::string("9999-12-12 00:00:11.123")}, 999950}};

        static_cast<void>(
                check_function<DataTypeInt32, true>(func_name, new_input_types, new_data_set));
    }
}

TEST(VTimestampFunctionsTest, from_days_test) {
    std::string func_name = "from_days";

    InputTypeSet input_types = {PrimitiveType::TYPE_INT};

    {
        DataSet data_set = {
                {{730669}, std::string("2000-07-03")},
        };

        static_cast<void>(check_function<DataTypeDate, true>(func_name, input_types, data_set));
    }

    {
        DataSet data_set = {
                {{59}, std::string("0000-02-28")},
        };

        static_cast<void>(check_function<DataTypeDate, true>(func_name, input_types, data_set));
    }

    {
        DataSet data_set = {
                {{60}, std::string("0000-03-01")},
        };

        static_cast<void>(check_function<DataTypeDate, true>(func_name, input_types, data_set));
    }
}

TEST(VTimestampFunctionsTest, weekday_v2_test) {
    std::string func_name = "weekday";

    {
        InputTypeSet input_types = {PrimitiveType::TYPE_DATEV2};

        DataSet data_set = {
                {{std::string("2001-02-03")}, int8_t {5}},
                {{std::string("2019-06-25")}, int8_t {1}},
        };

        static_cast<void>(check_function<DataTypeInt8, true>(func_name, input_types, data_set));
    }
    {
        InputTypeSet input_types = {PrimitiveType::TYPE_DATETIMEV2};

        DataSet data_set = {
                {{std::string("2001-02-03 00:00:11.123")}, int8_t {5}},
                {{std::string("2019-06-25 00:00:11.123")}, int8_t {1}},
        };

        static_cast<void>(check_function<DataTypeInt8, true>(func_name, input_types, data_set));
    }
}

TEST(VTimestampFunctionsTest, dayname_test) {
    std::string func_name = "dayname";

    {
        InputTypeSet input_types = {PrimitiveType::TYPE_DATEV2};

        DataSet data_set = {
                {{std::string("2007-02-03")}, std::string("Saturday")},
        };

        static_cast<void>(check_function<DataTypeString, true>(func_name, input_types, data_set));
    }

    {
        InputTypeSet input_types = {PrimitiveType::TYPE_DATETIMEV2};

        DataSet data_set = {
                {{std::string("2007-02-03 00:00:00")}, std::string("Saturday")},
        };

        static_cast<void>(check_function<DataTypeString, true>(func_name, input_types, data_set));
    }

    {
        InputTypeSet input_types = {PrimitiveType::TYPE_DATETIMEV2};

        DataSet data_set = {
                {{std::string("2007-02-03 00:00:11.123")}, std::string("Saturday")},
        };

        static_cast<void>(check_function<DataTypeString, true>(func_name, input_types, data_set));
    }
}

TEST(VTimestampFunctionsTest, localized_date_name_capacity) {
    const std::array<std::array<const char*, 3>, 3> locales {{{"ru_RU", "воскресенье", "сентября"},
                                                              {"zh_CN", "星期日", "九月"},
                                                              {"en_US", "Sunday", "September"}}};
    for (const auto primitive : {TYPE_DATEV2, TYPE_DATETIMEV2, TYPE_TIMESTAMP_NS}) {
        for (const bool nullable : {false, true}) {
            const auto type = DataTypeFactory::instance().create_data_type(primitive, nullable);
            const auto return_type = nullable ? make_nullable(std::make_shared<DataTypeString>())
                                              : std::make_shared<DataTypeString>();
            for (const auto& locale : locales) {
                for (const auto* function : {"dayname", "monthname"}) {
                    const std::string expected = locale[std::string(function) == "dayname" ? 1 : 2];
                    for (const size_t rows : {0, 1, 1024}) {
                        for (const bool constant : {false, true}) {
                            SCOPED_TRACE(testing::Message()
                                         << type->get_name() << " " << locale[0] << " " << function
                                         << " rows=" << rows << " constant=" << constant);
                            auto column = type->create_column();
                            for (size_t row = 0; row < (constant ? 1 : rows); ++row) {
                                if (nullable && !constant && row % 7 == 1) {
                                    column->insert_default();
                                } else {
                                    const std::string date = primitive == TYPE_DATEV2
                                                                     ? "2026-09-20"
                                                                     : "2026-09-20 12:34:56";
                                    ASSERT_TRUE(insert_cell(column, type, date));
                                }
                            }
                            if (constant) {
                                column = ColumnConst::create(std::move(column), rows);
                            }
                            Block block {{std::move(column), type, "date"},
                                         {nullptr, return_type, "result"}};
                            auto func = SimpleFunctionFactory::instance().get_function(
                                    function, {block.get_by_position(0)}, return_type);
                            ASSERT_NE(func, nullptr);
                            FunctionUtils utils(return_type, {type}, false);
                            auto* context = utils.get_fn_ctx();
                            context->state()->set_lc_time_names(locale[0]);
                            ASSERT_TRUE(
                                    func->open(context,
                                               FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                                            .ok());
                            ASSERT_TRUE(
                                    func->open(context,
                                               FunctionContext::FunctionStateScope::THREAD_LOCAL)
                                            .ok());
                            ASSERT_TRUE(func->execute(context, block, {0}, 1, rows).ok());
                            const auto result = block.get_by_position(1)
                                                        .column->convert_to_full_column_if_const();
                            ASSERT_EQ(result->size(), rows);
                            const auto& strings = assert_cast<const ColumnString&>(
                                    nullable ? assert_cast<const ColumnNullable&>(*result)
                                                       .get_nested_column()
                                             : *result);
                            size_t offset = 0;
                            for (size_t row = 0; row < rows; ++row) {
                                const bool is_null = nullable && !constant && row % 7 == 1;
                                EXPECT_EQ(result->is_null_at(row), is_null);
                                if (!is_null) {
                                    EXPECT_EQ(strings.get_data_at(row).to_string(), expected);
                                    offset += expected.size();
                                }
                                EXPECT_EQ(strings.get_offsets()[row], offset);
                            }
                            EXPECT_EQ(strings.get_chars().size(), offset);
                            ASSERT_TRUE(
                                    func->close(context,
                                                FunctionContext::FunctionStateScope::THREAD_LOCAL)
                                            .ok());
                            ASSERT_TRUE(
                                    func->close(context,
                                                FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                                            .ok());
                        }
                    }
                }
            }
        }
    }
}

TEST(VTimestampFunctionsTest, datetrunc_test) {
    std::string func_name = "date_trunc";
    {
        InputTypeSet input_types = {PrimitiveType::TYPE_DATETIMEV2,
                                    Consted {PrimitiveType::TYPE_VARCHAR}};
        DataSet data_set = {{{std::string("2022-10-08 11:44:23.123"), std::string("second")},
                             std::string("2022-10-08 11:44:23.000")}};
        static_cast<void>(
                check_function<DataTypeDateTimeV2, true>(func_name, input_types, data_set));
    }
    {
        InputTypeSet input_types = {PrimitiveType::TYPE_DATETIMEV2,
                                    Consted {PrimitiveType::TYPE_VARCHAR}};
        DataSet data_set = {{{std::string("2022-10-08 11:44:23"), std::string("minute")},
                             std::string("2022-10-08 11:44:00")}};
        static_cast<void>(
                check_function<DataTypeDateTimeV2, true>(func_name, input_types, data_set));
    }
    {
        InputTypeSet input_types = {PrimitiveType::TYPE_DATETIMEV2,
                                    Consted {PrimitiveType::TYPE_VARCHAR}};
        DataSet data_set = {{{std::string("2022-10-08 11:44:23"), std::string("hour")},
                             std::string("2022-10-08 11:00:00")}};
        static_cast<void>(
                check_function<DataTypeDateTimeV2, true>(func_name, input_types, data_set));
    }
    {
        InputTypeSet input_types = {PrimitiveType::TYPE_DATETIMEV2,
                                    Consted {PrimitiveType::TYPE_VARCHAR}};
        DataSet data_set = {{{std::string("2022-10-08 11:44:23"), std::string("day")},
                             std::string("2022-10-08 00:00:00")}};
        static_cast<void>(
                check_function<DataTypeDateTimeV2, true>(func_name, input_types, data_set));
    }
    {
        InputTypeSet input_types = {PrimitiveType::TYPE_DATETIMEV2,
                                    Consted {PrimitiveType::TYPE_VARCHAR}};
        DataSet data_set = {{{std::string("2022-10-08 11:44:23"), std::string("month")},
                             std::string("2022-10-01 00:00:00")}};
        static_cast<void>(
                check_function<DataTypeDateTimeV2, true>(func_name, input_types, data_set));
    }
    {
        InputTypeSet input_types = {PrimitiveType::TYPE_DATETIMEV2,
                                    Consted {PrimitiveType::TYPE_VARCHAR}};
        DataSet data_set = {{{std::string("2022-10-08 11:44:23"), std::string("year")},
                             std::string("2022-01-01 00:00:00")}};
        static_cast<void>(
                check_function<DataTypeDateTimeV2, true>(func_name, input_types, data_set));
    }
}

TEST(VTimestampFunctionsTest, hours_add_v2_test) {
    std::string func_name = "hours_add";
    {
        InputTypeSet input_types = {PrimitiveType::TYPE_DATETIMEV2, PrimitiveType::TYPE_INT};

        DataSet data_set = {
                {{std::string("2020-10-23 10:00:00.123"), -4},
                 std::string("2020-10-23 06:00:00.123")},
                {{std::string("2020-05-23 10:00:00.123"), 4},
                 std::string("2020-05-23 14:00:00.123")},
                {{std::string("2020-05-23 10:00:00.123"), 100},
                 std::string("2020-05-27 14:00:00.123")},
        };

        static_cast<void>(
                check_function<DataTypeDateTimeV2, true>(func_name, input_types, data_set));
    }
}

TEST(VTimestampFunctionsTest, hours_sub_v2_test) {
    std::string func_name = "hours_sub";
    {
        InputTypeSet input_types = {PrimitiveType::TYPE_DATETIMEV2, PrimitiveType::TYPE_INT};

        DataSet data_set = {
                {{std::string("2020-05-23 10:00:00.123"), 4},
                 std::string("2020-05-23 06:00:00.123")},
                {{std::string("2020-05-23 10:00:00.123"), -4},
                 std::string("2020-05-23 14:00:00.123")},
                {{std::string("2020-05-23 10:00:00.123"), 31},
                 std::string("2020-05-22 03:00:00.123")},
        };

        static_cast<void>(
                check_function<DataTypeDateTimeV2, true>(func_name, input_types, data_set));
    }
}

template <typename Transform>
void check_minimum_datetime_interval(const typename Transform::InputValueType& input,
                                     FunctionContext* context) {
    SCOPED_TRACE(Transform::name);
    using Op = DateTimeOp<Transform::ArgPType, Transform::IntervalPType,
                          typename Transform::ReturnValueType, Transform>;
    constexpr auto minimum = std::numeric_limits<typename Op::ValueType1>::min();
    // Both values can fail the later calendar check. Only the minimum has no signed magnitude.
    EXPECT_THROW(Op::check_interval(input, minimum), Exception);
    EXPECT_NO_THROW(Op::check_interval(input, minimum + 1));
    try {
        Op::execute(input, minimum, context);
        FAIL() << "Expected an interval range error";
    } catch (const Exception& e) {
        EXPECT_EQ(e.code(), ErrorCode::OUT_OF_BOUND);
        EXPECT_NE(e.to_string().find(Transform::name), std::string::npos) << e.to_string();
        EXPECT_NE(e.to_string().find(", " + std::to_string(minimum) + " out of range"),
                  std::string::npos)
                << e.to_string();
    }
}

TEST(VTimestampFunctionsTest, minimum_signed_intervals) {
    MockRuntimeState state;
    FunctionContext context;
    context._state = &state;
    DateV2Value<DateTimeV2ValueType> input;
    input.unchecked_set_time(2020, 2, 2, 0, 0, 0, 0);
    check_minimum_datetime_interval<AddYearsImpl<TYPE_DATETIMEV2>>(input, &context);
    check_minimum_datetime_interval<SubtractYearsImpl<TYPE_DATETIMEV2>>(input, &context);
    check_minimum_datetime_interval<AddMicrosecondsImpl<TYPE_DATETIMEV2>>(input, &context);
    check_minimum_datetime_interval<SubtractSecondsImpl<TYPE_DATETIMEV2>>(input, &context);
    DateV2Value<DateV2ValueType> date;
    date.unchecked_set_time(2020, 2, 2, 0, 0, 0, 0);
    check_minimum_datetime_interval<SubtractDaysImpl<TYPE_DATEV2>>(date, &context);
    check_minimum_datetime_interval<AddDaysImpl<TYPE_TIMESTAMP_NS>>(TimeStampNsValue(0), &context);
    const TimestampTzValue timestamp(input);
    check_minimum_datetime_interval<SubtractWeeksImpl<TYPE_TIMESTAMPTZ>>(timestamp, &context);
    check_minimum_datetime_interval<SubtractYearsImpl<TYPE_TIMESTAMPTZ>>(timestamp, &context);
}

TEST(VTimestampFunctionsTest, int_min_is_valid_in_bigint_seconds) {
    MockRuntimeState state;
    FunctionContext context;
    context._state = &state;
    using DateTime = DateV2Value<DateTimeV2ValueType>;
    using Add = DateTimeOp<TYPE_DATETIMEV2, TYPE_BIGINT, DateTime, AddSecondsImpl<TYPE_DATETIMEV2>>;
    using Sub = DateTimeOp<TYPE_DATETIMEV2, TYPE_BIGINT, DateTime,
                           SubtractSecondsImpl<TYPE_DATETIMEV2>>;
    DateTime input;
    input.unchecked_set_time(2020, 2, 2, 0, 0, 0, 0);
    DateTime earlier;
    earlier.unchecked_set_time(1952, 1, 14, 20, 45, 52, 0);
    constexpr Int64 delta = std::numeric_limits<Int32>::min();
    EXPECT_EQ(Add::execute(input, delta, &context), earlier);
    EXPECT_EQ(Sub::execute(earlier, delta, &context), input);
}

TEST(VTimestampFunctionsTest, minute_interval_overflow) {
    MockRuntimeState state;
    FunctionContext context;
    context._state = &state;
    using DateTime = DateV2Value<DateTimeV2ValueType>;
    using Add = DateTimeOp<TYPE_DATETIMEV2, TYPE_BIGINT, DateTime, AddMinutesImpl<TYPE_DATETIMEV2>>;
    using Sub = DateTimeOp<TYPE_DATETIMEV2, TYPE_BIGINT, DateTime,
                           SubtractMinutesImpl<TYPE_DATETIMEV2>>;

    DateTime input;
    input.unchecked_set_time(2020, 2, 2, 0, 0, 0, 123456);
    constexpr Int64 wrapped = (Int64 {1} << 62) + 5;
    for (Int64 delta : {wrapped, -wrapped, Int64 {307445734561825861},
                        std::numeric_limits<Int64>::min(), std::numeric_limits<Int64>::max()}) {
        SCOPED_TRACE(delta);
        EXPECT_THROW(Add::execute(input, delta, &context), Exception);
        EXPECT_THROW(Sub::execute(input, delta, &context), Exception);
    }

    // The largest valid minute offset exceeds INT32_MAX and must preserve the fraction.
    DateTime first;
    first.unchecked_set_time(0, 1, 1, 0, 0, 0, 123456);
    DateTime last;
    last.unchecked_set_time(9999, 12, 31, 23, 59, 0, 123456);
    constexpr Int64 minutes = 5259490559LL;
    EXPECT_EQ(Add::execute(first, minutes, &context), last);
    EXPECT_EQ(Sub::execute(last, minutes, &context), first);
    EXPECT_THROW(Add::execute(first, minutes + 1, &context), Exception);
    EXPECT_THROW(Sub::execute(last, minutes + 1, &context), Exception);
}

TEST(VTimestampFunctionsTest, minutes_add_v2_test) {
    std::string func_name = "minutes_add";
    {
        InputTypeSet input_types = {PrimitiveType::TYPE_DATETIMEV2, PrimitiveType::TYPE_BIGINT};

        DataSet data_set = {
                {{std::string("2020-10-23 10:00:00.123"), int64_t(40)},
                 std::string("2020-10-23 10:40:00.123")},
                {{std::string("2020-05-23 10:00:00.123"), int64_t(-40)},
                 std::string("2020-05-23 09:20:00.123")},
                {{std::string("2020-05-23 10:00:00.123"), int64_t(100)},
                 std::string("2020-05-23 11:40:00.123")},
        };

        static_cast<void>(
                check_function<DataTypeDateTimeV2, true>(func_name, input_types, data_set));
    }
}

TEST(VTimestampFunctionsTest, minutes_sub_v2_test) {
    std::string func_name = "minutes_sub";
    {
        InputTypeSet input_types = {PrimitiveType::TYPE_DATETIMEV2, PrimitiveType::TYPE_BIGINT};

        DataSet data_set = {
                {{std::string("2020-05-23 10:00:00.123"), int64_t(40)},
                 std::string("2020-05-23 09:20:00.123")},
                {{std::string("2020-05-23 10:00:00.123"), int64_t(-40)},
                 std::string("2020-05-23 10:40:00.123")},
                {{std::string("2020-05-23 10:00:00.123"), int64_t(100)},
                 std::string("2020-05-23 08:20:00.123")},
        };

        static_cast<void>(
                check_function<DataTypeDateTimeV2, true>(func_name, input_types, data_set));
    }
}

TEST(VTimestampFunctionsTest, seconds_add_v2_test) {
    std::string func_name = "seconds_add";
    {
        InputTypeSet input_types = {PrimitiveType::TYPE_DATETIMEV2, PrimitiveType::TYPE_BIGINT};

        DataSet data_set = {
                {{std::string("2020-10-23 10:00:00.123"), int64_t(40)},
                 std::string("2020-10-23 10:00:40.123")},
                {{std::string("2020-05-23 10:00:00.123"), int64_t(-40)},
                 std::string("2020-05-23 09:59:20.123")},
                {{std::string("2020-05-23 10:00:00.123"), int64_t(100)},
                 std::string("2020-05-23 10:01:40.123")},
        };

        static_cast<void>(
                check_function<DataTypeDateTimeV2, true>(func_name, input_types, data_set));
    }
}

TEST(VTimestampFunctionsTest, seconds_sub_v2_test) {
    std::string func_name = "seconds_sub";
    {
        InputTypeSet input_types = {PrimitiveType::TYPE_DATETIMEV2, PrimitiveType::TYPE_BIGINT};

        DataSet data_set = {
                {{std::string("2020-05-23 10:00:00.123"), int64_t(40)},
                 std::string("2020-05-23 09:59:20.123")},
                {{std::string("2020-05-23 10:00:00.123"), int64_t(-40)},
                 std::string("2020-05-23 10:00:40.123")},
                {{std::string("2020-05-23 10:00:00.123"), int64_t(100)},
                 std::string("2020-05-23 09:58:20.123")},
        };

        static_cast<void>(
                check_function<DataTypeDateTimeV2, true>(func_name, input_types, data_set));
    }
}

TEST(VTimestampFunctionsTest, millisecond_interval_overflow) {
    MockRuntimeState state;
    FunctionContext context;
    context._state = &state;
    using DateTime = DateV2Value<DateTimeV2ValueType>;
    using Add = DateTimeOp<TYPE_DATETIMEV2, TYPE_BIGINT, DateTime,
                           AddMillisecondsImpl<TYPE_DATETIMEV2>>;
    using Sub = DateTimeOp<TYPE_DATETIMEV2, TYPE_BIGINT, DateTime,
                           SubtractMillisecondsImpl<TYPE_DATETIMEV2>>;

    DateTime input;
    input.unchecked_set_time(2020, 2, 2, 0, 0, 0, 0);
    constexpr Int64 wrapped = (Int64 {1} << 61) + 1000;
    for (Int64 delta : {wrapped, -wrapped, std::numeric_limits<Int64>::min(),
                        std::numeric_limits<Int64>::max()}) {
        SCOPED_TRACE(delta);
        EXPECT_THROW(Add::execute(input, delta, &context), Exception);
        EXPECT_THROW(Sub::execute(input, delta, &context), Exception);
    }

    DateTime before;
    before.unchecked_set_time(2020, 2, 29, 23, 59, 59, 123456);
    DateTime after;
    after.unchecked_set_time(2020, 3, 1, 0, 0, 0, 123456);
    EXPECT_EQ(Add::execute(before, 1000, &context), after);
    EXPECT_EQ(Sub::execute(after, 1000, &context), before);

    // The largest valid offset spans the whole range and must preserve the fraction.
    DateTime first;
    first.unchecked_set_time(0, 1, 1, 0, 0, 0, 456);
    DateTime last;
    last.unchecked_set_time(9999, 12, 31, 23, 59, 59, 999456);
    constexpr Int64 milliseconds = 315569433599999LL;
    EXPECT_EQ(Add::execute(first, milliseconds, &context), last);
    EXPECT_EQ(Sub::execute(last, milliseconds, &context), first);
    EXPECT_THROW(Add::execute(first, milliseconds + 1, &context), Exception);
    EXPECT_THROW(Sub::execute(last, milliseconds + 1, &context), Exception);
}

TEST(VTimestampFunctionsTest, year_of_week_test) {
    std::string func_name = "year_of_week";
    {
        InputTypeSet input_types = {PrimitiveType::TYPE_DATEV2};
        DataSet data_set = {
                {{std::string("2005-01-01")}, int16_t(2004)},
                {{std::string("2008-12-30")}, int16_t(2009)},
        };
        static_cast<void>(check_function<DataTypeInt16, true>(func_name, input_types, data_set));
    }
}

TEST(VTimestampFunctionsTest, months_between_test) {
    std::string func_name = "months_between";
    InputTypeSet input_types = {PrimitiveType::TYPE_DATEV2, PrimitiveType::TYPE_DATEV2,
                                PrimitiveType::TYPE_BOOLEAN};
    DataSet data_set = {
            {{std::string("2020-01-01"), std::string("2020-02-01"), uint8_t(0)}, double(-1.0)},
            {{std::string("2020-01-01"), std::string("2020-03-01"), uint8_t(1)}, double(-2.0)},
            {{std::string("2020-01-01"), std::string("2020-04-01"), uint8_t(0)}, double(-3.0)},
            {{std::string("2020-01-01"), std::string("2020-12-01"), uint8_t(1)}, double(-11.0)},
            {{std::string("2020-01-01"), std::string("2021-01-01"), uint8_t(0)}, double(-12.0)},
            {{std::string("2020-01-01"), std::string("2022-01-01"), uint8_t(1)}, double(-24.0)},
            {{std::string("2020-01-01"), std::string("2020-01-01"), uint8_t(0)}, double(0.0)},
            {{std::string("2020-12-01"), std::string("2020-01-01"), uint8_t(1)}, double(11.0)},
            {{std::string("2021-01-01"), std::string("2020-01-01"), uint8_t(0)}, double(12.0)},
            {{std::string("2022-01-01"), std::string("2020-01-01"), uint8_t(1)}, double(24.0)},
    };

    check_function_all_arg_comb<DataTypeFloat64, true>(func_name, input_types, data_set);
}

TEST(VTimestampFunctionsTest, months_between_null_payload_test) {
    auto date_type = std::make_shared<DataTypeDateV2>();
    auto nullable_date_type = make_nullable(date_type);
    auto bool_type = std::make_shared<DataTypeBool>();
    auto nullable_bool_type = make_nullable(bool_type);
    auto double_type = std::make_shared<DataTypeFloat64>();
    auto nullable_double_type = make_nullable(double_type);

    auto make_raw_date = [](uint32_t year, uint32_t month, uint32_t day) {
        return DateV2Value<DateV2ValueType>((year << 9) | (month << 5) | day);
    };

    const auto d_2020_01_01 = make_raw_date(2020, 1, 1);
    const auto d_2020_02_01 = make_raw_date(2020, 2, 1);
    const auto d_2020_03_15 = make_raw_date(2020, 3, 15);
    // Masked NULL payloads with 4-bit month in 13..15 would read past S_DAYS_IN_MONTH[13] if
    // evaluated.
    const auto d_bad_m13 = make_raw_date(2020, 13, 31);
    const auto d_bad_m14 = make_raw_date(2020, 14, 31);
    const auto d_bad_m15 = make_raw_date(2020, 15, 31);
    ASSERT_EQ(d_bad_m13.month(), 13);
    ASSERT_EQ(d_bad_m14.month(), 14);
    ASSERT_EQ(d_bad_m15.month(), 15);

    auto run_months_between = [](Block& block, const DataTypePtr& return_type) {
        FunctionBasePtr func = SimpleFunctionFactory::instance().get_function(
                "months_between", block.get_columns_with_type_and_name(), return_type);
        EXPECT_NE(func, nullptr);
        block.insert({nullptr, return_type, "result"});
        return func->execute(nullptr, block, {0, 1, 2}, 3, block.rows());
    };

    // Mixed NULL batch with invalid month bitfields under NULL rows in date1 and date2, plus
    // nullable round_off.
    {
        auto date1_nested = ColumnHelper::create_column<DataTypeDateV2>(
                {d_2020_02_01, d_bad_m15, d_2020_01_01, d_2020_03_15, d_bad_m13, d_2020_03_15});
        ColumnPtr date1_col = ColumnNullable::create(
                date1_nested, ColumnHelper::create_column<DataTypeUInt8>({0, 1, 0, 0, 1, 0}));
        auto date2_col = ColumnHelper::create_nullable_column<DataTypeDateV2>(
                {d_2020_01_01, d_2020_01_01, d_bad_m14, d_2020_01_01, d_bad_m13, d_2020_01_01},
                {0, 0, 1, 0, 1, 0});
        auto round_off_col = ColumnHelper::create_nullable_column<DataTypeBool>({0, 0, 1, 1, 0, 0},
                                                                                {0, 0, 0, 1, 0, 0});

        Block block;
        block.insert({date1_col, nullable_date_type, "d1"});
        block.insert({date2_col, nullable_date_type, "d2"});
        block.insert({round_off_col, nullable_bool_type, "round_off"});

        Status st = run_months_between(block, nullable_double_type);
        ASSERT_TRUE(st.ok()) << st.to_string();

        const auto& res = assert_cast<const ColumnNullable&>(*block.get_by_position(3).column);
        const auto& res_data =
                assert_cast<const ColumnFloat64&>(res.get_nested_column()).get_data();
        EXPECT_FALSE(res.is_null_at(0));
        EXPECT_DOUBLE_EQ(res_data[0], 1.0);
        // Substituting 1970-01-01 for only the masked date preserves the other operand.
        EXPECT_TRUE(res.is_null_at(1));
        EXPECT_DOUBLE_EQ(res_data[1], -600.0);
        EXPECT_TRUE(res.is_null_at(2));
        EXPECT_DOUBLE_EQ(res_data[2], 600.0);
        EXPECT_TRUE(res.is_null_at(3));
        // The hidden true flag must become false. Whole months would hide rounding.
        EXPECT_NEAR(res_data[3], 2.0 + 14.0 / 31.0, 1e-12);
        EXPECT_TRUE(res.is_null_at(4));
        EXPECT_DOUBLE_EQ(res_data[4], 0.0);
        EXPECT_FALSE(res.is_null_at(5));
        EXPECT_NEAR(res_data[5], 2.0 + 14.0 / 31.0, 1e-12);
        // The shared date column still contains the original invalid month.
        EXPECT_EQ(assert_cast<const ColumnDateV2&>(*date1_nested).get_data()[1].month(), 15);
    }

    // All-NULL non-const argument with invalid month payloads must short-circuit to all-NULL.
    {
        auto date1_col = ColumnHelper::create_nullable_column<DataTypeDateV2>(
                {d_bad_m15, d_bad_m14}, {1, 1});
        ColumnPtr date2_col =
                ColumnConst::create(ColumnHelper::create_column<DataTypeDateV2>({d_2020_01_01}), 2);
        ColumnPtr round_off_col =
                ColumnConst::create(ColumnHelper::create_column<DataTypeBool>({1}), 2);

        Block block;
        block.insert({date1_col, nullable_date_type, "d1"});
        block.insert({date2_col, date_type, "d2"});
        block.insert({round_off_col, bool_type, "round_off"});

        Status st = run_months_between(block, nullable_double_type);
        ASSERT_TRUE(st.ok()) << st.to_string();
        EXPECT_TRUE(block.get_by_position(3).column->only_null());
        EXPECT_EQ(block.get_by_position(3).column->size(), 2);
    }

    // Empty 0-row batch returns an empty nullable column.
    {
        Block block;
        block.insert({nullable_date_type->create_column(), nullable_date_type, "d1"});
        block.insert({date_type->create_column(), date_type, "d2"});
        block.insert({bool_type->create_column(), bool_type, "round_off"});

        Status st = run_months_between(block, nullable_double_type);
        ASSERT_TRUE(st.ok()) << st.to_string();
        EXPECT_EQ(block.get_by_position(3).column->size(), 0);
    }

    // Non-nullable inputs return a non-nullable Float64 column.
    {
        Block block;
        block.insert(
                {ColumnHelper::create_column<DataTypeDateV2>({d_2020_02_01}), date_type, "d1"});
        block.insert(
                {ColumnHelper::create_column<DataTypeDateV2>({d_2020_01_01}), date_type, "d2"});
        block.insert({ColumnHelper::create_column<DataTypeBool>({0}), bool_type, "round_off"});

        Status st = run_months_between(block, double_type);
        ASSERT_TRUE(st.ok()) << st.to_string();
        EXPECT_FALSE(is_column_nullable(*block.get_by_position(3).column));
        EXPECT_DOUBLE_EQ(
                assert_cast<const ColumnFloat64&>(*block.get_by_position(3).column).get_data()[0],
                1.0);
    }

    // Exercise const/non-const combinations with NULLs for both DATEV2 and TIMESTAMP_NS.
    {
        InputTypeSet date_types = {PrimitiveType::TYPE_DATEV2, PrimitiveType::TYPE_DATEV2,
                                   PrimitiveType::TYPE_BOOLEAN};
        DataSet date_data = {
                {{std::string("2020-02-01"), std::string("2020-01-01"), uint8_t(0)}, double(1.0)},
                {{Null(), std::string("2020-01-01"), uint8_t(0)}, Null()},
                {{std::string("2020-02-01"), Null(), uint8_t(1)}, Null()},
                {{std::string("2020-02-01"), std::string("2020-01-01"), Null()}, Null()},
        };
        check_function_all_arg_comb<DataTypeFloat64, true>("months_between", date_types, date_data);

        InputTypeSet ts_types = {{PrimitiveType::TYPE_TIMESTAMP_NS},
                                 {PrimitiveType::TYPE_TIMESTAMP_NS},
                                 {PrimitiveType::TYPE_BOOLEAN}};
        DataSet ts_data = {
                {{std::string("2024-03-31 23:59:59.999999999"),
                  std::string("2024-02-29 00:00:00.000000001"), uint8_t(1)},
                 double(1.0)},
                {{Null(), std::string("2024-02-29 00:00:00.000000001"), uint8_t(1)}, Null()},
                {{std::string("2024-03-31 23:59:59.999999999"), Null(), uint8_t(0)}, Null()},
        };
        check_function_all_arg_comb<DataTypeFloat64, true>("months_between", ts_types, ts_data);
    }
}

namespace {

void expect_invalid_relative_day_weekday(std::string_view weekday) {
    const InputTypeSet input_types = {PrimitiveType::TYPE_DATEV2, PrimitiveType::TYPE_VARCHAR};
    for (const std::string name : {"next_day", "previous_day"}) {
        const auto status = check_function<DataTypeDateV2, true>(
                name, input_types, {{{std::string("2024-01-01"), std::string(weekday)}, Null()}},
                -1, -1, true);
        EXPECT_FALSE(status.ok());
        EXPECT_NE(status.to_string().find("failed to parse weekday:"), std::string::npos);
    }
}

} // namespace

TEST(WeekdayParserTest, aliases_and_case) {
    constexpr std::array<std::string_view, 21> aliases = {
            "MO",     "MON",       "MONDAY", "TU",       "TUE",      "TUESDAY", "WE",
            "WED",    "WEDNESDAY", "TH",     "THU",      "THURSDAY", "FR",      "FRI",
            "FRIDAY", "SA",        "SAT",    "SATURDAY", "SU",       "SUN",     "SUNDAY"};
    constexpr std::array<std::string_view, 7> next_dates = {
            "2024-01-08", "2024-01-02", "2024-01-03", "2024-01-04",
            "2024-01-05", "2024-01-06", "2024-01-07"};
    constexpr std::array<std::string_view, 7> previous_dates = {
            "2023-12-25", "2023-12-26", "2023-12-27", "2023-12-28",
            "2023-12-29", "2023-12-30", "2023-12-31"};
    DataSet next_cases;
    DataSet previous_cases;
    for (size_t i = 0; i < aliases.size(); ++i) {
        // Exercise every ASCII case combination, including all 512 forms of WEDNESDAY.
        for (size_t mask = 0; mask < (size_t {1} << aliases[i].size()); ++mask) {
            std::string input(aliases[i]);
            for (size_t j = 0; j < input.size(); ++j) {
                if ((mask & (size_t {1} << j)) != 0) {
                    input[j] += 'a' - 'A';
                }
            }
            next_cases.push_back(
                    {{std::string("2024-01-01"), input}, std::string(next_dates[i / 3])});
            previous_cases.push_back(
                    {{std::string("2024-01-01"), input}, std::string(previous_dates[i / 3])});
        }
    }
    const InputTypeSet input_types = {PrimitiveType::TYPE_DATEV2, PrimitiveType::TYPE_VARCHAR};
    EXPECT_TRUE((check_function<DataTypeDateV2, true>("next_day", input_types, next_cases).ok()));
    EXPECT_TRUE((check_function<DataTypeDateV2, true>("previous_day", input_types, previous_cases)
                         .ok()));
}

TEST(WeekdayParserTest, invalid_names) {
    constexpr std::array<std::string_view, 16> invalid = {
            "",     "M",    "MOND",     "MONDDY",   "MONDAYX", "MO ",     " MON", "SO",
            "TUES", "THUR", "WEDNESDA", "SATURDAX", "SUNDAX",  "Sunday!", "123",  "1234567890"};
    for (auto input : invalid) {
        expect_invalid_relative_day_weekday(input);
    }
    expect_invalid_relative_day_weekday(std::string_view("MO\0", 3));
    expect_invalid_relative_day_weekday(std::string_view("MON\0AY", 6));
    expect_invalid_relative_day_weekday(std::string_view("\xCDON", 3));
}

TEST(WeekdayParserTest, binary_bytes_in_aliases) {
    for (const std::string_view name : {"mo", "mon", "monday", "tuesday", "wednesday", "thursday",
                                        "friday", "saturday", "sunday"}) {
        for (size_t position = 0; position < name.size(); ++position) {
            for (unsigned int byte = 128; byte < 256; ++byte) {
                std::string input(name);
                input[position] = static_cast<char>(byte);
                expect_invalid_relative_day_weekday(input);
            }
            std::string input(name);
            input[position] = '\0';
            expect_invalid_relative_day_weekday(input);
        }
    }
}

TEST(VTimestampFunctionsTest, periods_skip_null_before_validation) {
    const InputTypeSet types = {TYPE_BIGINT, TYPE_BIGINT};
    check_function_all_arg_comb<DataTypeInt64, true>("period_add", types,
                                                     {{{BIGINT(202412), BIGINT(1)}, BIGINT(202501)},
                                                      {{BIGINT(7001), BIGINT(-1)}, BIGINT(196912)},
                                                      {{BIGINT(202413), Null()}, Null()},
                                                      {{Null(), BIGINT(1)}, Null()}});
    check_function_all_arg_comb<DataTypeInt64, true>(
            "period_diff", types,
            {{{BIGINT(202501), BIGINT(2412)}, BIGINT(1)},
             {{BIGINT(202312), BIGINT(202402)}, BIGINT(-2)},
             {{BIGINT(202413), Null()}, Null()},
             {{Null(), BIGINT(202400)}, Null()}});
    const auto status = check_function<DataTypeInt64, true>(
            "period_diff", {TYPE_BIGINT, Consted {TYPE_BIGINT}},
            {{{BIGINT(202401), BIGINT(202400)}, Null()}}, -1, -1, true);
    EXPECT_NE(status.to_string().find("Period function got invalid period: 202400"),
              std::string::npos);
}

TEST(VTimestampFunctionsTest, str_to_date_format_and_result_type) {
    const InputTypeSet types = {TYPE_STRING, TYPE_STRING};
    check_function_all_arg_comb<DataTypeDateV2, true>(
            "str_to_date", types,
            {{{VARCHAR("20240229"), VARCHAR("yyyyMMdd")}, VARCHAR("2024-02-29")},
             {{VARCHAR("2023-09-01"), VARCHAR("%Y-%m-%d")}, VARCHAR("2023-09-01")},
             {{VARCHAR("bad"), VARCHAR("yyyy-MM-dd")}, Null()},
             {{Null(), VARCHAR("yyyyMMdd")}, Null()},
             {{VARCHAR("20240101"), Null()}, Null()}});
    ASSERT_TRUE((check_function<DataTypeDateTimeV2, true>(
                         "str_to_date", types,
                         {{{VARCHAR("2024-02-29 01:02:03.123456"), VARCHAR("%Y-%m-%d %H:%i:%s.%f")},
                           VARCHAR("2024-02-29 01:02:03.123456")}},
                         6)
                         .ok()));
    ASSERT_TRUE((check_function<DataTypeDateV2>(
                         "str_to_date", {Notnull {TYPE_STRING}, ConstedNotnull {TYPE_STRING}},
                         {{{VARCHAR("2024-02-29"), VARCHAR("yyyy-MM-dd")}, VARCHAR("2024-02-29")}})
                         .ok()));
}

TEST(VTimestampFunctionsTest, next_day_test) {
    std::string func_name = "next_day";
    InputTypeSet input_types = {PrimitiveType::TYPE_DATEV2, PrimitiveType::TYPE_VARCHAR};
    {
        DataSet data_set = {
                {{std::string("2020-01-01"), std::string("MO")}, std::string("2020-01-06")},
                {{std::string("2020-01-01"), std::string("MON")}, std::string("2020-01-06")},
                {{std::string("2020-01-01"), std::string("MONDAY")}, std::string("2020-01-06")},
                {{std::string("2020-01-01"), std::string("TU")}, std::string("2020-01-07")},
                {{std::string("2020-01-01"), std::string("TUE")}, std::string("2020-01-07")},
                {{std::string("2020-01-01"), std::string("TUESDAY")}, std::string("2020-01-07")},
                {{std::string("2020-01-01"), std::string("WE")}, std::string("2020-01-08")},
                {{std::string("2020-01-01"), std::string("WED")}, std::string("2020-01-08")},
                {{std::string("2020-01-01"), std::string("WEDNESDAY")}, std::string("2020-01-08")},
                {{std::string("2020-01-01"), std::string("TH")}, std::string("2020-01-02")},
                {{std::string("2020-01-01"), std::string("THU")}, std::string("2020-01-02")},
                {{std::string("2020-01-01"), std::string("THURSDAY")}, std::string("2020-01-02")},
                {{std::string("2020-01-01"), std::string("FR")}, std::string("2020-01-03")},
                {{std::string("2020-01-01"), std::string("FRI")}, std::string("2020-01-03")},
                {{std::string("2020-01-01"), std::string("FRIDAY")}, std::string("2020-01-03")},
                {{std::string("2020-01-01"), std::string("SA")}, std::string("2020-01-04")},
                {{std::string("2020-01-01"), std::string("SAT")}, std::string("2020-01-04")},
                {{std::string("2020-01-01"), std::string("SATURDAY")}, std::string("2020-01-04")},
                {{std::string("2020-01-01"), std::string("SU")}, std::string("2020-01-05")},
                {{std::string("2020-01-01"), std::string("SUN")}, std::string("2020-01-05")},
                {{std::string("2020-01-01"), std::string("SUNDAY")}, std::string("2020-01-05")},
        };
        check_function_all_arg_comb<DataTypeDateV2, true>(func_name, input_types, data_set);
    }
    {
        DataSet data_set = {
                // date over month
                {{std::string("2020-01-28"), std::string("MON")}, std::string("2020-02-03")},
                {{std::string("2020-01-31"), std::string("SAT")}, std::string("2020-02-01")},

                // date over year
                {{std::string("2020-12-28"), std::string("FRI")}, std::string("2021-01-01")},
                {{std::string("2020-12-31"), std::string("THU")}, std::string("2021-01-07")},

                // leap year(29 Feb)
                {{std::string("2020-02-27"), std::string("SAT")}, std::string("2020-02-29")},
                {{std::string("2020-02-29"), std::string("MON")}, std::string("2020-03-02")},

                // non leap year(28 Feb)
                {{std::string("2019-02-26"), std::string("THU")}, std::string("2019-02-28")},
                {{std::string("2019-02-28"), std::string("SUN")}, std::string("2019-03-03")},

                // date over month
                {{std::string("2020-04-29"), std::string("FRI")}, std::string("2020-05-01")},
                {{std::string("2020-05-31"), std::string("MON")}, std::string("2020-06-01")}};
        check_function_all_arg_comb<DataTypeDateV2, true>(func_name, input_types, data_set);
    }
}

TEST(VTimestampFunctionsTest, relative_day_nullable_test) {
    const InputTypeSet nullable_input_types = {Nullable {PrimitiveType::TYPE_DATEV2},
                                               Nullable {PrimitiveType::TYPE_VARCHAR}};
    const DataSet nullable_data_set = {
            {{std::string("2024-01-01"), std::string("MON")}, std::string("2024-01-08")},
            {{Null(), Null()}, Null()},
            {{std::string("2024-01-01"), Null()}, Null()},
            {{Null(), std::string("MON")}, Null()}};
    static_cast<void>(check_function<DataTypeDateV2, true>("next_day", nullable_input_types,
                                                           nullable_data_set));
    static_cast<void>(check_function<DataTypeDateV2, true>(
            "previous_day", nullable_input_types,
            {{{std::string("2024-01-01"), std::string("MON")}, std::string("2023-12-25")},
             {{Null(), Null()}, Null()},
             {{std::string("2024-01-01"), Null()}, Null()},
             {{Null(), std::string("MON")}, Null()}}));
}

TEST(VTimestampFunctionsTest, relative_day_invalid_weekday_after_nulls) {
    const InputTypeSet input_types = {PrimitiveType::TYPE_DATEV2, PrimitiveType::TYPE_VARCHAR};
    for (const std::string name : {"next_day", "previous_day"}) {
        const DataSet all_null_dates = {{{Null(), std::string("MONDDY")}, Null()},
                                        {{Null(), std::string("MONDDY")}, Null()}};
        check_function_all_arg_comb<DataTypeDateV2, true>(name, input_types, all_null_dates);

        const auto status = check_function<DataTypeDateV2, true>(
                name, input_types,
                {{{Null(), std::string("MONDDY")}, Null()},
                 {{std::string("2024-01-01"), std::string("MONDDY")}, Null()}},
                -1, -1, true);
        EXPECT_FALSE(status.ok());
        EXPECT_NE(status.to_string().find("failed to parse weekday: MONDDY"), std::string::npos);
        const InputTypeSet constant_weekday = {PrimitiveType::TYPE_DATEV2,
                                               Consted {PrimitiveType::TYPE_VARCHAR}};
        EXPECT_FALSE((check_function<DataTypeDateV2, true>(
                              name, constant_weekday,
                              {{{std::string("2024-01-01"), std::string("MONDDY")}, Null()}}, -1,
                              -1, true)
                              .ok()));
    }
}

TEST(VTimestampFunctionsTest, from_iso8601_date) {
    std::string func_name = "from_iso8601_date";
    InputTypeSet input_types = {PrimitiveType::TYPE_VARCHAR};

    DataSet data_set = {
            {{std::string("2020-01-01")}, std::string("2020-01-01")},
            {{std::string("2020-01-01")}, std::string("2020-01-01")},
            {{std::string("2025-07-11")}, std::string("2025-07-11")},
            {{std::string("2024-02-29")}, std::string("2024-02-29")},
            {{std::string("2020-W10")}, std::string("2020-03-02")},
            {{std::string("2025-W28")}, std::string("2025-07-07")},
            {{std::string("2025-W53")}, std::string("2025-12-29")},
            {{std::string("2020-123")}, std::string("2020-05-02")},
            {{std::string("2025-192")}, std::string("2025-07-11")},
            {{std::string("2024-366")}, std::string("2024-12-31")},
            {{std::string("2025-000")}, std::string("2024-12-31")},
            {{std::string("9999-12-31")}, std::string("9999-12-31")},
            {{std::string("0001-01-01")}, std::string("0001-01-01")},
            {{std::string("0000-12-31")}, std::string("0000-12-31")},
            {{std::string("2025-01-01")}, std::string("2025-01-01")},
            {{std::string("2025-12-31")}, std::string("2025-12-31")},
            {{std::string("2025-01-31")}, std::string("2025-01-31")},
            {{std::string("2025-04-30")}, std::string("2025-04-30")},
            {{std::string("2025-02-28")}, std::string("2025-02-28")},
            {{std::string("2024-02-29")}, std::string("2024-02-29")},
            {{std::string("2000-02-29")}, std::string("2000-02-29")},
            {{std::string("2024-02-29")}, std::string("2024-02-29")},
            {{std::string("2025")}, std::string("2025-01-01")},
            {{std::string("2025-07")}, std::string("2025-07-01")},
    };

    static_cast<void>(check_function<DataTypeDateV2, true>(func_name, input_types, data_set));
}

TEST(VTimestampFunctionsTest, time) {
    std::string func_name = "time";

    InputTypeSet input_types = {PrimitiveType::TYPE_DATETIMEV2};

    DataSet data_set = {
            {{std::string("2020-01-01 12:00:00")}, std::string("12:00:00")},
            {{std::string("2020-01-01 05:03:01")}, std::string("05:03:01")},
            {{std::string("2020-01-01 05:03:01.1")}, std::string("05:03:01.1")},
            {{std::string("2020-01-01 05:03:01.12")}, std::string("05:03:01.12")},
            {{std::string("2020-01-01 05:03:01.123")}, std::string("05:03:01.123")},
            {{std::string("2020-01-01 05:03:01.1234")}, std::string("05:03:01.1234")},
            {{std::string("2020-01-01 05:03:01.12345")}, std::string("05:03:01.12345")},
            {{std::string("2020-01-01 05:03:01.123456")}, std::string("05:03:01.123456")},
    };

    static_cast<void>(check_function<DataTypeTimeV2, true>(func_name, input_types, data_set));
}

TEST(VTimestampFunctionsTest, curtime_test) {
    std::string func_name = "curtime";

    // Test curtime without precision
    {
        InputTypeSet input_types = {};
        Block block;
        ColumnsWithTypeAndName arguments;

        auto return_type = std::make_shared<DataTypeTimeV2>(0);
        FunctionBasePtr func =
                SimpleFunctionFactory::instance().get_function(func_name, arguments, return_type);
        EXPECT_TRUE(func != nullptr);

        auto fn_ctx_return = std::make_shared<DataTypeTimeV2>(0);
        std::vector<DataTypePtr> arg_types = {};
        FunctionUtils fn_utils(fn_ctx_return, arg_types, false);
        auto* fn_ctx = fn_utils.get_fn_ctx();

        EXPECT_TRUE(func->open(fn_ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());
        EXPECT_TRUE(func->open(fn_ctx, FunctionContext::FunctionStateScope::THREAD_LOCAL).ok());

        block.insert({nullptr, return_type, "result"});
        ColumnNumbers args;
        auto st = func->execute(fn_ctx, block, args, 0, 1);
        EXPECT_TRUE(st.ok());

        auto result_col = block.get_by_position(0).column;
        EXPECT_TRUE(result_col);
        if (const auto* const_col = check_and_get_column<ColumnConst>(result_col.get())) {
            auto time_value = const_col->get_field().get<TYPE_TIMEV2>();
            EXPECT_GE(time_value, 0.0);
            EXPECT_LE(time_value, 24.0 * 3600 * 1000000);
        }

        EXPECT_TRUE(func->close(fn_ctx, FunctionContext::FunctionStateScope::THREAD_LOCAL).ok());
        EXPECT_TRUE(func->close(fn_ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());
    }

    // Test curtime with precision
    {
        InputTypeSet input_types = {PrimitiveType::TYPE_TINYINT};
        Block block;

        auto precision_col = ColumnInt8::create();
        precision_col->insert_value(3);
        auto precision_type = std::make_shared<DataTypeInt8>();
        block.insert({std::move(precision_col), precision_type, "precision"});

        ColumnsWithTypeAndName arguments;
        arguments.push_back(block.get_by_position(0));

        auto return_type = std::make_shared<DataTypeTimeV2>(3);
        FunctionBasePtr func =
                SimpleFunctionFactory::instance().get_function(func_name, arguments, return_type);
        EXPECT_TRUE(func != nullptr);

        auto fn_ctx_return = std::make_shared<DataTypeTimeV2>(3);
        std::vector<DataTypePtr> arg_types = {precision_type};
        FunctionUtils fn_utils(fn_ctx_return, arg_types, false);
        auto* fn_ctx = fn_utils.get_fn_ctx();

        EXPECT_TRUE(func->open(fn_ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());
        EXPECT_TRUE(func->open(fn_ctx, FunctionContext::FunctionStateScope::THREAD_LOCAL).ok());

        block.insert({nullptr, return_type, "result"});
        ColumnNumbers args = {0};
        auto st = func->execute(fn_ctx, block, args, 1, 1);
        EXPECT_TRUE(st.ok());

        auto result_col = block.get_by_position(1).column;
        EXPECT_TRUE(result_col);
        if (const auto* const_col = check_and_get_column<ColumnConst>(result_col.get())) {
            auto time_value = const_col->get_field().get<TYPE_TIMEV2>();
            EXPECT_GE(time_value, 0.0);
            EXPECT_LE(time_value, 24.0 * 3600 * 1000000);
        }

        EXPECT_TRUE(func->close(fn_ctx, FunctionContext::FunctionStateScope::THREAD_LOCAL).ok());
        EXPECT_TRUE(func->close(fn_ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());
    }
}

// Test UTC functions
// FunctionUtils sets fixed time: 2019-08-06 01:38:57.805000 Asia/Shanghai (UTC+8)
// Corresponding UTC time: 2019-08-05 17:38:57.805
TEST(VTimestampFunctionsTest, utc_timestamp_test) {
    std::string func_name = "utc_timestamp";
    TimezoneUtils::load_timezones_to_cache();

    {
        InputTypeSet input_types = {};
        DataSet data_set = {
                {{}, std::string("2019-08-05 17:38:57")},
        };
        static_cast<void>(check_function<DataTypeDateTimeV2>(func_name, input_types, data_set));
    }

    {
        InputTypeSet input_types = {PrimitiveType::TYPE_INT};
        DataSet data_set = {
                {{int32_t(3)}, std::string("2019-08-05 17:38:57.805")},
        };
        static_cast<void>(
                check_function<DataTypeDateTimeV2, true>(func_name, input_types, data_set, 3));
    }
}

TEST(VTimestampFunctionsTest, utc_date_test) {
    std::string func_name = "utc_date";
    TimezoneUtils::load_timezones_to_cache();

    {
        InputTypeSet input_types = {};
        DataSet data_set = {
                {{}, std::string("2019-08-05")},
        };
        static_cast<void>(check_function<DataTypeDateV2>(func_name, input_types, data_set));
    }
}

TEST(VTimestampFunctionsTest, utc_time_test) {
    std::string func_name = "utc_time";
    TimezoneUtils::load_timezones_to_cache();

    {
        InputTypeSet input_types = {};
        DataSet data_set = {
                {{}, std::string("17:38:57")},
        };
        static_cast<void>(check_function<DataTypeTimeV2>(func_name, input_types, data_set));
    }

    {
        InputTypeSet input_types = {PrimitiveType::TYPE_INT};
        DataSet data_set = {
                {{int32_t(3)}, std::string("17:38:57.805")},
        };
        static_cast<void>(
                check_function<DataTypeTimeV2, true>(func_name, input_types, data_set, 3));
    }
}

TEST(VTimestampFunctionsTest, utc_impl_function_name_test) {
    EXPECT_STREQ("utc_timestamp", UtcImpl<PrimitiveType::TYPE_DATETIMEV2>::get_function_name());
    EXPECT_STREQ("utc_date", UtcImpl<PrimitiveType::TYPE_DATEV2>::get_function_name());
    EXPECT_STREQ("utc_time", UtcImpl<PrimitiveType::TYPE_TIMEV2>::get_function_name());
    EXPECT_STREQ("utc_timestamp", UtcImpl<PrimitiveType::TYPE_DATETIMEV2>::name);
    EXPECT_STREQ("utc_date", UtcImpl<PrimitiveType::TYPE_DATEV2>::name);
    EXPECT_STREQ("utc_time", UtcImpl<PrimitiveType::TYPE_TIMEV2>::name);
}

TEST(VTimestampFunctionsTest, add_union_interval_parse_test) {
    {
        auto interval =
                AddUnionTypeImpl<YEAR_MONTH, TYPE_DATETIMEV2>::test_get_interval_value(" -1-2");
        EXPECT_TRUE(interval.is_neg);
        EXPECT_EQ(1u, interval.year);
        EXPECT_EQ(2u, interval.month);
        EXPECT_EQ(0u, interval.day);
        EXPECT_EQ(0u, interval.hour);
        EXPECT_EQ(0u, interval.minute);
        EXPECT_EQ(0u, interval.second);
        EXPECT_EQ(0u, interval.microsecond);
    }

    {
        auto interval =
                AddUnionTypeImpl<YEAR_MONTH, TYPE_DATETIMEV2>::test_get_interval_value("1--2");
        EXPECT_FALSE(interval.is_neg);
        EXPECT_EQ(1u, interval.year);
        EXPECT_EQ(2u, interval.month);
        EXPECT_EQ(0u, interval.day);
        EXPECT_EQ(0u, interval.hour);
        EXPECT_EQ(0u, interval.minute);
        EXPECT_EQ(0u, interval.second);
        EXPECT_EQ(0u, interval.microsecond);
    }

    {
        auto interval = AddUnionTypeImpl<YEAR_MONTH, TYPE_DATETIMEV2>::test_get_interval_value("5");
        EXPECT_FALSE(interval.is_neg);
        EXPECT_EQ(0u, interval.year);
        EXPECT_EQ(5u, interval.month);
        EXPECT_EQ(0u, interval.day);
        EXPECT_EQ(0u, interval.hour);
        EXPECT_EQ(0u, interval.minute);
        EXPECT_EQ(0u, interval.second);
        EXPECT_EQ(0u, interval.microsecond);
    }

    EXPECT_THROW((AddUnionTypeImpl<YEAR_MONTH, TYPE_DATETIMEV2>::test_get_interval_value("1-2-3")),
                 Exception);

    {
        auto interval = AddUnionTypeImpl<DAY_HOUR, TYPE_DATETIMEV2>::test_get_interval_value("1 2");
        EXPECT_FALSE(interval.is_neg);
        EXPECT_EQ(1u, interval.day);
        EXPECT_EQ(2u, interval.hour);
        EXPECT_EQ(0u, interval.minute);
        EXPECT_EQ(0u, interval.second);
        EXPECT_EQ(0u, interval.microsecond);
    }

    {
        auto interval =
                AddUnionTypeImpl<DAY_HOUR, TYPE_DATETIMEV2>::test_get_interval_value("1@@2");
        EXPECT_FALSE(interval.is_neg);
        EXPECT_EQ(1u, interval.day);
        EXPECT_EQ(2u, interval.hour);
        EXPECT_EQ(0u, interval.minute);
        EXPECT_EQ(0u, interval.second);
        EXPECT_EQ(0u, interval.microsecond);
    }

    {
        auto interval = AddUnionTypeImpl<DAY_HOUR, TYPE_DATETIMEV2>::test_get_interval_value("12");
        EXPECT_FALSE(interval.is_neg);
        EXPECT_EQ(0u, interval.day);
        EXPECT_EQ(12u, interval.hour);
        EXPECT_EQ(0u, interval.minute);
        EXPECT_EQ(0u, interval.second);
        EXPECT_EQ(0u, interval.microsecond);
    }

    EXPECT_THROW((AddUnionTypeImpl<DAY_HOUR, TYPE_DATETIMEV2>::test_get_interval_value("1 2 3")),
                 Exception);

    {
        auto interval =
                AddUnionTypeImpl<DAY_MINUTE, TYPE_DATETIMEV2>::test_get_interval_value("2 3:04");
        EXPECT_FALSE(interval.is_neg);
        EXPECT_EQ(2u, interval.day);
        EXPECT_EQ(3u, interval.hour);
        EXPECT_EQ(4u, interval.minute);
        EXPECT_EQ(0u, interval.second);
        EXPECT_EQ(0u, interval.microsecond);
    }

    {
        auto interval =
                AddUnionTypeImpl<DAY_MINUTE, TYPE_DATETIMEV2>::test_get_interval_value("1::02**03");
        EXPECT_FALSE(interval.is_neg);
        EXPECT_EQ(1u, interval.day);
        EXPECT_EQ(2u, interval.hour);
        EXPECT_EQ(3u, interval.minute);
        EXPECT_EQ(0u, interval.second);
        EXPECT_EQ(0u, interval.microsecond);
    }

    {
        auto interval =
                AddUnionTypeImpl<DAY_MINUTE, TYPE_DATETIMEV2>::test_get_interval_value("30");
        EXPECT_FALSE(interval.is_neg);
        EXPECT_EQ(0u, interval.day);
        EXPECT_EQ(0u, interval.hour);
        EXPECT_EQ(30u, interval.minute);
        EXPECT_EQ(0u, interval.second);
        EXPECT_EQ(0u, interval.microsecond);
    }

    EXPECT_THROW(
            (AddUnionTypeImpl<DAY_MINUTE, TYPE_DATETIMEV2>::test_get_interval_value("1 2:3:4")),
            Exception);

    {
        auto interval =
                AddUnionTypeImpl<DAY_SECOND, TYPE_DATETIMEV2>::test_get_interval_value("3 4:5:6");
        EXPECT_FALSE(interval.is_neg);
        EXPECT_EQ(3u, interval.day);
        EXPECT_EQ(4u, interval.hour);
        EXPECT_EQ(5u, interval.minute);
        EXPECT_EQ(6u, interval.second);
        EXPECT_EQ(0u, interval.microsecond);
    }

    {
        auto interval = AddUnionTypeImpl<DAY_SECOND, TYPE_DATETIMEV2>::test_get_interval_value(
                "1::02**03::04");
        EXPECT_FALSE(interval.is_neg);
        EXPECT_EQ(1u, interval.day);
        EXPECT_EQ(2u, interval.hour);
        EXPECT_EQ(3u, interval.minute);
        EXPECT_EQ(4u, interval.second);
        EXPECT_EQ(0u, interval.microsecond);
    }

    {
        auto interval =
                AddUnionTypeImpl<DAY_SECOND, TYPE_DATETIMEV2>::test_get_interval_value("2:3:4");
        EXPECT_FALSE(interval.is_neg);
        EXPECT_EQ(0u, interval.day);
        EXPECT_EQ(2u, interval.hour);
        EXPECT_EQ(3u, interval.minute);
        EXPECT_EQ(4u, interval.second);
        EXPECT_EQ(0u, interval.microsecond);
    }

    EXPECT_THROW(
            (AddUnionTypeImpl<DAY_SECOND, TYPE_DATETIMEV2>::test_get_interval_value("1 2:3:4:5")),
            Exception);

    {
        auto interval = AddUnionTypeImpl<DAY_MICROSECOND, TYPE_DATETIMEV2>::test_get_interval_value(
                "4 5:06:07.008009");
        EXPECT_FALSE(interval.is_neg);
        EXPECT_EQ(4u, interval.day);
        EXPECT_EQ(5u, interval.hour);
        EXPECT_EQ(6u, interval.minute);
        EXPECT_EQ(7u, interval.second);
        EXPECT_EQ(8009u, interval.microsecond);
    }

    {
        auto interval = AddUnionTypeImpl<DAY_MICROSECOND, TYPE_DATETIMEV2>::test_get_interval_value(
                "7&8:9!?6.123");
        EXPECT_FALSE(interval.is_neg);
        EXPECT_EQ(7u, interval.day);
        EXPECT_EQ(8u, interval.hour);
        EXPECT_EQ(9u, interval.minute);
        EXPECT_EQ(6u, interval.second);
        EXPECT_EQ(123000u, interval.microsecond);
    }

    {
        auto interval = AddUnionTypeImpl<DAY_MICROSECOND, TYPE_DATETIMEV2>::test_get_interval_value(
                "-7!8@9$10^11");
        EXPECT_TRUE(interval.is_neg);
        EXPECT_EQ(7u, interval.day);
        EXPECT_EQ(8u, interval.hour);
        EXPECT_EQ(9u, interval.minute);
        EXPECT_EQ(10u, interval.second);
        EXPECT_EQ(110000u, interval.microsecond);
    }

    {
        auto interval = AddUnionTypeImpl<DAY_MICROSECOND, TYPE_DATETIMEV2>::test_get_interval_value(
                "1::02**03::04..5");
        EXPECT_FALSE(interval.is_neg);
        EXPECT_EQ(1u, interval.day);
        EXPECT_EQ(2u, interval.hour);
        EXPECT_EQ(3u, interval.minute);
        EXPECT_EQ(4u, interval.second);
        EXPECT_EQ(500000u, interval.microsecond);
    }

    {
        auto interval = AddUnionTypeImpl<DAY_MICROSECOND, TYPE_DATETIMEV2>::test_get_interval_value(
                "1 2:3:4");
        EXPECT_FALSE(interval.is_neg);
        EXPECT_EQ(0u, interval.day);
        EXPECT_EQ(1u, interval.hour);
        EXPECT_EQ(2u, interval.minute);
        EXPECT_EQ(3u, interval.second);
        EXPECT_EQ(400000u, interval.microsecond);
    }

    EXPECT_THROW((AddUnionTypeImpl<DAY_MICROSECOND, TYPE_DATETIMEV2>::test_get_interval_value(
                         "1 2:3:4:5:6")),
                 Exception);

    {
        auto interval =
                AddUnionTypeImpl<HOUR_MINUTE, TYPE_DATETIMEV2>::test_get_interval_value("10:11");
        EXPECT_FALSE(interval.is_neg);
        EXPECT_EQ(0u, interval.day);
        EXPECT_EQ(10u, interval.hour);
        EXPECT_EQ(11u, interval.minute);
        EXPECT_EQ(0u, interval.second);
        EXPECT_EQ(0u, interval.microsecond);
    }

    {
        auto interval =
                AddUnionTypeImpl<HOUR_MINUTE, TYPE_DATETIMEV2>::test_get_interval_value("1::2");
        EXPECT_FALSE(interval.is_neg);
        EXPECT_EQ(0u, interval.day);
        EXPECT_EQ(1u, interval.hour);
        EXPECT_EQ(2u, interval.minute);
        EXPECT_EQ(0u, interval.second);
        EXPECT_EQ(0u, interval.microsecond);
    }

    {
        auto interval =
                AddUnionTypeImpl<HOUR_MINUTE, TYPE_DATETIMEV2>::test_get_interval_value("5");
        EXPECT_FALSE(interval.is_neg);
        EXPECT_EQ(0u, interval.day);
        EXPECT_EQ(0u, interval.hour);
        EXPECT_EQ(5u, interval.minute);
        EXPECT_EQ(0u, interval.second);
        EXPECT_EQ(0u, interval.microsecond);
    }

    EXPECT_THROW((AddUnionTypeImpl<HOUR_MINUTE, TYPE_DATETIMEV2>::test_get_interval_value("1:2:3")),
                 Exception);

    {
        auto interval =
                AddUnionTypeImpl<HOUR_SECOND, TYPE_DATETIMEV2>::test_get_interval_value("9:10:11");
        EXPECT_FALSE(interval.is_neg);
        EXPECT_EQ(0u, interval.day);
        EXPECT_EQ(9u, interval.hour);
        EXPECT_EQ(10u, interval.minute);
        EXPECT_EQ(11u, interval.second);
        EXPECT_EQ(0u, interval.microsecond);
    }

    {
        auto interval =
                AddUnionTypeImpl<HOUR_SECOND, TYPE_DATETIMEV2>::test_get_interval_value("1::2**3");
        EXPECT_FALSE(interval.is_neg);
        EXPECT_EQ(0u, interval.day);
        EXPECT_EQ(1u, interval.hour);
        EXPECT_EQ(2u, interval.minute);
        EXPECT_EQ(3u, interval.second);
        EXPECT_EQ(0u, interval.microsecond);
    }

    {
        auto interval =
                AddUnionTypeImpl<HOUR_SECOND, TYPE_DATETIMEV2>::test_get_interval_value("40");
        EXPECT_FALSE(interval.is_neg);
        EXPECT_EQ(0u, interval.day);
        EXPECT_EQ(0u, interval.hour);
        EXPECT_EQ(0u, interval.minute);
        EXPECT_EQ(40u, interval.second);
        EXPECT_EQ(0u, interval.microsecond);
    }

    EXPECT_THROW(
            (AddUnionTypeImpl<HOUR_SECOND, TYPE_DATETIMEV2>::test_get_interval_value("1:2:3:4")),
            Exception);

    {
        auto interval =
                AddUnionTypeImpl<HOUR_MICROSECOND, TYPE_DATETIMEV2>::test_get_interval_value(
                        "8:09:10.000011");
        EXPECT_FALSE(interval.is_neg);
        EXPECT_EQ(0u, interval.day);
        EXPECT_EQ(8u, interval.hour);
        EXPECT_EQ(9u, interval.minute);
        EXPECT_EQ(10u, interval.second);
        EXPECT_EQ(11u, interval.microsecond);
    }

    {
        auto interval =
                AddUnionTypeImpl<HOUR_MICROSECOND, TYPE_DATETIMEV2>::test_get_interval_value(
                        "1::2**3..4");
        EXPECT_FALSE(interval.is_neg);
        EXPECT_EQ(0u, interval.day);
        EXPECT_EQ(1u, interval.hour);
        EXPECT_EQ(2u, interval.minute);
        EXPECT_EQ(3u, interval.second);
        EXPECT_EQ(400000u, interval.microsecond);
    }

    {
        auto interval =
                AddUnionTypeImpl<HOUR_MICROSECOND, TYPE_DATETIMEV2>::test_get_interval_value("5.6");
        EXPECT_FALSE(interval.is_neg);
        EXPECT_EQ(0u, interval.day);
        EXPECT_EQ(0u, interval.hour);
        EXPECT_EQ(0u, interval.minute);
        EXPECT_EQ(5u, interval.second);
        EXPECT_EQ(600000u, interval.microsecond);
    }

    EXPECT_THROW((AddUnionTypeImpl<HOUR_MICROSECOND, TYPE_DATETIMEV2>::test_get_interval_value(
                         "1:2:3:4:5")),
                 Exception);

    {
        auto interval =
                AddUnionTypeImpl<MINUTE_SECOND, TYPE_DATETIMEV2>::test_get_interval_value("7:08");
        EXPECT_FALSE(interval.is_neg);
        EXPECT_EQ(0u, interval.day);
        EXPECT_EQ(0u, interval.hour);
        EXPECT_EQ(7u, interval.minute);
        EXPECT_EQ(8u, interval.second);
        EXPECT_EQ(0u, interval.microsecond);
    }

    {
        auto interval =
                AddUnionTypeImpl<MINUTE_SECOND, TYPE_DATETIMEV2>::test_get_interval_value("1::2");
        EXPECT_FALSE(interval.is_neg);
        EXPECT_EQ(0u, interval.day);
        EXPECT_EQ(0u, interval.hour);
        EXPECT_EQ(1u, interval.minute);
        EXPECT_EQ(2u, interval.second);
        EXPECT_EQ(0u, interval.microsecond);
    }

    {
        auto interval =
                AddUnionTypeImpl<MINUTE_SECOND, TYPE_DATETIMEV2>::test_get_interval_value("30");
        EXPECT_FALSE(interval.is_neg);
        EXPECT_EQ(0u, interval.day);
        EXPECT_EQ(0u, interval.hour);
        EXPECT_EQ(0u, interval.minute);
        EXPECT_EQ(30u, interval.second);
        EXPECT_EQ(0u, interval.microsecond);
    }

    EXPECT_THROW(
            (AddUnionTypeImpl<MINUTE_SECOND, TYPE_DATETIMEV2>::test_get_interval_value("1:2:3")),
            Exception);

    {
        auto interval =
                AddUnionTypeImpl<MINUTE_MICROSECOND, TYPE_DATETIMEV2>::test_get_interval_value(
                        "6:07.123456");
        EXPECT_FALSE(interval.is_neg);
        EXPECT_EQ(0u, interval.day);
        EXPECT_EQ(0u, interval.hour);
        EXPECT_EQ(6u, interval.minute);
        EXPECT_EQ(7u, interval.second);
        EXPECT_EQ(123456u, interval.microsecond);
    }

    {
        auto interval =
                AddUnionTypeImpl<MINUTE_MICROSECOND, TYPE_DATETIMEV2>::test_get_interval_value(
                        "-10@11.000009");
        EXPECT_TRUE(interval.is_neg);
        EXPECT_EQ(0u, interval.day);
        EXPECT_EQ(0u, interval.hour);
        EXPECT_EQ(10u, interval.minute);
        EXPECT_EQ(11u, interval.second);
        EXPECT_EQ(9u, interval.microsecond);
    }

    {
        auto interval =
                AddUnionTypeImpl<MINUTE_MICROSECOND, TYPE_DATETIMEV2>::test_get_interval_value(
                        "3:4,56");
        EXPECT_FALSE(interval.is_neg);
        EXPECT_EQ(0u, interval.day);
        EXPECT_EQ(0u, interval.hour);
        EXPECT_EQ(3u, interval.minute);
        EXPECT_EQ(4u, interval.second);
        EXPECT_EQ(560000u, interval.microsecond);
    }

    {
        auto interval =
                AddUnionTypeImpl<MINUTE_MICROSECOND, TYPE_DATETIMEV2>::test_get_interval_value(
                        "1::2..3");
        EXPECT_FALSE(interval.is_neg);
        EXPECT_EQ(0u, interval.day);
        EXPECT_EQ(0u, interval.hour);
        EXPECT_EQ(1u, interval.minute);
        EXPECT_EQ(2u, interval.second);
        EXPECT_EQ(300000u, interval.microsecond);
    }

    {
        auto interval =
                AddUnionTypeImpl<MINUTE_MICROSECOND, TYPE_DATETIMEV2>::test_get_interval_value(
                        "9.8");
        EXPECT_FALSE(interval.is_neg);
        EXPECT_EQ(0u, interval.day);
        EXPECT_EQ(0u, interval.hour);
        EXPECT_EQ(0u, interval.minute);
        EXPECT_EQ(9u, interval.second);
        EXPECT_EQ(800000u, interval.microsecond);
    }

    EXPECT_THROW((AddUnionTypeImpl<MINUTE_MICROSECOND, TYPE_DATETIMEV2>::test_get_interval_value(
                         "1:2:3:4")),
                 Exception);

    {
        auto interval =
                AddUnionTypeImpl<SECOND_MICROSECOND, TYPE_DATETIMEV2>::test_get_interval_value(
                        "1,2");
        EXPECT_FALSE(interval.is_neg);
        EXPECT_EQ(0u, interval.day);
        EXPECT_EQ(0u, interval.hour);
        EXPECT_EQ(0u, interval.minute);
        EXPECT_EQ(1u, interval.second);
        EXPECT_EQ(200000u, interval.microsecond);
    }

    {
        auto interval =
                AddUnionTypeImpl<SECOND_MICROSECOND, TYPE_DATETIMEV2>::test_get_interval_value(
                        "1..2");
        EXPECT_FALSE(interval.is_neg);
        EXPECT_EQ(0u, interval.day);
        EXPECT_EQ(0u, interval.hour);
        EXPECT_EQ(0u, interval.minute);
        EXPECT_EQ(1u, interval.second);
        EXPECT_EQ(200000u, interval.microsecond);
    }

    {
        auto interval =
                AddUnionTypeImpl<SECOND_MICROSECOND, TYPE_DATETIMEV2>::test_get_interval_value("7");
        EXPECT_FALSE(interval.is_neg);
        EXPECT_EQ(0u, interval.day);
        EXPECT_EQ(0u, interval.hour);
        EXPECT_EQ(0u, interval.minute);
        EXPECT_EQ(0u, interval.second);
        EXPECT_EQ(700000u, interval.microsecond);
    }

    EXPECT_THROW((AddUnionTypeImpl<SECOND_MICROSECOND, TYPE_DATETIMEV2>::test_get_interval_value(
                         "1.2.3")),
                 Exception);

    {
        auto interval =
                AddUnionTypeImpl<SECOND_MICROSECOND, TYPE_DATETIMEV2>::test_get_interval_value(
                        "-5.654321");
        EXPECT_TRUE(interval.is_neg);
        EXPECT_EQ(0u, interval.day);
        EXPECT_EQ(0u, interval.hour);
        EXPECT_EQ(0u, interval.minute);
        EXPECT_EQ(5u, interval.second);
        EXPECT_EQ(654321u, interval.microsecond);
    }

    EXPECT_THROW((AddUnionTypeImpl<DAY_SECOND, TYPE_DATETIMEV2>::test_get_interval_value("abc")),
                 Exception);
}

TEST(VTimestampFunctionsTest, add_union_functions_cover_all) {
    const std::string base = "2020-01-02 03:04:05.123456";

    {
        std::string func_name = "year_month_add";
        InputTypeSet input_types = {{PrimitiveType::TYPE_DATETIMEV2, 6},
                                    Consted {PrimitiveType::TYPE_STRING}};
        DataSet data_set = {
                {{base, std::string("1-2")}, std::string("2021-03-02 03:04:05.123456")},
        };
        static_cast<void>(
                check_function<DataTypeDateTimeV2, true>(func_name, input_types, data_set, 6));

        DataSet negative_set = {
                {{base, std::string("-0-1")}, std::string("2019-12-02 03:04:05.123456")},
        };
        static_cast<void>(
                check_function<DataTypeDateTimeV2, true>(func_name, input_types, negative_set, 6));
    }

    {
        std::string func_name = "day_hour_add";
        InputTypeSet input_types = {{PrimitiveType::TYPE_DATETIMEV2, 6},
                                    Consted {PrimitiveType::TYPE_STRING}};
        DataSet data_set = {
                {{base, std::string("1 2")}, std::string("2020-01-03 05:04:05.123456")},
        };
        static_cast<void>(
                check_function<DataTypeDateTimeV2, true>(func_name, input_types, data_set, 6));

        DataSet negative_set = {
                {{base, std::string("-1 1")}, std::string("2020-01-01 02:04:05.123456")},
        };
        static_cast<void>(
                check_function<DataTypeDateTimeV2, true>(func_name, input_types, negative_set, 6));
    }

    {
        std::string func_name = "day_minute_add";
        InputTypeSet input_types = {{PrimitiveType::TYPE_DATETIMEV2, 6},
                                    Consted {PrimitiveType::TYPE_STRING}};
        DataSet data_set = {
                {{base, std::string("2 3:04")}, std::string("2020-01-04 06:08:05.123456")},
        };
        static_cast<void>(
                check_function<DataTypeDateTimeV2, true>(func_name, input_types, data_set, 6));

        DataSet negative_set = {
                {{base, std::string("-1 0:05")}, std::string("2020-01-01 02:59:05.123456")},
        };
        static_cast<void>(
                check_function<DataTypeDateTimeV2, true>(func_name, input_types, negative_set, 6));
    }

    {
        std::string func_name = "day_second_add";
        InputTypeSet input_types = {{PrimitiveType::TYPE_DATETIMEV2, 6},
                                    Consted {PrimitiveType::TYPE_STRING}};
        DataSet data_set = {
                {{base, std::string("0 0:0:2")}, std::string("2020-01-02 03:04:07.123456")},
        };
        static_cast<void>(
                check_function<DataTypeDateTimeV2, true>(func_name, input_types, data_set, 6));

        DataSet negative_set = {
                {{base, std::string("-1 0:0:5")}, std::string("2020-01-01 03:04:00.123456")},
        };
        static_cast<void>(
                check_function<DataTypeDateTimeV2, true>(func_name, input_types, negative_set, 6));
    }

    {
        std::string func_name = "day_microsecond_add";
        InputTypeSet input_types = {{PrimitiveType::TYPE_DATETIMEV2, 6},
                                    Consted {PrimitiveType::TYPE_STRING}};
        DataSet data_set = {
                {{base, std::string("0 0:0:0.100000")}, std::string("2020-01-02 03:04:05.223456")},
        };
        static_cast<void>(
                check_function<DataTypeDateTimeV2, true>(func_name, input_types, data_set, 6));

        DataSet negative_set = {
                {{base, std::string("-0 0:0:0.000001")}, std::string("2020-01-02 03:04:05.123455")},
        };
        static_cast<void>(
                check_function<DataTypeDateTimeV2, true>(func_name, input_types, negative_set, 6));
    }

    {
        std::string func_name = "hour_minute_add";
        InputTypeSet input_types = {{PrimitiveType::TYPE_DATETIMEV2, 6},
                                    Consted {PrimitiveType::TYPE_STRING}};
        DataSet data_set = {
                {{base, std::string("1:30")}, std::string("2020-01-02 04:34:05.123456")},
        };
        static_cast<void>(
                check_function<DataTypeDateTimeV2, true>(func_name, input_types, data_set, 6));

        DataSet negative_set = {
                {{base, std::string("-0:05")}, std::string("2020-01-02 02:59:05.123456")},
        };
        static_cast<void>(
                check_function<DataTypeDateTimeV2, true>(func_name, input_types, negative_set, 6));
    }

    {
        std::string func_name = "hour_second_add";
        InputTypeSet input_types = {{PrimitiveType::TYPE_DATETIMEV2, 6},
                                    Consted {PrimitiveType::TYPE_STRING}};
        DataSet data_set = {
                {{base, std::string("2:0:3")}, std::string("2020-01-02 05:04:08.123456")},
        };
        static_cast<void>(
                check_function<DataTypeDateTimeV2, true>(func_name, input_types, data_set, 6));

        DataSet negative_set = {
                {{base, std::string("-1:00:05")}, std::string("2020-01-02 02:04:00.123456")},
        };
        static_cast<void>(
                check_function<DataTypeDateTimeV2, true>(func_name, input_types, negative_set, 6));
    }

    {
        std::string func_name = "hour_microsecond_add";
        InputTypeSet input_types = {{PrimitiveType::TYPE_DATETIMEV2, 6},
                                    Consted {PrimitiveType::TYPE_STRING}};
        DataSet data_set = {
                {{base, std::string("0:1:2.003004")}, std::string("2020-01-02 03:05:07.126460")},
        };
        static_cast<void>(
                check_function<DataTypeDateTimeV2, true>(func_name, input_types, data_set, 6));

        DataSet negative_set = {
                {{base, std::string("-0:00:00.000001")}, std::string("2020-01-02 03:04:05.123455")},
        };
        static_cast<void>(
                check_function<DataTypeDateTimeV2, true>(func_name, input_types, negative_set, 6));
    }

    {
        std::string func_name = "minute_second_add";
        InputTypeSet input_types = {{PrimitiveType::TYPE_DATETIMEV2, 6},
                                    Consted {PrimitiveType::TYPE_STRING}};
        DataSet data_set = {
                {{base, std::string("5:6")}, std::string("2020-01-02 03:09:11.123456")},
        };
        static_cast<void>(
                check_function<DataTypeDateTimeV2, true>(func_name, input_types, data_set, 6));

        DataSet negative_set = {
                {{base, std::string("-0:05")}, std::string("2020-01-02 03:04:00.123456")},
        };
        static_cast<void>(
                check_function<DataTypeDateTimeV2, true>(func_name, input_types, negative_set, 6));
    }

    {
        std::string func_name = "minute_microsecond_add";
        InputTypeSet input_types = {{PrimitiveType::TYPE_DATETIMEV2, 6},
                                    Consted {PrimitiveType::TYPE_STRING}};
        DataSet data_set = {
                {{base, std::string("1:2.003004")}, std::string("2020-01-02 03:05:07.126460")},
        };
        static_cast<void>(
                check_function<DataTypeDateTimeV2, true>(func_name, input_types, data_set, 6));

        DataSet negative_set = {
                {{base, std::string("-1:00.000001")}, std::string("2020-01-02 03:03:05.123455")},
        };
        static_cast<void>(
                check_function<DataTypeDateTimeV2, true>(func_name, input_types, negative_set, 6));
    }

    {
        std::string func_name = "second_microsecond_add";
        InputTypeSet input_types = {{PrimitiveType::TYPE_DATETIMEV2, 6},
                                    Consted {PrimitiveType::TYPE_STRING}};
        DataSet data_set = {
                {{base, std::string("3.004005")}, std::string("2020-01-02 03:04:08.127461")},
        };
        static_cast<void>(
                check_function<DataTypeDateTimeV2, true>(func_name, input_types, data_set, 6));

        DataSet negative_set = {
                {{base, std::string("-1.000001")}, std::string("2020-01-02 03:04:04.123455")},
        };
        static_cast<void>(
                check_function<DataTypeDateTimeV2, true>(func_name, input_types, negative_set, 6));
    }
}

} // namespace doris
