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

#include "core/value/vdatetime_value.h"

#include <gtest/gtest-message.h>
#include <gtest/gtest-test-part.h>

#include <string>
#include <string_view>

#include "common/exception.h"
#include "core/data_type_serde/datelike_serde_common.hpp"
#include "core/types.h"
#include "exprs/function/cast/cast_to_date_or_datetime_impl.hpp"
#include "exprs/function/cast/cast_to_datetimev2_impl.hpp"
#include "gtest/gtest_pred_impl.h"
#include "testutil/test_config.h"
#include "util/timezone_utils.h"

namespace doris {

TEST(VDateTimeValueTest, LegacyDefaultsHaveValidTimeTypes) {
    EXPECT_EQ(VecDateTimeValue::FIRST_DAY.type(), TIME_DATETIME);
    EXPECT_EQ(VecDateTimeValue::DATE_DEFAULT_VALUE.type(), TIME_DATE);
    EXPECT_EQ(VecDateTimeValue::DATETIME_DEFAULT_VALUE.type(), TIME_DATETIME);

    char buffer[64];
    VecDateTimeValue::FIRST_DAY.to_string(buffer);
    EXPECT_STREQ(buffer, "0001-01-01 00:00:00");
    VecDateTimeValue::DATE_DEFAULT_VALUE.to_string(buffer);
    EXPECT_STREQ(buffer, "1970-01-01");
    VecDateTimeValue::DATETIME_DEFAULT_VALUE.to_string(buffer);
    EXPECT_STREQ(buffer, "1970-01-01 00:00:00");
}

TEST(VDateTimeValueTest, DstGapUnixTimestampPreservesPosition) {
    cctz::time_zone zone;
    ASSERT_TRUE(cctz::load_time_zone("America/New_York", &zone));
    DateV2Value<DateTimeV2ValueType> local;
    local.unchecked_set_time(2024, 3, 10, 2, 30, 0, 123456);
    int64_t seconds;
    local.unix_timestamp(&seconds, zone);
    EXPECT_EQ(seconds, 1710055800);
    std::pair<int64_t, int64_t> timestamp;
    local.unix_timestamp(&timestamp, zone);
    EXPECT_EQ(timestamp.first, seconds);
    EXPECT_EQ(timestamp.second, 123456);

    VecDateTimeValue legacy;
    ASSERT_TRUE(legacy.from_date_int64(20240310023000));
    legacy.unix_timestamp(&seconds, zone);
    EXPECT_EQ(seconds, 1710055800);
}

TEST(VDateTimeValueTest, NamedZoneGapParsersPreservePosition) {
    TimezoneUtils::load_timezones_to_cache();
    const auto utc = cctz::utc_time_zone();
    const StringRef input("2024-03-10 02:30:00.123456 America/New_York");
    DateV2Value<DateTimeV2ValueType> expected;
    expected.unchecked_set_time(2024, 3, 10, 7, 30, 0, 123456);
    DateV2Value<DateTimeV2ValueType> parsed;
    CastParameters params;
    params.is_strict = true;
    ASSERT_TRUE(CastToDatetimeV2::from_string_strict_mode<DatelikeParseMode::STRICT>(
            input, parsed, &utc, 6, params));
    EXPECT_EQ(parsed, expected);
    params.is_strict = false;
    ASSERT_TRUE(
            CastToDatetimeV2::from_string_non_strict_mode_internal<DataTimeCastEnumType::DATE_TIME>(
                    input, parsed, &utc, 6, params));
    EXPECT_EQ(parsed, expected);

    VecDateTimeValue legacy;
    params.is_strict = true;
    ASSERT_TRUE((CastToDateOrDatetime::from_string_strict_mode<DatelikeParseMode::STRICT,
                                                               DatelikeTargetType::DATE_TIME>(
            input, legacy, &utc, params)));
    EXPECT_EQ(legacy.to_datetime_int64(), 20240310073000);
    params.is_strict = false;
    ASSERT_TRUE(
            CastToDateOrDatetime::from_string_non_strict_mode_impl<DatelikeTargetType::DATE_TIME>(
                    input, legacy, &utc, params));
    EXPECT_EQ(legacy.to_datetime_int64(), 20240310073000);
}

TEST(VDateTimeValueTest, date_v2_to_uint32_test) {
    uint16_t year = 2022;
    uint8_t month = 5;
    uint8_t day = 24;

    DateV2Value<DateV2ValueType> date_v2;
    date_v2.unchecked_set_time(year, month, day, 0, 0, 0, 0);

    EXPECT_TRUE(date_v2.year() == year);
    EXPECT_TRUE(date_v2.month() == month);
    EXPECT_TRUE(date_v2.day() == day);
    EXPECT_TRUE(date_v2.to_date_int_val() == ((year << 9) | (month << 5) | day));
    EXPECT_TRUE(date_v2.hour() == 0);
    EXPECT_TRUE(date_v2.minute() == 0);
    EXPECT_TRUE(date_v2.second() == 0);
}

TEST(VDateTimeValueTest, datetime_v2_to_uint64_test) {
    uint16_t year = 2022;
    uint8_t month = 5;
    uint8_t day = 24;
    uint8_t hour = 23;
    uint8_t minute = 0;
    uint8_t second = 0;
    uint32_t microsecond = 999999;

    DateV2Value<DateTimeV2ValueType> datetime_v2;
    datetime_v2.unchecked_set_time(year, month, day, hour, minute, second, microsecond);

    EXPECT_TRUE(datetime_v2.year() == year);
    EXPECT_TRUE(datetime_v2.month() == month);
    EXPECT_TRUE(datetime_v2.day() == day);
    EXPECT_TRUE(datetime_v2.to_date_int_val() ==
                (((uint64_t)year << 46) | ((uint64_t)month << 42) | ((uint64_t)day << 37) |
                 ((uint64_t)hour << 32) | ((uint64_t)minute << 26) | ((uint64_t)second << 20) |
                 (uint64_t)microsecond));
    EXPECT_TRUE(datetime_v2.hour() == hour);
    EXPECT_TRUE(datetime_v2.minute() == minute);
    EXPECT_TRUE(datetime_v2.second() == second);
    EXPECT_TRUE(datetime_v2.microsecond() == microsecond);
}

TEST(VDateTimeValueTest, date_v2_from_uint32_test) {
    {
        uint16_t year = 2022;
        uint8_t month = 5;
        uint8_t day = 24;

        DateV2Value<DateV2ValueType> date_v2;
        date_v2.unchecked_set_time(year, month, day, 0, 0, 0, 0);

        EXPECT_TRUE(date_v2.year() == year);
        EXPECT_TRUE(date_v2.month() == month);
        EXPECT_TRUE(date_v2.day() == day);
        EXPECT_TRUE(date_v2.to_date_int_val() == ((year << 9) | (month << 5) | day));
        EXPECT_TRUE(date_v2.hour() == 0);
        EXPECT_TRUE(date_v2.minute() == 0);
        EXPECT_TRUE(date_v2.second() == 0);
    }
    {
        uint16_t year = 2022;
        uint8_t month = 5;
        uint8_t day = 24;

        uint32_t ui32 = (uint32_t)((year << 9) | (month << 5) | day);
        auto date_v2 = (DateV2Value<DateV2ValueType>&)ui32;

        EXPECT_TRUE(date_v2.year() == year);
        EXPECT_TRUE(date_v2.month() == month);
        EXPECT_TRUE(date_v2.day() == day);
        EXPECT_TRUE(date_v2.to_date_int_val() == ((year << 9) | (month << 5) | day));
        EXPECT_TRUE(date_v2.hour() == 0);
        EXPECT_TRUE(date_v2.minute() == 0);
        EXPECT_TRUE(date_v2.second() == 0);
    }
}

TEST(VDateTimeValueTest, datetime_v2_from_uint64_test) {
    {
        uint16_t year = 2022;
        uint8_t month = 5;
        uint8_t day = 24;
        uint8_t hour = 23;
        uint8_t minute = 0;
        uint8_t second = 0;
        uint32_t microsecond = 999999;

        DateV2Value<DateTimeV2ValueType> datetime_v2;
        datetime_v2.unchecked_set_time(year, month, day, hour, minute, second, microsecond);

        EXPECT_TRUE(datetime_v2.year() == year);
        EXPECT_TRUE(datetime_v2.month() == month);
        EXPECT_TRUE(datetime_v2.day() == day);
        EXPECT_TRUE(datetime_v2.to_date_int_val() ==
                    (uint64_t)(((uint64_t)year << 46) | ((uint64_t)month << 42) |
                               ((uint64_t)day << 37) | ((uint64_t)hour << 32) |
                               ((uint64_t)minute << 26) | ((uint64_t)second << 20) |
                               (uint64_t)microsecond));
        EXPECT_TRUE(datetime_v2.hour() == hour);
        EXPECT_TRUE(datetime_v2.minute() == minute);
        EXPECT_TRUE(datetime_v2.second() == second);
        EXPECT_TRUE(datetime_v2.microsecond() == microsecond);
    }
    {
        uint16_t year = 2022;
        uint8_t month = 5;
        uint8_t day = 24;
        uint8_t hour = 12;
        uint8_t minute = 0;
        uint8_t second = 0;
        uint32_t microsecond = 123000;

        DateV2Value<DateTimeV2ValueType> datetime_v2;
        auto ui64 = (uint64_t)(((uint64_t)year << 46) | ((uint64_t)month << 42) |
                               ((uint64_t)day << 37) | ((uint64_t)hour << 32) |
                               ((uint64_t)minute << 26) | ((uint64_t)second << 20) |
                               (uint64_t)microsecond);
        datetime_v2 = (DateV2Value<DateTimeV2ValueType>&)ui64;

        EXPECT_TRUE(datetime_v2.year() == year);
        EXPECT_TRUE(datetime_v2.month() == month);
        EXPECT_TRUE(datetime_v2.day() == day);
        EXPECT_TRUE(datetime_v2.to_date_int_val() ==
                    (uint64_t)(((uint64_t)year << 46) | ((uint64_t)month << 42) |
                               ((uint64_t)day << 37) | ((uint64_t)hour << 32) |
                               ((uint64_t)minute << 26) | ((uint64_t)second << 20) |
                               (uint64_t)microsecond));
        EXPECT_TRUE(datetime_v2.hour() == hour);
        EXPECT_TRUE(datetime_v2.minute() == minute);
        EXPECT_TRUE(datetime_v2.second() == second);
        EXPECT_TRUE(datetime_v2.microsecond() == microsecond);
    }
}

TEST(VDateTimeValueTest, datelike_fast_parse_ascii_helpers) {
    EXPECT_TRUE(is_fixed_two_digit_ascii("00"));
    EXPECT_TRUE(is_fixed_two_digit_ascii("42"));
    EXPECT_FALSE(is_fixed_two_digit_ascii("4x"));
    EXPECT_FALSE(is_fixed_two_digit_ascii("x2"));

    EXPECT_TRUE(is_fixed_four_digit_ascii("2024"));
    EXPECT_TRUE(is_fixed_four_digit_ascii("0000"));
    EXPECT_FALSE(is_fixed_four_digit_ascii("202x"));
    EXPECT_FALSE(is_fixed_four_digit_ascii("20x4"));

    EXPECT_EQ(parse_fixed_two_digit_ascii("00"), 0);
    EXPECT_EQ(parse_fixed_two_digit_ascii("59"), 59);
    EXPECT_EQ(parse_fixed_four_digit_ascii("0000"), 0);
    EXPECT_EQ(parse_fixed_four_digit_ascii("2024"), 2024);
}

TEST(VDateTimeValueTest, datelike_fast_parse_supported_types) {
    EXPECT_TRUE(can_fast_parse_fixed_canonical_time<VecDateTimeValue>);
    EXPECT_TRUE(can_fast_parse_fixed_canonical_time<DateV2Value<DateTimeV2ValueType>>);
    EXPECT_TRUE(can_fast_parse_fixed_canonical_time<DateV2Value<DateV2ValueType>>);
    EXPECT_FALSE(can_fast_parse_fixed_canonical_time<int>);
}

TEST(VDateTimeValueTest, datetime_v2_try_parse_fixed_canonical_datelike_prefix) {
    {
        DateV2Value<DateTimeV2ValueType> dt;
        EXPECT_EQ(try_parse_fixed_canonical_datelike_prefix("2024-01-02", 10, dt),
                  DatelikeFastParseResult::DATE_ONLY);
        EXPECT_EQ(dt.to_string(), "2024-01-02 00:00:00");
        EXPECT_EQ(dt.microsecond(), 0);
    }

    {
        DateV2Value<DateTimeV2ValueType> dt;
        EXPECT_EQ(try_parse_fixed_canonical_datelike_prefix("2024-01-02 03:04:05", 19, dt),
                  DatelikeFastParseResult::DATE_TIME);
        EXPECT_EQ(dt.to_string(), "2024-01-02 03:04:05");
        EXPECT_EQ(dt.microsecond(), 0);
    }

    {
        DateV2Value<DateTimeV2ValueType> dt;
        EXPECT_EQ(try_parse_fixed_canonical_datelike_prefix("2024-01-02T03:04:05", 19, dt),
                  DatelikeFastParseResult::DATE_TIME);
        EXPECT_EQ(dt.to_string(), "2024-01-02 03:04:05");
    }

    {
        DateV2Value<DateTimeV2ValueType> dt;
        EXPECT_EQ(try_parse_fixed_canonical_datelike_prefix("2024-01-02 03:04:05.123456", 26, dt),
                  DatelikeFastParseResult::DATE_TIME);
        EXPECT_EQ(dt.to_string(6), "2024-01-02 03:04:05.000000");
    }
}

TEST(VDateTimeValueTest, date_v2_try_parse_fixed_canonical_datelike_prefix) {
    {
        DateV2Value<DateV2ValueType> dt;
        EXPECT_EQ(try_parse_fixed_canonical_datelike_prefix("2024-01-02", 10, dt),
                  DatelikeFastParseResult::DATE_ONLY);
        EXPECT_EQ(dt.to_string(), "2024-01-02");
    }

    {
        DateV2Value<DateV2ValueType> dt;
        EXPECT_EQ(try_parse_fixed_canonical_datelike_prefix("2024-01-02 03:04:05", 19, dt),
                  DatelikeFastParseResult::DATE_TIME);
        EXPECT_EQ(dt.to_string(), "2024-01-02");
        EXPECT_EQ(dt.hour(), 0);
        EXPECT_EQ(dt.minute(), 0);
        EXPECT_EQ(dt.second(), 0);
    }

    {
        DateV2Value<DateV2ValueType> dt;
        EXPECT_EQ(try_parse_fixed_canonical_datelike_prefix("2024-01-02 03:04:05 +08:00", 26, dt),
                  DatelikeFastParseResult::DATE_TIME);
        EXPECT_EQ(dt.to_string(), "2024-01-02");
    }
}

TEST(VDateTimeValueTest, datetime_try_parse_fixed_canonical_datelike_prefix) {
    {
        VecDateTimeValue dt;
        dt.set_type(TIME_DATETIME);
        EXPECT_EQ(try_parse_fixed_canonical_datelike_prefix("2024-01-02", 10, dt),
                  DatelikeFastParseResult::DATE_ONLY);
        char buf[64];
        dt.to_string(buf);
        EXPECT_EQ(std::string(buf), "2024-01-02 00:00:00");
    }

    {
        VecDateTimeValue dt;
        dt.set_type(TIME_DATETIME);
        EXPECT_EQ(try_parse_fixed_canonical_datelike_prefix("2024-01-02 03:04:05", 19, dt),
                  DatelikeFastParseResult::DATE_TIME);
        char buf[64];
        dt.to_string(buf);
        EXPECT_EQ(std::string(buf), "2024-01-02 03:04:05");
    }

    {
        VecDateTimeValue dt;
        dt.set_type(TIME_DATE);
        EXPECT_EQ(try_parse_fixed_canonical_datelike_prefix("2024-01-02 03:04:05", 19, dt),
                  DatelikeFastParseResult::DATE_TIME);
        char buf[64];
        dt.to_string(buf);
        EXPECT_EQ(std::string(buf), "2024-01-02");
        EXPECT_EQ(dt.hour(), 3);
        EXPECT_EQ(dt.minute(), 4);
        EXPECT_EQ(dt.second(), 5);
    }
}

TEST(VDateTimeValueTest, datelike_try_parse_fixed_canonical_datelike_prefix_failures) {
    {
        DateV2Value<DateTimeV2ValueType> dt;
        EXPECT_EQ(try_parse_fixed_canonical_datelike_prefix("2024-1-02", 9, dt),
                  DatelikeFastParseResult::FAIL);
    }

    {
        DateV2Value<DateTimeV2ValueType> dt;
        EXPECT_EQ(try_parse_fixed_canonical_datelike_prefix("2024/01/02", 10, dt),
                  DatelikeFastParseResult::FAIL);
    }

    {
        DateV2Value<DateTimeV2ValueType> dt;
        EXPECT_EQ(try_parse_fixed_canonical_datelike_prefix("2024-0x-02", 10, dt),
                  DatelikeFastParseResult::FAIL);
    }

    {
        DateV2Value<DateTimeV2ValueType> dt;
        EXPECT_EQ(try_parse_fixed_canonical_datelike_prefix("2024-13-02", 10, dt),
                  DatelikeFastParseResult::FAIL);
    }

    {
        DateV2Value<DateTimeV2ValueType> dt;
        EXPECT_EQ(try_parse_fixed_canonical_datelike_prefix("2024-01-02 25:04:05", 19, dt),
                  DatelikeFastParseResult::FAIL);
    }

    {
        DateV2Value<DateTimeV2ValueType> dt;
        EXPECT_EQ(try_parse_fixed_canonical_datelike_prefix("2024-01-02 03:04", 16, dt),
                  DatelikeFastParseResult::DATE_ONLY);
        EXPECT_EQ(dt.to_string(), "2024-01-02 00:00:00");
    }

    {
        DateV2Value<DateTimeV2ValueType> dt;
        EXPECT_EQ(try_parse_fixed_canonical_datelike_prefix("2024-01-02 3:04:05", 18, dt),
                  DatelikeFastParseResult::DATE_ONLY);
        EXPECT_EQ(dt.to_string(), "2024-01-02 00:00:00");
    }
}

DORIS_TEST_CONFIG(VDateTimeValueTest,
                  datelike_try_parse_fixed_canonical_datelike_prefix_zero_date) {
    config::allow_zero_date = true;
}

TEST(VDateTimeValueTest, datelike_try_parse_fixed_canonical_datelike_prefix_zero_date) {
    {
        DateV2Value<DateV2ValueType> dt;
        EXPECT_EQ(try_parse_fixed_canonical_datelike_prefix("0000-00-00", 10, dt),
                  DatelikeFastParseResult::DATE_ONLY);
        EXPECT_EQ(dt.to_string(), "0000-01-01");
    }
    {
        DateV2Value<DateTimeV2ValueType> dt;
        EXPECT_EQ(try_parse_fixed_canonical_datelike_prefix("0000-00-00 11:22:33", 19, dt),
                  DatelikeFastParseResult::DATE_TIME);
        EXPECT_EQ(dt.to_string(), "0000-01-01 11:22:33");
    }

    test::set_config(config::allow_zero_date, false);
    {
        DateV2Value<DateV2ValueType> dt;
        EXPECT_EQ(try_parse_fixed_canonical_datelike_prefix("0000-00-00", 10, dt),
                  DatelikeFastParseResult::FAIL);
    }
}

TEST(VDateTimeValueTest, date_v2_from_date_format_str_test) {
    uint16_t year = 2022;
    uint8_t month = 5;
    uint8_t day = 24;

    {
        DateV2Value<DateV2ValueType> date_v2;
        std::string origin_date = "2022-05-24";
        std::string date_format = "%Y-%m-%d";
        EXPECT_TRUE(date_v2.from_date_format_str(date_format.data(), date_format.size(),
                                                 origin_date.data(), origin_date.size()));

        EXPECT_TRUE(date_v2.year() == year);
        EXPECT_TRUE(date_v2.month() == month);
        EXPECT_TRUE(date_v2.day() == day);
        EXPECT_TRUE(date_v2.to_date_int_val() == ((year << 9) | (month << 5) | day));
        EXPECT_TRUE(date_v2.hour() == 0);
        EXPECT_TRUE(date_v2.minute() == 0);
        EXPECT_TRUE(date_v2.second() == 0);
    }

    {
        DateV2Value<DateV2ValueType> date_v2;
        std::string origin_date = "2022-05-24 10:10:00";
        std::string date_format = "%Y-%m-%d";
        EXPECT_TRUE(date_v2.from_date_format_str(date_format.data(), date_format.size(),
                                                 origin_date.data(), origin_date.size()));

        EXPECT_TRUE(date_v2.year() == year);
        EXPECT_TRUE(date_v2.month() == month);
        EXPECT_TRUE(date_v2.day() == day);
        EXPECT_TRUE(date_v2.to_date_int_val() == ((year << 9) | (month << 5) | day));
        EXPECT_TRUE(date_v2.hour() == 0);
        EXPECT_TRUE(date_v2.minute() == 0);
        EXPECT_TRUE(date_v2.second() == 0);
    }
}

TEST(VDateTimeValueTest, ParseOrdinalDateIgnoresPreviousTime) {
    // Outside the lookup table, day number conversion validates the time in the destination.
    DateV2Value<DateTimeV2ValueType> value(UINT64_MAX);
    const std::string format = "%Y-%j %H:%i:%s";
    const std::string input = "2100-060 12:34:56";
    ASSERT_TRUE(
            value.from_date_format_str(format.data(), format.size(), input.data(), input.size()));
    EXPECT_EQ("2100-03-01 12:34:56.000000", value.to_string(6));
}

TEST(VDateTimeValueTest, ParseOrdinalDateWithCompositeTimeAndFraction) {
    DateV2Value<DateTimeV2ValueType> value;
    const std::string format = "%Y-%j %T.%f";
    const std::string input = "2024-060 12:34:56.123456";
    ASSERT_TRUE(
            value.from_date_format_str(format.data(), format.size(), input.data(), input.size()));
    EXPECT_EQ("2024-02-29 12:34:56.123456", value.to_string(6));
}

TEST(VDateTimeValueTest, ParseComputedDateWithOverlappingFields) {
    DateV2Value<DateTimeV2ValueType> value(UINT64_MAX);
    auto parse = [&](std::string_view format, std::string_view input) {
        return value.from_date_format_str(format.data(), format.size(), input.data(), input.size());
    };
    // The last composite time wins over individual fields, and %f belongs to the outer format.
    ASSERT_TRUE(parse("%Y-%j %T %r.%f %H", "2100-060 01:02:03 12:34:56 AM.012345 17"));
    EXPECT_EQ("2100-03-01 00:34:56.012345", value.to_string(6));
    ASSERT_TRUE(parse("%Y-%j %x-%v-%w", "2024-060 2024-01-1"));
    EXPECT_EQ("2024-01-01 00:00:00.000000", value.to_string(6));
    // The valid week date must not hide an out-of-range ordinal date.
    EXPECT_FALSE(parse("%Y-%j %x-%v-%w", "9999-366 2024-01-1"));
    EXPECT_FALSE(parse("%x-%v-%w %H:%i:%s", "2024-01-1 24:00:00"));
}

TEST(VDateTimeValueTest, datetime_v2_from_date_format_str_test) {
    uint16_t year = 2022;
    uint8_t month = 5;
    uint8_t day = 24;

    {
        DateV2Value<DateTimeV2ValueType> datetime_v2;
        std::string origin_date = "2022-05-24 00:00:00";
        std::string date_format = "%Y-%m-%d %H:%i:%s";
        EXPECT_TRUE(datetime_v2.from_date_format_str(date_format.data(), date_format.size(),
                                                     origin_date.data(), origin_date.size()));

        EXPECT_TRUE(datetime_v2.year() == year);
        EXPECT_TRUE(datetime_v2.month() == month);
        EXPECT_TRUE(datetime_v2.day() == day);
        EXPECT_TRUE(datetime_v2.hour() == 0);
        EXPECT_TRUE(datetime_v2.minute() == 0);
        EXPECT_TRUE(datetime_v2.second() == 0);
        EXPECT_TRUE(datetime_v2.microsecond() == 0);
    }

    {
        DateV2Value<DateTimeV2ValueType> datetime_v2;
        std::string origin_date = "2022-05-24 00:00:00";
        std::string date_format = "%Y-%m-%d %H:%i:%s.%f";
        EXPECT_TRUE(datetime_v2.from_date_format_str(date_format.data(), date_format.size(),
                                                     origin_date.data(), origin_date.size()));

        EXPECT_TRUE(datetime_v2.year() == year);
        EXPECT_TRUE(datetime_v2.month() == month);
        EXPECT_TRUE(datetime_v2.day() == day);
        EXPECT_TRUE(datetime_v2.hour() == 0);
        EXPECT_TRUE(datetime_v2.minute() == 0);
        EXPECT_TRUE(datetime_v2.second() == 0);
        EXPECT_TRUE(datetime_v2.microsecond() == 0);
    }

    {
        DateV2Value<DateTimeV2ValueType> datetime_v2;
        std::string origin_date = "2022-05-24 00:00:00.123";
        std::string date_format = "%Y-%m-%d %H:%i:%s.%f";
        EXPECT_TRUE(datetime_v2.from_date_format_str(date_format.data(), date_format.size(),
                                                     origin_date.data(), origin_date.size()));

        EXPECT_TRUE(datetime_v2.year() == year);
        EXPECT_TRUE(datetime_v2.month() == month);
        EXPECT_TRUE(datetime_v2.day() == day);
        EXPECT_TRUE(datetime_v2.hour() == 0);
        EXPECT_TRUE(datetime_v2.minute() == 0);
        EXPECT_TRUE(datetime_v2.second() == 0);
        EXPECT_TRUE(datetime_v2.microsecond() == 123000);
    }

    {
        DateV2Value<DateTimeV2ValueType> datetime_v2;
        std::string origin_date = "2022-05-24 00:00:00.123456";
        std::string date_format = "%Y-%m-%d %H:%i:%s.%f";
        EXPECT_TRUE(datetime_v2.from_date_format_str(date_format.data(), date_format.size(),
                                                     origin_date.data(), origin_date.size()));

        EXPECT_TRUE(datetime_v2.year() == year);
        EXPECT_TRUE(datetime_v2.month() == month);
        EXPECT_TRUE(datetime_v2.day() == day);
        EXPECT_TRUE(datetime_v2.hour() == 0);
        EXPECT_TRUE(datetime_v2.minute() == 0);
        EXPECT_TRUE(datetime_v2.second() == 0);
        EXPECT_TRUE(datetime_v2.microsecond() == 123456);
    }
}

TEST(VDateTimeValueTest, date_diff_test) {
    {
        DateV2Value<DateV2ValueType> date_v2_1;
        std::string origin_date1 = "2022-05-24";
        std::string date_format1 = "%Y-%m-%d";
        EXPECT_TRUE(date_v2_1.from_date_format_str(date_format1.data(), date_format1.size(),
                                                   origin_date1.data(), origin_date1.size()));

        DateV2Value<DateV2ValueType> date_v2_2;
        std::string origin_date2 = "2022-06-24";
        std::string date_format2 = "%Y-%m-%d";
        EXPECT_TRUE(date_v2_2.from_date_format_str(date_format2.data(), date_format2.size(),
                                                   origin_date2.data(), origin_date2.size()));

        EXPECT_TRUE(datetime_diff<TimeUnit::DAY>(date_v2_1, date_v2_2) == 31);
        EXPECT_TRUE(datetime_diff<TimeUnit::YEAR>(date_v2_1, date_v2_2) == 0);
        EXPECT_TRUE(datetime_diff<TimeUnit::MONTH>(date_v2_1, date_v2_2) == 1);
        EXPECT_TRUE(datetime_diff<TimeUnit::HOUR>(date_v2_1, date_v2_2) == 31 * 24);
        EXPECT_TRUE(datetime_diff<TimeUnit::MINUTE>(date_v2_1, date_v2_2) == 31 * 24 * 60);
        EXPECT_TRUE(datetime_diff<TimeUnit::SECOND>(date_v2_1, date_v2_2) == 31 * 24 * 60 * 60);
    }

    {
        DateV2Value<DateTimeV2ValueType> date_v2_1;
        std::string origin_date1 = "2022-05-24 01:00:00";
        std::string date_format1 = "%Y-%m-%d %H:%i:%s";
        EXPECT_TRUE(date_v2_1.from_date_format_str(date_format1.data(), date_format1.size(),
                                                   origin_date1.data(), origin_date1.size()));

        DateV2Value<DateTimeV2ValueType> date_v2_2;
        std::string origin_date2 = "2022-06-24 01:00:01";
        std::string date_format2 = "%Y-%m-%d %H:%i:%s";
        EXPECT_TRUE(date_v2_2.from_date_format_str(date_format2.data(), date_format2.size(),
                                                   origin_date2.data(), origin_date2.size()));

        EXPECT_TRUE(datetime_diff<TimeUnit::DAY>(date_v2_1, date_v2_2) == 31);
        EXPECT_TRUE(datetime_diff<TimeUnit::YEAR>(date_v2_1, date_v2_2) == 0);
        EXPECT_TRUE(datetime_diff<TimeUnit::MONTH>(date_v2_1, date_v2_2) == 1);
        EXPECT_TRUE(datetime_diff<TimeUnit::HOUR>(date_v2_1, date_v2_2) == 31 * 24);
        EXPECT_TRUE(datetime_diff<TimeUnit::MINUTE>(date_v2_1, date_v2_2) == 31 * 24 * 60);
        EXPECT_TRUE(datetime_diff<TimeUnit::SECOND>(date_v2_1, date_v2_2) == 31 * 24 * 60 * 60 + 1);
    }

    {
        DateV2Value<DateV2ValueType> date_v2_1;
        std::string origin_date1 = "2022-05-24";
        std::string date_format1 = "%Y-%m-%d";
        EXPECT_TRUE(date_v2_1.from_date_format_str(date_format1.data(), date_format1.size(),
                                                   origin_date1.data(), origin_date1.size()));

        DateV2Value<DateTimeV2ValueType> date_v2_2;
        std::string origin_date2 = "2022-06-24 01:00:01";
        std::string date_format2 = "%Y-%m-%d %H:%i:%s";
        EXPECT_TRUE(date_v2_2.from_date_format_str(date_format2.data(), date_format2.size(),
                                                   origin_date2.data(), origin_date2.size()));

        EXPECT_TRUE(datetime_diff<TimeUnit::DAY>(date_v2_1, date_v2_2) == 31);
        EXPECT_TRUE(datetime_diff<TimeUnit::YEAR>(date_v2_1, date_v2_2) == 0);
        EXPECT_TRUE(datetime_diff<TimeUnit::MONTH>(date_v2_1, date_v2_2) == 1);
        EXPECT_TRUE(datetime_diff<TimeUnit::HOUR>(date_v2_1, date_v2_2) == 31 * 24 + 1);
        EXPECT_TRUE(datetime_diff<TimeUnit::MINUTE>(date_v2_1, date_v2_2) == 31 * 24 * 60 + 60);
        EXPECT_TRUE(datetime_diff<TimeUnit::SECOND>(date_v2_1, date_v2_2) ==
                    31 * 24 * 60 * 60 + 3601);
    }

    {
        VecDateTimeValue date_v2_1;
        std::string origin_date1 = "2022-05-24";
        std::string date_format1 = "%Y-%m-%d";
        EXPECT_TRUE(date_v2_1.from_date_format_str(date_format1.data(), date_format1.size(),
                                                   origin_date1.data(), origin_date1.size()));

        VecDateTimeValue date_v2_2;
        std::string origin_date2 = "2022-06-24 06:00:00";
        std::string date_format2 = "%Y-%m-%d %H:%i:%s";
        EXPECT_TRUE(date_v2_2.from_date_format_str(date_format2.data(), date_format2.size(),
                                                   origin_date2.data(), origin_date2.size()));

        EXPECT_TRUE(datetime_diff<TimeUnit::DAY>(date_v2_1, date_v2_2) == 31);
        EXPECT_TRUE(datetime_diff<TimeUnit::YEAR>(date_v2_1, date_v2_2) == 0);
        EXPECT_TRUE(datetime_diff<TimeUnit::MONTH>(date_v2_1, date_v2_2) == 1);
        EXPECT_TRUE(datetime_diff<TimeUnit::HOUR>(date_v2_1, date_v2_2) == 31 * 24 + 6);
        EXPECT_TRUE(datetime_diff<TimeUnit::MINUTE>(date_v2_1, date_v2_2) == (31 * 24 + 6) * 60);
        EXPECT_TRUE(datetime_diff<TimeUnit::SECOND>(date_v2_1, date_v2_2) ==
                    (31 * 24 + 6) * 60 * 60);
    }

    {
        VecDateTimeValue date_v2_1;
        std::string origin_date1 = "2022-05-24 06:00:00";
        std::string date_format1 = "%Y-%m-%d %H:%i:%s";
        EXPECT_TRUE(date_v2_1.from_date_format_str(date_format1.data(), date_format1.size(),
                                                   origin_date1.data(), origin_date1.size()));

        VecDateTimeValue date_v2_2;
        std::string origin_date2 = "2022-06-24 06:00:00";
        std::string date_format2 = "%Y-%m-%d %H:%i:%s";
        EXPECT_TRUE(date_v2_2.from_date_format_str(date_format2.data(), date_format2.size(),
                                                   origin_date2.data(), origin_date2.size()));

        EXPECT_TRUE(datetime_diff<TimeUnit::DAY>(date_v2_1, date_v2_2) == 31);
        EXPECT_TRUE(datetime_diff<TimeUnit::YEAR>(date_v2_1, date_v2_2) == 0);
        EXPECT_TRUE(datetime_diff<TimeUnit::MONTH>(date_v2_1, date_v2_2) == 1);
        EXPECT_TRUE(datetime_diff<TimeUnit::HOUR>(date_v2_1, date_v2_2) == 31 * 24);
        EXPECT_TRUE(datetime_diff<TimeUnit::MINUTE>(date_v2_1, date_v2_2) == 31 * 24 * 60);
        EXPECT_TRUE(datetime_diff<TimeUnit::SECOND>(date_v2_1, date_v2_2) == 31 * 24 * 60 * 60);
    }

    {
        VecDateTimeValue date_v2_1;
        std::string origin_date1 = "2022-05-24 06:00:00";
        std::string date_format1 = "%Y-%m-%d %H:%i:%s";
        EXPECT_TRUE(date_v2_1.from_date_format_str(date_format1.data(), date_format1.size(),
                                                   origin_date1.data(), origin_date1.size()));

        VecDateTimeValue date_v2_2;
        std::string origin_date2 = "2022-06-24 06:00:00.123 AM";
        std::string date_format2 = "%Y-%m-%d %h:%i:%s.%f %p";
        EXPECT_TRUE(date_v2_2.from_date_format_str(date_format2.data(), date_format2.size(),
                                                   origin_date2.data(), origin_date2.size()));

        EXPECT_TRUE(datetime_diff<TimeUnit::DAY>(date_v2_1, date_v2_2) == 31);
        EXPECT_TRUE(datetime_diff<TimeUnit::YEAR>(date_v2_1, date_v2_2) == 0);
        EXPECT_TRUE(datetime_diff<TimeUnit::MONTH>(date_v2_1, date_v2_2) == 1);
        EXPECT_TRUE(datetime_diff<TimeUnit::HOUR>(date_v2_1, date_v2_2) == 31 * 24);
        EXPECT_TRUE(datetime_diff<TimeUnit::MINUTE>(date_v2_1, date_v2_2) == 31 * 24 * 60);
        EXPECT_TRUE(datetime_diff<TimeUnit::SECOND>(date_v2_1, date_v2_2) == 31 * 24 * 60 * 60);
    }
}

TEST(VDateTimeValueTest, date_v2_to_string_test) {
    uint16_t year = 2022;
    uint8_t month = 5;
    uint8_t day = 24;
    uint8_t hour = 23;
    uint8_t minute = 50;
    uint8_t second = 50;
    uint32_t ms = 555000;

    {
        DateV2Value<DateV2ValueType> date_v2;
        date_v2.unchecked_set_time(year, month, day, 0, 0, 0, 0);

        char buf[30];
        int len = date_v2.to_buffer(buf);
        EXPECT_TRUE(std::string(buf, len) == std::string("2022-05-24"));
    }

    {
        DateV2Value<DateTimeV2ValueType> date_v2;
        date_v2.unchecked_set_time(year, month, day, hour, minute, second, ms);

        char buf[30];
        int len = date_v2.to_buffer(buf);
        EXPECT_TRUE(std::string(buf, len) == std::string("2022-05-24 23:50:50.555000"));
    }

    {
        DateV2Value<DateTimeV2ValueType> date_v2;
        date_v2.unchecked_set_time(year, month, day, hour, minute, second, ms);

        char buf[30];
        int len = date_v2.to_buffer(buf, 3);
        EXPECT_TRUE(std::string(buf, len) == std::string("2022-05-24 23:50:50.555"));
    }

    {
        DateV2Value<DateTimeV2ValueType> date_v2;
        date_v2.unchecked_set_time(year, month, day, hour, minute, second, ms);

        char buf[30];
        int len = date_v2.to_buffer(buf, 2);
        EXPECT_TRUE(std::string(buf, len) == std::string("2022-05-24 23:50:50.55"));
    }

    {
        DateV2Value<DateTimeV2ValueType> date_v2;
        date_v2.unchecked_set_time(year, month, day, hour, minute, second, ms);

        char buf[30];
        int len = date_v2.to_buffer(buf, 6);
        EXPECT_TRUE(std::string(buf, len) == std::string("2022-05-24 23:50:50.555000"));
    }

    {
        DateV2Value<DateTimeV2ValueType> date_v2;
        date_v2.unchecked_set_time(year, month, day, hour, minute, second, 0);

        char buf[30];
        int len = date_v2.to_buffer(buf);
        EXPECT_TRUE(std::string(buf, len) == std::string("2022-05-24 23:50:50"));
    }
}

TEST(VDateTimeValueTest, date_v2_daynr_test) {
    {
        DateV2Value<DateV2ValueType> date_v2;
        // 1970/01/01
        EXPECT_TRUE(date_v2.get_date_from_daynr(719528));
        EXPECT_TRUE(date_v2.year() == 1970);
        EXPECT_TRUE(date_v2.month() == 1);
        EXPECT_TRUE(date_v2.day() == 1);
        EXPECT_TRUE(date_v2.hour() == 0);
        EXPECT_TRUE(date_v2.minute() == 0);
        EXPECT_TRUE(date_v2.second() == 0);
        EXPECT_TRUE(date_v2.microsecond() == 0);
        EXPECT_TRUE(doris::calc_daynr(1970, 1, 1) == 719528);
        EXPECT_TRUE(date_day_offset_dict::get().get_dict_init());
        EXPECT_TRUE(date_day_offset_dict::get().can_speed_up_calc_daynr(1970));
        EXPECT_TRUE(date_day_offset_dict::get().can_speed_up_daynr_to_date(719528));
    }

    {
        DateV2Value<DateV2ValueType> date_v2;
        // 1969/12/31
        EXPECT_TRUE(date_v2.get_date_from_daynr(719527));
        EXPECT_TRUE(date_v2.year() == 1969);
        EXPECT_TRUE(date_v2.month() == 12);
        EXPECT_TRUE(date_v2.day() == 31);
        EXPECT_TRUE(date_v2.hour() == 0);
        EXPECT_TRUE(date_v2.minute() == 0);
        EXPECT_TRUE(date_v2.second() == 0);
        EXPECT_TRUE(date_v2.microsecond() == 0);
        EXPECT_TRUE(doris::calc_daynr(1969, 12, 31) == 719527);
        EXPECT_TRUE(date_day_offset_dict::get().get_dict_init());
        EXPECT_TRUE(date_day_offset_dict::get().can_speed_up_calc_daynr(1969));
        EXPECT_TRUE(date_day_offset_dict::get().can_speed_up_daynr_to_date(719527));
    }

    {
        DateV2Value<DateV2ValueType> date_v2;
        // 1900/01/01
        EXPECT_TRUE(date_v2.get_date_from_daynr(693961));
        EXPECT_TRUE(date_v2.year() == 1900);
        EXPECT_TRUE(date_v2.month() == 1);
        EXPECT_TRUE(date_v2.day() == 1);
        EXPECT_TRUE(date_v2.hour() == 0);
        EXPECT_TRUE(date_v2.minute() == 0);
        EXPECT_TRUE(date_v2.second() == 0);
        EXPECT_TRUE(date_v2.microsecond() == 0);
        EXPECT_TRUE(doris::calc_daynr(1900, 1, 1) == 693961);
        EXPECT_TRUE(date_day_offset_dict::get().get_dict_init());
        EXPECT_TRUE(date_day_offset_dict::get().can_speed_up_calc_daynr(1900));
        EXPECT_TRUE(date_day_offset_dict::get().can_speed_up_daynr_to_date(693961));
    }

    {
        DateV2Value<DateV2ValueType> date_v2;
        // 1899/12/31
        EXPECT_TRUE(date_v2.get_date_from_daynr(693960));
        EXPECT_TRUE(date_v2.year() == 1899);
        EXPECT_TRUE(date_v2.month() == 12);
        EXPECT_TRUE(date_v2.day() == 31);
        EXPECT_TRUE(date_v2.hour() == 0);
        EXPECT_TRUE(date_v2.minute() == 0);
        EXPECT_TRUE(date_v2.second() == 0);
        EXPECT_TRUE(date_v2.microsecond() == 0);
        EXPECT_TRUE(doris::calc_daynr(1899, 12, 31) == 693960);
        EXPECT_TRUE(date_day_offset_dict::get().get_dict_init());
        EXPECT_FALSE(date_day_offset_dict::get().can_speed_up_calc_daynr(1899));
        EXPECT_FALSE(date_day_offset_dict::get().can_speed_up_daynr_to_date(693960));
    }

    {
        DateV2Value<DateV2ValueType> date_v2;
        // 2039/12/31
        EXPECT_TRUE(date_v2.get_date_from_daynr(745094));
        EXPECT_TRUE(date_v2.year() == 2039);
        EXPECT_TRUE(date_v2.month() == 12);
        EXPECT_TRUE(date_v2.day() == 31);
        EXPECT_TRUE(date_v2.hour() == 0);
        EXPECT_TRUE(date_v2.minute() == 0);
        EXPECT_TRUE(date_v2.second() == 0);
        EXPECT_TRUE(date_v2.microsecond() == 0);
        EXPECT_TRUE(doris::calc_daynr(2039, 12, 31) == 745094);
        EXPECT_TRUE(date_day_offset_dict::get().get_dict_init());
        EXPECT_TRUE(date_day_offset_dict::get().can_speed_up_calc_daynr(2039));
        EXPECT_TRUE(date_day_offset_dict::get().can_speed_up_daynr_to_date(745094));
    }

    {
        DateV2Value<DateV2ValueType> date_v2;
        // 2040/01/01
        EXPECT_TRUE(date_v2.get_date_from_daynr(745095));
        EXPECT_TRUE(date_v2.year() == 2040);
        EXPECT_TRUE(date_v2.month() == 1);
        EXPECT_TRUE(date_v2.day() == 1);
        EXPECT_TRUE(date_v2.hour() == 0);
        EXPECT_TRUE(date_v2.minute() == 0);
        EXPECT_TRUE(date_v2.second() == 0);
        EXPECT_TRUE(date_v2.microsecond() == 0);
        EXPECT_TRUE(doris::calc_daynr(2040, 01, 01) == 745095);
        EXPECT_TRUE(date_day_offset_dict::get().get_dict_init());
        EXPECT_FALSE(date_day_offset_dict::get().can_speed_up_calc_daynr(2040));
        EXPECT_FALSE(date_day_offset_dict::get().can_speed_up_daynr_to_date(745095));
    }

    {
        DateV2Value<DateV2ValueType> date_v2;
        // 0000/01/01
        EXPECT_TRUE(date_v2.get_date_from_daynr(1));
        EXPECT_TRUE(date_v2.year() == 0);
        EXPECT_TRUE(date_v2.month() == 1);
        EXPECT_TRUE(date_v2.day() == 1);
        EXPECT_TRUE(date_v2.hour() == 0);
        EXPECT_TRUE(date_v2.minute() == 0);
        EXPECT_TRUE(date_v2.second() == 0);
        EXPECT_TRUE(date_v2.microsecond() == 0);
        EXPECT_TRUE(doris::calc_daynr(0, 01, 01) == 1);
        EXPECT_TRUE(date_day_offset_dict::get().get_dict_init());
        EXPECT_FALSE(date_day_offset_dict::get().can_speed_up_calc_daynr(0));
        EXPECT_FALSE(date_day_offset_dict::get().can_speed_up_daynr_to_date(1));
    }

    {
        DateV2Value<DateV2ValueType> date_v2;
        // Invalid date 0000/00/01
        EXPECT_TRUE(date_v2.year() == 0);
        EXPECT_TRUE(date_v2.month() == 0);
        EXPECT_TRUE(date_v2.day() == 0);
        EXPECT_TRUE(date_v2.hour() == 0);
        EXPECT_TRUE(date_v2.minute() == 0);
        EXPECT_TRUE(date_v2.second() == 0);
        EXPECT_TRUE(date_v2.microsecond() == 0);
        EXPECT_TRUE(doris::calc_daynr(0, 0, 1) == 0);
    }

    {
        DateV2Value<DateV2ValueType> date_v2;
        // 9999/12/31
        EXPECT_TRUE(date_v2.get_date_from_daynr(3652424));
        EXPECT_TRUE(date_v2.year() == 9999);
        EXPECT_TRUE(date_v2.month() == 12);
        EXPECT_TRUE(date_v2.day() == 31);
        EXPECT_TRUE(date_v2.hour() == 0);
        EXPECT_TRUE(date_v2.minute() == 0);
        EXPECT_TRUE(date_v2.second() == 0);
        EXPECT_TRUE(date_v2.microsecond() == 0);
        EXPECT_TRUE(doris::calc_daynr(9999, 12, 31) == 3652424);
        EXPECT_TRUE(date_day_offset_dict::get().get_dict_init());
        EXPECT_FALSE(date_day_offset_dict::get().can_speed_up_calc_daynr(9999));
        EXPECT_FALSE(date_day_offset_dict::get().can_speed_up_daynr_to_date(3652424));
    }

    {
        DateV2Value<DateV2ValueType> date_v2;
        // Invalid date 10000/01/01
        EXPECT_FALSE(date_v2.get_date_from_daynr(3652425));
        EXPECT_TRUE(date_v2.year() == 0);
        EXPECT_TRUE(date_v2.month() == 0);
        EXPECT_TRUE(date_v2.day() == 0);
        EXPECT_TRUE(date_v2.hour() == 0);
        EXPECT_TRUE(date_v2.minute() == 0);
        EXPECT_TRUE(date_v2.second() == 0);
        EXPECT_TRUE(date_v2.microsecond() == 0);
        EXPECT_TRUE(doris::calc_daynr(10000, 01, 01) == 3652425);
        EXPECT_TRUE(date_day_offset_dict::get().get_dict_init());
        EXPECT_FALSE(date_day_offset_dict::get().can_speed_up_calc_daynr(10000));
        EXPECT_FALSE(date_day_offset_dict::get().can_speed_up_daynr_to_date(3652425));
    }
}

TEST(VDateTimeValueTest, date_v2_from_date_format_str_with_all_space) {
    auto test_all_space = [](const std::string& format_str) {
        std::string date_str = "   ";
        {
            DateV2Value<DateTimeV2ValueType> date;
            EXPECT_FALSE(date.from_date_format_str(format_str.data(), format_str.size(),
                                                   date_str.data(), date_str.size()));
        }

        {
            DateV2Value<DateV2ValueType> date;
            EXPECT_FALSE(date.from_date_format_str(format_str.data(), format_str.size(),
                                                   date_str.data(), date_str.size()));
        }

        {
            VecDateTimeValue date;
            date._type = TIME_DATE;
            EXPECT_FALSE(date.from_date_format_str(format_str.data(), format_str.size(),
                                                   date_str.data(), date_str.size()));
        }

        {
            VecDateTimeValue date;
            date._type = TIME_DATETIME;
            EXPECT_FALSE(date.from_date_format_str(format_str.data(), format_str.size(),
                                                   date_str.data(), date_str.size()));
        }
    };

    test_all_space("%Y-%m-%d %H:%i:%s.%f");
    test_all_space("%Y");
    test_all_space("%Y-%m-%d");
    test_all_space("%Y-%m-%d %H:%i:%s");
    test_all_space("%Y-%m-%d %H:%i:%s.%f %p");
    for (char ch = 'a'; ch <= 'z'; ch++) {
        std::string fomat_str = "%" + std::string(1, ch);
        test_all_space(fomat_str);
    }
    for (char ch = 'A'; ch <= 'Z'; ch++) {
        std::string fomat_str = "%" + std::string(1, ch);
        test_all_space(fomat_str);
    }
}

TEST(VDateTimeValueTest, datetime_diff_test) {
    // Test case 1: DATE to DATE - Different years, months, days
    {
        DateV2Value<DateV2ValueType> date1;
        std::string date_str1 = "2020-01-15";
        std::string format = "%Y-%m-%d";
        EXPECT_TRUE(date1.from_date_format_str(format.data(), format.size(), date_str1.data(),
                                               date_str1.size()));

        DateV2Value<DateV2ValueType> date2;
        std::string date_str2 = "2023-08-20";
        EXPECT_TRUE(date2.from_date_format_str(format.data(), format.size(), date_str2.data(),
                                               date_str2.size()));

        // Test all time units for DATE to DATE
        EXPECT_EQ(datetime_diff<TimeUnit::YEAR>(date1, date2), 3);
        EXPECT_EQ(datetime_diff<TimeUnit::MONTH>(date1, date2), 3 * 12 + 7);
        EXPECT_EQ(datetime_diff<TimeUnit::WEEK>(date1, date2), 187); // Approximately
        EXPECT_EQ(datetime_diff<TimeUnit::DAY>(date1, date2), 1313);
        EXPECT_EQ(datetime_diff<TimeUnit::HOUR>(date1, date2), 1313 * 24);
        EXPECT_EQ(datetime_diff<TimeUnit::MINUTE>(date1, date2), 1313 * 24 * 60);
        EXPECT_EQ(datetime_diff<TimeUnit::SECOND>(date1, date2), 1313 * 24 * 60 * 60);
        EXPECT_EQ(datetime_diff<TimeUnit::MILLISECOND>(date1, date2), 1313 * 24 * 60 * 60 * 1000LL);
        EXPECT_EQ(datetime_diff<TimeUnit::MICROSECOND>(date1, date2),
                  1313 * 24 * 60 * 60 * 1000000LL);
    }

    // Test case 2: DATETIME to DATETIME - Testing rounding consistency across units
    {
        // Test 2.1: Hour rounding - less than 1 hour should truncate to 0
        {
            DateV2Value<DateTimeV2ValueType> dt1;
            std::string dt_str1 = "2023-05-10 10:00:00.000000";
            std::string format = "%Y-%m-%d %H:%i:%s.%f";
            EXPECT_TRUE(dt1.from_date_format_str(format.data(), format.size(), dt_str1.data(),
                                                 dt_str1.size()));

            DateV2Value<DateTimeV2ValueType> dt2;
            std::string dt_str2 = "2023-05-10 10:59:59.999999";
            EXPECT_TRUE(dt2.from_date_format_str(format.data(), format.size(), dt_str2.data(),
                                                 dt_str2.size()));

            EXPECT_EQ(datetime_diff<TimeUnit::HOUR>(dt1, dt2), 0);
        }

        // Test 2.2: Hour rounding - exactly 1 hour
        {
            DateV2Value<DateTimeV2ValueType> dt1;
            std::string dt_str1 = "2023-05-10 10:00:00.000000";
            std::string format = "%Y-%m-%d %H:%i:%s.%f";
            EXPECT_TRUE(dt1.from_date_format_str(format.data(), format.size(), dt_str1.data(),
                                                 dt_str1.size()));

            DateV2Value<DateTimeV2ValueType> dt2;
            std::string dt_str2 = "2023-05-10 11:00:00.000000";
            EXPECT_TRUE(dt2.from_date_format_str(format.data(), format.size(), dt_str2.data(),
                                                 dt_str2.size()));

            EXPECT_EQ(datetime_diff<TimeUnit::HOUR>(dt1, dt2), 1);
        }

        // Test 2.3: Minute rounding - less than 1 minute should truncate to 0
        {
            DateV2Value<DateTimeV2ValueType> dt1;
            std::string dt_str1 = "2023-05-10 10:15:00.000000";
            std::string format = "%Y-%m-%d %H:%i:%s.%f";
            EXPECT_TRUE(dt1.from_date_format_str(format.data(), format.size(), dt_str1.data(),
                                                 dt_str1.size()));

            DateV2Value<DateTimeV2ValueType> dt2;
            std::string dt_str2 = "2023-05-10 10:15:59.999999";
            EXPECT_TRUE(dt2.from_date_format_str(format.data(), format.size(), dt_str2.data(),
                                                 dt_str2.size()));

            EXPECT_EQ(datetime_diff<TimeUnit::MINUTE>(dt1, dt2), 0);
        }

        // Test 2.4: Minute rounding - exactly 1 minute
        {
            DateV2Value<DateTimeV2ValueType> dt1;
            std::string dt_str1 = "2023-05-10 10:15:00.000000";
            std::string format = "%Y-%m-%d %H:%i:%s.%f";
            EXPECT_TRUE(dt1.from_date_format_str(format.data(), format.size(), dt_str1.data(),
                                                 dt_str1.size()));

            DateV2Value<DateTimeV2ValueType> dt2;
            std::string dt_str2 = "2023-05-10 10:16:00.000000";
            EXPECT_TRUE(dt2.from_date_format_str(format.data(), format.size(), dt_str2.data(),
                                                 dt_str2.size()));

            EXPECT_EQ(datetime_diff<TimeUnit::MINUTE>(dt1, dt2), 1);
        }

        // Test 2.5: Second rounding - less than 1 second should truncate to 0
        {
            DateV2Value<DateTimeV2ValueType> dt1;
            std::string dt_str1 = "2023-05-10 10:15:30.000000";
            std::string format = "%Y-%m-%d %H:%i:%s.%f";
            EXPECT_TRUE(dt1.from_date_format_str(format.data(), format.size(), dt_str1.data(),
                                                 dt_str1.size()));

            DateV2Value<DateTimeV2ValueType> dt2;
            std::string dt_str2 = "2023-05-10 10:15:30.999999";
            EXPECT_TRUE(dt2.from_date_format_str(format.data(), format.size(), dt_str2.data(),
                                                 dt_str2.size()));

            EXPECT_EQ(datetime_diff<TimeUnit::SECOND>(dt1, dt2), 0);
        }

        // Test 2.6: Second rounding - exactly 1 second
        {
            DateV2Value<DateTimeV2ValueType> dt1;
            std::string dt_str1 = "2023-05-10 10:15:30.000000";
            std::string format = "%Y-%m-%d %H:%i:%s.%f";
            EXPECT_TRUE(dt1.from_date_format_str(format.data(), format.size(), dt_str1.data(),
                                                 dt_str1.size()));

            DateV2Value<DateTimeV2ValueType> dt2;
            std::string dt_str2 = "2023-05-10 10:15:31.000000";
            EXPECT_TRUE(dt2.from_date_format_str(format.data(), format.size(), dt_str2.data(),
                                                 dt_str2.size()));

            EXPECT_EQ(datetime_diff<TimeUnit::SECOND>(dt1, dt2), 1);
        }

        // Test 2.7: Mixed unit truncating case - complex example with multiple units
        {
            DateV2Value<DateTimeV2ValueType> dt1;
            std::string dt_str1 = "2023-05-10 10:00:00.000000";
            std::string format = "%Y-%m-%d %H:%i:%s.%f";
            EXPECT_TRUE(dt1.from_date_format_str(format.data(), format.size(), dt_str1.data(),
                                                 dt_str1.size()));

            DateV2Value<DateTimeV2ValueType> dt2;
            std::string dt_str2 = "2023-05-10 11:29:45.750000";
            EXPECT_TRUE(dt2.from_date_format_str(format.data(), format.size(), dt_str2.data(),
                                                 dt_str2.size()));

            EXPECT_EQ(datetime_diff<TimeUnit::HOUR>(dt1, dt2),
                      1); // 1h 29m 45.75s = 1.496h, truncates to 1
            EXPECT_EQ(datetime_diff<TimeUnit::MINUTE>(dt1, dt2),
                      89); // 1h 29m 45.75s = 89.7625m, truncates to 89
            EXPECT_EQ(datetime_diff<TimeUnit::SECOND>(dt1, dt2),
                      5385); // 1h 29m 45.75s = 5385.75s, truncates to 5385
        }

        // Test 2.8: Negative differences with truncating - less than 1 unit
        {
            DateV2Value<DateTimeV2ValueType> dt1;
            std::string dt_str1 = "2023-05-10 10:15:00.000000";
            std::string format = "%Y-%m-%d %H:%i:%s.%f";
            EXPECT_TRUE(dt1.from_date_format_str(format.data(), format.size(), dt_str1.data(),
                                                 dt_str1.size()));

            DateV2Value<DateTimeV2ValueType> dt2;
            std::string dt_str2 = "2023-05-10 10:14:30.250000";
            EXPECT_TRUE(dt2.from_date_format_str(format.data(), format.size(), dt_str2.data(),
                                                 dt_str2.size()));

            EXPECT_EQ(datetime_diff<TimeUnit::MINUTE>(dt1, dt2), 0);   // -0.5m truncates to 0
            EXPECT_EQ(datetime_diff<TimeUnit::SECOND>(dt1, dt2), -29); // -29.75s truncates to -29
        }

        // Test 2.9: Negative differences with truncating - exact unit
        {
            DateV2Value<DateTimeV2ValueType> dt1;
            std::string dt_str1 = "2023-05-10 10:15:00.000000";
            std::string format = "%Y-%m-%d %H:%i:%s.%f";
            EXPECT_TRUE(dt1.from_date_format_str(format.data(), format.size(), dt_str1.data(),
                                                 dt_str1.size()));

            DateV2Value<DateTimeV2ValueType> dt2;
            std::string dt_str2 = "2023-05-10 10:14:00.000000";
            EXPECT_TRUE(dt2.from_date_format_str(format.data(), format.size(), dt_str2.data(),
                                                 dt_str2.size()));

            EXPECT_EQ(datetime_diff<TimeUnit::MINUTE>(dt1, dt2), -1);  // Exactly -1 minute
            EXPECT_EQ(datetime_diff<TimeUnit::SECOND>(dt1, dt2), -60); // Exactly -60 seconds
        }

        // Test 2.10: Negative differences with truncating - complex example
        {
            DateV2Value<DateTimeV2ValueType> dt1;
            std::string dt_str1 = "2023-05-10 11:30:30.750000";
            std::string format = "%Y-%m-%d %H:%i:%s.%f";
            EXPECT_TRUE(dt1.from_date_format_str(format.data(), format.size(), dt_str1.data(),
                                                 dt_str1.size()));

            DateV2Value<DateTimeV2ValueType> dt2;
            std::string dt_str2 = "2023-05-10 10:00:00.000000";
            EXPECT_TRUE(dt2.from_date_format_str(format.data(), format.size(), dt_str2.data(),
                                                 dt_str2.size()));

            EXPECT_EQ(datetime_diff<TimeUnit::HOUR>(dt1, dt2),
                      -1); // -1h 30m 30.75s = -1.5085h, truncates to -1
            EXPECT_EQ(datetime_diff<TimeUnit::MINUTE>(dt1, dt2),
                      -90); // -1h 30m 30.75s = -90.5125m, truncates to -90
            EXPECT_EQ(datetime_diff<TimeUnit::SECOND>(dt1, dt2),
                      -5430); // -1h 30m 30.75s = -5430.75s, truncates to -5430
        }
    }
}

TEST(VDateTimeValueTest, date_add_interval_positive_test) {
    DateV2Value<DateTimeV2ValueType> dt;
    {
        CastParameters p;
        CastToDatetimeV2::from_string_strict_mode<DatelikeParseMode::STRICT>(
                {"2022-01-15 10:30:45", 19}, dt, nullptr, -1, p);
    }

    // Test SECOND unit
    {
        DateV2Value<DateTimeV2ValueType> result = dt;
        TimeInterval interval(TimeUnit::SECOND, 30, false);
        EXPECT_TRUE(result.date_add_interval<TimeUnit::SECOND>(interval));
        EXPECT_EQ(result.year(), 2022);
        EXPECT_EQ(result.month(), 1);
        EXPECT_EQ(result.day(), 15);
        EXPECT_EQ(result.hour(), 10);
        EXPECT_EQ(result.minute(), 31);
        EXPECT_EQ(result.second(), 15);
    }

    // Test MINUTE unit
    {
        DateV2Value<DateTimeV2ValueType> result = dt;
        TimeInterval interval(TimeUnit::MINUTE, 45, false);
        EXPECT_TRUE(result.date_add_interval<TimeUnit::MINUTE>(interval));
        EXPECT_EQ(result.year(), 2022);
        EXPECT_EQ(result.month(), 1);
        EXPECT_EQ(result.day(), 15);
        EXPECT_EQ(result.hour(), 11);
        EXPECT_EQ(result.minute(), 15);
        EXPECT_EQ(result.second(), 45);
    }

    // Test HOUR unit
    {
        DateV2Value<DateTimeV2ValueType> result = dt;
        TimeInterval interval(TimeUnit::HOUR, 5, false);
        EXPECT_TRUE(result.date_add_interval<TimeUnit::HOUR>(interval));
        EXPECT_EQ(result.year(), 2022);
        EXPECT_EQ(result.month(), 1);
        EXPECT_EQ(result.day(), 15);
        EXPECT_EQ(result.hour(), 15);
        EXPECT_EQ(result.minute(), 30);
        EXPECT_EQ(result.second(), 45);
    }

    // Test DAY unit
    {
        DateV2Value<DateTimeV2ValueType> result = dt;
        TimeInterval interval(TimeUnit::DAY, 10, false);
        EXPECT_TRUE(result.date_add_interval<TimeUnit::DAY>(interval));
        EXPECT_EQ(result.year(), 2022);
        EXPECT_EQ(result.month(), 1);
        EXPECT_EQ(result.day(), 25);
        EXPECT_EQ(result.hour(), 10);
        EXPECT_EQ(result.minute(), 30);
        EXPECT_EQ(result.second(), 45);
    }

    // Test WEEK unit
    {
        DateV2Value<DateTimeV2ValueType> result = dt;
        TimeInterval interval(TimeUnit::WEEK, 2, false);
        EXPECT_TRUE(result.date_add_interval<TimeUnit::WEEK>(interval));
        EXPECT_EQ(result.year(), 2022);
        EXPECT_EQ(result.month(), 1);
        EXPECT_EQ(result.day(), 29);
        EXPECT_EQ(result.hour(), 10);
        EXPECT_EQ(result.minute(), 30);
        EXPECT_EQ(result.second(), 45);
    }

    // Test MONTH unit
    {
        DateV2Value<DateTimeV2ValueType> result = dt;
        TimeInterval interval(TimeUnit::MONTH, 3, false);
        EXPECT_TRUE(result.date_add_interval<TimeUnit::MONTH>(interval));
        EXPECT_EQ(result.year(), 2022);
        EXPECT_EQ(result.month(), 4);
        EXPECT_EQ(result.day(), 15);
        EXPECT_EQ(result.hour(), 10);
        EXPECT_EQ(result.minute(), 30);
        EXPECT_EQ(result.second(), 45);
    }

    // Test QUARTER unit
    {
        DateV2Value<DateTimeV2ValueType> result = dt;
        TimeInterval interval(TimeUnit::QUARTER, 2, false);
        EXPECT_TRUE(result.date_add_interval<TimeUnit::QUARTER>(interval));
        EXPECT_EQ(result.year(), 2022);
        EXPECT_EQ(result.month(), 7);
        EXPECT_EQ(result.day(), 15);
        EXPECT_EQ(result.hour(), 10);
        EXPECT_EQ(result.minute(), 30);
        EXPECT_EQ(result.second(), 45);
    }

    // Test YEAR unit
    {
        DateV2Value<DateTimeV2ValueType> result = dt;
        TimeInterval interval(TimeUnit::YEAR, 2, false);
        EXPECT_TRUE(result.date_add_interval<TimeUnit::YEAR>(interval));
        EXPECT_EQ(result.year(), 2024);
        EXPECT_EQ(result.month(), 1);
        EXPECT_EQ(result.day(), 15);
        EXPECT_EQ(result.hour(), 10);
        EXPECT_EQ(result.minute(), 30);
        EXPECT_EQ(result.second(), 45);
    }
}

TEST(VDateTimeValueTest, date_add_interval_negative_test) {
    DateV2Value<DateTimeV2ValueType> dt;
    {
        CastParameters p;
        CastToDatetimeV2::from_string_strict_mode<DatelikeParseMode::STRICT>(
                {"2022-06-15 15:30:45", 19}, dt, nullptr, -1, p);
    }

    // Test SECOND unit (negative)
    {
        DateV2Value<DateTimeV2ValueType> result = dt;
        TimeInterval interval(TimeUnit::SECOND, 50, true);
        EXPECT_TRUE(result.date_add_interval<TimeUnit::SECOND>(interval));
        EXPECT_EQ(result.year(), 2022);
        EXPECT_EQ(result.month(), 6);
        EXPECT_EQ(result.day(), 15);
        EXPECT_EQ(result.hour(), 15);
        EXPECT_EQ(result.minute(), 29);
        EXPECT_EQ(result.second(), 55);
    }

    // Test MINUTE unit (negative)
    {
        DateV2Value<DateTimeV2ValueType> result = dt;
        TimeInterval interval(TimeUnit::MINUTE, 45, true);
        EXPECT_TRUE(result.date_add_interval<TimeUnit::MINUTE>(interval));
        EXPECT_EQ(result.year(), 2022);
        EXPECT_EQ(result.month(), 6);
        EXPECT_EQ(result.day(), 15);
        EXPECT_EQ(result.hour(), 14);
        EXPECT_EQ(result.minute(), 45);
        EXPECT_EQ(result.second(), 45);
    }

    // Test HOUR unit (negative)
    {
        DateV2Value<DateTimeV2ValueType> result = dt;
        TimeInterval interval(TimeUnit::HOUR, 20, true);
        EXPECT_TRUE(result.date_add_interval<TimeUnit::HOUR>(interval));
        EXPECT_EQ(result.year(), 2022);
        EXPECT_EQ(result.month(), 6);
        EXPECT_EQ(result.day(), 14);
        EXPECT_EQ(result.hour(), 19);
        EXPECT_EQ(result.minute(), 30);
        EXPECT_EQ(result.second(), 45);
    }

    // Test DAY unit (negative)
    {
        DateV2Value<DateTimeV2ValueType> result = dt;
        TimeInterval interval(TimeUnit::DAY, 10, true);
        EXPECT_TRUE(result.date_add_interval<TimeUnit::DAY>(interval));
        EXPECT_EQ(result.year(), 2022);
        EXPECT_EQ(result.month(), 6);
        EXPECT_EQ(result.day(), 5);
        EXPECT_EQ(result.hour(), 15);
        EXPECT_EQ(result.minute(), 30);
        EXPECT_EQ(result.second(), 45);
    }

    // Test MONTH unit (negative)
    {
        DateV2Value<DateTimeV2ValueType> result = dt;
        TimeInterval interval(TimeUnit::MONTH, 3, true);
        EXPECT_TRUE(result.date_add_interval<TimeUnit::MONTH>(interval));
        EXPECT_EQ(result.year(), 2022);
        EXPECT_EQ(result.month(), 3);
        EXPECT_EQ(result.day(), 15);
        EXPECT_EQ(result.hour(), 15);
        EXPECT_EQ(result.minute(), 30);
        EXPECT_EQ(result.second(), 45);
    }

    // Test YEAR unit (negative)
    {
        DateV2Value<DateTimeV2ValueType> result = dt;
        TimeInterval interval(TimeUnit::YEAR, 1, true);
        EXPECT_TRUE(result.date_add_interval<TimeUnit::YEAR>(interval));
        EXPECT_EQ(result.year(), 2021);
        EXPECT_EQ(result.month(), 6);
        EXPECT_EQ(result.day(), 15);
        EXPECT_EQ(result.hour(), 15);
        EXPECT_EQ(result.minute(), 30);
        EXPECT_EQ(result.second(), 45);
    }
}

TEST(VDateTimeValueTest, date_set_interval_positive_test) {
    DateV2Value<DateTimeV2ValueType> dt;
    {
        CastParameters p;
        CastToDatetimeV2::from_string_strict_mode<DatelikeParseMode::STRICT>(
                {"2022-06-12 15:30:45", 19}, dt, nullptr, -1, p);
    }

    // Test SECOND unit
    {
        DateV2Value<DateTimeV2ValueType> result = dt;
        TimeInterval interval;
        interval.second = 123;
        interval.minute = 45;
        interval.hour = 12;
        interval.day = 5;
        interval.is_neg = false;
        EXPECT_TRUE(result.date_set_interval<TimeUnit::SECOND>(interval));
        EXPECT_EQ(result.year(), 0);
        EXPECT_EQ(result.month(), 1);
        EXPECT_EQ(result.day(), 5);
        EXPECT_EQ(result.hour(), 12);
        EXPECT_EQ(result.minute(), 47);
        EXPECT_EQ(result.second(), 3);
    }

    // Test MINUTE unit
    {
        DateV2Value<DateTimeV2ValueType> result = dt;
        TimeInterval interval;
        interval.minute = 90;
        interval.hour = 5;
        interval.day = 2;
        interval.is_neg = false;
        EXPECT_TRUE(result.date_set_interval<TimeUnit::MINUTE>(interval));
        EXPECT_EQ(result.year(), 0);
        EXPECT_EQ(result.month(), 1);
        EXPECT_EQ(result.day(), 2);
        EXPECT_EQ(result.hour(), 6);
        EXPECT_EQ(result.minute(), 30);
        EXPECT_EQ(result.second(), 0);
    }

    // Test HOUR unit
    {
        DateV2Value<DateTimeV2ValueType> result = dt;
        TimeInterval interval;
        interval.hour = 30; // 1 day 6 hours
        interval.day = 3;
        interval.is_neg = false;
        EXPECT_TRUE(result.date_set_interval<TimeUnit::HOUR>(interval));
        EXPECT_EQ(result.year(), 0);
        EXPECT_EQ(result.month(), 1);
        EXPECT_EQ(result.day(), 4);
        EXPECT_EQ(result.hour(), 6);
        EXPECT_EQ(result.minute(), 0);
        EXPECT_EQ(result.second(), 0);
    }

    // Test DAY unit
    {
        DateV2Value<DateTimeV2ValueType> result = dt;
        TimeInterval interval;
        interval.day = 100; // day 100 of year 1
        interval.is_neg = false;
        EXPECT_TRUE(result.date_set_interval<TimeUnit::DAY>(interval));
        EXPECT_EQ(result.year(), 0);
        EXPECT_EQ(result.month(), 4);
        EXPECT_EQ(result.day(), 10);
        EXPECT_EQ(result.hour(), 0);
        EXPECT_EQ(result.minute(), 0);
        EXPECT_EQ(result.second(), 0);
    }

    // Test MONTH unit
    {
        DateV2Value<DateTimeV2ValueType> result = dt;
        TimeInterval interval;
        interval.year = 2;
        interval.month = 15; // 2 years 15 months = 3 years 3 months
        interval.is_neg = false;
        EXPECT_TRUE(result.date_set_interval<TimeUnit::MONTH>(interval));
        EXPECT_EQ(result.year(), 3);
        EXPECT_EQ(result.month(), 4);
        EXPECT_EQ(result.day(), 1);
        EXPECT_EQ(result.hour(), 0);
        EXPECT_EQ(result.minute(), 0);
        EXPECT_EQ(result.second(), 0);
    }

    // Test QUARTER unit
    {
        DateV2Value<DateTimeV2ValueType> result = dt;
        TimeInterval interval;
        interval.year = 1;
        interval.month = 9; // 1 year + 3 quarters (9 months) = 1 year 9 months
        interval.is_neg = false;
        EXPECT_TRUE(result.date_set_interval<TimeUnit::QUARTER>(interval));
        EXPECT_EQ(result.year(), 1);
        EXPECT_EQ(result.month(), 10);
        EXPECT_EQ(result.day(), 1);
        EXPECT_EQ(result.hour(), 0);
        EXPECT_EQ(result.minute(), 0);
        EXPECT_EQ(result.second(), 0);
    }

    // Test YEAR unit
    {
        DateV2Value<DateTimeV2ValueType> result = dt;
        TimeInterval interval;
        interval.year = 2025;
        interval.is_neg = false;
        EXPECT_TRUE(result.date_set_interval<TimeUnit::YEAR>(interval));
        EXPECT_EQ(result.year(), 2025);
        EXPECT_EQ(result.month(), 1);
        EXPECT_EQ(result.day(), 1);
        EXPECT_EQ(result.hour(), 0);
        EXPECT_EQ(result.minute(), 0);
        EXPECT_EQ(result.second(), 0);
    }
}

TEST(VDateTimeValueTest, date_set_interval_negative_test) {
    DateV2Value<DateTimeV2ValueType> dt;
    {
        CastParameters p;
        CastToDatetimeV2::from_string_strict_mode<DatelikeParseMode::STRICT>(
                {"2022-06-15 15:30:45", 19}, dt, nullptr, -1, p);
    }

    // Test SECOND unit with negative interval (should throw)
    {
        DateV2Value<DateTimeV2ValueType> result = dt;
        TimeInterval interval;
        interval.second = 30;
        interval.is_neg = true;

        EXPECT_THROW(result.date_set_interval<TimeUnit::SECOND>(interval), Exception);
    }

    // Test MINUTE unit with negative interval (should throw)
    {
        DateV2Value<DateTimeV2ValueType> result = dt;
        TimeInterval interval;
        interval.minute = 30;
        interval.is_neg = true;

        EXPECT_THROW(result.date_set_interval<TimeUnit::MINUTE>(interval), Exception);
    }

    // Test HOUR unit with negative interval (should throw)
    {
        DateV2Value<DateTimeV2ValueType> result = dt;
        TimeInterval interval;
        interval.hour = 5;
        interval.is_neg = true;

        EXPECT_THROW(result.date_set_interval<TimeUnit::HOUR>(interval), Exception);
    }

    // Test DAY unit with negative interval (should throw)
    {
        DateV2Value<DateTimeV2ValueType> result = dt;
        TimeInterval interval;
        interval.day = 10;
        interval.is_neg = true;

        EXPECT_THROW(result.date_set_interval<TimeUnit::DAY>(interval), Exception);
    }

    // Test MONTH unit with negative interval (should throw)
    {
        DateV2Value<DateTimeV2ValueType> result = dt;
        TimeInterval interval;
        interval.month = 3;
        interval.is_neg = true;

        EXPECT_THROW(result.date_set_interval<TimeUnit::MONTH>(interval), Exception);
    }

    // Test QUARTER unit with negative interval (should throw)
    {
        DateV2Value<DateTimeV2ValueType> result = dt;
        TimeInterval interval;
        interval.month = 6;
        interval.is_neg = true;

        EXPECT_THROW(result.date_set_interval<TimeUnit::QUARTER>(interval), Exception);
    }

    // Test YEAR unit with negative interval (should throw)
    {
        DateV2Value<DateTimeV2ValueType> result = dt;
        TimeInterval interval;
        interval.year = 1;
        interval.is_neg = true;

        EXPECT_THROW(result.date_set_interval<TimeUnit::YEAR>(interval), Exception);
    }

    {
        VecDateTimeValue data;
        {
            CastParameters p;
            CastToDatetimeV2::from_string_strict_mode<DatelikeParseMode::STRICT>(
                    {"2022-06-15 15:30:45", 19}, dt, nullptr, -1, p);
        }
        VecDateTimeValue result = data;
        TimeInterval interval;
        interval.year = 1;
        interval.is_neg = true;

        EXPECT_THROW(result.date_set_interval<TimeUnit::YEAR>(interval), Exception);
    }
}

TEST(VDateTimeValueTest, date_add_interval_edge_cases_test) {
    // Test leap year handling
    {
        DateV2Value<DateTimeV2ValueType> dt;
        {
            CastParameters p;
            CastToDatetimeV2::from_string_strict_mode<DatelikeParseMode::STRICT>(
                    {"2020-02-29 12:00:00", 19}, dt, nullptr, -1, p);
        } // Leap year
        TimeInterval interval(TimeUnit::YEAR, 1, false);
        EXPECT_TRUE(dt.date_add_interval<TimeUnit::YEAR>(interval));
        EXPECT_EQ(dt.year(), 2021);
        EXPECT_EQ(dt.month(), 2);
        EXPECT_EQ(dt.day(), 28);
    }

    // Test month overflow
    {
        DateV2Value<DateTimeV2ValueType> dt;
        {
            CastParameters p;
            CastToDatetimeV2::from_string_strict_mode<DatelikeParseMode::STRICT>(
                    {"2022-01-31 12:00:00", 19}, dt, nullptr, -1, p);
        }
        TimeInterval interval(TimeUnit::MONTH, 1, false);
        EXPECT_TRUE(dt.date_add_interval<TimeUnit::MONTH>(interval));
        EXPECT_EQ(dt.year(), 2022);
        EXPECT_EQ(dt.month(), 2);
        EXPECT_EQ(dt.day(), 28);
    }

    // Test day overflow causing month change
    {
        DateV2Value<DateTimeV2ValueType> dt;
        {
            CastParameters p;
            CastToDatetimeV2::from_string_strict_mode<DatelikeParseMode::STRICT>(
                    {"2022-01-25 20:00:00", 19}, dt, nullptr, -1, p);
        }
        TimeInterval interval(TimeUnit::HOUR, 100, false); // 100 hours = 4+ days
        EXPECT_TRUE(dt.date_add_interval<TimeUnit::HOUR>(interval));
        EXPECT_EQ(dt.year(), 2022);
        EXPECT_EQ(dt.month(), 1);
        EXPECT_EQ(dt.day(), 30);
        EXPECT_EQ(dt.hour(), 0);
    }
}

TEST(VDateTimeValueTest, date_add_interval_year_month_out_of_range_test) {
    DateV2Value<DateTimeV2ValueType> base;
    {
        CastParameters p;
        CastToDatetimeV2::from_string_strict_mode<DatelikeParseMode::STRICT>(
                {"2020-02-02 00:00:00", 19}, base, nullptr, -1, p);
    }

    // 2020 + 2^32 + 1 years would be 2021 after a uint32 cast
    {
        DateV2Value<DateTimeV2ValueType> dt = base;
        TimeInterval interval;
        interval.year = 4294967297ULL;
        EXPECT_FALSE(dt.date_add_interval<TimeUnit::YEAR_MONTH>(interval));
    }
    {
        DateV2Value<DateTimeV2ValueType> to;
        TimeInterval interval(TimeUnit::MONTH, 51539607564ULL, false);
        EXPECT_FALSE(base.date_add_interval<TimeUnit::MONTH>(interval, to));
    }

    // 12 * (2^62 + 1) years wraps to 12 months in uint64
    for (bool is_neg : {false, true}) {
        DateV2Value<DateTimeV2ValueType> dt = base;
        TimeInterval interval;
        interval.year = 4611686018427387905ULL;
        interval.is_neg = is_neg;
        EXPECT_FALSE(dt.date_add_interval<TimeUnit::YEAR_MONTH>(interval));
    }

    // Year 9999 is still reachable, one month more is not
    {
        DateV2Value<DateTimeV2ValueType> dt = base;
        TimeInterval interval;
        interval.year = 7979;
        interval.month = 10;
        EXPECT_TRUE(dt.date_add_interval<TimeUnit::YEAR_MONTH>(interval));
        EXPECT_EQ(dt.year(), 9999);
        EXPECT_EQ(dt.month(), 12);
        EXPECT_EQ(dt.day(), 2);
    }
    {
        DateV2Value<DateTimeV2ValueType> dt = base;
        TimeInterval interval;
        interval.year = 7979;
        interval.month = 11;
        EXPECT_FALSE(dt.date_add_interval<TimeUnit::YEAR_MONTH>(interval));
    }

    // Year 0 is still reachable, one month less is not
    {
        DateV2Value<DateTimeV2ValueType> dt = base;
        TimeInterval interval;
        interval.year = 2020;
        interval.month = 1;
        interval.is_neg = true;
        EXPECT_TRUE(dt.date_add_interval<TimeUnit::YEAR_MONTH>(interval));
        EXPECT_EQ(dt.year(), 0);
        EXPECT_EQ(dt.month(), 1);
        EXPECT_EQ(dt.day(), 2);
    }
    {
        DateV2Value<DateTimeV2ValueType> dt = base;
        TimeInterval interval;
        interval.year = 2020;
        interval.month = 2;
        interval.is_neg = true;
        EXPECT_FALSE(dt.date_add_interval<TimeUnit::YEAR_MONTH>(interval));
    }
}

// `date_add_days` (the DAY/WEEK fast path) must be observationally identical to the generic
// `date_add_interval<DAY>`: same success/failure, same date part, time part untouched.
// GTest assertions in this exhaustive differential test expand to nested control flow that
// clang-tidy counts as test-body complexity.
// NOLINTNEXTLINE(readability-function-cognitive-complexity)
TEST(VDateTimeValueTest, date_add_days_matches_date_add_interval) {
    const int64_t deltas[] = {0,     1,      -1,      28,     -28,     29,      -29,     59,   -59,
                              60,    -60,    61,      -61,    365,     -365,    366,     -366, 1000,
                              -1000, 100000, -100000, 719528, -719528, 3652424, -3652424};
    int64_t compared = 0;
    // every 97th day of the whole domain, plus the first 120 days (year-0 quirk window)
    for (int64_t daynr = 1; daynr <= DATE_MAX_DAYNR; daynr += (daynr < 120 ? 1 : 97)) {
        DateV2Value<DateV2ValueType> base_date;
        ASSERT_TRUE(base_date.get_date_from_daynr(daynr)) << daynr;
        DateV2Value<DateTimeV2ValueType> base_dt;
        ASSERT_TRUE(base_dt.get_date_from_daynr(daynr)) << daynr;
        ASSERT_TRUE(base_dt.check_range_and_set_time(0, 0, 0, 23, 59, 58, 999999, true));
        for (int64_t delta : deltas) {
            {
                auto expected = base_date;
                auto actual = base_date;
                const bool ok_expected = expected.date_add_interval<TimeUnit::DAY>(
                        TimeInterval(TimeUnit::DAY, delta < 0 ? -delta : delta, delta < 0));
                const bool ok_actual = actual.date_add_days(delta);
                ASSERT_EQ(ok_actual, ok_expected) << base_date << " + " << delta;
                if (ok_expected) {
                    ASSERT_EQ(actual.to_int64(), expected.to_int64())
                            << base_date << " + " << delta;
                }
            }
            {
                auto expected = base_dt;
                auto actual = base_dt;
                const bool ok_expected = expected.date_add_interval<TimeUnit::DAY>(
                        TimeInterval(TimeUnit::DAY, delta < 0 ? -delta : delta, delta < 0));
                const bool ok_actual = actual.date_add_days(delta);
                ASSERT_EQ(ok_actual, ok_expected) << base_dt << " + " << delta;
                if (ok_expected) {
                    ASSERT_EQ(actual.to_int64(), expected.to_int64()) << base_dt << " + " << delta;
                    ASSERT_EQ(actual.hour(), 23);
                    ASSERT_EQ(actual.minute(), 59);
                    ASSERT_EQ(actual.second(), 58);
                    ASSERT_EQ(actual.microsecond(), 999999);
                }
            }
            ++compared;
        }
    }
    EXPECT_GT(compared, 900000);
}

} // namespace doris
