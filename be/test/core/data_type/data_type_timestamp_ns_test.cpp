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

#include "core/data_type/data_type_timestamp_ns.h"

#include <cctz/time_zone.h>
#include <gen_cpp/Exprs_types.h>
#include <gtest/gtest.h>

#include <cstring>
#include <limits>
#include <memory>
#include <orc/Type.hh>
#include <orc/Vector.hh>
#include <string>
#include <string_view>
#include <vector>

#include "core/assert_cast.h"
#include "core/column/column_const.h"
#include "core/column/column_nullable.h"
#include "core/column/column_string.h"
#include "core/data_type/data_type_date_or_datetime_v2.h"
#include "core/data_type_serde/data_type_serde.h"
#include "core/data_type_serde/data_type_timestamp_ns_serde.h"
#include "core/data_type_serde/orc_timestamp_decode_context.h"
#include "core/string_buffer.hpp"
#include "core/value/vdatetime_value.h"
#include "exprs/function/cast/cast_parameters.h"
#include "storage/field_type.h"
#include "util/jsonb_utils.h"
#include "util/jsonb_writer.h"
#include "util/mysql_row_buffer.h"
#include "util/slice.h"
#include "util/timezone_utils.h"

namespace doris {
namespace {

TimeStampNsValue timestamp_ns_from_string(std::string_view input) {
    TimeStampNsValue value;
    const auto status = parse_timestamp_ns(StringRef(input.data(), input.size()), &value);
    EXPECT_TRUE(status.ok()) << input << ": " << status.to_string();
    return value;
}

template <TimeUnit Unit>
void expect_interval_add(std::string_view input, std::string_view expected) {
    auto value = timestamp_ns_from_string(input);
    ASSERT_TRUE(value.date_add_interval<Unit>(TimeInterval(Unit, 1, false)));
    EXPECT_EQ(value.to_string(), expected);
}

template <TimeUnit Unit>
void expect_datetime_trunc(std::string_view expected) {
    auto value = timestamp_ns_from_string("2024-05-17 12:34:56.123456789");
    ASSERT_TRUE(value.datetime_trunc<Unit>());
    EXPECT_EQ(value.to_string(), expected);
}

} // namespace

TEST(DataTypeTimeStampNsTest, TypeFamilyClassifiersKeepTimestampNsIndependent) {
    EXPECT_FALSE(is_date_type(TYPE_TIMESTAMP_NS));
    EXPECT_TRUE(is_timestamp_ns_type(TYPE_TIMESTAMP_NS));
    EXPECT_FALSE(is_timestamp_ns_type(TYPE_DATETIMEV2));

    EXPECT_TRUE(is_date_v2_or_datetime_v2(TYPE_DATEV2));
    EXPECT_TRUE(is_date_v2_or_datetime_v2(TYPE_DATETIMEV2));
    EXPECT_FALSE(is_date_v2_or_datetime_v2(TYPE_TIMESTAMP_NS));

    EXPECT_TRUE(IsDataTypeDateTimeV2<DataTypeDateTimeV2>);
    EXPECT_FALSE(IsDataTypeDateTimeV2<DataTypeTimeStampNs>);
}

TEST(DataTypeTimeStampNsTest, Int64EpochRangeAndOrdering) {
    const TimeStampNsValue epoch(0);
    const TimeStampNsValue before_epoch(-1);
    const TimeStampNsValue minimum(std::numeric_limits<int64_t>::min());
    const TimeStampNsValue maximum(std::numeric_limits<int64_t>::max());

    EXPECT_EQ(TimeStampNsValue().to_date_int_val(), 0);
    EXPECT_EQ(epoch.to_date_int_val(), epoch.epoch_nanos());
    EXPECT_EQ(epoch.to_string(), "1970-01-01 00:00:00.000000000");
    EXPECT_EQ(before_epoch.to_string(), "1969-12-31 23:59:59.999999999");
    EXPECT_EQ(minimum.to_string(), "1677-09-21 00:12:43.145224192");
    EXPECT_EQ(maximum.to_string(), "2262-04-11 23:47:16.854775807");
    EXPECT_LT(minimum, before_epoch);
    EXPECT_LT(before_epoch, epoch);
    EXPECT_LT(epoch, maximum);
}

TEST(DataTypeTimeStampNsTest, NegativeEpochUsesFloorSecondAndNormalizedFraction) {
    struct TestCase {
        int64_t epoch_nanos;
        int64_t epoch_seconds;
        uint32_t nanosecond;
    };
    const std::vector<TestCase> cases = {
            {-1000000001, -2, 999999999},
            {-1000000000, -1, 0},
            {-999999999, -1, 1},
            {-1, -1, 999999999},
            {0, 0, 0},
            {1, 0, 1},
    };

    for (const auto& test_case : cases) {
        const TimeStampNsValue value(test_case.epoch_nanos);
        EXPECT_EQ(value.epoch_seconds(), test_case.epoch_seconds);
        EXPECT_EQ(value.nanosecond(), test_case.nanosecond);
        EXPECT_EQ(
                static_cast<__int128>(value.epoch_seconds()) * TimeStampNsValue::NANOS_PER_SECOND +
                        value.nanosecond(),
                test_case.epoch_nanos);
    }
}

TEST(DataTypeTimeStampNsTest, EpochDerivedAndCivilAccessorsAgreeAtBoundaries) {
    struct TestCase {
        const char* input;
        uint16_t year;
        uint8_t month;
        uint8_t day;
        uint8_t hour;
        uint8_t minute;
        uint8_t second;
    };
    const std::vector<TestCase> cases = {
            {"1677-09-21 00:12:43.145224192", 1677, 9, 21, 0, 12, 43},
            {"1969-12-31 23:59:59.999999999", 1969, 12, 31, 23, 59, 59},
            {"1970-01-01 00:00:00.000000000", 1970, 1, 1, 0, 0, 0},
            {"2000-02-29 12:34:56.123456789", 2000, 2, 29, 12, 34, 56},
            {"2262-04-11 23:47:16.854775807", 2262, 4, 11, 23, 47, 16},
    };

    for (const auto& test_case : cases) {
        TimeStampNsValue value;
        ASSERT_TRUE(parse_timestamp_ns(StringRef(test_case.input), &value).ok()) << test_case.input;
        const auto civil_date = value.to_date();
        const auto civil_value = value.to_datetime();
        const int64_t expected_daynr = calc_daynr(test_case.year, test_case.month, test_case.day);
        const int64_t expected_time =
                test_case.hour * 3600 + test_case.minute * 60 + test_case.second;

        EXPECT_EQ(value.year(), test_case.year);
        EXPECT_EQ(value.month(), test_case.month);
        EXPECT_EQ(value.day(), test_case.day);
        EXPECT_EQ(value.hour(), test_case.hour);
        EXPECT_EQ(value.minute(), test_case.minute);
        EXPECT_EQ(value.second(), test_case.second);
        EXPECT_EQ(value.quarter(), (test_case.month - 1) / 3 + 1);
        EXPECT_EQ(value.daynr(), expected_daynr);
        EXPECT_EQ(value.time_part_to_seconds(), expected_time);
        EXPECT_EQ(value.time_part_to_nanosecond(),
                  expected_time * TimeStampNsValue::NANOS_PER_SECOND + value.nanosecond());
        EXPECT_EQ(value.time_part_to_microsecond(),
                  value.time_part_to_nanosecond() / TimeStampNsValue::NANOS_PER_MICROSECOND);
        EXPECT_EQ(value.weekday(), calc_weekday(expected_daynr, false));
        EXPECT_EQ(value.day_of_week(), (value.weekday() + 1) % 7 + 1);
        EXPECT_EQ(value.year_of_week(), civil_date.year_of_week());
        EXPECT_EQ(value.day_of_year(), civil_date.day_of_year());
        for (uint8_t mode = 0; mode < 8; ++mode) {
            EXPECT_EQ(value.week(mode), civil_date.week(mode));
            EXPECT_EQ(value.year_week(mode), civil_date.year_week(mode));
        }
        EXPECT_EQ(civil_date.year(), test_case.year);
        EXPECT_EQ(civil_date.month(), test_case.month);
        EXPECT_EQ(civil_date.day(), test_case.day);
        EXPECT_EQ(civil_value.year(), test_case.year);
        EXPECT_EQ(civil_value.month(), test_case.month);
        EXPECT_EQ(civil_value.day(), test_case.day);
        EXPECT_EQ(civil_value.hour(), test_case.hour);
        EXPECT_EQ(civil_value.minute(), test_case.minute);
        EXPECT_EQ(civil_value.second(), test_case.second);
    }

    EXPECT_EQ(TimeStampNsValue(-1).datetime_diff_in_seconds(TimeStampNsValue(0)), -1);
    EXPECT_EQ(TimeStampNsValue(0).datetime_diff_in_seconds(TimeStampNsValue(-1)), 1);
}

TEST(DataTypeTimeStampNsTest, DifferenceHelpersHandleNanoseconds) {
    const TimeStampNsValue positive(1001);
    const TimeStampNsValue negative(-1001);
    EXPECT_EQ(positive.datetime_diff_in_microseconds(negative), 2);
    EXPECT_EQ(negative.datetime_diff_in_microseconds(positive), -2);

    const TimeStampNsValue minimum(std::numeric_limits<int64_t>::min());
    const TimeStampNsValue maximum(std::numeric_limits<int64_t>::max());
    const auto expected_extreme_diff =
            static_cast<int64_t>((static_cast<__int128>(std::numeric_limits<int64_t>::max()) -
                                  std::numeric_limits<int64_t>::min()) /
                                 TimeStampNsValue::NANOS_PER_MICROSECOND);
    EXPECT_EQ(maximum.datetime_diff_in_microseconds(minimum), expected_extreme_diff);

    const TimeStampNsValue microsecond(1000);
    const TimeStampNsValue timestamp_ns(2500);
    EXPECT_EQ(timestamp_ns.datetime_diff_in_seconds(microsecond), 0);
    EXPECT_EQ(timestamp_ns.datetime_diff_in_microseconds(microsecond), 1);
}

TEST(DataTypeTimeStampNsTest, CalendarNamesAndConservativeFormatting) {
    const auto value = timestamp_ns_from_string("2024-02-29 12:34:56.123456789");
    const char* const day_names[] = {"Monday", "Tuesday",  "Wednesday", "Thursday",
                                     "Friday", "Saturday", "Sunday"};
    const char* const month_names[] = {"",        "January",  "February", "March",  "April",
                                       "May",     "June",     "July",     "August", "September",
                                       "October", "November", "December"};
    EXPECT_STREQ(value.day_name_with_locale(day_names), "Thursday");
    EXPECT_STREQ(value.month_name_with_locale(month_names), "February");

    constexpr std::string_view format = "%Y-%m-%d %H:%i:%s.%n";
    char formatted[40] = {};
    ASSERT_TRUE(value.to_format_string_conservative(format.data(), format.size(), formatted,
                                                    sizeof(formatted)));
    EXPECT_STREQ(formatted, "2024-02-29 12:34:56.123456789");

    char insufficient_buffer[4] = {};
    EXPECT_FALSE(value.to_format_string_conservative(
            format.data(), format.size(), insufficient_buffer, sizeof(insufficient_buffer)));
}

TEST(DataTypeTimeStampNsTest, ParseAtFixedNanosecondPrecision) {
    TimeStampNsValue value;

    ASSERT_TRUE(parse_timestamp_ns(StringRef("1970-01-01 00:00:00.12345675"), &value).ok());
    EXPECT_EQ(value.to_string(), "1970-01-01 00:00:00.123456750");

    ASSERT_TRUE(parse_timestamp_ns(StringRef("1969-12-31 23:59:59.999999999"), &value).ok());
    EXPECT_EQ(value.epoch_nanos(), -1);

    ASSERT_TRUE(parse_timestamp_ns(StringRef("1970-01-01 00:00:00.999999995"), &value).ok());
    EXPECT_EQ(value.to_string(), "1970-01-01 00:00:00.999999995");

    ASSERT_TRUE(parse_timestamp_ns(StringRef("1970-01-01 00:00:00.9999999995"), &value).ok());
    EXPECT_EQ(value.to_string(), "1970-01-01 00:00:01.000000000");
}

TEST(DataTypeTimeStampNsTest, ParseTimezoneSuffixInSessionTimezone) {
    TimezoneUtils::load_timezones_to_cache();
    cctz::time_zone shanghai;
    ASSERT_TRUE(cctz::load_time_zone("Asia/Shanghai", &shanghai));

    TimeStampNsValue value;
    auto status =
            parse_timestamp_ns(StringRef("2023-08-17T01:41:18.123456789Z"), &value, &shanghai);
    ASSERT_TRUE(status.ok()) << status.to_string();
    EXPECT_EQ(value.to_string(), "2023-08-17 09:41:18.123456789");

    ASSERT_TRUE(parse_timestamp_ns(StringRef("2023-08-17T01:41:18.123456789America/Los_Angeles"),
                                   &value, &shanghai)
                        .ok());
    EXPECT_EQ(value.to_string(), "2023-08-17 16:41:18.123456789");

    EXPECT_FALSE(
            parse_timestamp_ns(StringRef("1677-09-21T00:12:43.145224192+14:00"), &value, &shanghai)
                    .ok());
    EXPECT_FALSE(
            parse_timestamp_ns(StringRef("2262-04-11T23:47:16.854775807-01:00"), &value, &shanghai)
                    .ok());
}

TEST(DataTypeTimeStampNsTest, RoundZonedInputBeforeSessionTimezoneConversion) {
    TimezoneUtils::load_timezones_to_cache();
    cctz::time_zone new_york;
    ASSERT_TRUE(cctz::load_time_zone("America/New_York", &new_york));

    TimeStampNsValue value;
    ASSERT_TRUE(parse_timestamp_ns(StringRef("2024-03-10T06:59:59.9999999995Z"), &value, &new_york)
                        .ok());
    EXPECT_EQ(value.to_string(), "2024-03-10 03:00:00.000000000");

    ASSERT_TRUE(parse_timestamp_ns(StringRef("2024-11-03T05:59:59.9999999995Z"), &value, &new_york)
                        .ok());
    EXPECT_EQ(value.to_string(), "2024-11-03 01:00:00.000000000");
}

TEST(DataTypeTimeStampNsTest, ParseAcceptsFractionalWidthsAndRejectsMalformedValues) {
    struct ValidCase {
        const char* input;
        const char* expected;
    };
    const std::vector<ValidCase> valid_cases = {
            {"2024-02-29 12:34:56.1234567", "2024-02-29 12:34:56.123456700"},
            {"2024-02-29 12:34:56.12345678", "2024-02-29 12:34:56.123456780"},
            {"2024-02-29 12:34:56.123456789", "2024-02-29 12:34:56.123456789"},
            {"2024-02-29 12:34:56.1234567894", "2024-02-29 12:34:56.123456789"},
            {"2024-02-29 12:34:56.1234567895", "2024-02-29 12:34:56.123456790"},
            {"2024-02-29 12:34:56", "2024-02-29 12:34:56.000000000"},
    };

    for (const auto& test_case : valid_cases) {
        TimeStampNsValue value;
        ASSERT_TRUE(parse_timestamp_ns(StringRef(test_case.input), &value).ok()) << test_case.input;
        EXPECT_EQ(value.to_string(), test_case.expected);
    }

    const std::vector<const char*> invalid_values = {
            "",
            "not-a-date",
            "2023-02-29 00:00:00.000000000",
            "2024-13-01",
            "2024-01-01 24:00:00",
            "2024-01-01 00:00:00.trailing",
            "2024-01-01 00:00:00.123.456",
            "2024-01-01.123 00:00:00",
            "2024.01-01 00:00:00",
    };
    for (const char* input : invalid_values) {
        TimeStampNsValue value;
        EXPECT_FALSE(parse_timestamp_ns(StringRef(input), &value).ok()) << input;
    }
}

TEST(DataTypeTimeStampNsTest, RejectValuesOutsideEpochRange) {
    TimeStampNsValue value;
    EXPECT_FALSE(parse_timestamp_ns(StringRef("0000-01-01 00:00:00.000000000"), &value).ok());
    EXPECT_FALSE(parse_timestamp_ns(StringRef("1677-09-21 00:12:43.145224191"), &value).ok());
    EXPECT_FALSE(parse_timestamp_ns(StringRef("2262-04-11 23:47:16.854775808"), &value).ok());
    EXPECT_FALSE(parse_timestamp_ns(StringRef("9999-12-31 23:59:59.999999999"), &value).ok());
}

TEST(DataTypeTimeStampNsTest, CivilRoundTripPreservesSubMicrosecondDigits) {
    DateV2Value<DateTimeV2ValueType> civil;
    civil.unchecked_set_time(2024, 2, 29, 23, 59, 58, 123456);

    TimeStampNsValue value;
    ASSERT_TRUE(value.from_datetime(civil, 789));
    EXPECT_EQ(value.to_string(), "2024-02-29 23:59:58.123456789");
    const auto round_trip = value.to_datetime();
    EXPECT_EQ(round_trip.year(), 2024);
    EXPECT_EQ(round_trip.month(), 2);
    EXPECT_EQ(round_trip.day(), 29);
    EXPECT_EQ(round_trip.hour(), 23);
    EXPECT_EQ(round_trip.minute(), 59);
    EXPECT_EQ(round_trip.second(), 58);
    EXPECT_EQ(value.microsecond(), 123456);
    EXPECT_EQ(value.nanosecond_remainder(), 789);
    EXPECT_EQ(round_trip.to_date_int_val(), civil.to_date_int_val());
}

TEST(DataTypeTimeStampNsTest, FromDateTimeRejectsOutOfRangeWithoutChangingValue) {
    DateV2Value<DateTimeV2ValueType> before_minimum;
    before_minimum.unchecked_set_time(1677, 9, 21, 0, 0, 0, 0);

    TimeStampNsValue value(42);
    EXPECT_FALSE(value.from_datetime(before_minimum));
    EXPECT_EQ(value.epoch_nanos(), 42);
}

TEST(DataTypeTimeStampNsTest, IntervalAdditionSupportsEveryRegisteredUnit) {
    constexpr std::string_view input = "2024-01-15 12:30:40.123456789";
    expect_interval_add<TimeUnit::MICROSECOND>(input, "2024-01-15 12:30:40.123457789");
    expect_interval_add<TimeUnit::MILLISECOND>(input, "2024-01-15 12:30:40.124456789");
    expect_interval_add<TimeUnit::SECOND>(input, "2024-01-15 12:30:41.123456789");
    expect_interval_add<TimeUnit::MINUTE>(input, "2024-01-15 12:31:40.123456789");
    expect_interval_add<TimeUnit::HOUR>(input, "2024-01-15 13:30:40.123456789");
    expect_interval_add<TimeUnit::DAY>(input, "2024-01-16 12:30:40.123456789");
    expect_interval_add<TimeUnit::WEEK>(input, "2024-01-22 12:30:40.123456789");
    expect_interval_add<TimeUnit::MONTH>(input, "2024-02-15 12:30:40.123456789");
    expect_interval_add<TimeUnit::QUARTER>(input, "2024-04-15 12:30:40.123456789");
    expect_interval_add<TimeUnit::YEAR>(input, "2025-01-15 12:30:40.123456789");
}

TEST(DataTypeTimeStampNsTest, DateTimeTruncSupportsEveryRegisteredUnitAndChecksRange) {
    expect_datetime_trunc<TimeUnit::SECOND>("2024-05-17 12:34:56.000000000");
    expect_datetime_trunc<TimeUnit::MINUTE>("2024-05-17 12:34:00.000000000");
    expect_datetime_trunc<TimeUnit::HOUR>("2024-05-17 12:00:00.000000000");
    expect_datetime_trunc<TimeUnit::DAY>("2024-05-17 00:00:00.000000000");
    expect_datetime_trunc<TimeUnit::WEEK>("2024-05-13 00:00:00.000000000");
    expect_datetime_trunc<TimeUnit::MONTH>("2024-05-01 00:00:00.000000000");
    expect_datetime_trunc<TimeUnit::QUARTER>("2024-04-01 00:00:00.000000000");
    expect_datetime_trunc<TimeUnit::YEAR>("2024-01-01 00:00:00.000000000");

    TimeStampNsValue minimum(std::numeric_limits<int64_t>::min());
    EXPECT_FALSE(minimum.datetime_trunc<TimeUnit::DAY>());
    EXPECT_EQ(minimum.epoch_nanos(), std::numeric_limits<int64_t>::min());

    auto unchanged = timestamp_ns_from_string("2024-05-17 12:34:56.123456789");
    EXPECT_FALSE(unchanged.datetime_trunc<TimeUnit::MICROSECOND>());
    EXPECT_EQ(unchanged.to_string(), "2024-05-17 12:34:56.123456789");
}

TEST(DataTypeTimeStampNsTest, CheckedIntervalAdditionRejectsEpochOverflow) {
    const TimeStampNsValue minimum(std::numeric_limits<int64_t>::min());
    const TimeStampNsValue maximum(std::numeric_limits<int64_t>::max());
    const TimeInterval three_seconds(TimeUnit::SECOND, 3, false);
    const TimeInterval negative_three_seconds(TimeUnit::SECOND, 3, true);

    auto below_minimum = minimum;
    EXPECT_FALSE(below_minimum.date_add_interval<TimeUnit::SECOND>(negative_three_seconds));
    EXPECT_EQ(below_minimum, minimum);

    auto above_maximum = maximum;
    EXPECT_FALSE(above_maximum.date_add_interval<TimeUnit::SECOND>(three_seconds));
    EXPECT_EQ(above_maximum, maximum);
}

TEST(DataTypeTimeStampNsTest, FactoryKeepsTimestampNsSeparateFromDateTimeV2) {
    const auto microseconds = create_datetimev2(6);
    const auto timestamp_ns = std::make_shared<DataTypeTimeStampNs>();

    EXPECT_EQ(microseconds->get_primitive_type(), TYPE_DATETIMEV2);
    EXPECT_THROW(create_datetimev2(7), Exception);
    EXPECT_THROW(create_datetimev2(8), Exception);
    EXPECT_THROW(create_datetimev2(9), Exception);
    EXPECT_EQ(timestamp_ns->get_primitive_type(), TYPE_TIMESTAMP_NS);
    EXPECT_EQ(timestamp_ns->get_storage_field_type(), FieldType::OLAP_FIELD_TYPE_TIMESTAMP_NS);
    EXPECT_EQ(timestamp_ns->get_scale(), 9);
    EXPECT_EQ(microseconds->get_family_name(), "DateTimeV2");
    EXPECT_EQ(timestamp_ns->get_family_name(), "TimeStampNs");
}

TEST(DataTypeTimeStampNsTest, SerDeRoundTripsTextProtobufAndBinary) {
    const auto type = std::make_shared<DataTypeTimeStampNs>();
    const auto serde = type->get_serde();
    auto source = type->create_column();
    DataTypeSerDe::FormatOptions options;
    const std::vector<std::string> inputs = {
            "1677-09-21 00:12:43.145224192", "1969-12-31 23:59:59.999999999",
            "1970-01-01 00:00:00.000000000", "2024-02-29 12:34:56.123456789",
            "2262-04-11 23:47:16.854775807",
    };
    for (const auto& input : inputs) {
        StringRef ref(input);
        ASSERT_TRUE(serde->from_string(ref, *source, options).ok()) << input;
    }
    const auto& source_data = assert_cast<const ColumnTimeStampNs&>(*source).get_data();

    PValues protobuf_values;
    ASSERT_TRUE(serde->write_column_to_pb(*source, protobuf_values, 0, source->size()).ok());
    auto protobuf_result = type->create_column();
    ASSERT_TRUE(serde->read_column_from_pb(*protobuf_result, protobuf_values).ok());
    const auto& protobuf_data = assert_cast<const ColumnTimeStampNs&>(*protobuf_result).get_data();
    EXPECT_EQ(protobuf_data, source_data);

    ColumnString::Chars binary;
    std::vector<size_t> offsets = {0};
    for (size_t row = 0; row < source->size(); ++row) {
        serde->write_one_cell_to_binary(*source, binary, row);
        offsets.push_back(binary.size());
    }
    constexpr size_t bytes_per_row = sizeof(uint8_t) + sizeof(uint8_t) + sizeof(int64_t);
    ASSERT_EQ(binary.size(), source->size() * bytes_per_row);
    auto binary_result = ColumnNullable::create(type->create_column(), ColumnUInt8::create());
    for (size_t row = 0; row < source->size(); ++row) {
        const uint8_t* begin = binary.data() + offsets[row];
        const uint8_t* end = DataTypeSerDe::deserialize_binary_to_column(begin, *binary_result);
        EXPECT_EQ(end - begin, bytes_per_row);
    }
    const auto& binary_data =
            assert_cast<const ColumnTimeStampNs&>(binary_result->get_nested_column()).get_data();
    EXPECT_EQ(binary_data, source_data);
}

TEST(DataTypeTimeStampNsTest, SerDeWritesEmptyOrcBatch) {
    const DataTypeTimeStampNs type;
    const auto serde = type.get_serde();
    auto column = type.create_column();

    Arena arena;
    DataTypeSerDe::FormatOptions options;
    orc::TimestampVectorBatch batch(0, *orc::getDefaultPool());
    const auto orc_write_status =
            serde->write_column_to_orc("UTC", *column, nullptr, &batch, 0, 0, arena, options);
    EXPECT_TRUE(orc_write_status.ok()) << orc_write_status;
    EXPECT_EQ(0, batch.numElements);
}

TEST(DataTypeTimeStampNsTest, DataTypeLiteralField) {
    const DataTypeTimeStampNs type;
    const DataTypeDateTimeV2 legacy6(6);

    EXPECT_TRUE(type.equals(DataTypeTimeStampNs {}));
    EXPECT_FALSE(type.equals(legacy6));
    EXPECT_FALSE(type.equals_ignore_precision(legacy6));
    EXPECT_FALSE(legacy6.equals_ignore_precision(type));

    TExprNode node;
    node.date_literal.value = "2024-02-29 12:34:56.123456789";
    const Field field = type.get_field(node);
    EXPECT_EQ(field.get<TYPE_TIMESTAMP_NS>().to_string(), "2024-02-29 12:34:56.123456789");
    EXPECT_EQ(field.to_debug_string(0), "2024-02-29 12:34:56.123456789");
    EXPECT_EQ(field.to_debug_string(6), "2024-02-29 12:34:56.123456789");
    node.date_literal.value = "not-a-datetime";
    EXPECT_THROW(type.get_field(node), Exception);

    auto column = type.create_column();
    column->insert(field);
    const auto field_with_type = type.get_field_with_data_type(*column, 0);
    EXPECT_EQ(field_with_type.field, field);
    EXPECT_EQ(field_with_type.base_scalar_type_id, TYPE_TIMESTAMP_NS);
    EXPECT_EQ(field_with_type.precision, -1);
    EXPECT_EQ(field_with_type.scale, 9);
}

TEST(DataTypeTimeStampNsTest, FormattingAndStdHash) {
    TimeStampNsValue value;
    ASSERT_TRUE(parse_timestamp_ns(StringRef("2024-02-29 12:34:56.123456789"), &value).ok());

    EXPECT_TRUE(value.is_valid_date());

    char text[40] = {};
    const char* end = value.to_string(text);
    EXPECT_STREQ(text, "2024-02-29 12:34:56.123456789");
    EXPECT_EQ(end, text + std::strlen(text) + 1);

    char buffer[40] = {};
    const int32_t length = value.to_buffer(buffer);
    EXPECT_EQ(length, 29);
    EXPECT_EQ(std::string_view(buffer, length), "2024-02-29 12:34:56.123456789");

    EXPECT_EQ(std::hash<TimeStampNsValue> {}(value), std::hash<int64_t> {}(value.epoch_nanos()));
}

TEST(DataTypeTimeStampNsTest, SerDeStrictBatchJsonJsonbMysqlAndBinaryField) {
    const DataTypeTimeStampNs type;
    const auto serde = type.get_serde();
    DataTypeSerDe::FormatOptions options;
    options.field_delim = ";";

    auto strings = ColumnString::create();
    strings->insert_data("1970-01-01 00:00:00.000000001", 29);
    strings->insert_data("ignored-invalid-value", 21);
    strings->insert_data("2024-02-29 12:34:56.123456789", 29);
    auto null_col = ColumnUInt8::create();
    null_col->get_data() = {0, 1, 0};
    ColumnPtr nullable_strings = ColumnNullable::create(std::move(strings), std::move(null_col));
    auto strict_result = type.create_column();
    ASSERT_TRUE(
            serde->from_string_strict_mode_batch(nullable_strings, *strict_result, options).ok());
    const auto& strict_data = assert_cast<const ColumnTimeStampNs&>(*strict_result).get_data();
    EXPECT_EQ(strict_data[0].epoch_nanos(), 1);
    EXPECT_EQ(strict_data[1], ColumnTimeStampNs::default_value());
    EXPECT_EQ(strict_data[2].to_string(), "2024-02-29 12:34:56.123456789");

    auto invalid_strings = ColumnString::create();
    invalid_strings->insert_data("invalid", 7);
    auto invalid_result = type.create_column();
    EXPECT_FALSE(serde->from_string_strict_mode_batch(ColumnPtr(std::move(invalid_strings)),
                                                      *invalid_result, options)
                         .ok());

    auto source = type.create_column();
    for (const std::string input :
         {"1970-01-01 00:00:00.000000001", "2024-02-29 12:34:56.123456789"}) {
        StringRef ref(input);
        ASSERT_TRUE(serde->from_string_strict_mode(ref, *source, options).ok());
    }

    auto serialized = ColumnString::create();
    VectorBufferWriter writer(*serialized);
    ASSERT_TRUE(serde->serialize_column_to_json(*source, 0, source->size(), writer, options).ok());
    writer.commit();
    EXPECT_EQ(serialized->get_data_at(0).to_string(),
              "1970-01-01 00:00:00.000000001;2024-02-29 12:34:56.123456789");

    std::vector<std::string> json_values = {"1970-01-01 00:00:00.000000001",
                                            "2024-02-29 12:34:56.123456789"};
    std::vector<Slice> slices;
    for (auto& json_value : json_values) {
        slices.emplace_back(json_value.data(), json_value.size());
    }
    auto json_result = type.create_column();
    uint64_t num_deserialized = 0;
    ASSERT_TRUE(serde->deserialize_column_from_json_vector(*json_result, slices, &num_deserialized,
                                                           options)
                        .ok());
    EXPECT_EQ(num_deserialized, json_values.size());
    EXPECT_EQ(assert_cast<const ColumnTimeStampNs&>(*json_result).get_data(),
              assert_cast<const ColumnTimeStampNs&>(*source).get_data());

    const auto nested_serde = type.get_serde(2);
    auto nested_json = ColumnString::create();
    VectorBufferWriter nested_writer(*nested_json);
    ASSERT_TRUE(nested_serde->serialize_one_cell_to_json(*source, 1, nested_writer, options).ok());
    nested_writer.commit();
    EXPECT_EQ(nested_json->get_data_at(0).to_string(), "\"2024-02-29 12:34:56.123456789\"");
    auto nested_result = type.create_column();
    std::string quoted = nested_json->get_data_at(0).to_string();
    Slice quoted_slice(quoted.data(), quoted.size());
    ASSERT_TRUE(nested_serde->deserialize_one_cell_from_json(*nested_result, quoted_slice, options)
                        .ok());
    EXPECT_EQ(assert_cast<const ColumnTimeStampNs&>(*nested_result).get_element(0),
              assert_cast<const ColumnTimeStampNs&>(*source).get_element(1));

    auto one_value = source->clone_resized(1);
    auto const_column = ColumnConst::create(std::move(one_value), 2);
    auto const_json = ColumnString::create();
    VectorBufferWriter const_writer(*const_json);
    ASSERT_TRUE(serde->serialize_one_cell_to_json(*const_column, 1, const_writer, options).ok());
    const_writer.commit();
    EXPECT_EQ(const_json->get_data_at(0).to_string(), "1970-01-01 00:00:00.000000001");

    JsonbWriter jsonb_writer;
    ASSERT_TRUE(serde->serialize_column_to_jsonb(*source, 1, jsonb_writer,
                                                 DataTypeSerDe::FormatOptions {})
                        .ok());
    EXPECT_EQ(JsonbToJson::jsonb_to_json_string(jsonb_writer.getOutput()->getBuffer(),
                                                jsonb_writer.getOutput()->getSize()),
              "\"2024-02-29 12:34:56.123456789\"");
    CastParameters cast_params {.status = Status::OK(), .is_strict = true};
    auto jsonb_result = type.create_column();
    ASSERT_TRUE(serde->deserialize_column_from_jsonb(*jsonb_result, jsonb_writer.getValue(),
                                                     cast_params)
                        .ok());
    EXPECT_EQ(assert_cast<const ColumnTimeStampNs&>(*jsonb_result).get_element(0),
              assert_cast<const ColumnTimeStampNs&>(*source).get_element(1));

    auto jsonb_values = ColumnString::create();
    ASSERT_TRUE(serde->serialize_column_to_jsonb_vector(*source, *jsonb_values,
                                                        DataTypeSerDe::FormatOptions {})
                        .ok());
    auto jsonb_vector_result = ColumnNullable::create(type.create_column(), ColumnUInt8::create());
    ASSERT_TRUE(serde->deserialize_column_from_jsonb_vector(*jsonb_vector_result, *jsonb_values,
                                                            cast_params)
                        .ok());
    EXPECT_EQ(assert_cast<const ColumnTimeStampNs&>(jsonb_vector_result->get_nested_column())
                      .get_data(),
              assert_cast<const ColumnTimeStampNs&>(*source).get_data());

    JsonbWriter row_store_writer;
    Arena row_store_arena;
    row_store_writer.writeStartObject();
    serde->write_one_cell_to_jsonb(*source, row_store_writer, row_store_arena, 0, 1, options);
    row_store_writer.writeEndObject();
    const JsonbDocument* row_store_document = nullptr;
    ASSERT_TRUE(JsonbDocument::checkAndCreateDocument(row_store_writer.getOutput()->getBuffer(),
                                                      row_store_writer.getOutput()->getSize(),
                                                      &row_store_document)
                        .ok());
    auto row_store_result = type.create_column();
    serde->read_one_cell_from_jsonb(*row_store_result, (*row_store_document)->begin()->value());
    EXPECT_EQ(assert_cast<const ColumnTimeStampNs&>(*row_store_result).get_element(0),
              assert_cast<const ColumnTimeStampNs&>(*source).get_element(1));

    MysqlRowBinaryBuffer mysql_buffer;
    ASSERT_TRUE(serde->write_column_to_mysql_binary(*source, mysql_buffer, 1, false, options).ok());
    ASSERT_EQ(static_cast<uint8_t>(mysql_buffer.buf()[0]), 29);
    EXPECT_EQ(std::string(mysql_buffer.buf() + 1, 29), "2024-02-29 12:34:56.123456789");

    ColumnString::Chars binary;
    serde->write_one_cell_to_binary(*source, binary, 1);
    Field binary_field;
    FieldInfo info;
    const uint8_t* end =
            DataTypeSerDe::deserialize_binary_to_field(binary.data(), binary_field, info);
    EXPECT_EQ(end, binary.data() + binary.size());
    EXPECT_EQ(info.scalar_type_id, TYPE_TIMESTAMP_NS);
    EXPECT_EQ(info.scale, 9);
    EXPECT_EQ(binary_field.get<TYPE_TIMESTAMP_NS>().to_string(), "2024-02-29 12:34:56.123456789");
}

TEST(DataTypeTimeStampNsTest, SerDeBatchRejectsMultipleFractionalSeparators) {
    const DataTypeTimeStampNs type;
    const auto serde = type.get_serde();
    DataTypeSerDe::FormatOptions options;

    auto strings = ColumnString::create();
    strings->insert_data("2024-01-01 00:00:00.123456789", 29);
    strings->insert_data("2024-01-01 00:00:00.123.456", 27);

    auto permissive_result = ColumnNullable::create(type.create_column(), ColumnUInt8::create());
    ASSERT_TRUE(serde->from_string_batch(ColumnPtr(std::move(strings)), *permissive_result, options)
                        .ok());
    const auto& permissive_null_map = permissive_result->get_null_map_data();
    ASSERT_EQ(permissive_null_map.size(), 2);
    EXPECT_EQ(permissive_null_map[0], 0);
    EXPECT_EQ(permissive_null_map[1], 1);

    auto invalid_string = ColumnString::create();
    invalid_string->insert_data("2024-01-01 00:00:00.123.456", 27);
    auto strict_result = type.create_column();
    EXPECT_FALSE(serde->from_string_strict_mode_batch(ColumnPtr(std::move(invalid_string)),
                                                      *strict_result, options)
                         .ok());
}

TEST(DataTypeTimeStampNsTest, OrcRoundTripPreservesNanoseconds) {
    DataTypeTimeStampNs type;
    auto serde = type.get_serde();
    auto input = type.create_column();
    auto& values = assert_cast<ColumnTimeStampNs&>(*input).get_data();
    for (int64_t nanos : {-1000000001LL, 0LL, 1LL, 123456789LL}) {
        values.emplace_back(nanos);
    }
    orc::TimestampVectorBatch batch(4, *orc::getDefaultPool());
    for (size_t i = 0; i < 4; ++i) {
        batch.notNull[i] = 1;
    }
    Arena arena;
    DataTypeSerDe::FormatOptions options;
    ASSERT_TRUE(
            serde->write_column_to_orc("UTC", *input, nullptr, &batch, 0, 4, arena, options).ok());
    auto orc_type = orc::createPrimitiveType(orc::TIMESTAMP);
    auto output = type.create_column();
    auto timezone = cctz::utc_time_zone();
    OrcDecodedColumnView view;
    view.file_type = orc_type.get();
    view.batch = &batch;
    view.rows = 4;
    const OrcTimestampDecodeContext timestamp_context(timezone);
    view.timestamp_context = &timestamp_context;
    ASSERT_TRUE(serde->read_column_from_orc(*output, view).ok());
    const auto& result = assert_cast<const ColumnTimeStampNs&>(*output).get_data();
    ASSERT_EQ(result.size(), values.size());
    for (size_t i = 0; i < result.size(); ++i) {
        EXPECT_EQ(result[i].epoch_nanos(), values[i].epoch_nanos());
    }
}

} // namespace doris
