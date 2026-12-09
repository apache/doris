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

#include <cctz/time_zone.h>
#include <sys/types.h>

#include <cstdint>
#include <functional>
#include <string>

#include "common/status.h"
#include "core/value/vdatetime_value.h"

namespace doris {

struct StringRef;

struct CastParameters;

// Split a timestamp in the Doris datetime range into UTC seconds and microseconds.
inline bool epoch_micros_to_utc_civil(int64_t micros, cctz::civil_second* civil,
                                      uint32_t* fraction) {
    constexpr int64_t MICROS_PER_SECOND = 1'000'000;
    int64_t seconds = micros / MICROS_PER_SECOND;
    int64_t micros_fraction = micros % MICROS_PER_SECOND;
    if (micros_fraction < 0) {
        --seconds;
        micros_fraction += MICROS_PER_SECOND;
    }
    const auto utc = cctz::utc_time_zone()
                             .lookup(cctz::time_point<cctz::seconds>(cctz::seconds(seconds)))
                             .cs;
    if (utc.year() < 1 || utc.year() > 9999) {
        return false;
    }
    *civil = utc;
    *fraction = static_cast<uint32_t>(micros_fraction);
    return true;
}

inline bool datetime_v2_from_epoch_micros(int64_t micros,
                                          DateV2Value<DateTimeV2ValueType>* result) {
    cctz::civil_second civil;
    uint32_t fraction = 0;
    if (!epoch_micros_to_utc_civil(micros, &civil, &fraction)) {
        return false;
    }
    result->unchecked_set_time(
            static_cast<uint16_t>(civil.year()), static_cast<uint8_t>(civil.month()),
            static_cast<uint8_t>(civil.day()), static_cast<uint8_t>(civil.hour()),
            static_cast<uint8_t>(civil.minute()), static_cast<uint8_t>(civil.second()), fraction);
    return true;
}

// TIMESTAMPTZ can be understood as a DATETIME type with timezone conversion functionality.
// Doris automatically handles timezone conversions internally.
// The storage format of TIMESTAMPTZ is the same as DATETIMEV2, both are 8-byte integers
// representing microseconds from 0001-01-01 00:00:00.000000 to 9999-12-31 23:59:59.999999.
// TIMESTAMPTZ does not store timezone information; conversions are performed during read and write
// operations according to the specified timezone.
// This requires that both reading and writing operations need a timezone parameter.
// Therefore, we implement a separate TIMESTAMPTZ type to prevent misuse.

class TimestampTzValue {
public:
    using underlying_value = uint64_t;
    const static TimestampTzValue DEFAULT_VALUE;

    explicit TimestampTzValue(underlying_value u64) : _utc_dt(u64) {}

    TimestampTzValue() : _utc_dt(MIN_DATETIME_V2) {}

    TimestampTzValue(const DateV2Value<DateTimeV2ValueType>& dt) : _utc_dt(dt) {}

    DateV2Value<DateTimeV2ValueType> utc_dt() const { return _utc_dt; }

    DateV2Value<DateTimeV2ValueType>& mutable_utc_dt() { return _utc_dt; }

    // Returns an integer value for storage in a column
    underlying_value to_date_int_val() const { return _utc_dt.to_date_int_val(); }

    // Outputs a string representation with timezone information in the format +03:00
    std::string to_string(const cctz::time_zone& local_time_zone, int scale = 6) const;

    // Caller is responsible for ensuring that buffer has enough space.
    int to_buffer(char* buffer, const cctz::time_zone& local_time_zone, int scale = 6) const;

    // Parses a string, CastParameters can control whether strict mode is used
    bool from_string(const StringRef& str, const cctz::time_zone* local_time_zone,
                     CastParameters& params, uint32_t to_scale);

    // Converts from a datetime value
    bool from_datetime(const DateV2Value<DateTimeV2ValueType>& dt,
                       const cctz::time_zone& local_time_zone, int dt_scale, int tz_scale);

    // Converts to a datetime value
    bool to_datetime(DateV2Value<DateTimeV2ValueType>& dt, const cctz::time_zone& local_time_zone,
                     int dt_scale, int tz_scale) const;

    // Default column value (since the default value 0 for UInt64 is not a valid datetime)
    static underlying_value default_column_value() { return MIN_DATETIME_V2; }

    // Check if the datetime part is valid
    bool is_valid_date() const { return _utc_dt.is_valid_date(); }

    uint16_t year() const { return _utc_dt.year(); }
    uint8_t month() const { return _utc_dt.month(); }
    uint8_t day() const { return _utc_dt.day(); }
    uint8_t hour() const { return _utc_dt.hour(); }
    uint8_t minute() const { return _utc_dt.minute(); }
    uint8_t second() const { return _utc_dt.second(); }
    uint32_t microsecond() const { return _utc_dt.microsecond(); }
    int64_t daynr() const { return _utc_dt.daynr(); }
    int quarter() const { return _utc_dt.quarter(); }

    // Methods needed for time rounding
    int64_t datetime_diff_in_seconds(const TimestampTzValue& other) const {
        return _utc_dt.datetime_diff_in_seconds(other._utc_dt);
    }

    int64_t datetime_diff_in_microseconds(const TimestampTzValue& other) const {
        return _utc_dt.datetime_diff_in_microseconds(other._utc_dt);
    }

    template <TimeUnit unit>
    bool date_set_interval(const TimeInterval& interval) {
        return _utc_dt.date_set_interval<unit>(interval);
    }

    template <TimeUnit unit>
    void unchecked_set_time_unit(uint32_t value) {
        _utc_dt.unchecked_set_time_unit<unit>(value);
    }

    void unchecked_set_time(uint16_t year, uint8_t month, uint8_t day, uint8_t hour, uint8_t minute,
                            uint8_t second, uint32_t microsecond = 0) {
        _utc_dt.unchecked_set_time(year, month, day, hour, minute, second, microsecond);
    }

    bool check_range_and_set_time(uint16_t year, uint8_t month, uint8_t day, uint8_t hour,
                                  uint8_t minute, uint8_t second, uint32_t microsecond = 0) {
        return _utc_dt.check_range_and_set_time(year, month, day, hour, minute, second,
                                                microsecond);
    }

    void set_int_val(underlying_value value) { _utc_dt.set_int_val(value); }

    // Special constant for first day
    static const TimestampTzValue FIRST_DAY;

    template <TimeUnit unit, bool need_check = true>
    bool date_add_interval(const TimeInterval& interval) {
        return _utc_dt.date_add_interval<unit, need_check>(interval);
    }

    // Add session-local calendar days, preserving the input offset in a DST overlap.
    bool date_add_days(int64_t days, const cctz::time_zone& local_time_zone);

    // truncate datetime to specified unit
    template <TimeUnit unit>
    bool datetime_trunc() {
        return _utc_dt.datetime_trunc<unit>();
    }

    void from_unixtime(int64_t timestamp, const cctz::time_zone& ctz) {
        _utc_dt.from_unixtime(timestamp, ctz);
    }

    void set_microsecond(uint64_t microsecond) { _utc_dt.set_microsecond(microsecond); }

    void unix_timestamp(int64_t* timestamp, const cctz::time_zone& ctz) const {
        _utc_dt.unix_timestamp(timestamp, ctz);
    }

    std::string debug_string() const { return _utc_dt.debug_string(); }

    // Convert UTC to local time and return the UTC offset in seconds from the same lookup.
    int convert_utc_to_local(const cctz::time_zone& local_time_zone,
                             DateV2Value<DateTimeV2ValueType>& dt) const;

    // Convert local time to UTC time based on the given timezone
    void convert_local_to_utc(const cctz::time_zone& local_time_zone,
                              const DateV2Value<DateTimeV2ValueType>& dt);

    int utc_offset(const cctz::time_zone& local_time_zone) const;

    void convert_local_to_utc(const cctz::time_zone& local_time_zone,
                              const DateV2Value<DateTimeV2ValueType>& dt, int preferred_offset);

    TimestampTzValue& operator++() {
        ++_utc_dt;
        return *this;
    }

    TimestampTzValue& operator--() {
        --_utc_dt;
        return *this;
    }

    TimestampTzValue& operator+=(int64_t rhs) {
        _utc_dt += rhs;
        return *this;
    }

    TimestampTzValue& operator-=(int64_t rhs) {
        _utc_dt -= rhs;
        return *this;
    }

    bool operator==(const TimestampTzValue& rhs) const { return _utc_dt == rhs._utc_dt; }

    bool operator!=(const TimestampTzValue& rhs) const { return _utc_dt != rhs._utc_dt; }

    bool operator<(const TimestampTzValue& rhs) const { return _utc_dt < rhs._utc_dt; }

    bool operator<=(const TimestampTzValue& rhs) const { return _utc_dt <= rhs._utc_dt; }

    bool operator>(const TimestampTzValue& rhs) const { return _utc_dt > rhs._utc_dt; }

    bool operator>=(const TimestampTzValue& rhs) const { return _utc_dt >= rhs._utc_dt; }

private:
    DateV2Value<DateTimeV2ValueType> _utc_dt;
};
inline const TimestampTzValue TimestampTzValue::DEFAULT_VALUE =
        TimestampTzValue(DateV2Value<DateTimeV2ValueType>::DEFAULT_VALUE.to_date_int_val());

} // namespace doris

template <>
struct std::hash<doris::TimestampTzValue> {
    size_t operator()(const doris::TimestampTzValue& v) const {
        auto int_val = v.to_date_int_val();
        return doris::HashUtil::hash(&int_val, sizeof(int_val), 0);
    }
};
