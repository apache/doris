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

package org.apache.doris.nereids.trees.expressions.literal;

import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.rules.expression.rules.FoldConstantRuleOnFE;
import org.apache.doris.nereids.trees.expressions.Cast;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.types.CharType;
import org.apache.doris.nereids.types.DataType;
import org.apache.doris.nereids.types.StringType;
import org.apache.doris.nereids.types.TimeStampTzType;
import org.apache.doris.nereids.types.VarcharType;
import org.apache.doris.qe.ConnectContext;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

class TimestampTzLiteralTest {

    @Test
    void testConstructorsAndParsing() {
        TimestampTzLiteral literal;

        literal = new TimestampTzLiteral("2022-01-01 14:00:00+02:00");
        Assertions.assertEquals(2022, literal.year);
        Assertions.assertEquals(1, literal.month);
        Assertions.assertEquals(1, literal.day);
        Assertions.assertEquals(12, literal.hour);
        Assertions.assertEquals(0, literal.minute);
        Assertions.assertEquals(0, literal.second);
        Assertions.assertEquals(0, literal.microSecond);

        literal = new TimestampTzLiteral("20220101120000Z");
        Assertions.assertEquals(2022, literal.year);
        Assertions.assertEquals(1, literal.month);
        Assertions.assertEquals(1, literal.day);
        Assertions.assertEquals(12, literal.hour);
        Assertions.assertEquals(0, literal.minute);
        Assertions.assertEquals(0, literal.second);
        Assertions.assertEquals(0, literal.microSecond);

        literal = new TimestampTzLiteral("2022-12-31 21:45:14.1234567-06:00");
        Assertions.assertEquals(2023, literal.year);
        Assertions.assertEquals(1, literal.month);
        Assertions.assertEquals(1, literal.day);
        Assertions.assertEquals(3, literal.hour);
        Assertions.assertEquals(45, literal.minute);
        Assertions.assertEquals(14, literal.second);
        Assertions.assertEquals(123457, literal.microSecond);
        Assertions.assertEquals(6, literal.getDataType().getScale());

        literal = new TimestampTzLiteral("2022-12-31 21:00:14.1234567  -06:45");
        Assertions.assertEquals(2023, literal.year);
        Assertions.assertEquals(1, literal.month);
        Assertions.assertEquals(1, literal.day);
        Assertions.assertEquals(3, literal.hour);
        Assertions.assertEquals(45, literal.minute);
        Assertions.assertEquals(14, literal.second);
        Assertions.assertEquals(123457, literal.microSecond);
        Assertions.assertEquals(6, literal.getDataType().getScale());

        literal = new TimestampTzLiteral("2022-01-01 12:00:00    uTc");
        Assertions.assertEquals(2022, literal.year);
        Assertions.assertEquals(1, literal.month);
        Assertions.assertEquals(1, literal.day);
        Assertions.assertEquals(12, literal.hour);
        Assertions.assertEquals(0, literal.minute);
        Assertions.assertEquals(0, literal.second);
        Assertions.assertEquals(0, literal.microSecond);

        literal = new TimestampTzLiteral(TimeStampTzType.of(6), "2024-03-10 02:30:00 America/New_York");
        Assertions.assertEquals(2024, literal.year);
        Assertions.assertEquals(3, literal.month);
        Assertions.assertEquals(10, literal.day);
        Assertions.assertEquals(7, literal.hour);
        Assertions.assertEquals(30, literal.minute);
        Assertions.assertEquals(0, literal.second);
        Assertions.assertEquals(0, literal.microSecond);

        literal = new TimestampTzLiteral(TimeStampTzType.of(6), "2024-11-03 01:30:00 America/New_York");
        Assertions.assertEquals(2024, literal.year);
        Assertions.assertEquals(11, literal.month);
        Assertions.assertEquals(3, literal.day);
        Assertions.assertEquals(5, literal.hour);
        Assertions.assertEquals(30, literal.minute);
        Assertions.assertEquals(0, literal.second);
        Assertions.assertEquals(0, literal.microSecond);
    }

    @Test
    void testFromSessionTimeZoneWithoutExplicitOffset() {
        ConnectContext context = new ConnectContext();
        context.getSessionVariable().setTimeZone("America/New_York");
        context.setThreadLocalInfo();
        try {
            TimestampTzLiteral literal = TimestampTzLiteral.fromSessionTimeZone(
                    TimeStampTzType.of(6), "2024-01-15 12:00:00");

            Assertions.assertEquals(2024, literal.year);
            Assertions.assertEquals(1, literal.month);
            Assertions.assertEquals(15, literal.day);
            Assertions.assertEquals(17, literal.hour);
            Assertions.assertEquals(0, literal.minute);
            Assertions.assertEquals(0, literal.second);
            Assertions.assertEquals(0, literal.microSecond);
            Assertions.assertEquals(6, literal.getDataType().getScale());
        } finally {
            ConnectContext.remove();
        }
    }

    @Test
    void testDstGapPreservesPosition() {
        String[][] cases = {
                {"America/New_York", "2024-03-10 01:59:59.999999", "2024-03-10 06:59:59.999999+00:00"},
                {"America/New_York", "2024-03-10 02:00:00", "2024-03-10 07:00:00.000000+00:00"},
                {"America/New_York", "2024-03-10 02:30:00.123456", "2024-03-10 07:30:00.123456+00:00"},
                {"America/New_York", "2024-03-10 02:59:59.999999", "2024-03-10 07:59:59.999999+00:00"},
                {"America/New_York", "2024-03-10 03:00:00", "2024-03-10 07:00:00.000000+00:00"},
                {"America/New_York", "2024-03-10 02:59:59.9999996", "2024-03-10 07:00:00.000000+00:00"},
                {"Australia/Lord_Howe", "2024-10-06 02:15:00.123456", "2024-10-05 15:45:00.123456+00:00"},
                {"America/New_York", "2024-11-03 01:30:00.123456", "2024-11-03 05:30:00.123456+00:00"}
        };
        ConnectContext context = new ConnectContext();
        context.setThreadLocalInfo();
        try {
            for (String[] c : cases) {
                context.getSessionVariable().setTimeZone(c[0]);
                Assertions.assertEquals(c[2], new TimestampTzLiteral(
                        TimeStampTzType.of(6), c[1] + " " + c[0]).getStringValue());
                Assertions.assertEquals(c[2], TimestampTzLiteral.fromSessionTimeZone(
                        TimeStampTzType.of(6), c[1]).getStringValue());
                Assertions.assertEquals(c[2], ((Literal) new DateTimeV2Literal(c[1])
                        .checkedCastTo(TimeStampTzType.of(6))).getStringValue());
            }
        } finally {
            ConnectContext.remove();
        }
    }

    @Test
    void testDstGapRoundingAtLowerScales() {
        for (int scale : new int[] {0, 3}) {
            TimeStampTzType type = TimeStampTzType.of(scale);
            String input = "2024-03-10 02:59:59.999999";
            TimestampTzLiteral expected = new TimestampTzLiteral(type, "2024-03-10 07:00:00+00:00");
            Assertions.assertEquals(expected,
                    new TimestampTzLiteral(type, input + " America/New_York"));
            Assertions.assertEquals(expected,
                    TimestampTzLiteral.fromTimeZone(type, new DateTimeV2Literal(input), "America/New_York"));
        }
    }

    @Test
    void testDstGapStringRoundsOnce() {
        ConnectContext previous = ConnectContext.get();
        ConnectContext context = new ConnectContext();
        context.getSessionVariable().setTimeZone("America/New_York");
        context.setThreadLocalInfo();
        try {
            for (int scale : new int[] {0, 3}) {
                TimeStampTzType type = TimeStampTzType.of(scale);
                String fraction = com.google.common.base.Strings.repeat("9", scale) + "4999996";
                String input = "2024-03-10 02:59:59." + fraction;
                TimestampTzLiteral expected = new TimestampTzLiteral(type,
                        2024, 3, 10, 7, 59, 59, scale == 0 ? 0 : 999000);
                Assertions.assertEquals(expected, new StringLiteral(input).checkedCastTo(type));
                Assertions.assertEquals(expected, TimestampTzLiteral.fromSessionTimeZone(type, input));
                Assertions.assertEquals(expected,
                        new TimestampTzLiteral(type, input + " America/New_York"));
                Assertions.assertEquals(expected, new TimestampTzLiteral(type, input + "-05:00"));
                if (scale == 0) {
                    Assertions.assertEquals(expected, new TimestampTzLiteral(type,
                            "20240310025959.4999996America/New_York"));
                }

                // An explicit DATETIMEV2(6) cast does round to microseconds first.
                Assertions.assertEquals(new TimestampTzLiteral(type, 2024, 3, 10, 7, 0, 0, 0),
                        new DateTimeV2Literal(input).checkedCastTo(type));
            }
        } finally {
            ConnectContext.remove();
            if (previous != null) {
                previous.setThreadLocalInfo();
            }
        }
    }

    @Test
    void testGetStringValueKeepsUtcSuffix() {
        TimestampTzLiteral literal = new TimestampTzLiteral(TimeStampTzType.of(6),
                "2024-01-15 12:00:00 +00:00");

        Assertions.assertEquals("2024-01-15 12:00:00.000000+00:00", literal.getStringValue());
    }

    @Test
    void testBasicArithmetic() {
        TimestampTzLiteral base1 = new TimestampTzLiteral("2025-12-31 23:59:59.999999");
        TimestampTzLiteral base2 = new TimestampTzLiteral("2024-2-29 0:0:0");

        // plusDays
        Expression expr = base1.plusDays(1);
        Assertions.assertEquals(2026, ((TimestampTzLiteral) expr).year);
        Assertions.assertEquals(1, ((TimestampTzLiteral) expr).month);
        Assertions.assertEquals(1, ((TimestampTzLiteral) expr).day);
        Assertions.assertEquals(23, ((TimestampTzLiteral) expr).hour);
        Assertions.assertEquals(59, ((TimestampTzLiteral) expr).minute);
        Assertions.assertEquals(59, ((TimestampTzLiteral) expr).second);
        Assertions.assertEquals(999999, ((TimestampTzLiteral) expr).microSecond);

        // plusMonths
        expr = base1.plusMonths(2);
        Assertions.assertEquals(2026, ((TimestampTzLiteral) expr).year);
        Assertions.assertEquals(2, ((TimestampTzLiteral) expr).month);
        Assertions.assertEquals(28, ((TimestampTzLiteral) expr).day);
        Assertions.assertEquals(23, ((TimestampTzLiteral) expr).hour);
        Assertions.assertEquals(59, ((TimestampTzLiteral) expr).minute);
        Assertions.assertEquals(59, ((TimestampTzLiteral) expr).second);
        Assertions.assertEquals(999999, ((TimestampTzLiteral) expr).microSecond);

        // plusYears
        expr = base2.plusYears(1);
        Assertions.assertEquals(2025, ((TimestampTzLiteral) expr).year);
        Assertions.assertEquals(2, ((TimestampTzLiteral) expr).month);
        Assertions.assertEquals(28, ((TimestampTzLiteral) expr).day);
        Assertions.assertEquals(0, ((TimestampTzLiteral) expr).hour);
        Assertions.assertEquals(0, ((TimestampTzLiteral) expr).minute);
        Assertions.assertEquals(0, ((TimestampTzLiteral) expr).second);
        Assertions.assertEquals(0, ((TimestampTzLiteral) expr).microSecond);

        // plusHours
        expr = base1.plusHours(1);
        Assertions.assertEquals(2026, ((TimestampTzLiteral) expr).year);
        Assertions.assertEquals(1, ((TimestampTzLiteral) expr).month);
        Assertions.assertEquals(1, ((TimestampTzLiteral) expr).day);
        Assertions.assertEquals(0, ((TimestampTzLiteral) expr).hour);
        Assertions.assertEquals(59, ((TimestampTzLiteral) expr).minute);
        Assertions.assertEquals(59, ((TimestampTzLiteral) expr).second);
        Assertions.assertEquals(999999, ((TimestampTzLiteral) expr).microSecond);

        // plusMinutes
        expr = base1.plusMinutes(1);
        Assertions.assertEquals(2026, ((TimestampTzLiteral) expr).year);
        Assertions.assertEquals(1, ((TimestampTzLiteral) expr).month);
        Assertions.assertEquals(1, ((TimestampTzLiteral) expr).day);
        Assertions.assertEquals(0, ((TimestampTzLiteral) expr).hour);
        Assertions.assertEquals(0, ((TimestampTzLiteral) expr).minute);
        Assertions.assertEquals(59, ((TimestampTzLiteral) expr).second);
        Assertions.assertEquals(999999, ((TimestampTzLiteral) expr).microSecond);

        // plusSeconds
        expr = base1.plusSeconds(1);
        Assertions.assertEquals(2026, ((TimestampTzLiteral) expr).year);
        Assertions.assertEquals(1, ((TimestampTzLiteral) expr).month);
        Assertions.assertEquals(1, ((TimestampTzLiteral) expr).day);
        Assertions.assertEquals(0, ((TimestampTzLiteral) expr).hour);
        Assertions.assertEquals(0, ((TimestampTzLiteral) expr).minute);
        Assertions.assertEquals(0, ((TimestampTzLiteral) expr).second);
        Assertions.assertEquals(999999, ((TimestampTzLiteral) expr).microSecond);

        // plusMicroSeconds
        expr = base1.plusMicroSeconds(2);
        Assertions.assertEquals(2026, ((TimestampTzLiteral) expr).year);
        Assertions.assertEquals(1, ((TimestampTzLiteral) expr).month);
        Assertions.assertEquals(1, ((TimestampTzLiteral) expr).day);
        Assertions.assertEquals(0, ((TimestampTzLiteral) expr).hour);
        Assertions.assertEquals(0, ((TimestampTzLiteral) expr).minute);
        Assertions.assertEquals(0, ((TimestampTzLiteral) expr).second);
        Assertions.assertEquals(1, ((TimestampTzLiteral) expr).microSecond);

        // plusMilliSeconds
        expr = base1.plusMilliSeconds(1);
        Assertions.assertEquals(2026, ((TimestampTzLiteral) expr).year);
        Assertions.assertEquals(1, ((TimestampTzLiteral) expr).month);
        Assertions.assertEquals(1, ((TimestampTzLiteral) expr).day);
        Assertions.assertEquals(0, ((TimestampTzLiteral) expr).hour);
        Assertions.assertEquals(0, ((TimestampTzLiteral) expr).minute);
        Assertions.assertEquals(0, ((TimestampTzLiteral) expr).second);
        Assertions.assertEquals(999, ((TimestampTzLiteral) expr).microSecond);
    }

    @Test
    void testPlusDayHour() {
        TimestampTzLiteral timestampTzLiteral = new TimestampTzLiteral(2021, 1, 1, 0, 0, 0);
        Expression expression = timestampTzLiteral.plusDayHour(new VarcharLiteral("1 1"));
        TimestampTzLiteral result = (TimestampTzLiteral) expression;
        Assertions.assertEquals(2021, result.year);
        Assertions.assertEquals(1, result.month);
        Assertions.assertEquals(2, result.day);
        Assertions.assertEquals(1, result.hour);
        Assertions.assertEquals(0, result.minute);
        Assertions.assertEquals(0, result.second);

        expression = timestampTzLiteral.plusDayHour(new VarcharLiteral("1 -1"));
        result = (TimestampTzLiteral) expression;
        Assertions.assertEquals(2021, result.year);
        Assertions.assertEquals(1, result.month);
        Assertions.assertEquals(2, result.day);
        Assertions.assertEquals(1, result.hour);

        expression = timestampTzLiteral.plusDayHour(new VarcharLiteral("-1 1"));
        result = (TimestampTzLiteral) expression;
        Assertions.assertEquals(2020, result.year);
        Assertions.assertEquals(12, result.month);
        Assertions.assertEquals(30, result.day);
        Assertions.assertEquals(23, result.hour);

        expression = timestampTzLiteral.plusDayHour(new VarcharLiteral("-1 -1"));
        result = (TimestampTzLiteral) expression;
        Assertions.assertEquals(2020, result.year);
        Assertions.assertEquals(12, result.month);
        Assertions.assertEquals(30, result.day);
        Assertions.assertEquals(23, result.hour);
    }

    @Test
    void testPlusDaySecond() {
        TimestampTzLiteral timestampTzLiteral = new TimestampTzLiteral(2021, 1, 1, 0, 0, 0);
        Expression expression = timestampTzLiteral.plusDaySecond(new VarcharLiteral("1 1:1:1"));
        TimestampTzLiteral result = (TimestampTzLiteral) expression;
        Assertions.assertEquals(2, result.day);
        Assertions.assertEquals(1, result.hour);
        Assertions.assertEquals(1, result.minute);
        Assertions.assertEquals(1, result.second);

        expression = timestampTzLiteral.plusDaySecond(new VarcharLiteral("-1 1:1:1"));
        result = (TimestampTzLiteral) expression;
        Assertions.assertEquals(2020, result.year);
        Assertions.assertEquals(12, result.month);
        Assertions.assertEquals(30, result.day);
        Assertions.assertEquals(22, result.hour);
        Assertions.assertEquals(58, result.minute);
        Assertions.assertEquals(59, result.second);
    }

    @Test
    void testPlusMinuteSecond() {
        TimestampTzLiteral timestampTzLiteral = new TimestampTzLiteral(2021, 1, 1, 0, 0, 0);
        Expression expression = timestampTzLiteral.plusMinuteSecond(new VarcharLiteral("1:1"));
        TimestampTzLiteral result = (TimestampTzLiteral) expression;
        Assertions.assertEquals(2021, result.year);
        Assertions.assertEquals(1, result.month);
        Assertions.assertEquals(1, result.day);
        Assertions.assertEquals(0, result.hour);
        Assertions.assertEquals(1, result.minute);
        Assertions.assertEquals(1, result.second);

        expression = timestampTzLiteral.plusMinuteSecond(new VarcharLiteral("1:-1"));
        result = (TimestampTzLiteral) expression;
        Assertions.assertEquals(2021, result.year);
        Assertions.assertEquals(1, result.month);
        Assertions.assertEquals(1, result.day);
        Assertions.assertEquals(0, result.hour);
        Assertions.assertEquals(1, result.minute);
        Assertions.assertEquals(1, result.second);

        expression = timestampTzLiteral.plusMinuteSecond(new VarcharLiteral("-1:1"));
        result = (TimestampTzLiteral) expression;
        Assertions.assertEquals(2020, result.year);
        Assertions.assertEquals(12, result.month);
        Assertions.assertEquals(31, result.day);
        Assertions.assertEquals(23, result.hour);
        Assertions.assertEquals(58, result.minute);
        Assertions.assertEquals(59, result.second);

        expression = timestampTzLiteral.plusMinuteSecond(new VarcharLiteral("-1:-1"));
        result = (TimestampTzLiteral) expression;
        Assertions.assertEquals(2020, result.year);
        Assertions.assertEquals(12, result.month);
        Assertions.assertEquals(31, result.day);
        Assertions.assertEquals(23, result.hour);
        Assertions.assertEquals(58, result.minute);
        Assertions.assertEquals(59, result.second);
    }

    @Test
    void testPlusSecondMicrosecond() {
        TimestampTzLiteral timestampTzLiteral = new TimestampTzLiteral(TimeStampTzType.of(6), 2021, 1, 1, 0, 0, 0, 0);
        Expression expression = timestampTzLiteral.plusSecondMicrosecond(new VarcharLiteral("1.1"));
        TimestampTzLiteral result = (TimestampTzLiteral) expression;
        Assertions.assertEquals(2021, result.year);
        Assertions.assertEquals(1, result.month);
        Assertions.assertEquals(1, result.day);
        Assertions.assertEquals(0, result.hour);
        Assertions.assertEquals(0, result.minute);
        Assertions.assertEquals(1, result.second);
        Assertions.assertEquals(100000, result.microSecond);

        expression = timestampTzLiteral.plusSecondMicrosecond(new VarcharLiteral("1.-1"));
        result = (TimestampTzLiteral) expression;
        Assertions.assertEquals(2021, result.year);
        Assertions.assertEquals(1, result.month);
        Assertions.assertEquals(1, result.day);
        Assertions.assertEquals(0, result.hour);
        Assertions.assertEquals(0, result.minute);
        Assertions.assertEquals(1, result.second);
        Assertions.assertEquals(100000, result.microSecond);

        expression = timestampTzLiteral.plusSecondMicrosecond(new VarcharLiteral("-1.1"));
        result = (TimestampTzLiteral) expression;
        Assertions.assertEquals(2020, result.year);
        Assertions.assertEquals(12, result.month);
        Assertions.assertEquals(31, result.day);
        Assertions.assertEquals(23, result.hour);
        Assertions.assertEquals(59, result.minute);
        Assertions.assertEquals(58, result.second);
        Assertions.assertEquals(900000, result.microSecond);

        expression = timestampTzLiteral.plusSecondMicrosecond(new VarcharLiteral("-1.-1"));
        result = (TimestampTzLiteral) expression;
        Assertions.assertEquals(2020, result.year);
        Assertions.assertEquals(12, result.month);
        Assertions.assertEquals(31, result.day);
        Assertions.assertEquals(23, result.hour);
        Assertions.assertEquals(59, result.minute);
        Assertions.assertEquals(58, result.second);
        Assertions.assertEquals(900000, result.microSecond);
    }

    @Test
    void testRoundMicroSecondWithOverflow() {
        // Scale=3: rounding 9995 → 10000, overflow microsecond to 1000000, should carry 1 second
        // This previously crashed with DateTimeParseException because roundMicroSecond
        // tried to reparse getStringValue() which includes a "+00:00" suffix.
        TimestampTzLiteral literal = new TimestampTzLiteral(
                TimeStampTzType.of(3), "2024-01-01 00:00:00.9995 +00:00");
        Assertions.assertEquals(2024, literal.year);
        Assertions.assertEquals(1, literal.month);
        Assertions.assertEquals(1, literal.day);
        Assertions.assertEquals(0, literal.hour);
        Assertions.assertEquals(0, literal.minute);
        Assertions.assertEquals(1, literal.second);
        Assertions.assertEquals(0, literal.microSecond);
        Assertions.assertEquals(3, literal.getDataType().getScale());
        Assertions.assertEquals("2024-01-01 00:00:01.000+00:00", literal.getStringValue());
    }

    @Test
    void testRoundMicroSecondWithOverflowAndTimezone() {
        // Rounding overflow with a non-UTC timezone string (parsed via explicit zone path)
        TimestampTzLiteral literal = new TimestampTzLiteral(
                TimeStampTzType.of(3), "2024-01-01 00:00:00.9995 America/New_York");
        Assertions.assertEquals(2024, literal.year);
        Assertions.assertEquals(1, literal.month);
        Assertions.assertEquals(1, literal.day);
        Assertions.assertEquals(5, literal.hour);
        Assertions.assertEquals(0, literal.minute);
        Assertions.assertEquals(1, literal.second);
        Assertions.assertEquals(0, literal.microSecond);
        Assertions.assertEquals(3, literal.getDataType().getScale());
    }

    @Test
    void testRoundMicroSecondWithoutOverflow() {
        // Scale=3: rounding 9994 → 999, no overflow
        TimestampTzLiteral literal = new TimestampTzLiteral(
                TimeStampTzType.of(3), "2024-06-15 12:30:45.9994 +00:00");
        Assertions.assertEquals(2024, literal.year);
        Assertions.assertEquals(6, literal.month);
        Assertions.assertEquals(15, literal.day);
        Assertions.assertEquals(12, literal.hour);
        Assertions.assertEquals(30, literal.minute);
        Assertions.assertEquals(45, literal.second);
        // microSecond stores microseconds: 999ms = 999000µs
        Assertions.assertEquals(999000, literal.microSecond);
    }

    @Test
    void testRoundMicroSecondOverflowCrossDateBoundary() {
        // Scale=3: 23:59:59.9995 → overflows to next day 00:00:00
        TimestampTzLiteral literal = new TimestampTzLiteral(
                TimeStampTzType.of(3), "2024-01-01 23:59:59.9995 +00:00");
        Assertions.assertEquals(2024, literal.year);
        Assertions.assertEquals(1, literal.month);
        Assertions.assertEquals(2, literal.day);
        Assertions.assertEquals(0, literal.hour);
        Assertions.assertEquals(0, literal.minute);
        Assertions.assertEquals(0, literal.second);
        Assertions.assertEquals(0, literal.microSecond);
    }

    @Test
    void testFromTimeZoneExplicit() {
        // fromTimeZone with explicit timezone should convert from given tz to UTC
        TimestampTzLiteral literal = TimestampTzLiteral.fromTimeZone(
                TimeStampTzType.of(6), "2024-01-15 00:00:00", "America/New_York");
        Assertions.assertEquals(2024, literal.year);
        Assertions.assertEquals(1, literal.month);
        Assertions.assertEquals(15, literal.day);
        Assertions.assertEquals(5, literal.hour);
        Assertions.assertEquals(0, literal.minute);
        Assertions.assertEquals(0, literal.second);
        Assertions.assertEquals(0, literal.microSecond);
    }

    @Test
    void testFromTimeZoneExplicitWithOffsetString() {
        // fromTimeZone with a string that already has a timezone should use the string's timezone
        TimestampTzLiteral literal = TimestampTzLiteral.fromTimeZone(
                TimeStampTzType.of(6), "2024-01-15 00:00:00 +05:00", "America/New_York");
        // +05:00 in string should take precedence; 00:00:00 +05:00 → 2024-01-14 19:00:00 UTC
        Assertions.assertEquals(2024, literal.year);
        Assertions.assertEquals(1, literal.month);
        Assertions.assertEquals(14, literal.day);
        Assertions.assertEquals(19, literal.hour);
        Assertions.assertEquals(0, literal.minute);
        Assertions.assertEquals(0, literal.second);
        Assertions.assertEquals(0, literal.microSecond);
    }

    @Test
    void testStringCastLocalYearBounds() {
        ConnectContext context = new ConnectContext();
        context.setThreadLocalInfo();
        try {
            for (boolean upper : new boolean[] {false, true}) {
                TimestampTzLiteral literal = upper
                        ? new TimestampTzLiteral(TimeStampTzType.of(6), 9999, 12, 31, 23, 59, 59, 999999)
                        : new TimestampTzLiteral(TimeStampTzType.of(6), 0, 1, 1, 0, 0, 0, 0);
                context.getSessionVariable().setTimeZone(upper ? "+08:00" : "-08:00");
                for (boolean strict : new boolean[] {false, true}) {
                    context.getSessionVariable().enableStrictCast = strict;
                    for (DataType target : new DataType[] {
                            StringType.INSTANCE, VarcharType.createVarcharType(64), CharType.createCharType(64)}) {
                        Assertions.assertThrows(AnalysisException.class, () -> literal.checkedCastTo(target));
                        Cast cast = new Cast(literal, target);
                        // Defer to BE instead of folding a value whose local year cannot be displayed.
                        Assertions.assertEquals(cast, FoldConstantRuleOnFE.evaluate(cast, null));
                    }
                }
                context.getSessionVariable().setTimeZone("UTC");
                Cast validCast = new Cast(literal, StringType.INSTANCE);
                Expression folded = FoldConstantRuleOnFE.evaluate(validCast, null);
                Assertions.assertInstanceOf(StringLiteral.class, folded);
                Assertions.assertEquals(upper ? "9999-12-31 23:59:59.999999+00:00"
                        : "0000-01-01 00:00:00.000000+00:00", ((StringLiteral) folded).getStringValue());
            }
        } finally {
            ConnectContext.remove();
        }
    }
}
