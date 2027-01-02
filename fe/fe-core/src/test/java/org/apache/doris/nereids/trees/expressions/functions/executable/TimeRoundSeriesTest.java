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

package org.apache.doris.nereids.trees.expressions.functions.executable;

import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.trees.expressions.literal.DateV2Literal;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLiteral;
import org.apache.doris.nereids.trees.expressions.literal.TimestampTzLiteral;
import org.apache.doris.nereids.types.TimeStampTzType;
import org.apache.doris.qe.ConnectContext;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

class TimeRoundSeriesTest {
    @Test
    void testQuarterWithShiftedOrigin() {
        DateV2Literal february = new DateV2Literal("2024-02-01");
        DateV2Literal april = new DateV2Literal("2024-04-01");
        Assertions.assertEquals(february, TimeRoundSeries.quarterFloor(april, february));
        Assertions.assertEquals(new DateV2Literal("2024-05-01"), TimeRoundSeries.quarterCeil(april, february));

        // The input can also precede the origin, including across a year boundary.
        DateV2Literal earlier = new DateV2Literal("2023-02-01");
        IntegerLiteral period = new IntegerLiteral(2);
        Assertions.assertEquals(new DateV2Literal("2022-10-01"),
                TimeRoundSeries.quarterFloor(earlier, period, april));
        Assertions.assertEquals(new DateV2Literal("2023-04-01"),
                TimeRoundSeries.quarterCeil(earlier, period, april));
    }

    @Test
    void testTimestampTzCeilKeepsItsInstantBoundInOverlap() {
        ConnectContext context = new ConnectContext();
        context.setThreadLocalInfo();
        try {
            context.getSessionVariable().setTimeZone("America/New_York");
            TimeStampTzType type = TimeStampTzType.of(6);
            TimestampTzLiteral origin = new TimestampTzLiteral(type, "2024-11-02 01:30:00-04:00");
            TimestampTzLiteral first = new TimestampTzLiteral(type, "2024-11-03 01:30:00-04:00");
            TimestampTzLiteral next = new TimestampTzLiteral(type, "2024-11-04 01:30:00-05:00");
            IntegerLiteral period = new IntegerLiteral(1);

            // DAY boundaries choose the first occurrence: 05:30Z is before the 06:15Z input.
            Assertions.assertEquals(next, TimeRoundSeries.dayCeil(
                    new TimestampTzLiteral(type, "2024-11-03 01:15:00-05:00"), period, origin));
            Assertions.assertEquals(first, TimeRoundSeries.dayCeil(
                    new TimestampTzLiteral(type, "2024-11-03 01:15:00-04:00"), period, origin));
            Assertions.assertEquals(first, TimeRoundSeries.dayCeil(first, period, origin));
            Assertions.assertEquals(next, TimeRoundSeries.dayCeil(
                    new TimestampTzLiteral(type, "2024-11-03 01:30:00-05:00"), period, origin));
            Assertions.assertEquals(first, TimeRoundSeries.dayFloor(
                    new TimestampTzLiteral(type, "2024-11-03 01:45:00-05:00"), period, origin));
            Assertions.assertEquals(new TimestampTzLiteral(type, "2024-11-05 01:30:00-05:00"),
                    TimeRoundSeries.dayCeil(new TimestampTzLiteral(type, "2024-11-03 01:15:00-05:00"),
                            new IntegerLiteral(2), new TimestampTzLiteral(type, "2024-11-01 01:30:00-04:00")));
        } finally {
            ConnectContext.remove();
        }
    }

    @Test
    void testTimestampTzMonthCeilKeepsOriginalDayAfterOverlap() {
        ConnectContext context = new ConnectContext();
        context.setThreadLocalInfo();
        try {
            context.getSessionVariable().setTimeZone("Asia/Amman");
            TimeStampTzType type = TimeStampTzType.of(6);
            // July 31 produces September 30 in the overlap. The next boundary is October 31,
            // not October 30: calculate it from the original origin, not the clipped candidate.
            Assertions.assertEquals(new TimestampTzLiteral(type, "2005-10-31 00:30:00+02:00"),
                    TimeRoundSeries.monthCeil(new TimestampTzLiteral(type, "2005-09-30 00:15:00+02:00"),
                            new IntegerLiteral(1), new TimestampTzLiteral(type, "2005-07-31 00:30:00+03:00")));
        } finally {
            ConnectContext.remove();
        }
    }

    @Test
    void testTimestampTzFloorKeepsItsInstantBound() {
        ConnectContext context = new ConnectContext();
        context.setThreadLocalInfo();
        try {
            context.getSessionVariable().setTimeZone("Australia/Lord_Howe");
            TimestampTzLiteral date = new TimestampTzLiteral("2024-10-06 02:35:00.123456+11:00");
            TimestampTzLiteral origin = new TimestampTzLiteral("2024-10-05 02:15:00.123456+10:30");
            Assertions.assertEquals(new TimestampTzLiteral("2024-10-06 01:15:00.123456+10:30"),
                    TimeRoundSeries.hourFloor(date, new IntegerLiteral(1), origin));
            Assertions.assertEquals(new TimestampTzLiteral("2024-10-06 02:45:00.123456+11:00"),
                    TimeRoundSeries.hourCeil(date, new IntegerLiteral(1), origin));

            TimestampTzLiteral shifted = new TimestampTzLiteral("2024-10-06 02:45:00.123456+11:00");
            Assertions.assertEquals(shifted, TimeRoundSeries.minuteFloor(
                    new TimestampTzLiteral("2024-10-06 02:50:00.123456+11:00"), new IntegerLiteral(20), origin));
            Assertions.assertEquals(new TimestampTzLiteral("2024-10-06 02:35:00.123456+11:00"),
                    TimeRoundSeries.minuteCeil(new TimestampTzLiteral("2024-10-06 01:59:00.123456+10:30"),
                            new IntegerLiteral(20), origin));
            Assertions.assertEquals(shifted, TimeRoundSeries.hourCeil(shifted, new IntegerLiteral(1), origin));
            Assertions.assertEquals(shifted, TimeRoundSeries.minuteFloor(shifted, new IntegerLiteral(20), origin));

            // Several minute candidates are in the 44-minute, 30-second gap.
            context.getSessionVariable().setTimeZone("Africa/Monrovia");
            date = new TimestampTzLiteral("1972-01-07 00:44:40.123456Z");
            Assertions.assertEquals(new TimestampTzLiteral(TimeStampTzType.of(6), "1972-01-07 00:44:30Z"),
                    TimeRoundSeries.minuteFloor(date));
            Assertions.assertEquals(new TimestampTzLiteral(TimeStampTzType.of(6), "1972-01-07 00:44:00Z"),
                    TimeRoundSeries.secondFloor(date, new IntegerLiteral(60)));

            // The repeated hour keeps the input's second occurrence.
            context.getSessionVariable().setTimeZone("America/New_York");
            Assertions.assertEquals(new TimestampTzLiteral(TimeStampTzType.of(6), "2024-11-03 01:00:00-05:00"),
                    TimeRoundSeries.hourFloor(new TimestampTzLiteral("2024-11-03 01:35:00.123456-05:00")));
        } finally {
            ConnectContext.remove();
        }
    }

    @Test
    void testTimestampTzFutureRulesAndYearLimit() {
        ConnectContext context = new ConnectContext();
        context.setThreadLocalInfo();
        try {
            context.getSessionVariable().setTimeZone("Australia/Lord_Howe");
            Assertions.assertEquals(new TimestampTzLiteral("2824-10-06 02:35:00.123456+11:00"),
                    TimeRoundSeries.minuteCeil(new TimestampTzLiteral("2824-10-06 01:59:00.123456+10:30"),
                            new IntegerLiteral(20), new TimestampTzLiteral("2824-10-05 02:15:00.123456+10:30")));

            // Kathmandu has a fixed offset after 1986. Do not repeat its old gap.
            context.getSessionVariable().setTimeZone("Asia/Kathmandu");
            Assertions.assertEquals(new TimestampTzLiteral(TimeStampTzType.of(6), "2824-10-06 00:00:00+05:45"),
                    TimeRoundSeries.hourFloor(new TimestampTzLiteral("2824-10-06 00:20:00.123456+05:45")));

            context.getSessionVariable().setTimeZone("America/New_York");
            TimestampTzLiteral origin = new TimestampTzLiteral("9998-03-14 02:30:00.123456-04:00");
            TimestampTzLiteral shifted = new TimestampTzLiteral("9999-03-14 03:30:00.123456-04:00");
            // The ordinary ceil is in year 10000, but the shifted gap boundary is valid.
            Assertions.assertEquals(shifted, TimeRoundSeries.yearCeil(
                    new TimestampTzLiteral("9999-03-14 03:15:00.123456-04:00"), new IntegerLiteral(1), origin));
            Assertions.assertEquals(shifted, TimeRoundSeries.yearCeil(shifted, new IntegerLiteral(1), origin));
            // One microsecond after the last boundary has no in-range ceil.
            Assertions.assertThrows(AnalysisException.class, () -> TimeRoundSeries.yearCeil(
                    new TimestampTzLiteral("9999-03-14 03:30:00.123457-04:00"), new IntegerLiteral(1), origin));
        } finally {
            ConnectContext.remove();
        }
    }

}
