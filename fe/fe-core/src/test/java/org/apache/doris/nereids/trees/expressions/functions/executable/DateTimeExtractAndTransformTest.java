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
import org.apache.doris.nereids.trees.expressions.literal.BigIntLiteral;
import org.apache.doris.nereids.trees.expressions.literal.BooleanLiteral;
import org.apache.doris.nereids.trees.expressions.literal.DateTimeV2Literal;
import org.apache.doris.nereids.trees.expressions.literal.DateV2Literal;
import org.apache.doris.nereids.trees.expressions.literal.DecimalV3Literal;
import org.apache.doris.nereids.trees.expressions.literal.DoubleLiteral;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLiteral;
import org.apache.doris.nereids.trees.expressions.literal.SmallIntLiteral;
import org.apache.doris.nereids.trees.expressions.literal.StringLiteral;
import org.apache.doris.nereids.trees.expressions.literal.TimeStampNsLiteral;
import org.apache.doris.nereids.trees.expressions.literal.TimeV2Literal;
import org.apache.doris.nereids.trees.expressions.literal.TimestampTzLiteral;
import org.apache.doris.nereids.trees.expressions.literal.TinyIntLiteral;
import org.apache.doris.nereids.trees.expressions.literal.VarcharLiteral;
import org.apache.doris.nereids.types.DateTimeV2Type;
import org.apache.doris.qe.ConnectContext;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.LocalDateTime;

class DateTimeExtractAndTransformTest {
    @Test
    void testCalendarDiffAtMonthEnd() {
        assertCalendarDiff("2023-03-01 11:00:00", "2023-01-31 12:00:00", 1, 0, 0);
        assertCalendarDiff("2023-03-01 11:00:00", "2022-11-30 12:00:00", 3, 1, 0);
        assertCalendarDiff("2021-03-01 11:00:00", "2020-02-29 12:00:00", 12, 4, 1);
        assertCalendarDiff("2023-02-28 11:00:00", "2023-01-31 12:00:00", 0, 0, 0);
        assertCalendarDiff("2023-03-31 11:00:00", "2023-01-31 12:00:00", 1, 0, 0);
        assertCalendarDiff("2021-02-28 11:00:00", "2020-02-29 12:00:00", 11, 3, 0);
        assertCalendarDiff("2021-03-01 11:00:00", "2020-03-01 12:00:00", 11, 3, 0);
        assertCalendarDiff("2021-03-01 12:00:00", "2020-03-01 12:00:00", 12, 4, 1);
        Assertions.assertEquals(new BigIntLiteral(1), DateTimeExtractAndTransform.monthsDiff(
                new DateV2Literal("2023-03-01"), new DateTimeV2Literal("2023-01-31 12:00:00")));
        Assertions.assertEquals(new BigIntLiteral(-1), DateTimeExtractAndTransform.monthsDiff(
                new DateTimeV2Literal("2023-01-31 12:00:00"), new DateV2Literal("2023-03-01")));
    }

    private void assertCalendarDiff(String end, String start, long months, long quarters, long years) {
        // Check both argument positions, including the negative differences used by pruning.
        for (int sign : new int[] {1, -1}) {
            String left = sign == 1 ? end : start;
            String right = sign == 1 ? start : end;
            DateTimeV2Literal dt1 = new DateTimeV2Literal(left);
            DateTimeV2Literal dt2 = new DateTimeV2Literal(right);
            TimeStampNsLiteral ns1 = new TimeStampNsLiteral(left);
            TimeStampNsLiteral ns2 = new TimeStampNsLiteral(right);
            TimestampTzLiteral tz1 = new TimestampTzLiteral(left);
            TimestampTzLiteral tz2 = new TimestampTzLiteral(right);
            BigIntLiteral expectedMonths = new BigIntLiteral(sign * months);
            BigIntLiteral expectedQuarters = new BigIntLiteral(sign * quarters);
            BigIntLiteral expectedYears = new BigIntLiteral(sign * years);
            Assertions.assertEquals(expectedMonths, DateTimeExtractAndTransform.monthsDiff(dt1, dt2));
            Assertions.assertEquals(expectedMonths, DateTimeExtractAndTransform.monthsDiff(ns1, ns2));
            Assertions.assertEquals(expectedMonths, DateTimeExtractAndTransform.monthsDiff(tz1, tz2));
            Assertions.assertEquals(expectedQuarters, DateTimeExtractAndTransform.quartersDiff(dt1, dt2));
            Assertions.assertEquals(expectedQuarters, DateTimeExtractAndTransform.quartersDiff(ns1, ns2));
            Assertions.assertEquals(expectedQuarters, DateTimeExtractAndTransform.quartersDiff(tz1, tz2));
            Assertions.assertEquals(expectedYears, DateTimeExtractAndTransform.yearsDiff(dt1, dt2));
            Assertions.assertEquals(expectedYears, DateTimeExtractAndTransform.yearsDiff(ns1, ns2));
            Assertions.assertEquals(expectedYears, DateTimeExtractAndTransform.yearsDiff(tz1, tz2));
        }
    }

    @Test
    void testAdditionalTimestampNsCalendarFunctions() {
        TimeStampNsLiteral leapDay = new TimeStampNsLiteral("2024-02-29 12:34:56.123456789");
        Assertions.assertEquals(new SmallIntLiteral((short) 2004),
                DateTimeExtractAndTransform.yearOfWeek(
                        new TimeStampNsLiteral("2005-01-01 23:59:59.999999999")));
        Assertions.assertEquals(new IntegerLiteral(45296),
                DateTimeExtractAndTransform.timeToSec(leapDay));
        Assertions.assertEquals(new DoubleLiteral(1),
                DateTimeExtractAndTransform.monthsBetween(
                        new TimeStampNsLiteral("2024-03-31 23:59:59.999999999"),
                        new TimeStampNsLiteral("2024-02-29 00:00:00.000000001"),
                        BooleanLiteral.TRUE));
        Assertions.assertEquals(new DateV2Literal("2262-04-14"),
                DateTimeExtractAndTransform.nextDay(
                        TimeStampNsLiteral.getMaxValue(), new StringLiteral("MON")));
        Assertions.assertEquals(new DateV2Literal("1677-09-20"),
                DateTimeExtractAndTransform.previousDay(
                        TimeStampNsLiteral.getMinValue(), new StringLiteral("MON")));
    }

    @Test
    void testUnixTimestampMatchesBeDstTransitionPolicy() {
        ConnectContext context = new ConnectContext();
        context.getSessionVariable().setTimeZone("America/New_York");
        context.setThreadLocalInfo();
        try {
            DecimalV3Literal gap = (DecimalV3Literal) DateTimeExtractAndTransform.unixTimestamp(
                    new TimeStampNsLiteral("2024-03-10 02:30:00.123456789"));
            Assertions.assertEquals(new BigDecimal("1710055800.123456789"), gap.getValue());

            DecimalV3Literal overlap = (DecimalV3Literal) DateTimeExtractAndTransform.unixTimestamp(
                    new TimeStampNsLiteral("2024-11-03 01:30:00.123456789"));
            Assertions.assertEquals(new BigDecimal("1730611800.123456789"), overlap.getValue());
        } finally {
            ConnectContext.remove();
        }
    }

    @Test
    void testSpecialDateWeeks() {
        // test week/yearweek for 0000-01-01/02
        LocalDateTime time1 = LocalDateTime.of(0, 1, 1, 0, 0, 0, 0);
        Assertions.assertEquals(new TinyIntLiteral((byte) 1), DateTimeExtractAndTransform.week(time1, 0));
        Assertions.assertEquals(new TinyIntLiteral((byte) 0), DateTimeExtractAndTransform.week(time1, 1));
        Assertions.assertEquals(new TinyIntLiteral((byte) 1), DateTimeExtractAndTransform.week(time1, 2));
        Assertions.assertEquals(new TinyIntLiteral((byte) 52), DateTimeExtractAndTransform.week(time1, 3));
        Assertions.assertEquals(new TinyIntLiteral((byte) 1), DateTimeExtractAndTransform.week(time1, 4));
        Assertions.assertEquals(new TinyIntLiteral((byte) 0), DateTimeExtractAndTransform.week(time1, 5));
        Assertions.assertEquals(new TinyIntLiteral((byte) 1), DateTimeExtractAndTransform.week(time1, 6));
        Assertions.assertEquals(new TinyIntLiteral((byte) 52), DateTimeExtractAndTransform.week(time1, 7));

        Assertions.assertEquals(new TinyIntLiteral((byte) 1), DateTimeExtractAndTransform.yearWeek(time1, 0));
        Assertions.assertEquals(new TinyIntLiteral((byte) 0), DateTimeExtractAndTransform.yearWeek(time1, 1));
        Assertions.assertEquals(new TinyIntLiteral((byte) 1), DateTimeExtractAndTransform.yearWeek(time1, 2));
        Assertions.assertEquals(new TinyIntLiteral((byte) 52), DateTimeExtractAndTransform.yearWeek(time1, 3));
        Assertions.assertEquals(new TinyIntLiteral((byte) 1), DateTimeExtractAndTransform.yearWeek(time1, 4));
        Assertions.assertEquals(new TinyIntLiteral((byte) 0), DateTimeExtractAndTransform.yearWeek(time1, 5));
        Assertions.assertEquals(new TinyIntLiteral((byte) 1), DateTimeExtractAndTransform.yearWeek(time1, 6));
        Assertions.assertEquals(new TinyIntLiteral((byte) 52), DateTimeExtractAndTransform.yearWeek(time1, 7));

        LocalDateTime time2 = LocalDateTime.of(0, 1, 2, 0, 0, 0, 0);
        Assertions.assertEquals(new TinyIntLiteral((byte) 1), DateTimeExtractAndTransform.week(time2, 0));
        Assertions.assertEquals(new TinyIntLiteral((byte) 1), DateTimeExtractAndTransform.week(time2, 1));
        Assertions.assertEquals(new TinyIntLiteral((byte) 1), DateTimeExtractAndTransform.week(time2, 2));
        Assertions.assertEquals(new TinyIntLiteral((byte) 1), DateTimeExtractAndTransform.week(time2, 3));
        Assertions.assertEquals(new TinyIntLiteral((byte) 1), DateTimeExtractAndTransform.week(time2, 4));
        Assertions.assertEquals(new TinyIntLiteral((byte) 1), DateTimeExtractAndTransform.week(time2, 5));
        Assertions.assertEquals(new TinyIntLiteral((byte) 1), DateTimeExtractAndTransform.week(time2, 6));
        Assertions.assertEquals(new TinyIntLiteral((byte) 1), DateTimeExtractAndTransform.week(time2, 7));

        Assertions.assertEquals(new TinyIntLiteral((byte) 1), DateTimeExtractAndTransform.yearWeek(time2, 0));
        Assertions.assertEquals(new TinyIntLiteral((byte) 1), DateTimeExtractAndTransform.yearWeek(time2, 1));
        Assertions.assertEquals(new TinyIntLiteral((byte) 1), DateTimeExtractAndTransform.yearWeek(time2, 2));
        Assertions.assertEquals(new TinyIntLiteral((byte) 1), DateTimeExtractAndTransform.yearWeek(time2, 3));
        Assertions.assertEquals(new TinyIntLiteral((byte) 1), DateTimeExtractAndTransform.yearWeek(time2, 4));
        Assertions.assertEquals(new TinyIntLiteral((byte) 1), DateTimeExtractAndTransform.yearWeek(time2, 5));
        Assertions.assertEquals(new TinyIntLiteral((byte) 1), DateTimeExtractAndTransform.yearWeek(time2, 6));
        Assertions.assertEquals(new TinyIntLiteral((byte) 1), DateTimeExtractAndTransform.yearWeek(time2, 7));
    }

    @Test
    void testSpecialDates() {
        DateTimeV2Literal dt1 = new DateTimeV2Literal(0, 1, 1, 0, 0, 0);
        DateTimeV2Literal dt2 = new DateTimeV2Literal(0, 1, 2, 0, 0, 0);
        DateTimeV2Literal dt3 = new DateTimeV2Literal(0, 1, 3, 0, 0, 0);
        DateTimeV2Literal dt4 = new DateTimeV2Literal(0, 1, 4, 0, 0, 0);
        DateTimeV2Literal dt5 = new DateTimeV2Literal(0, 1, 5, 0, 0, 0);
        DateTimeV2Literal dt6 = new DateTimeV2Literal(0, 1, 6, 0, 0, 0);
        DateTimeV2Literal dt7 = new DateTimeV2Literal(0, 1, 7, 0, 0, 0);
        DateTimeV2Literal dt8 = new DateTimeV2Literal(0, 1, 8, 0, 0, 0);
        DateTimeV2Literal dtx1 = new DateTimeV2Literal(0, 2, 27, 0, 0, 0);
        DateTimeV2Literal dtx2 = new DateTimeV2Literal(0, 2, 28, 0, 0, 0);
        DateTimeV2Literal dtx3 = new DateTimeV2Literal(0, 3, 1, 0, 0, 0);
        DateTimeV2Literal dtx4 = new DateTimeV2Literal(0, 3, 2, 0, 0, 0);

        Assertions.assertEquals(new TinyIntLiteral((byte) 1), DateTimeExtractAndTransform.dayOfWeek(dt1));
        Assertions.assertEquals(new TinyIntLiteral((byte) 2), DateTimeExtractAndTransform.dayOfWeek(dt2));
        Assertions.assertEquals(new TinyIntLiteral((byte) 3), DateTimeExtractAndTransform.dayOfWeek(dt3));
        Assertions.assertEquals(new TinyIntLiteral((byte) 4), DateTimeExtractAndTransform.dayOfWeek(dt4));
        Assertions.assertEquals(new TinyIntLiteral((byte) 5), DateTimeExtractAndTransform.dayOfWeek(dt5));
        Assertions.assertEquals(new TinyIntLiteral((byte) 6), DateTimeExtractAndTransform.dayOfWeek(dt6));
        Assertions.assertEquals(new TinyIntLiteral((byte) 7), DateTimeExtractAndTransform.dayOfWeek(dt7));
        Assertions.assertEquals(new TinyIntLiteral((byte) 1), DateTimeExtractAndTransform.dayOfWeek(dt8));
        Assertions.assertEquals(new TinyIntLiteral((byte) 2), DateTimeExtractAndTransform.dayOfWeek(dtx1));
        Assertions.assertEquals(new TinyIntLiteral((byte) 3), DateTimeExtractAndTransform.dayOfWeek(dtx2));
        Assertions.assertEquals(new TinyIntLiteral((byte) 4), DateTimeExtractAndTransform.dayOfWeek(dtx3));
        Assertions.assertEquals(new TinyIntLiteral((byte) 5), DateTimeExtractAndTransform.dayOfWeek(dtx4));

        Assertions.assertEquals(new SmallIntLiteral((short) 1), DateTimeExtractAndTransform.dayOfYear(dt1));
        Assertions.assertEquals(new SmallIntLiteral((short) 2), DateTimeExtractAndTransform.dayOfYear(dt2));
        Assertions.assertEquals(new SmallIntLiteral((short) 3), DateTimeExtractAndTransform.dayOfYear(dt3));
        Assertions.assertEquals(new SmallIntLiteral((short) 4), DateTimeExtractAndTransform.dayOfYear(dt4));
        Assertions.assertEquals(new SmallIntLiteral((short) 5), DateTimeExtractAndTransform.dayOfYear(dt5));
        Assertions.assertEquals(new SmallIntLiteral((short) 6), DateTimeExtractAndTransform.dayOfYear(dt6));
        Assertions.assertEquals(new SmallIntLiteral((short) 7), DateTimeExtractAndTransform.dayOfYear(dt7));
        Assertions.assertEquals(new SmallIntLiteral((short) 8), DateTimeExtractAndTransform.dayOfYear(dt8));
        Assertions.assertEquals(new SmallIntLiteral((short) 58), DateTimeExtractAndTransform.dayOfYear(dtx1));
        Assertions.assertEquals(new SmallIntLiteral((short) 59), DateTimeExtractAndTransform.dayOfYear(dtx2));
        Assertions.assertEquals(new SmallIntLiteral((short) 60), DateTimeExtractAndTransform.dayOfYear(dtx3));
        Assertions.assertEquals(new SmallIntLiteral((short) 61), DateTimeExtractAndTransform.dayOfYear(dtx4));

        Assertions.assertEquals(new TinyIntLiteral((byte) 52), DateTimeExtractAndTransform.weekOfYear(dt1));
        Assertions.assertEquals(new TinyIntLiteral((byte) 1), DateTimeExtractAndTransform.weekOfYear(dt2));
        Assertions.assertEquals(new TinyIntLiteral((byte) 1), DateTimeExtractAndTransform.weekOfYear(dt3));
        Assertions.assertEquals(new TinyIntLiteral((byte) 1), DateTimeExtractAndTransform.weekOfYear(dt4));
        Assertions.assertEquals(new TinyIntLiteral((byte) 1), DateTimeExtractAndTransform.weekOfYear(dt5));
        Assertions.assertEquals(new TinyIntLiteral((byte) 1), DateTimeExtractAndTransform.weekOfYear(dt6));
        Assertions.assertEquals(new TinyIntLiteral((byte) 1), DateTimeExtractAndTransform.weekOfYear(dt7));
        Assertions.assertEquals(new TinyIntLiteral((byte) 1), DateTimeExtractAndTransform.weekOfYear(dt8));
        Assertions.assertEquals(new TinyIntLiteral((byte) 9), DateTimeExtractAndTransform.weekOfYear(dtx1));
        Assertions.assertEquals(new TinyIntLiteral((byte) 9), DateTimeExtractAndTransform.weekOfYear(dtx2));
        Assertions.assertEquals(new TinyIntLiteral((byte) 9), DateTimeExtractAndTransform.weekOfYear(dtx3));
        Assertions.assertEquals(new TinyIntLiteral((byte) 9), DateTimeExtractAndTransform.weekOfYear(dtx4));
    }

    @Test
    void testDateTruncScale() {
        DateTimeV2Literal literal = new DateTimeV2Literal(DateTimeV2Type.of(3), 2025, 9, 25, 14, 57, 36, 123);
        StringLiteral unit = new StringLiteral("HOUR");
        DateTimeV2Literal result = (DateTimeV2Literal) DateTimeExtractAndTransform.dateTrunc(literal, unit);
        Assertions.assertEquals(3, result.getScale());
        result = (DateTimeV2Literal) DateTimeExtractAndTransform.dateTrunc(unit, literal);
        Assertions.assertEquals(3, result.getScale());
    }

    @Test
    void testFromSecondSacle() {
        BigIntLiteral second = new BigIntLiteral(10000);
        DateTimeV2Literal result;
        result = (DateTimeV2Literal) DateTimeExtractAndTransform.fromSecond(second);
        Assertions.assertEquals(0, result.getScale());
        result = (DateTimeV2Literal) DateTimeExtractAndTransform.fromMilliSecond(second);
        Assertions.assertEquals(3, result.getScale());
        result = (DateTimeV2Literal) DateTimeExtractAndTransform.fromMicroSecond(second);
        Assertions.assertEquals(6, result.getScale());
    }

    @Test
    public void testFromUnixTimeNegativeThrows() {
        BigIntLiteral negative = new BigIntLiteral(-1L);
        Assertions.assertThrows(AnalysisException.class,
                () -> DateTimeExtractAndTransform.fromUnixTime(negative));
    }

    @Test
    public void testFromUnixTimeOutOfRangeThrows() {
        BigDecimal big = new BigDecimal("253402272000000000");
        DecimalV3Literal dec = new DecimalV3Literal(big);
        Assertions.assertThrows(AnalysisException.class,
                () -> DateTimeExtractAndTransform.fromUnixTime(dec));
        Assertions.assertThrows(AnalysisException.class,
                () -> DateTimeExtractAndTransform.fromUnixTime(new BigIntLiteral(Long.MAX_VALUE)));
        Assertions.assertThrows(AnalysisException.class,
                () -> DateTimeExtractAndTransform.fromUnixTime(
                        new DecimalV3Literal(new BigDecimal("100000000000000000000"))));
    }

    @Test
    void testFromUnixTimeNanosecondFractionFormats() {
        VarcharLiteral microsecondFormat = new VarcharLiteral("%s.%f");
        Assertions.assertEquals(new VarcharLiteral("00.000000"),
                DateTimeExtractAndTransform.fromUnixTime(
                        new DecimalV3Literal(new BigDecimal("0.000000001")), microsecondFormat));
        Assertions.assertEquals(new VarcharLiteral("00.123456"),
                DateTimeExtractAndTransform.fromUnixTime(
                        new DecimalV3Literal(new BigDecimal("0.123456499")), microsecondFormat));
        Assertions.assertEquals(new VarcharLiteral("00.123457"),
                DateTimeExtractAndTransform.fromUnixTime(
                        new DecimalV3Literal(new BigDecimal("0.123456500")), microsecondFormat));
        Assertions.assertEquals(new VarcharLiteral("01.000000"),
                DateTimeExtractAndTransform.fromUnixTime(
                        new DecimalV3Literal(new BigDecimal("0.999999500")), microsecondFormat));

        Assertions.assertEquals(new VarcharLiteral("00.999999500"),
                DateTimeExtractAndTransform.fromUnixTime(
                        new DecimalV3Literal(new BigDecimal("0.999999500")),
                        new VarcharLiteral("%s.%n")));
        Assertions.assertThrows(AnalysisException.class,
                () -> DateTimeExtractAndTransform.fromUnixTime(
                        new DecimalV3Literal(new BigDecimal("0.999999500")),
                        new VarcharLiteral("%s.%f|%n")));
    }

    @Test
    void testConvertTzDstTransition() {
        // Move gap input forward by the gap length. Keep the fraction.
        Assertions.assertEquals(
                new DateTimeV2Literal("2021-03-28 01:15:00.123456"),
                DateTimeExtractAndTransform.convertTz(
                        new DateTimeV2Literal("2021-03-28 02:15:00.123456"),
                        new VarcharLiteral("Europe/Paris"),
                        new VarcharLiteral("UTC")));
        Assertions.assertEquals(
                new DateTimeV2Literal("2021-03-28 01:00:00"),
                DateTimeExtractAndTransform.convertTz(
                        new DateTimeV2Literal("2021-03-28 02:00:00"),
                        new VarcharLiteral("Europe/Paris"),
                        new VarcharLiteral("UTC")));
        Assertions.assertEquals(
                new DateTimeV2Literal("2021-03-28 01:00:00"),
                DateTimeExtractAndTransform.convertTz(
                        new DateTimeV2Literal("2021-03-28 03:00:00"),
                        new VarcharLiteral("Europe/Paris"),
                        new VarcharLiteral("UTC")));
        Assertions.assertEquals(
                new TimeStampNsLiteral("2024-10-05 15:45:00.123456789"),
                DateTimeExtractAndTransform.convertTz(
                        new TimeStampNsLiteral("2024-10-06 02:15:00.123456789"),
                        new VarcharLiteral("Australia/Lord_Howe"),
                        new VarcharLiteral("UTC")));
        // Fall overlap uses the pre-transition offset.
        Assertions.assertEquals(
                new DateTimeV2Literal("2021-10-31 00:15:00"),
                DateTimeExtractAndTransform.convertTz(
                        new DateTimeV2Literal("2021-10-31 02:15:00"),
                        new VarcharLiteral("Europe/Paris"),
                        new VarcharLiteral("UTC")));
        Assertions.assertEquals(
                new DateTimeV2Literal("2021-10-31 00:00:00"),
                DateTimeExtractAndTransform.convertTz(
                        new DateTimeV2Literal("2021-10-31 02:00:00"),
                        new VarcharLiteral("Europe/Paris"),
                        new VarcharLiteral("UTC")));
        Assertions.assertEquals(
                new DateTimeV2Literal("2021-10-31 02:00:00"),
                DateTimeExtractAndTransform.convertTz(
                        new DateTimeV2Literal("2021-10-31 03:00:00"),
                        new VarcharLiteral("Europe/Paris"),
                        new VarcharLiteral("UTC")));
    }

    // from_second and from_millisecond widen their argument to microseconds BEFORE the range
    // check in fromMicroSecond runs. Without an overflow-checked multiply the product wraps back
    // into the accepted range and folds to a bogus datetime instead of reporting the argument as
    // out of range: 18446744073710 * 1_000_000 wraps to 448384, and 18446744073709552 * 1000
    // wraps to 384. The BE rejects both, so only FE constant folding disagreed.
    @Test
    void testFromSecondRejectsOverflowingArgument() {
        Assertions.assertThrows(AnalysisException.class,
                () -> DateTimeExtractAndTransform.fromSecond(new BigIntLiteral(18446744073710L)));
        Assertions.assertThrows(AnalysisException.class,
                () -> DateTimeExtractAndTransform.fromSecond(new BigIntLiteral(Long.MAX_VALUE)));

        Assertions.assertThrows(AnalysisException.class,
                () -> DateTimeExtractAndTransform.fromMilliSecond(new BigIntLiteral(18446744073709552L)));
        Assertions.assertThrows(AnalysisException.class,
                () -> DateTimeExtractAndTransform.fromMilliSecond(new BigIntLiteral(Long.MAX_VALUE)));
    }

    // The pre-existing range check must keep rejecting a value that is out of range without
    // overflowing, and negative arguments must still be rejected.
    @Test
    void testFromSecondStillRejectsOutOfRangeArgument() {
        Assertions.assertThrows(AnalysisException.class,
                () -> DateTimeExtractAndTransform.fromSecond(new BigIntLiteral(253402272000L)));
        Assertions.assertThrows(AnalysisException.class,
                () -> DateTimeExtractAndTransform.fromSecond(new BigIntLiteral(-20L)));
        Assertions.assertThrows(AnalysisException.class,
                () -> DateTimeExtractAndTransform.fromMilliSecond(new BigIntLiteral(-20L)));
    }

    // In-range arguments must still fold. The exact datetime depends on the session time zone,
    // so this only asserts that folding happens and produces a datetime literal.
    @Test
    void testFromSecondStillFoldsInRangeArgument() {
        Assertions.assertInstanceOf(DateTimeV2Literal.class,
                DateTimeExtractAndTransform.fromSecond(new BigIntLiteral(0L)));
        Assertions.assertInstanceOf(DateTimeV2Literal.class,
                DateTimeExtractAndTransform.fromSecond(new BigIntLiteral(1735689600L)));
        Assertions.assertInstanceOf(DateTimeV2Literal.class,
                DateTimeExtractAndTransform.fromMilliSecond(new BigIntLiteral(1735689600000L)));
        Assertions.assertInstanceOf(DateTimeV2Literal.class,
                DateTimeExtractAndTransform.fromMicroSecond(new BigIntLiteral(1735689600000000L)));
    }

    @Test
    void testMakeTimeClampsMinimumBigIntHour() {
        BigIntLiteral minHour = new BigIntLiteral(Long.MIN_VALUE);
        BigIntLiteral zero = new BigIntLiteral(0);
        Assertions.assertEquals("-838:59:59", ((TimeV2Literal) DateTimeExtractAndTransform.makeTime(
                minHour, zero, zero)).getStringValue());
        Assertions.assertEquals("-838:59:59.000000", ((TimeV2Literal) DateTimeExtractAndTransform.makeTime(
                minHour, zero, new DoubleLiteral(0.0))).getStringValue());
        Assertions.assertEquals("838:59:59", ((TimeV2Literal) DateTimeExtractAndTransform.makeTime(
                new BigIntLiteral(Long.MAX_VALUE), zero, zero)).getStringValue());
        Assertions.assertEquals("-838:00:00", ((TimeV2Literal) DateTimeExtractAndTransform.makeTime(
                new BigIntLiteral(-838), zero, zero)).getStringValue());
    }
}
