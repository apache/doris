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
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.types.BigIntType;
import org.apache.doris.nereids.types.DateTimeType;
import org.apache.doris.nereids.types.DateTimeV2Type;
import org.apache.doris.nereids.types.DateType;
import org.apache.doris.nereids.types.DateV2Type;
import org.apache.doris.nereids.types.DoubleType;
import org.apache.doris.nereids.types.FloatType;
import org.apache.doris.nereids.types.IntegerType;
import org.apache.doris.nereids.types.LargeIntType;
import org.apache.doris.nereids.types.SmallIntType;
import org.apache.doris.nereids.types.StringType;
import org.apache.doris.nereids.types.TimeStampNsType;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;

import java.util.function.Consumer;

class DateLiteralTest {
    @Test
    void reject() {
        Assertions.assertThrows(AnalysisException.class, () -> new DateLiteral("2022-01-01 24:00:00.000000"));
        Assertions.assertThrows(AnalysisException.class, () -> new DateLiteral("2022-01-01 00:60:00.000000"));
        Assertions.assertThrows(AnalysisException.class, () -> new DateLiteral("2022-01-01 00:00:60.000000"));
    }

    @Test
    void testNormalize() {
        String s = DateLiteral.normalize("2021-5").get();
        Assertions.assertEquals("2021-05", s);
        s = DateLiteral.normalize("2021-5-1").get();
        Assertions.assertEquals("2021-05-01", s);
        s = DateLiteral.normalize("2021-5-01").get();
        Assertions.assertEquals("2021-05-01", s);

        s = DateLiteral.normalize("2021-5-01 0:0:0").get();
        Assertions.assertEquals("2021-05-01 00:00:00", s);
        s = DateLiteral.normalize("2021-5-01 0:0:0.001").get();
        Assertions.assertEquals("2021-05-01 00:00:00.001", s);
        s = DateLiteral.normalize("2021-5-01 0:0:0.12345678").get();
        Assertions.assertEquals("2021-05-01 00:00:00.1234567", s);
        s = DateLiteral.normalize("2021-5-1    Asia/Shanghai").get();
        Assertions.assertEquals("2021-05-01Asia/Shanghai", s);
        s = DateLiteral.normalize("2021-5-1 0:0:0.12345678   Asia/Shanghai").get();
        Assertions.assertEquals("2021-05-01 00:00:00.1234567Asia/Shanghai", s);
    }

    @Test
    void testDate() {
        new DateLiteral("220101");
        new DateLiteral("22-01-01");
        new DateLiteral("22-01-1");
        new DateLiteral("22-1-1");

        new DateLiteral("2022-01-01");
        new DateLiteral("2022-01-1");
        new DateLiteral("2022-1-1");
        new DateLiteral("20220101");

        Assertions.assertThrows(AnalysisException.class, () -> new DateLiteral("-01-01"));
    }

    @Test
    @Disabled
    void testZone() {
        // new DateLiteral("2022-01-01Z");
        // new DateLiteral("2022-01-01UTC");
        // new DateLiteral("2022-01-01GMT");
        new DateLiteral("2022-01-01UTC+08");
        new DateLiteral("2022-01-01UTC-06");
        new DateLiteral("2022-01-01UTC+08:00");
        new DateLiteral("2022-01-01UTC-06:00");
        new DateLiteral("2022-01-01Europe/London");
    }

    @Test
    @Disabled
    void testOffset() {
        new DateLiteral("2022-01-01+01:00:00");
        new DateLiteral("2022-01-01+01:00");
        new DateLiteral("2022-01-01+01");
        new DateLiteral("2022-01-01+1:0:0");
        new DateLiteral("2022-01-01+1:0");
        new DateLiteral("2022-01-01+1");

        new DateLiteral("2022-01-01-01:00:00");
        new DateLiteral("2022-01-01-01:00");
        new DateLiteral("2022-01-01-1:0:0");
        new DateLiteral("2022-01-01-1:0");
    }

    @Test
    void testIrregularDate() {
        Consumer<DateLiteral> assertFunc = (DateLiteral dateLiteral) -> {
            Assertions.assertEquals("2016-07-02", dateLiteral.toString());
        };
        DateLiteral dateLiteral;

        dateLiteral = new DateLiteral("2016-07-02");
        assertFunc.accept(dateLiteral);

        dateLiteral = new DateLiteral("2016-7-02");
        assertFunc.accept(dateLiteral);
        dateLiteral = new DateLiteral("2016-07-2");
        assertFunc.accept(dateLiteral);
        dateLiteral = new DateLiteral("2016-7-2");
        assertFunc.accept(dateLiteral);

        dateLiteral = new DateLiteral("2016-07-02");
        assertFunc.accept(dateLiteral);
        dateLiteral = new DateLiteral("2016-07-2");
        assertFunc.accept(dateLiteral);
        dateLiteral = new DateLiteral("2016-7-02");
        assertFunc.accept(dateLiteral);
        dateLiteral = new DateLiteral("2016-7-2");
        assertFunc.accept(dateLiteral);
    }

    @Test
    void testWrongPunctuationDate() {
        Assertions.assertThrows(AnalysisException.class, () -> new DateTimeV2Literal("2020€02€01"));
        Assertions.assertThrows(AnalysisException.class, () -> new DateTimeV2Literal("2020【02】01"));
    }

    @Test
    void testPunctuationDate() {
        new DateLiteral("2020!02!01");
        new DateLiteral("2020@02@01");
        new DateLiteral("2020#02#01");
        new DateLiteral("2020$02$01");
        new DateLiteral("2020%02%01");
        new DateLiteral("2020^02^01");
        new DateLiteral("2020&02&01");
        new DateLiteral("2020*02*01");
        new DateLiteral("2020(02(01");
        new DateLiteral("2020)02)01");
        new DateLiteral("2020-02-01");
        new DateLiteral("2020+02+01");
        new DateLiteral("2020=02=01");
        new DateLiteral("2020_02_01");
        new DateLiteral("2020{02{01");
        new DateLiteral("2020}02}01");
        new DateLiteral("2020[02[01");
        new DateLiteral("2020]02]01");
        new DateLiteral("2020|02|01");
        new DateLiteral("2020\\02\\01");
        new DateLiteral("2020:02:01");
        new DateLiteral("2020;02;01");
        new DateLiteral("2020\"02\"01");
        new DateLiteral("2020'02'01");
        new DateLiteral("2020<02<01");
        new DateLiteral("2020>02>01");
        new DateLiteral("2020,02,01");
        new DateLiteral("2020.02.01");
        new DateLiteral("2020?02?01");
        new DateLiteral("2020/02/01");
        new DateLiteral("2020~02~01");
        new DateLiteral("2020`02`01");
    }

    @Test
    void testPunctuationDateTime() {
        new DateLiteral("2020!02!01 00!00!00");
        new DateLiteral("2020@02@01 00@00@00");
        new DateLiteral("2020#02#01 00#00#00");
        new DateLiteral("2020$02$01 00$00$00");
        new DateLiteral("2020%02%01 00%00%00");
        new DateLiteral("2020^02^01 00^00^00");
        new DateLiteral("2020&02&01 00&00&00");
        new DateLiteral("2020*02*01 00*00*00");
        new DateLiteral("2020(02(01 00(00(00");
        new DateLiteral("2020)02)01 00)00)00");
        new DateLiteral("2020-02-01 00-00-00");
        new DateLiteral("2020+02+01 00+00+00");
        new DateLiteral("2020=02=01 00=00=00");
        new DateLiteral("2020_02_01 00_00_00");
        new DateLiteral("2020{02{01 00{00{00");
        new DateLiteral("2020}02}01 00}00}00");
        new DateLiteral("2020[02[01 00[00[00");
        new DateLiteral("2020]02]01 00]00]00");
        new DateLiteral("2020|02|01 00|00|00");
        new DateLiteral("2020\\02\\01 00\\00\\00");
        new DateLiteral("2020:02:01 00:00:00");
        new DateLiteral("2020;02;01 00;00;00");
        new DateLiteral("2020\"02\"01 00\"00\"00");
        new DateLiteral("2020'02'01 00'00'00");
        new DateLiteral("2020<02<01 00<00<00");
        new DateLiteral("2020>02>01 00>00>00");
        new DateLiteral("2020,02,01 00,00,00");
        new DateLiteral("2020.02.01 00.00.00");
        new DateLiteral("2020?02?01 00?00?00");
        new DateLiteral("2020/02/01 00/00/00");
        new DateLiteral("2020~02~01 00~00~00");
        new DateLiteral("2020`02`01 00`00`00");
    }

    @Test
    void testPoint() {
        new DateLiteral("2020.02.01");
        new DateLiteral("2020.02.01 00.00.00");
        new DateTimeV2Literal("2020.02.01 00.00.00.1");
        new DateTimeV2Literal("2020.02.01 00.00.00.000001");
        new DateTimeV2Literal("2020.02.01 00.00.00.0000001");
    }

    @Test
    void testTimeStampNsseconds() {
        Assertions.assertFalse(DateTimeLiteral.class.isAssignableFrom(TimeStampNsLiteral.class));
        TimeStampNsLiteral nanoseconds =
                new TimeStampNsLiteral("1970-01-01 00:00:00.123456789");
        Assertions.assertEquals(TimeStampNsType.INSTANCE, nanoseconds.getDataType());
        Assertions.assertEquals(123456789, nanoseconds.getNanoSecond());
        Assertions.assertEquals("1970-01-01 00:00:00.123456789",
                nanoseconds.getStringValue());
        Assertions.assertEquals("1970-01-01 00:00:00.123456789",
                nanoseconds.toLegacyLiteral().getStringValue());
        Assertions.assertInstanceOf(org.apache.doris.analysis.TimeStampNsLiteral.class,
                nanoseconds.toLegacyLiteral());

        TimeStampNsLiteral rounded = new TimeStampNsLiteral("1970-01-01 00:00:00.12345675");
        Assertions.assertEquals("1970-01-01 00:00:00.123456750",
                rounded.getStringValue());

        TimeStampNsLiteral scale7 = new TimeStampNsLiteral("1969-12-31 23:59:59.99999994");
        Assertions.assertEquals("1969-12-31 23:59:59.999999940",
                scale7.getStringValue());
        TimeStampNsLiteral scale8 = new TimeStampNsLiteral("1969-12-31 23:59:59.999999995");
        Assertions.assertEquals("1969-12-31 23:59:59.999999995",
                scale8.getStringValue());
        for (String value : new String[] {
                "2024-02-29 12:34:56.1234567",
                "2024-02-29 12:34:56.12345678",
                "2024-02-29 12:34:56.123456789"}) {
            DateTimeV2Type inferredType = DateTimeV2Type.forTypeFromString(value);
            Assertions.assertEquals(DateTimeV2Type.MAX_SCALE, inferredType.getScale());
            Assertions.assertFalse(inferredType.isTimeStampNsType());
        }

        Assertions.assertDoesNotThrow(() ->
                new TimeStampNsLiteral("1677-09-21 00:12:43.145224192"));
        Assertions.assertDoesNotThrow(() ->
                new TimeStampNsLiteral("2262-04-11 23:47:16.854775807"));
        Assertions.assertEquals(Long.MIN_VALUE,
                new TimeStampNsLiteral("1677-09-21 00:12:43.145224192")
                        .toLegacyLiteral().getRealValue());
        Assertions.assertEquals(Long.MAX_VALUE,
                new TimeStampNsLiteral("2262-04-11 23:47:16.854775807")
                        .toLegacyLiteral().getRealValue());
        Assertions.assertThrows(AnalysisException.class, () ->
                new TimeStampNsLiteral("1677-09-21 00:12:43.145224191"));
        Assertions.assertThrows(AnalysisException.class, () ->
                new TimeStampNsLiteral("2262-04-11 23:47:16.854775808"));
    }

    @Test
    void testSuffixSpace() {
        new DateLiteral("2016-07-02  ");
        new DateLiteral("2016-07-02 00:00:00  ");
    }

    @Test
    void testUncheckedCastTo() {
        DateLiteral v1 = new DateLiteral(2025, 7, 23);
        Expression expression = v1.uncheckedCastTo(IntegerType.INSTANCE);
        Assertions.assertInstanceOf(IntegerLiteral.class, expression);
        Assertions.assertEquals(20250723, ((IntegerLiteral) expression).getValue().intValue());

        expression = v1.uncheckedCastTo(BigIntType.INSTANCE);
        Assertions.assertInstanceOf(BigIntLiteral.class, expression);
        Assertions.assertEquals(20250723, ((BigIntLiteral) expression).getValue().intValue());

        expression = v1.uncheckedCastTo(LargeIntType.INSTANCE);
        Assertions.assertInstanceOf(LargeIntLiteral.class, expression);
        Assertions.assertEquals(20250723, ((LargeIntLiteral) expression).getValue().intValue());

        expression = v1.uncheckedCastTo(FloatType.INSTANCE);
        Assertions.assertInstanceOf(FloatLiteral.class, expression);
        Assertions.assertEquals(20250723, ((FloatLiteral) expression).getValue().floatValue());

        expression = v1.uncheckedCastTo(DoubleType.INSTANCE);
        Assertions.assertInstanceOf(DoubleLiteral.class, expression);
        Assertions.assertEquals(20250723, ((DoubleLiteral) expression).getValue().doubleValue());

        expression = v1.uncheckedCastTo(DateTimeType.INSTANCE);
        Assertions.assertInstanceOf(DateTimeLiteral.class, expression);
        DateTimeLiteral datetime = (DateTimeLiteral) expression;
        Assertions.assertEquals(2025, datetime.year);
        Assertions.assertEquals(7, datetime.month);
        Assertions.assertEquals(23, datetime.day);
        Assertions.assertEquals(0, datetime.hour);
        Assertions.assertEquals(0, datetime.minute);
        Assertions.assertEquals(0, datetime.second);
        Assertions.assertEquals(0, datetime.microSecond);

        expression = v1.uncheckedCastTo(DateTimeV2Type.MAX);
        Assertions.assertInstanceOf(DateTimeV2Literal.class, expression);
        DateTimeV2Literal datetime2 = (DateTimeV2Literal) expression;
        Assertions.assertEquals(2025, datetime2.year);
        Assertions.assertEquals(7, datetime2.month);
        Assertions.assertEquals(23, datetime2.day);
        Assertions.assertEquals(0, datetime2.hour);
        Assertions.assertEquals(0, datetime2.minute);
        Assertions.assertEquals(0, datetime2.second);
        Assertions.assertEquals(0, datetime2.microSecond);

        expression = v1.uncheckedCastTo(DateV2Type.INSTANCE);
        Assertions.assertInstanceOf(DateV2Literal.class, expression);
        DateV2Literal date2 = (DateV2Literal) expression;
        Assertions.assertEquals(2025, date2.year);
        Assertions.assertEquals(7, date2.month);
        Assertions.assertEquals(23, date2.day);

        DateV2Literal v2 = new DateV2Literal(2025, 7, 23);
        expression = v2.uncheckedCastTo(DateType.INSTANCE);
        Assertions.assertInstanceOf(DateLiteral.class, expression);
        DateLiteral date = (DateLiteral) expression;
        Assertions.assertEquals(2025, date.year);
        Assertions.assertEquals(7, date.month);
        Assertions.assertEquals(23, date.day);

        Assertions.assertThrows(AnalysisException.class, () -> v2.uncheckedCastTo(SmallIntType.INSTANCE));

        // to string
        expression = v1.uncheckedCastTo(StringType.INSTANCE);
        Assertions.assertInstanceOf(StringLiteral.class, expression);
        Assertions.assertEquals("2025-07-23", ((StringLiteral) expression).value);

        v1 = new DateLiteral(201, 7, 23);
        expression = v1.uncheckedCastTo(StringType.INSTANCE);
        Assertions.assertInstanceOf(StringLiteral.class, expression);
        Assertions.assertEquals("0201-07-23", ((StringLiteral) expression).value);
    }

    // Issue 68723 / BE is_leap (`&& year`): year 0 is a common year, so the day
    // after 0000-02-28 is 0000-03-01. Unfixed plusDays uses Java LocalDateTime
    // and returns 0000-02-29.
    @Test
    void testYear0PlusDaysIsNotLeap() {
        Expression next = new DateV2Literal(0, 2, 28).plusDays(1);
        Assertions.assertEquals("'0000-03-01'", next.toSql());
        Expression twoDays = new DateV2Literal(0, 2, 28).plusDays(2);
        Assertions.assertEquals("'0000-03-02'", twoDays.toSql());
        Expression prev = new DateV2Literal(0, 3, 1).plusDays(-1);
        Assertions.assertEquals("'0000-02-28'", prev.toSql());
        Expression prevTwoDays = new DateV2Literal(0, 3, 1).plusDays(-2);
        Assertions.assertEquals("'0000-02-27'", prevTwoDays.toSql());
        Expression leapYear = new DateV2Literal(4, 2, 28).plusDays(1);
        Assertions.assertEquals("'0004-02-29'", leapYear.toSql());
    }

    // Java day-of-year for 0000-03-03 is 63 because year 0 is leap there.
    // Doris daynr gives 62 (TO_DAYS('0000-03-03') - TO_DAYS('0000-01-01') + 1).
    @Test
    void testYear0DayOfYearAfterFebruary() {
        Assertions.assertEquals(59, new DateV2Literal(0, 2, 28).getDayOfYear());
        Assertions.assertEquals(60, new DateV2Literal(0, 3, 1).getDayOfYear());
        Assertions.assertEquals(61, new DateV2Literal(0, 3, 2).getDayOfYear());
        Assertions.assertEquals(62, new DateV2Literal(0, 3, 3).getDayOfYear());
        Assertions.assertEquals(365, new DateV2Literal(0, 12, 31).getDayOfYear());
    }

    // Issue 68723 / BE is_leap (`&& year`): DateLiteral.plusDays must skip 0000-02-29.
    // Unfixed plusDays uses Java LocalDateTime and returns 0000-02-29.
    @Test
    void testDateLiteralYear0PlusDays() {
        Expression next = new DateLiteral(0, 2, 28).plusDays(1);
        Assertions.assertEquals("'0000-03-01'", next.toSql());
    }

}
