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

import org.apache.doris.nereids.exceptions.CastException;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.functions.executable.NumericArithmetic;
import org.apache.doris.nereids.types.BigIntType;
import org.apache.doris.nereids.types.BooleanType;
import org.apache.doris.nereids.types.DateTimeV2Type;
import org.apache.doris.nereids.types.DateType;
import org.apache.doris.nereids.types.DecimalV2Type;
import org.apache.doris.nereids.types.FloatType;
import org.apache.doris.nereids.types.IntegerType;
import org.apache.doris.nereids.types.LargeIntType;
import org.apache.doris.nereids.types.SmallIntType;
import org.apache.doris.nereids.types.StringType;
import org.apache.doris.nereids.types.TinyIntType;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

class DoubleLiteralTest {

    @Test
    void testDoubleRoundingUsesBinaryScale() {
        DoubleLiteral input = new DoubleLiteral(20000000000000032.0);
        IntegerLiteral scale = new IntegerLiteral(-1);
        Assertions.assertEquals(20000000000000040.0,
                ((DoubleLiteral) NumericArithmetic.ceil(input, scale)).getValue());
        Assertions.assertEquals(20000000000000032.0,
                ((DoubleLiteral) NumericArithmetic.floor(input, scale)).getValue());
        Assertions.assertEquals(-20.0,
                ((DoubleLiteral) NumericArithmetic.round(new DoubleLiteral(-15.0), scale)).getValue());
    }

    @Test
    void testCastDoubleToBigIntNearBounds() {
        double belowUpperBound = Math.nextDown(0x1p63);
        BigIntLiteral positive = (BigIntLiteral) new DoubleLiteral(belowUpperBound)
                .uncheckedCastTo(BigIntType.INSTANCE);
        BigIntLiteral negative = (BigIntLiteral) new DoubleLiteral(-belowUpperBound)
                .uncheckedCastTo(BigIntType.INSTANCE);
        Assertions.assertEquals(9223372036854774784L, positive.getValue());
        Assertions.assertEquals(-9223372036854774784L, negative.getValue());
        BigIntLiteral minimum = (BigIntLiteral) new DoubleLiteral(-0x1p63)
                .uncheckedCastTo(BigIntType.INSTANCE);
        Assertions.assertEquals(Long.MIN_VALUE, minimum.getValue());
        BigIntLiteral checkedMinimum = (BigIntLiteral) new DoubleLiteral(-0x1p63)
                .checkedCastTo(BigIntType.INSTANCE, true);
        Assertions.assertEquals(Long.MIN_VALUE, checkedMinimum.getValue());
        Assertions.assertThrows(CastException.class,
                () -> new DoubleLiteral(0x1p63).checkedCastTo(BigIntType.INSTANCE, true));
        Assertions.assertThrows(CastException.class,
                () -> new DoubleLiteral(0x1p63).uncheckedCastTo(BigIntType.INSTANCE));
        Assertions.assertThrows(CastException.class,
                () -> new DoubleLiteral(Math.nextDown(-0x1p63)).uncheckedCastTo(BigIntType.INSTANCE));
    }

    @Test
    void testUncheckedCastTo() {
        // To boolean
        DoubleLiteral f1 = new DoubleLiteral(-0.0);
        Assertions.assertFalse(((BooleanLiteral) f1.uncheckedCastTo(BooleanType.INSTANCE)).getValue());
        f1 = new DoubleLiteral(0.0);
        Assertions.assertFalse(((BooleanLiteral) f1.uncheckedCastTo(BooleanType.INSTANCE)).getValue());
        f1 = new DoubleLiteral(+0.0);
        Assertions.assertFalse(((BooleanLiteral) f1.uncheckedCastTo(BooleanType.INSTANCE)).getValue());
        f1 = new DoubleLiteral(1.0);
        Assertions.assertTrue(((BooleanLiteral) f1.uncheckedCastTo(BooleanType.INSTANCE)).getValue());
        f1 = new DoubleLiteral(-1.0);
        Assertions.assertTrue(((BooleanLiteral) f1.uncheckedCastTo(BooleanType.INSTANCE)).getValue());
        f1 = new DoubleLiteral(Double.NaN);
        Assertions.assertTrue(((BooleanLiteral) f1.uncheckedCastTo(BooleanType.INSTANCE)).getValue());
        f1 = new DoubleLiteral(Double.NEGATIVE_INFINITY);
        Assertions.assertTrue(((BooleanLiteral) f1.uncheckedCastTo(BooleanType.INSTANCE)).getValue());
        f1 = new DoubleLiteral(Double.POSITIVE_INFINITY);
        Assertions.assertTrue(((BooleanLiteral) f1.uncheckedCastTo(BooleanType.INSTANCE)).getValue());

        // nonzero doubles that round to zero when narrowed to float must still be TRUE
        f1 = new DoubleLiteral(Double.MIN_VALUE);
        Assertions.assertTrue(((BooleanLiteral) f1.uncheckedCastTo(BooleanType.INSTANCE)).getValue());
        f1 = new DoubleLiteral(-Double.MIN_VALUE);
        Assertions.assertTrue(((BooleanLiteral) f1.uncheckedCastTo(BooleanType.INSTANCE)).getValue());
        f1 = new DoubleLiteral(1e-300);
        Assertions.assertTrue(((BooleanLiteral) f1.uncheckedCastTo(BooleanType.INSTANCE)).getValue());
        f1 = new DoubleLiteral(1e-46);
        Assertions.assertTrue(((BooleanLiteral) f1.uncheckedCastTo(BooleanType.INSTANCE)).getValue());
        f1 = new DoubleLiteral(5e-324);
        Assertions.assertTrue(((BooleanLiteral) f1.uncheckedCastTo(BooleanType.INSTANCE)).getValue());

        // To integral
        f1 = new DoubleLiteral(12.999);
        Expression expression = f1.uncheckedCastTo(TinyIntType.INSTANCE);
        Assertions.assertInstanceOf(TinyIntLiteral.class, expression);
        Assertions.assertEquals(12, ((TinyIntLiteral) expression).getValue().intValue());

        expression = f1.uncheckedCastTo(SmallIntType.INSTANCE);
        Assertions.assertInstanceOf(SmallIntLiteral.class, expression);
        Assertions.assertEquals(12, ((SmallIntLiteral) expression).getValue().intValue());

        expression = f1.uncheckedCastTo(IntegerType.INSTANCE);
        Assertions.assertInstanceOf(IntegerLiteral.class, expression);
        Assertions.assertEquals(12, ((IntegerLiteral) expression).getValue().intValue());

        f1 = new DoubleLiteral(-12.999);
        expression = f1.uncheckedCastTo(BigIntType.INSTANCE);
        Assertions.assertInstanceOf(BigIntLiteral.class, expression);
        Assertions.assertEquals(-12, ((BigIntLiteral) expression).getValue().intValue());

        expression = f1.uncheckedCastTo(LargeIntType.INSTANCE);
        Assertions.assertInstanceOf(LargeIntLiteral.class, expression);
        Assertions.assertEquals(-12, ((LargeIntLiteral) expression).getValue().intValue());

        f1 = new DoubleLiteral(0.0);
        expression = f1.uncheckedCastTo(TinyIntType.INSTANCE);
        Assertions.assertInstanceOf(TinyIntLiteral.class, expression);
        Assertions.assertEquals(0, ((TinyIntLiteral) expression).getValue().intValue());

        expression = f1.uncheckedCastTo(SmallIntType.INSTANCE);
        Assertions.assertInstanceOf(SmallIntLiteral.class, expression);
        Assertions.assertEquals(0, ((SmallIntLiteral) expression).getValue().intValue());

        expression = f1.uncheckedCastTo(IntegerType.INSTANCE);
        Assertions.assertInstanceOf(IntegerLiteral.class, expression);
        Assertions.assertEquals(0, ((IntegerLiteral) expression).getValue().intValue());

        f1 = new DoubleLiteral(-0.0);
        expression = f1.uncheckedCastTo(BigIntType.INSTANCE);
        Assertions.assertInstanceOf(BigIntLiteral.class, expression);
        Assertions.assertEquals(0, ((BigIntLiteral) expression).getValue().intValue());

        expression = f1.uncheckedCastTo(LargeIntType.INSTANCE);
        Assertions.assertInstanceOf(LargeIntLiteral.class, expression);
        Assertions.assertEquals(0, ((LargeIntLiteral) expression).getValue().intValue());

        f1 = new DoubleLiteral(Double.NaN);
        DoubleLiteral finalF = f1;
        Assertions.assertThrows(CastException.class, () -> finalF.uncheckedCastTo(TinyIntType.INSTANCE));

        f1 = new DoubleLiteral(Double.NEGATIVE_INFINITY);
        DoubleLiteral finalF1 = f1;
        Assertions.assertThrows(CastException.class, () -> finalF1.uncheckedCastTo(IntegerType.INSTANCE));

        f1 = new DoubleLiteral(Double.POSITIVE_INFINITY);
        DoubleLiteral finalF2 = f1;
        Assertions.assertThrows(CastException.class, () -> finalF2.uncheckedCastTo(LargeIntType.INSTANCE));

        f1 = new DoubleLiteral(1e30);
        DoubleLiteral finalF3 = f1;
        Assertions.assertThrows(CastException.class, () -> finalF3.uncheckedCastTo(IntegerType.INSTANCE));

        // To float
        f1 = new DoubleLiteral(234.567);
        expression = f1.uncheckedCastTo(FloatType.INSTANCE);
        Assertions.assertInstanceOf(FloatLiteral.class, expression);
        Assertions.assertEquals((float) 234.567, ((FloatLiteral) expression).getValue());

        f1 = new DoubleLiteral(Double.NaN);
        expression = f1.uncheckedCastTo(FloatType.INSTANCE);
        Assertions.assertInstanceOf(FloatLiteral.class, expression);
        Assertions.assertEquals(Float.NaN, ((FloatLiteral) expression).getValue());

        f1 = new DoubleLiteral(Double.NEGATIVE_INFINITY);
        expression = f1.uncheckedCastTo(FloatType.INSTANCE);
        Assertions.assertInstanceOf(FloatLiteral.class, expression);
        Assertions.assertEquals(Float.NEGATIVE_INFINITY, ((FloatLiteral) expression).getValue());

        f1 = new DoubleLiteral(Double.POSITIVE_INFINITY);
        expression = f1.uncheckedCastTo(FloatType.INSTANCE);
        Assertions.assertInstanceOf(FloatLiteral.class, expression);
        Assertions.assertEquals(Float.POSITIVE_INFINITY, ((FloatLiteral) expression).getValue());

        f1 = new DoubleLiteral(1e300);
        expression = f1.uncheckedCastTo(FloatType.INSTANCE);
        Assertions.assertInstanceOf(FloatLiteral.class, expression);
        Assertions.assertEquals(Float.POSITIVE_INFINITY, ((FloatLiteral) expression).getValue());

        f1 = new DoubleLiteral(-1e300);
        expression = f1.uncheckedCastTo(FloatType.INSTANCE);
        Assertions.assertInstanceOf(FloatLiteral.class, expression);
        Assertions.assertEquals(Float.NEGATIVE_INFINITY, ((FloatLiteral) expression).getValue());

        // narrowing rounds the double once like BE: the midpoint 1 + 2^-24 ties to 1.0, while its
        // shortest decimal string 1.0000000596046448 lies above the midpoint and would round up
        f1 = new DoubleLiteral(1 + Math.scalb(1.0, -24));
        expression = f1.uncheckedCastTo(FloatType.INSTANCE);
        Assertions.assertEquals(0x3f800000, Float.floatToRawIntBits(((FloatLiteral) expression).getValue()));

        f1 = new DoubleLiteral(Math.copySign(Double.NaN, -1.0));
        expression = f1.uncheckedCastTo(FloatType.INSTANCE);
        Assertions.assertEquals(0xffc00000, Float.floatToRawIntBits(((FloatLiteral) expression).getValue()));

        // To decimal
        f1 = new DoubleLiteral(234.999);
        expression = f1.uncheckedCastTo(DecimalV2Type.createDecimalV2Type(9, 3));
        Assertions.assertInstanceOf(DecimalLiteral.class, expression);
        Assertions.assertEquals("234.999", ((DecimalLiteral) expression).getValue().toString());

        f1 = new DoubleLiteral(234.999);
        expression = f1.uncheckedCastTo(DecimalV2Type.createDecimalV2Type(9, 2));
        Assertions.assertInstanceOf(DecimalLiteral.class, expression);
        Assertions.assertEquals("235.00", ((DecimalLiteral) expression).getValue().toString());
        DoubleLiteral finalF4 = f1;
        Assertions.assertThrows(CastException.class, () -> finalF4.uncheckedCastTo(DecimalV2Type.createDecimalV2Type(2, 1)));

        f1 = new DoubleLiteral(Double.NaN);
        DoubleLiteral finalF5 = f1;
        Assertions.assertThrows(CastException.class, () -> finalF5.uncheckedCastTo(DecimalV2Type.SYSTEM_DEFAULT));

        f1 = new DoubleLiteral(Double.POSITIVE_INFINITY);
        DoubleLiteral finalF6 = f1;
        Assertions.assertThrows(CastException.class, () -> finalF6.uncheckedCastTo(DecimalV2Type.SYSTEM_DEFAULT));

        f1 = new DoubleLiteral(Double.NEGATIVE_INFINITY);
        DoubleLiteral finalF7 = f1;
        Assertions.assertThrows(CastException.class, () -> finalF7.uncheckedCastTo(DecimalV2Type.SYSTEM_DEFAULT));

        // to date
        f1 = new DoubleLiteral(123.245);
        expression = f1.uncheckedCastTo(DateType.INSTANCE);
        Assertions.assertInstanceOf(DateLiteral.class, expression);
        Assertions.assertEquals(2000, ((DateLiteral) expression).year);
        Assertions.assertEquals(1, ((DateLiteral) expression).month);
        Assertions.assertEquals(23, ((DateLiteral) expression).day);

        f1 = new DoubleLiteral(1231);
        expression = f1.uncheckedCastTo(DateType.INSTANCE);
        Assertions.assertInstanceOf(DateLiteral.class, expression);
        Assertions.assertEquals(2000, ((DateLiteral) expression).year);
        Assertions.assertEquals(12, ((DateLiteral) expression).month);
        Assertions.assertEquals(31, ((DateLiteral) expression).day);

        f1 = new DoubleLiteral(91231);
        expression = f1.uncheckedCastTo(DateType.INSTANCE);
        Assertions.assertInstanceOf(DateLiteral.class, expression);
        Assertions.assertEquals(2009, ((DateLiteral) expression).year);
        Assertions.assertEquals(12, ((DateLiteral) expression).month);
        Assertions.assertEquals(31, ((DateLiteral) expression).day);

        f1 = new DoubleLiteral(701231);
        expression = f1.uncheckedCastTo(DateType.INSTANCE);
        Assertions.assertInstanceOf(DateLiteral.class, expression);
        Assertions.assertEquals(1970, ((DateLiteral) expression).year);
        Assertions.assertEquals(12, ((DateLiteral) expression).month);
        Assertions.assertEquals(31, ((DateLiteral) expression).day);

        f1 = new DoubleLiteral(691231);
        expression = f1.uncheckedCastTo(DateType.INSTANCE);
        Assertions.assertInstanceOf(DateLiteral.class, expression);
        Assertions.assertEquals(2069, ((DateLiteral) expression).year);
        Assertions.assertEquals(12, ((DateLiteral) expression).month);
        Assertions.assertEquals(31, ((DateLiteral) expression).day);

        f1 = new DoubleLiteral(33691231.777);
        expression = f1.uncheckedCastTo(DateType.INSTANCE);
        Assertions.assertInstanceOf(DateLiteral.class, expression);
        Assertions.assertEquals(3369, ((DateLiteral) expression).year);
        Assertions.assertEquals(12, ((DateLiteral) expression).month);
        Assertions.assertEquals(31, ((DateLiteral) expression).day);

        f1 = new DoubleLiteral(33691231121133.777);
        expression = f1.uncheckedCastTo(DateType.INSTANCE);
        Assertions.assertInstanceOf(DateLiteral.class, expression);
        Assertions.assertEquals(3369, ((DateLiteral) expression).year);
        Assertions.assertEquals(12, ((DateLiteral) expression).month);
        Assertions.assertEquals(31, ((DateLiteral) expression).day);

        f1 = new DoubleLiteral(1);
        DoubleLiteral finalF8 = f1;
        Assertions.assertThrows(CastException.class, () -> finalF8.uncheckedCastTo(DateType.INSTANCE));

        // to datetime
        f1 = new DoubleLiteral(123.245);
        expression = f1.uncheckedCastTo(DateTimeV2Type.of(5));
        Assertions.assertInstanceOf(DateTimeV2Literal.class, expression);
        Assertions.assertEquals(2000, ((DateTimeV2Literal) expression).year);
        Assertions.assertEquals(1, ((DateTimeV2Literal) expression).month);
        Assertions.assertEquals(23, ((DateTimeV2Literal) expression).day);
        Assertions.assertEquals(0, ((DateTimeV2Literal) expression).hour);
        Assertions.assertEquals(0, ((DateTimeV2Literal) expression).minute);
        Assertions.assertEquals(0, ((DateTimeV2Literal) expression).second);
        Assertions.assertEquals(245000, ((DateTimeV2Literal) expression).microSecond);

        f1 = new DoubleLiteral(1231.9999);
        expression = f1.uncheckedCastTo(DateTimeV2Type.of(3));
        Assertions.assertInstanceOf(DateTimeV2Literal.class, expression);
        Assertions.assertEquals(2000, ((DateTimeV2Literal) expression).year);
        Assertions.assertEquals(12, ((DateTimeV2Literal) expression).month);
        Assertions.assertEquals(31, ((DateTimeV2Literal) expression).day);
        Assertions.assertEquals(0, ((DateTimeV2Literal) expression).hour);
        Assertions.assertEquals(0, ((DateTimeV2Literal) expression).minute);
        Assertions.assertEquals(1, ((DateTimeV2Literal) expression).second);
        Assertions.assertEquals(0, ((DateTimeV2Literal) expression).microSecond);

        f1 = new DoubleLiteral(31231.9999);
        expression = f1.uncheckedCastTo(DateTimeV2Type.of(3));
        Assertions.assertInstanceOf(DateTimeV2Literal.class, expression);
        Assertions.assertEquals(2003, ((DateTimeV2Literal) expression).year);
        Assertions.assertEquals(12, ((DateTimeV2Literal) expression).month);
        Assertions.assertEquals(31, ((DateTimeV2Literal) expression).day);
        Assertions.assertEquals(0, ((DateTimeV2Literal) expression).hour);
        Assertions.assertEquals(0, ((DateTimeV2Literal) expression).minute);
        Assertions.assertEquals(1, ((DateTimeV2Literal) expression).second);
        Assertions.assertEquals(0, ((DateTimeV2Literal) expression).microSecond);

        f1 = new DoubleLiteral(701231.00);
        expression = f1.uncheckedCastTo(DateTimeV2Type.of(3));
        Assertions.assertInstanceOf(DateTimeV2Literal.class, expression);
        Assertions.assertEquals(1970, ((DateTimeV2Literal) expression).year);
        Assertions.assertEquals(12, ((DateTimeV2Literal) expression).month);
        Assertions.assertEquals(31, ((DateTimeV2Literal) expression).day);
        Assertions.assertEquals(0, ((DateTimeV2Literal) expression).hour);
        Assertions.assertEquals(0, ((DateTimeV2Literal) expression).minute);
        Assertions.assertEquals(0, ((DateTimeV2Literal) expression).second);
        Assertions.assertEquals(0, ((DateTimeV2Literal) expression).microSecond);

        f1 = new DoubleLiteral(691231.00);
        expression = f1.uncheckedCastTo(DateTimeV2Type.of(3));
        Assertions.assertInstanceOf(DateTimeV2Literal.class, expression);
        Assertions.assertEquals(2069, ((DateTimeV2Literal) expression).year);
        Assertions.assertEquals(12, ((DateTimeV2Literal) expression).month);
        Assertions.assertEquals(31, ((DateTimeV2Literal) expression).day);
        Assertions.assertEquals(0, ((DateTimeV2Literal) expression).hour);
        Assertions.assertEquals(0, ((DateTimeV2Literal) expression).minute);
        Assertions.assertEquals(0, ((DateTimeV2Literal) expression).second);
        Assertions.assertEquals(0, ((DateTimeV2Literal) expression).microSecond);

        f1 = new DoubleLiteral(20701231.00);
        expression = f1.uncheckedCastTo(DateTimeV2Type.of(3));
        Assertions.assertInstanceOf(DateTimeV2Literal.class, expression);
        Assertions.assertEquals(2070, ((DateTimeV2Literal) expression).year);
        Assertions.assertEquals(12, ((DateTimeV2Literal) expression).month);
        Assertions.assertEquals(31, ((DateTimeV2Literal) expression).day);
        Assertions.assertEquals(0, ((DateTimeV2Literal) expression).hour);
        Assertions.assertEquals(0, ((DateTimeV2Literal) expression).minute);
        Assertions.assertEquals(0, ((DateTimeV2Literal) expression).second);
        Assertions.assertEquals(0, ((DateTimeV2Literal) expression).microSecond);

        f1 = new DoubleLiteral(20250723182403.3);
        expression = f1.uncheckedCastTo(DateTimeV2Type.of(3));
        Assertions.assertInstanceOf(DateTimeV2Literal.class, expression);
        Assertions.assertEquals(2025, ((DateTimeV2Literal) expression).year);
        Assertions.assertEquals(7, ((DateTimeV2Literal) expression).month);
        Assertions.assertEquals(23, ((DateTimeV2Literal) expression).day);
        Assertions.assertEquals(18, ((DateTimeV2Literal) expression).hour);
        Assertions.assertEquals(24, ((DateTimeV2Literal) expression).minute);
        Assertions.assertEquals(3, ((DateTimeV2Literal) expression).second);
        // The stored double has a .30078125 fraction, which BE rounds to .301 at scale 3.
        Assertions.assertEquals(301000, ((DateTimeV2Literal) expression).microSecond);

        f1 = new DoubleLiteral(19991231235959.99);
        expression = f1.uncheckedCastTo(DateTimeV2Type.of(1));
        Assertions.assertInstanceOf(DateTimeV2Literal.class, expression);
        Assertions.assertEquals(2000, ((DateTimeV2Literal) expression).year);
        Assertions.assertEquals(1, ((DateTimeV2Literal) expression).month);
        Assertions.assertEquals(1, ((DateTimeV2Literal) expression).day);
        Assertions.assertEquals(0, ((DateTimeV2Literal) expression).hour);
        Assertions.assertEquals(0, ((DateTimeV2Literal) expression).minute);
        Assertions.assertEquals(0, ((DateTimeV2Literal) expression).second);
        Assertions.assertEquals(0, ((DateTimeV2Literal) expression).microSecond);

        f1 = new DoubleLiteral(1000);
        DoubleLiteral finalF9 = f1;
        Assertions.assertThrows(CastException.class, () -> finalF9.uncheckedCastTo(DateType.INSTANCE));

        // to string
        f1 = new DoubleLiteral(123.24500);
        expression = f1.uncheckedCastTo(StringType.INSTANCE);
        Assertions.assertInstanceOf(StringLiteral.class, expression);
        Assertions.assertEquals("123.245", ((StringLiteral) expression).value);
    }

    @Test
    public void testDoubleGetStringValueFor() {
        Assertions.assertEquals("0", ((StringLiteral) (new DoubleLiteral(0d).uncheckedCastTo(StringType.INSTANCE))).getValue());
        Assertions.assertEquals("0", ((StringLiteral) (new DoubleLiteral(0.0).uncheckedCastTo(StringType.INSTANCE))).getValue());
        Assertions.assertEquals("-0", ((StringLiteral) (new DoubleLiteral(-0d).uncheckedCastTo(StringType.INSTANCE))).getValue());
        Assertions.assertEquals("1", ((StringLiteral) (new DoubleLiteral(1d).uncheckedCastTo(StringType.INSTANCE))).getValue());
        Assertions.assertEquals("1", ((StringLiteral) (new DoubleLiteral(1.0).uncheckedCastTo(StringType.INSTANCE))).getValue());
        Assertions.assertEquals("-1", ((StringLiteral) (new DoubleLiteral(-1d).uncheckedCastTo(StringType.INSTANCE))).getValue());
        Assertions.assertEquals("1.554", ((StringLiteral) (new DoubleLiteral(1.554).uncheckedCastTo(StringType.INSTANCE))).getValue());
        Assertions.assertEquals("0.338", ((StringLiteral) (new DoubleLiteral(0.338)
                .uncheckedCastTo(StringType.INSTANCE))).getValue());
        Assertions.assertEquals("1.1", ((StringLiteral) (new DoubleLiteral(1.1)
                .uncheckedCastTo(StringType.INSTANCE))).getValue());
        Assertions.assertEquals("111.1111", ((StringLiteral) (new DoubleLiteral(111.1111)
                .uncheckedCastTo(StringType.INSTANCE))).getValue());
        Assertions.assertEquals("-1", ((StringLiteral) (new DoubleLiteral(-1.0).uncheckedCastTo(StringType.INSTANCE))).getValue());
        Assertions.assertEquals("1e+100", ((StringLiteral) (new DoubleLiteral(1e100).uncheckedCastTo(StringType.INSTANCE))).getValue());
        Assertions.assertEquals("1e-100", ((StringLiteral) (new DoubleLiteral(1e-100).uncheckedCastTo(StringType.INSTANCE))).getValue());
        Assertions.assertEquals("1000000000000000", ((StringLiteral) (new DoubleLiteral(1.0E15).uncheckedCastTo(StringType.INSTANCE))).getValue());
        Assertions.assertEquals("-1000000000000000", ((StringLiteral) (new DoubleLiteral(-1.0E15).uncheckedCastTo(StringType.INSTANCE))).getValue());
        Assertions.assertEquals("1e+16", ((StringLiteral) (new DoubleLiteral(1.0E16)
                .uncheckedCastTo(StringType.INSTANCE))).getValue());
        Assertions.assertEquals("-1e+16", ((StringLiteral) (new DoubleLiteral(-1.0E16)
                .uncheckedCastTo(StringType.INSTANCE))).getValue());
        Assertions.assertEquals("0.0001", ((StringLiteral) (new DoubleLiteral(0.0001).uncheckedCastTo(StringType.INSTANCE))).getValue());
        Assertions.assertEquals("1e-05", ((StringLiteral) (new DoubleLiteral(0.00001).uncheckedCastTo(StringType.INSTANCE))).getValue());
        Assertions.assertEquals("1e+308", ((StringLiteral) (new DoubleLiteral(1e308).uncheckedCastTo(StringType.INSTANCE))).getValue());
        Assertions.assertEquals("-1e+308", ((StringLiteral) (new DoubleLiteral(-1e308).uncheckedCastTo(StringType.INSTANCE))).getValue());
        Assertions.assertEquals("Infinity", ((StringLiteral) (new DoubleLiteral(Double.POSITIVE_INFINITY).uncheckedCastTo(StringType.INSTANCE))).getValue());
        Assertions.assertEquals("-Infinity", ((StringLiteral) (new DoubleLiteral(Double.NEGATIVE_INFINITY).uncheckedCastTo(StringType.INSTANCE))).getValue());
        Assertions.assertEquals("NaN", ((StringLiteral) (new DoubleLiteral(Double.NaN).uncheckedCastTo(StringType.INSTANCE))).getValue());
        Assertions.assertEquals("1234567890123456", ((StringLiteral) (new DoubleLiteral(1234567890123456.12345).uncheckedCastTo(StringType.INSTANCE))).getValue());
        Assertions.assertEquals("1.2345678901234568e+16", ((StringLiteral) (new DoubleLiteral(12345678901234567.12345)
                .uncheckedCastTo(StringType.INSTANCE))).getValue());
        Assertions.assertEquals("0.00012345678901234567", ((StringLiteral) (new DoubleLiteral(0.0001234567890123456789)
                .uncheckedCastTo(StringType.INSTANCE))).getValue());
        Assertions.assertEquals("1.234567890123456e-15", ((StringLiteral) (new DoubleLiteral(0.000000000000001234567890123456).uncheckedCastTo(StringType.INSTANCE))).getValue());
        Assertions.assertEquals("123.456", ((StringLiteral) (new DoubleLiteral(123.456000).uncheckedCastTo(StringType.INSTANCE))).getValue());
        Assertions.assertEquals("123", ((StringLiteral) (new DoubleLiteral(123.000).uncheckedCastTo(StringType.INSTANCE))).getValue());
        Assertions.assertEquals("-1234567890123456", ((StringLiteral) (new DoubleLiteral(-1234567890123456.12345).uncheckedCastTo(StringType.INSTANCE))).getValue());
        Assertions.assertEquals("-1.2345678901234568e+16", ((StringLiteral) (new DoubleLiteral(-12345678901234567.12345)
                .uncheckedCastTo(StringType.INSTANCE))).getValue());
        Assertions.assertEquals("-0.00012345678901234567", ((StringLiteral) (new DoubleLiteral(-0.0001234567890123456789)
                .uncheckedCastTo(StringType.INSTANCE))).getValue());
        Assertions.assertEquals("-1.234567890123456e-15", ((StringLiteral) (new DoubleLiteral(-0.000000000000001234567890123456).uncheckedCastTo(StringType.INSTANCE))).getValue());
        Assertions.assertEquals("-123.456", ((StringLiteral) (new DoubleLiteral(-123.456000).uncheckedCastTo(StringType.INSTANCE))).getValue());
        Assertions.assertEquals("-123", ((StringLiteral) (new DoubleLiteral(-123.000).uncheckedCastTo(StringType.INSTANCE))).getValue());
        Assertions.assertEquals("1e+23", ((StringLiteral) (new DoubleLiteral(1e23)
                .uncheckedCastTo(StringType.INSTANCE))).getValue());
        Assertions.assertEquals("5e-324", ((StringLiteral) (new DoubleLiteral(Double.MIN_VALUE)
                .uncheckedCastTo(StringType.INSTANCE))).getValue());
    }
}
