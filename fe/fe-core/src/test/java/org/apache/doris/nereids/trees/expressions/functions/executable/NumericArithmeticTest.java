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

import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.ExpressionEvaluator;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Lcm;
import org.apache.doris.nereids.trees.expressions.literal.BigIntLiteral;
import org.apache.doris.nereids.trees.expressions.literal.BooleanLiteral;
import org.apache.doris.nereids.trees.expressions.literal.DecimalLiteral;
import org.apache.doris.nereids.trees.expressions.literal.DecimalV3Literal;
import org.apache.doris.nereids.trees.expressions.literal.DoubleLiteral;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLiteral;
import org.apache.doris.nereids.trees.expressions.literal.LargeIntLiteral;
import org.apache.doris.nereids.trees.expressions.literal.Literal;
import org.apache.doris.nereids.trees.expressions.literal.NullLiteral;
import org.apache.doris.nereids.trees.expressions.literal.SmallIntLiteral;
import org.apache.doris.nereids.trees.expressions.literal.TinyIntLiteral;
import org.apache.doris.nereids.types.DecimalV2Type;
import org.apache.doris.nereids.types.DecimalV3Type;
import org.apache.doris.nereids.types.LargeIntType;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.math.BigInteger;

public class NumericArithmeticTest {

    @Test
    public void testDecimalV3Abs() {
        DecimalV3Literal decimalV3Literal = new DecimalV3Literal(
                DecimalV3Type.createDecimalV3Type(10, 0), new BigDecimal(1));
        DecimalV3Literal result = (DecimalV3Literal) NumericArithmetic.abs(decimalV3Literal);
        Assertions.assertEquals(DecimalV3Type.createDecimalV3Type(10, 0), result.getDataType());
    }

    @Test
    public void testDecimalV2Abs() {
        DecimalLiteral decimalV3Literal = new DecimalLiteral(
                DecimalV2Type.createDecimalV2Type(10, 0), new BigDecimal(1));
        DecimalLiteral result = (DecimalLiteral) NumericArithmetic.abs(decimalV3Literal);
        Assertions.assertEquals(DecimalV2Type.createDecimalV2Type(10, 0), result.getDataType());
    }

    @Test
    public void testSignBit() {
        Assertions.assertEquals(BooleanLiteral.FALSE, NumericArithmetic.signbit(new DoubleLiteral(0.0)));
        Assertions.assertEquals(BooleanLiteral.TRUE, NumericArithmetic.signbit(new DoubleLiteral(-0.0)));
        Assertions.assertEquals(BooleanLiteral.FALSE, NumericArithmetic.signbit(new DoubleLiteral(1.0)));
        Assertions.assertEquals(BooleanLiteral.TRUE, NumericArithmetic.signbit(new DoubleLiteral(-1.0)));
    }

    @Test
    public void testIntervalUsesUpperBoundForRepeatedThresholds() {
        assertInterval(0, 0);
        assertInterval(0, -3, -2, -1);
        assertInterval(2, 0, 0, 0);
        assertInterval(3, 0, 0, 0, 0);
        assertInterval(3, 1, 0, 1, 1, 2);
        assertInterval(4, 3, 0, 1, 1, 2);

        IntegerLiteral nullThresholdResult = (IntegerLiteral) NumericArithmetic.interval(
                new BigIntLiteral(0), NullLiteral.INSTANCE, new BigIntLiteral(0));
        Assertions.assertEquals(2, nullThresholdResult.getValue());

        IntegerLiteral nullCompareResult = (IntegerLiteral) NumericArithmetic.interval(
                NullLiteral.INSTANCE, new BigIntLiteral(0));
        Assertions.assertEquals(-1, nullCompareResult.getValue());
    }

    @Test
    public void testLcm() {
        // TINYINT -> SMALLINT
        Assertions.assertEquals(new SmallIntLiteral((short) 0),
                NumericArithmetic.lcm(new TinyIntLiteral((byte) 0), new TinyIntLiteral((byte) 0)));
        Assertions.assertEquals(new SmallIntLiteral((short) 0),
                NumericArithmetic.lcm(new TinyIntLiteral((byte) 0), new TinyIntLiteral((byte) 5)));
        Assertions.assertEquals(new SmallIntLiteral((short) 0),
                NumericArithmetic.lcm(new TinyIntLiteral((byte) 5), new TinyIntLiteral((byte) 0)));
        Assertions.assertEquals(new SmallIntLiteral((short) 12),
                NumericArithmetic.lcm(new TinyIntLiteral((byte) 4), new TinyIntLiteral((byte) 6)));
        Assertions.assertEquals(new SmallIntLiteral((short) 12),
                NumericArithmetic.lcm(new TinyIntLiteral((byte) -4), new TinyIntLiteral((byte) 6)));
        Assertions.assertEquals(new SmallIntLiteral((short) 16256),
                NumericArithmetic.lcm(new TinyIntLiteral(Byte.MIN_VALUE), new TinyIntLiteral(Byte.MAX_VALUE)));

        // SMALLINT -> INT
        Assertions.assertEquals(new IntegerLiteral(0),
                NumericArithmetic.lcm(new SmallIntLiteral((short) 0), new SmallIntLiteral((short) 0)));
        Assertions.assertEquals(new IntegerLiteral(0),
                NumericArithmetic.lcm(new SmallIntLiteral((short) 0), new SmallIntLiteral((short) 5)));
        Assertions.assertEquals(new IntegerLiteral(0),
                NumericArithmetic.lcm(new SmallIntLiteral((short) 5), new SmallIntLiteral((short) 0)));
        Assertions.assertEquals(new IntegerLiteral(12),
                NumericArithmetic.lcm(new SmallIntLiteral((short) 4), new SmallIntLiteral((short) 6)));
        Assertions.assertEquals(new IntegerLiteral(12),
                NumericArithmetic.lcm(new SmallIntLiteral((short) -4), new SmallIntLiteral((short) 6)));
        Assertions.assertEquals(new IntegerLiteral(1073709056),
                NumericArithmetic.lcm(new SmallIntLiteral(Short.MIN_VALUE), new SmallIntLiteral(Short.MAX_VALUE)));

        // INT -> BIGINT
        Assertions.assertEquals(new BigIntLiteral(0L),
                NumericArithmetic.lcm(new IntegerLiteral(0), new IntegerLiteral(0)));
        Assertions.assertEquals(new BigIntLiteral(0L),
                NumericArithmetic.lcm(new IntegerLiteral(0), new IntegerLiteral(5)));
        Assertions.assertEquals(new BigIntLiteral(0L),
                NumericArithmetic.lcm(new IntegerLiteral(5), new IntegerLiteral(0)));
        Assertions.assertEquals(new BigIntLiteral(12L),
                NumericArithmetic.lcm(new IntegerLiteral(4), new IntegerLiteral(6)));
        Assertions.assertEquals(new BigIntLiteral(12L),
                NumericArithmetic.lcm(new IntegerLiteral(-4), new IntegerLiteral(6)));

        // BIGINT -> LARGEINT
        Assertions.assertEquals(new LargeIntLiteral(BigInteger.ZERO),
                NumericArithmetic.lcm(new BigIntLiteral(0L), new BigIntLiteral(0L)));
        Assertions.assertEquals(new LargeIntLiteral(BigInteger.ZERO),
                NumericArithmetic.lcm(new BigIntLiteral(0L), new BigIntLiteral(5L)));
        Assertions.assertEquals(new LargeIntLiteral(BigInteger.ZERO),
                NumericArithmetic.lcm(new BigIntLiteral(5L), new BigIntLiteral(0L)));
        Assertions.assertEquals(new LargeIntLiteral(BigInteger.valueOf(12L)),
                NumericArithmetic.lcm(new BigIntLiteral(4L), new BigIntLiteral(6L)));
        Assertions.assertEquals(new LargeIntLiteral(BigInteger.valueOf(12L)),
                NumericArithmetic.lcm(new BigIntLiteral(-4L), new BigIntLiteral(6L)));
        Assertions.assertEquals(new LargeIntLiteral(BigInteger.ZERO),
                NumericArithmetic.lcm(new BigIntLiteral(Long.MIN_VALUE), new BigIntLiteral(0L)));
        Assertions.assertEquals(new LargeIntLiteral(BigInteger.valueOf(Long.MIN_VALUE).abs()),
                NumericArithmetic.lcm(new BigIntLiteral(Long.MIN_VALUE), new BigIntLiteral(Long.MIN_VALUE)));
        Assertions.assertEquals(
                new LargeIntLiteral(BigInteger.valueOf(Long.MIN_VALUE).abs()
                        .multiply(BigInteger.valueOf(Long.MAX_VALUE))),
                NumericArithmetic.lcm(new BigIntLiteral(Long.MIN_VALUE), new BigIntLiteral(Long.MAX_VALUE)));

        // LARGEINT -> LARGEINT
        Assertions.assertEquals(new LargeIntLiteral(BigInteger.ZERO),
                NumericArithmetic.lcm(
                        new LargeIntLiteral(BigInteger.ZERO), new LargeIntLiteral(BigInteger.ZERO)));
        Assertions.assertEquals(new LargeIntLiteral(BigInteger.ZERO),
                NumericArithmetic.lcm(
                        new LargeIntLiteral(BigInteger.ZERO), new LargeIntLiteral(BigInteger.valueOf(5))));
        Assertions.assertEquals(new LargeIntLiteral(BigInteger.ZERO),
                NumericArithmetic.lcm(
                        new LargeIntLiteral(BigInteger.valueOf(5)), new LargeIntLiteral(BigInteger.ZERO)));
        Assertions.assertEquals(new LargeIntLiteral(BigInteger.valueOf(12)),
                NumericArithmetic.lcm(
                        new LargeIntLiteral(BigInteger.valueOf(4)), new LargeIntLiteral(BigInteger.valueOf(6))));
        Assertions.assertEquals(new LargeIntLiteral(BigInteger.valueOf(12)),
                NumericArithmetic.lcm(
                        new LargeIntLiteral(BigInteger.valueOf(-4)), new LargeIntLiteral(BigInteger.valueOf(6))));
        Assertions.assertEquals(new LargeIntLiteral(BigInteger.ZERO),
                NumericArithmetic.lcm(
                        new LargeIntLiteral(LargeIntType.MIN_VALUE), new LargeIntLiteral(BigInteger.ZERO)));
        Assertions.assertEquals(new LargeIntLiteral(LargeIntType.MAX_VALUE),
                NumericArithmetic.lcm(
                        new LargeIntLiteral(LargeIntType.MAX_VALUE.negate()),
                        new LargeIntLiteral(LargeIntType.MAX_VALUE)));

        // FE evaluator should fold typed Lcm(0, 0) to a literal rather than leaving it unfolded
        Expression evalBigInt = ExpressionEvaluator.INSTANCE.eval(
                new Lcm(new BigIntLiteral(0L), new BigIntLiteral(0L)));
        Assertions.assertEquals(new LargeIntLiteral(BigInteger.ZERO), evalBigInt);
    }

    @Test
    public void testGcd() {
        Assertions.assertEquals(new TinyIntLiteral((byte) 0),
                NumericArithmetic.gcd(new TinyIntLiteral((byte) 0), new TinyIntLiteral((byte) 0)));
        Assertions.assertEquals(new TinyIntLiteral((byte) 5),
                NumericArithmetic.gcd(new TinyIntLiteral((byte) 0), new TinyIntLiteral((byte) 5)));
        Assertions.assertEquals(new TinyIntLiteral((byte) 2),
                NumericArithmetic.gcd(new TinyIntLiteral((byte) -4), new TinyIntLiteral((byte) 6)));

        Assertions.assertEquals(new SmallIntLiteral((short) 0),
                NumericArithmetic.gcd(new SmallIntLiteral((short) 0), new SmallIntLiteral((short) 0)));
        Assertions.assertEquals(new SmallIntLiteral((short) 5),
                NumericArithmetic.gcd(new SmallIntLiteral((short) 0), new SmallIntLiteral((short) 5)));

        Assertions.assertEquals(new IntegerLiteral(0),
                NumericArithmetic.gcd(new IntegerLiteral(0), new IntegerLiteral(0)));
        Assertions.assertEquals(new IntegerLiteral(5),
                NumericArithmetic.gcd(new IntegerLiteral(0), new IntegerLiteral(5)));

        Assertions.assertEquals(new BigIntLiteral(0L),
                NumericArithmetic.gcd(new BigIntLiteral(0L), new BigIntLiteral(0L)));
        Assertions.assertEquals(new BigIntLiteral(5L),
                NumericArithmetic.gcd(new BigIntLiteral(0L), new BigIntLiteral(5L)));

        Assertions.assertEquals(new LargeIntLiteral(BigInteger.ZERO),
                NumericArithmetic.gcd(
                        new LargeIntLiteral(BigInteger.ZERO), new LargeIntLiteral(BigInteger.ZERO)));
        Assertions.assertEquals(new LargeIntLiteral(BigInteger.valueOf(5)),
                NumericArithmetic.gcd(
                        new LargeIntLiteral(BigInteger.ZERO), new LargeIntLiteral(BigInteger.valueOf(5))));
        Assertions.assertEquals(new LargeIntLiteral(LargeIntType.MAX_VALUE),
                NumericArithmetic.gcd(
                        new LargeIntLiteral(LargeIntType.MAX_VALUE.negate()),
                        new LargeIntLiteral(LargeIntType.MAX_VALUE)));
    }

    private void assertInterval(int expected, long compareValue, long... thresholds) {
        Literal[] thresholdLiterals = new Literal[thresholds.length];
        for (int i = 0; i < thresholds.length; i++) {
            thresholdLiterals[i] = new BigIntLiteral(thresholds[i]);
        }
        IntegerLiteral result = (IntegerLiteral) NumericArithmetic.interval(
                new BigIntLiteral(compareValue), thresholdLiterals);
        Assertions.assertEquals(expected, result.getValue());
    }
}
