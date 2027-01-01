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

package org.apache.doris.nereids.rules.expression.rules;

import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.rules.expression.ExpressionRewrite;
import org.apache.doris.nereids.rules.expression.ExpressionRewriteTestHelper;
import org.apache.doris.nereids.rules.expression.ExpressionRuleExecutor;
import org.apache.doris.nereids.trees.expressions.Add;
import org.apache.doris.nereids.trees.expressions.ComparisonPredicate;
import org.apache.doris.nereids.trees.expressions.Divide;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.GreaterThan;
import org.apache.doris.nereids.trees.expressions.LessThan;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.Subtract;
import org.apache.doris.nereids.trees.expressions.functions.DateAddSubMonotonic;
import org.apache.doris.nereids.trees.expressions.functions.executable.DateTimeArithmetic;
import org.apache.doris.nereids.trees.expressions.functions.scalar.DaysAdd;
import org.apache.doris.nereids.trees.expressions.functions.scalar.DaysSub;
import org.apache.doris.nereids.trees.expressions.functions.scalar.HoursAdd;
import org.apache.doris.nereids.trees.expressions.literal.BooleanLiteral;
import org.apache.doris.nereids.trees.expressions.literal.DecimalLiteral;
import org.apache.doris.nereids.trees.expressions.literal.DecimalV3Literal;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLiteral;
import org.apache.doris.nereids.trees.expressions.literal.TimestampTzLiteral;
import org.apache.doris.nereids.types.DataType;
import org.apache.doris.nereids.types.DateTimeType;
import org.apache.doris.nereids.types.DateTimeV2Type;
import org.apache.doris.nereids.types.DateType;
import org.apache.doris.nereids.types.DateV2Type;
import org.apache.doris.nereids.types.DecimalV2Type;
import org.apache.doris.nereids.types.DecimalV3Type;
import org.apache.doris.nereids.types.TimeStampNsType;
import org.apache.doris.nereids.types.TimeStampTzType;
import org.apache.doris.qe.ConnectContext;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.Maps;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.Map;

class SimplifyArithmeticComparisonRuleTest extends ExpressionRewriteTestHelper {

    @Test
    void decimalDivisionComparisonCannotBeInverted() {
        DecimalV3Type type = DecimalV3Type.createDecimalV3Type(38, 37);
        DecimalV3Type divisorType = DecimalV3Type.createDecimalV3Type(3, 0);
        SlotReference value = new SlotReference("v", type);
        DecimalV3Literal zero = new DecimalV3Literal(type, BigDecimal.ZERO.setScale(37));
        for (DecimalV3Literal divisor : ImmutableList.of(
                new DecimalV3Literal(divisorType, BigDecimal.ZERO),
                new DecimalV3Literal(divisorType, BigDecimal.valueOf(2)))) {
            ComparisonPredicate predicate = new GreaterThan(new Divide(value, divisor), zero);
            Assertions.assertEquals(predicate, SimplifyArithmeticComparisonRule.simplify(predicate, context));
        }
        DecimalV2Type legacyType = DecimalV2Type.createDecimalV2Type(27, 9);
        SlotReference legacyValue = new SlotReference("legacy", legacyType);
        DecimalLiteral legacyZero = new DecimalLiteral(legacyType, BigDecimal.ZERO);
        for (DecimalLiteral divisor : ImmutableList.of(legacyZero,
                new DecimalLiteral(legacyType, BigDecimal.valueOf(3)))) {
            ComparisonPredicate predicate = new GreaterThan(new Divide(legacyValue, divisor), legacyZero);
            Assertions.assertEquals(predicate, SimplifyArithmeticComparisonRule.simplify(predicate, context));
        }
    }

    @Test
    void cappedDecimalAdditionAndSubtractionCannotBeInverted() {
        DecimalV3Type cappedType = DecimalV3Type.createDecimalV3Type(38, 37);
        SlotReference cappedValue = new SlotReference("v", cappedType);
        DecimalV3Literal cappedConstant = new DecimalV3Literal(cappedType,
                BigDecimal.valueOf(6).setScale(37));
        for (Expression arithmetic : ImmutableList.of(
                new Add(cappedValue, cappedConstant), new Subtract(cappedValue, cappedConstant))) {
            ComparisonPredicate predicate = new GreaterThan(arithmetic, cappedConstant);
            Assertions.assertEquals(predicate, SimplifyArithmeticComparisonRule.simplify(predicate, context));
        }

        DecimalV3Type sourceType = DecimalV3Type.createDecimalV3Type(34, 29);
        DecimalV3Type resultType = DecimalV3Type.createDecimalV3Type(35, 29);
        SlotReference source = new SlotReference("source", sourceType);
        DecimalV3Literal increment = new DecimalV3Literal(sourceType, BigDecimal.valueOf(32768).setScale(29));
        DecimalV3Literal limit = new DecimalV3Literal(resultType, BigDecimal.valueOf(-999999).setScale(29));
        ComparisonPredicate inverseOverflows = new GreaterThan(new Add(source, increment), limit);
        Assertions.assertEquals(inverseOverflows,
                SimplifyArithmeticComparisonRule.simplify(inverseOverflows, context));
        DecimalV3Literal limitWithinResult = new DecimalV3Literal(resultType,
                BigDecimal.valueOf(-99999).setScale(29));
        ComparisonPredicate inverseExceedsSource = new GreaterThan(new Add(source, increment), limitWithinResult);
        Assertions.assertEquals(inverseExceedsSource,
                SimplifyArithmeticComparisonRule.simplify(inverseExceedsSource, context));
        DecimalV3Literal positiveLimit = new DecimalV3Literal(resultType,
                BigDecimal.valueOf(99999).setScale(29));
        ComparisonPredicate subtractInverseExceedsSource = new GreaterThan(
                new Subtract(source, increment), positiveLimit);
        Assertions.assertEquals(subtractInverseExceedsSource,
                SimplifyArithmeticComparisonRule.simplify(subtractInverseExceedsSource, context));

        DecimalV3Type smallType = DecimalV3Type.createDecimalV3Type(10, 2);
        SlotReference smallValue = new SlotReference("small", smallType);
        DecimalV3Literal smallConstant = new DecimalV3Literal(smallType, new BigDecimal("1.00"));
        ComparisonPredicate lossless = new GreaterThan(new Add(smallValue, smallConstant), smallConstant);
        Assertions.assertNotEquals(lossless, SimplifyArithmeticComparisonRule.simplify(lossless, context));

        ConnectContext previous = ConnectContext.get();
        ConnectContext connectContext = new ConnectContext();
        connectContext.getSessionVariable().enableDecimal256 = true;
        connectContext.setThreadLocalInfo();
        try {
            DecimalV3Type intermediateType = DecimalV3Type.createDecimalV3Type(50, 49);
            SlotReference intermediateValue = new SlotReference("intermediate", intermediateType);
            DecimalV3Literal intermediateConstant = new DecimalV3Literal(intermediateType,
                    BigDecimal.valueOf(2).setScale(49));
            for (Expression arithmetic : ImmutableList.of(
                    new Add(intermediateValue, intermediateConstant),
                    new Subtract(intermediateValue, intermediateConstant))) {
                ComparisonPredicate predicate = new GreaterThan(arithmetic, intermediateConstant);
                Assertions.assertNotEquals(predicate, SimplifyArithmeticComparisonRule.simplify(predicate, context));
            }

            DecimalV3Type wideType = DecimalV3Type.createDecimalV3Type(76, 75);
            SlotReference wideValue = new SlotReference("wide", wideType);
            DecimalV3Literal wideConstant = new DecimalV3Literal(wideType,
                    BigDecimal.valueOf(2).setScale(75));
            for (Expression arithmetic : ImmutableList.of(
                    new Add(wideValue, wideConstant), new Subtract(wideValue, wideConstant))) {
                ComparisonPredicate predicate = new GreaterThan(arithmetic, wideConstant);
                Assertions.assertEquals(predicate, SimplifyArithmeticComparisonRule.simplify(predicate, context));
            }
        } finally {
            ConnectContext.remove();
            if (previous != null) {
                previous.setThreadLocalInfo();
            }
        }
    }

    @Test
    void testTimestampTzCalendarDaysCannotRearrange() {
        ConnectContext previous = ConnectContext.get();
        ConnectContext connectContext = new ConnectContext();
        connectContext.setThreadLocalInfo();
        try {
            SlotReference timestamp = new SlotReference("ts", TimeStampTzType.of(6));
            TimestampTzLiteral bound = new TimestampTzLiteral(TimeStampTzType.of(6),
                    "2024-11-04 01:30:00-05:00");
            for (String zone : new String[] {"America/New_York", "UTC", "+08:00", "-08:00"}) {
                connectContext.getSessionVariable().setTimeZone(zone);
                for (int days : new int[] {-1, 0, 1}) {
                    IntegerLiteral interval = new IntegerLiteral(days);
                    for (Expression arithmetic : new Expression[] {new DaysAdd(timestamp, interval),
                            new DaysSub(timestamp, interval)}) {
                        ComparisonPredicate predicate = new LessThan(arithmetic, bound);
                        Assertions.assertEquals(predicate, SimplifyArithmeticComparisonRule.simplify(predicate, context));
                        // Range consumers still use monotonicity, independently of rearrangement eligibility.
                        Assertions.assertEquals(!zone.equals("America/New_York"),
                                ((DateAddSubMonotonic) arithmetic).inferRange(bound, bound, context).isPresent());
                    }
                }
                ComparisonPredicate hours = new LessThan(new HoursAdd(timestamp, new IntegerLiteral(1)), bound);
                Assertions.assertNotEquals(hours, SimplifyArithmeticComparisonRule.simplify(hours, context));
            }
        } finally {
            ConnectContext.remove();
            if (previous != null) {
                previous.setThreadLocalInfo();
            }
        }
    }

    @Test
    void testTimestampTzValidInverseDoesNotHideSourceRangeError() {
        ConnectContext previous = ConnectContext.get();
        ConnectContext connectContext = new ConnectContext();
        connectContext.setThreadLocalInfo();
        try {
            SlotReference timestamp = new SlotReference("ts", TimeStampTzType.of(6));
            IntegerLiteral one = new IntegerLiteral(1);
            connectContext.getSessionVariable().setTimeZone("+08:00");
            TimestampTzLiteral maximum = new TimestampTzLiteral(TimeStampTzType.of(6),
                    "9999-12-31 23:00:00+00:00");
            TimestampTzLiteral upperCutoff = new TimestampTzLiteral(TimeStampTzType.of(6),
                    "9999-12-30 12:00:00+00:00");
            Expression upperInverse = FoldConstantRuleOnFE.evaluate(new DaysAdd(upperCutoff, one), context);
            Assertions.assertEquals(new TimestampTzLiteral(TimeStampTzType.of(6),
                    "9999-12-31 12:00:00+00:00"), upperInverse);
            Assertions.assertThrows(AnalysisException.class, () -> DateTimeArithmetic.daysSub(maximum, one));
            Assertions.assertEquals(BooleanLiteral.TRUE,
                    FoldConstantRuleOnFE.evaluate(new GreaterThan(maximum, upperInverse), context));
            ComparisonPredicate subtract = new GreaterThan(new DaysSub(timestamp, one), upperCutoff);
            Assertions.assertEquals(subtract, SimplifyArithmeticComparisonRule.simplify(subtract, context));
            for (String operator : ImmutableList.of("<", "<=", ">", ">=", "=", "<=>")) {
                assertDateComparisonUnchanged("days_sub(AA, 1) " + operator
                        + " '9999-12-30 12:00:00+00:00'", TimeStampTzType.of(6));
                assertDateComparisonUnchanged("days_add(AA, -1) " + operator
                        + " '9999-12-30 12:00:00+00:00'", TimeStampTzType.of(6));
            }

            // The symmetric case crosses the lower local-year boundary in a negative offset.
            connectContext.getSessionVariable().setTimeZone("-08:00");
            TimestampTzLiteral minimum = new TimestampTzLiteral(TimeStampTzType.of(6),
                    "0000-01-01 01:00:00+00:00");
            TimestampTzLiteral lowerCutoff = new TimestampTzLiteral(TimeStampTzType.of(6),
                    "0000-01-02 12:00:00+00:00");
            Expression lowerInverse = FoldConstantRuleOnFE.evaluate(new DaysSub(lowerCutoff, one), context);
            Assertions.assertEquals(new TimestampTzLiteral(TimeStampTzType.of(6),
                    "0000-01-01 12:00:00+00:00"), lowerInverse);
            Assertions.assertThrows(AnalysisException.class, () -> DateTimeArithmetic.daysAdd(minimum, one));
            Assertions.assertEquals(BooleanLiteral.TRUE,
                    FoldConstantRuleOnFE.evaluate(new LessThan(minimum, lowerInverse), context));
            ComparisonPredicate add = new LessThan(new DaysAdd(timestamp, one), lowerCutoff);
            Assertions.assertEquals(add, SimplifyArithmeticComparisonRule.simplify(add, context));
        } finally {
            ConnectContext.remove();
            if (previous != null) {
                previous.setThreadLocalInfo();
            }
        }
    }

    @Test
    public void testNumeric() {
        executor = new ExpressionRuleExecutor(ImmutableList.of(
                ExpressionRewrite.bottomUp(SimplifyArithmeticComparisonRule.INSTANCE)
        ));

        // test tinyint type
        assertRewriteAfterSimplify("TA + 2 > 1", "(TA > (1 - 2))");
        assertRewriteAfterSimplify("TA - 2 > 1", "(TA > (1 + 2))");
        assertRewriteAfterSimplify("1 + TA > 2", "TA > (2 - 1)");
        assertRewriteAfterSimplify("-1 + TA > 2", "TA > (2 - (-1))");
        assertRewriteAfterSimplify("1 - TA > 2", "TA < (1 - 2)");
        assertRewriteAfterSimplify("-1 - TA > 2", "TA < ((-1) - 2)");
        assertRewriteAfterSimplify("2 * TA > 1", "((2 * TA) > 1)");
        assertRewriteAfterSimplify("-2 * TA > 1", "((-2 * TA) > 1)");
        assertRewriteAfterSimplify("2 / TA > 1", "((2 / TA) > 1)");
        assertRewriteAfterSimplify("-2 / TA > 1", "((-2 / TA) > 1)");
        assertRewriteAfterSimplify("TA * 2 > 1", "((TA * 2) > 1)");
        assertRewriteAfterSimplify("TA * (-2) > 1", "((TA * (-2)) > 1)");
        assertRewriteAfterSimplify("TA / 2 > 1", "TA > (1 * 2)");
        assertRewriteAfterSimplify("TA / -2 > 1", "(1 * -2) > TA");

        // test integer type
        assertRewriteAfterSimplify("IA + 2 > 1", "IA > cast((1 - 2) as INT)");
        assertRewriteAfterSimplify("IA - 2 > 1", "IA > cast((1 + 2) as INT)");
        assertRewriteAfterSimplify("1 + IA > 2", "IA > cast((2 - 1) as INT)");
        assertRewriteAfterSimplify("-1 + IA > 2", "IA > cast((2 - (-1)) as INT)");
        assertRewriteAfterSimplify("1 - IA > 2", "IA < cast((1 - 2) as INT)");
        assertRewriteAfterSimplify("-1 - IA > 2", "IA < cast(((-1) - 2) as INT)");
        assertRewriteAfterSimplify("2 * IA > 1", "((2 * IA) > 1)");
        assertRewriteAfterSimplify("-2 * IA > 1", "((-2 * IA) > 1)");
        assertRewriteAfterSimplify("2 / IA > 1", "((2 / IA) > 1)");
        assertRewriteAfterSimplify("-2 / IA > 1", "((-2 / IA) > 1)");
        assertRewriteAfterSimplify("IA * 2 > 1", "((IA * 2) > 1)");
        assertRewriteAfterSimplify("IA * (-2) > 1", "((IA * (-2)) > 1)");
        assertRewriteAfterSimplify("IA / 2 > 1", "(IA > cast((1 * 2) as INT))");
        assertRewriteAfterSimplify("IA / -2 > 1", "cast((1 * -2) as INT) > IA");

        // test integer type
        assertRewriteAfterSimplify("TA + 2 > 200", "cast(TA as SMALLINT) > (200 - 2)");
        assertRewriteAfterSimplify("TA - 2 > 200", "cast(TA as SMALLINT) > (200 + 2)");
        assertRewriteAfterSimplify("1 + TA > 200", "cast(TA as SMALLINT) > (200 - 1)");
        assertRewriteAfterSimplify("-1 + TA > 200", "cast(TA as SMALLINT) > (200 - (-1))");
        assertRewriteAfterSimplify("1 - TA > 200", "cast(TA as SMALLINT) < (1 - 200)");
        assertRewriteAfterSimplify("-1 - TA > 200", "cast(TA as SMALLINT) < ((-1) - 200)");
        assertRewriteAfterSimplify("2 * TA > 200", "((2 * TA) > 200)");
        assertRewriteAfterSimplify("-2 * TA > 200", "((-2 * TA) > 200)");
        assertRewriteAfterSimplify("2 / TA > 200", "((2 / TA) > 200)");
        assertRewriteAfterSimplify("-2 / TA > 200", "((-2 / TA) > 200)");
        assertRewriteAfterSimplify("TA * 2 > 200", "((TA * 2) > 200)");
        assertRewriteAfterSimplify("TA * (-2) > 200", "((TA * (-2)) > 200)");
        assertRewriteAfterSimplify("TA / 2 > 200", "cast(TA as SMALLINT) > (200 * 2)");
        assertRewriteAfterSimplify("TA / -2 > 200", "(200 * -2) > cast(TA as SMALLINT)");

        // test decimal type
        assertRewriteAfterSimplify("1.1 + IA > 2.22", "(cast(IA as DECIMALV3(12, 2)) > cast((2.22 - 1.1) as DECIMALV3(12, 2)))");
        assertRewriteAfterSimplify("-1.1 + IA > 2.22", "(cast(IA as DECIMALV3(12, 2)) > cast((2.22 - (-1.1)) as DECIMALV3(12, 2)))");
        assertRewriteAfterSimplify("1.1 - IA > 2.22", "(cast(IA as DECIMALV3(11, 1)) < cast((1.1 - 2.22) as DECIMALV3(11, 1)))");
        assertRewriteAfterSimplify("-1.1 - IA > 2.22", "(cast(IA as DECIMALV3(11, 1)) < cast((-1.1 - 2.22) as DECIMALV3(11, 1)))");
        assertRewriteAfterSimplify("2.22 * IA > 1.1", "((2.22 * IA) > 1.1)");
        assertRewriteAfterSimplify("-2.22 * IA > 1.1", "-2.22 * IA > 1.1");
        assertRewriteAfterSimplify("2.22 / IA > 1.1", "((2.22 / IA) > 1.1)");
        assertRewriteAfterSimplify("-2.22 / IA > 1.1", "((-2.22 / IA) > 1.1)");
        assertRewriteAfterSimplify("IA * 2.22 > 1.1", "IA * 2.22 > 1.1");
        assertRewriteAfterSimplify("IA * (-2.22) > 1.1", "IA * (-2.22) > 1.1");
        assertRewriteAfterSimplify("IA / 2.22 > 1.1", "(cast(IA as DECIMALV3(13, 3)) > cast((1.1 * 2.22) as DECIMALV3(13, 3)))");
        assertRewriteAfterSimplify("IA / (-2.22) > 1.1", "(cast((1.1 * -2.22) as DECIMALV3(13, 3)) > cast(IA as DECIMALV3(13, 3)))");

        // test (1 + IA) can be processed
        assertRewriteAfterSimplify("2 - (1 + IA) > 3", "(IA < cast(((2 - 3) - 1) as INT))");
        assertRewriteAfterSimplify("(1 - IA) / 2 > 3", "(IA < cast((1 - 6) as INT))");
        assertRewriteAfterSimplify("1 - IA / 2 > 3", "(IA < cast(((1 - 3) * 2) as INT))");
        assertRewriteAfterSimplify("(1 - (IA + 4)) / 2 > 3", "(IA < cast(((1 - 6) - 4) as INT))");
        assertRewriteAfterSimplify("2 * (1 + IA) > 1", "(2 * (1 + IA)) > 1");

        // test (IA + IB) can be processed
        assertRewriteAfterSimplify("2 - (1 + (IA + IB)) > 3", "(IA + IB) < cast(((2 - 3) - 1) as INT)");
        assertRewriteAfterSimplify("(1 - (IA + IB)) / 2 > 3", "(IA + IB) < cast((1 - 6) as INT)");
        assertRewriteAfterSimplify("1 - (IA + IB) / 2 > 3", "(IA + IB) < cast(((1 - 3) * 2) as INT)");
        assertRewriteAfterSimplify("2 * (1 + (IA + IB)) > 1", "(2 * (1 + (IA + IB))) > 1");
    }

    @Test
    public void testDateLike() {
        executor = new ExpressionRuleExecutor(ImmutableList.of(
                bottomUp(
                        SimplifyArithmeticRule.INSTANCE,
                        SimplifyArithmeticComparisonRule.INSTANCE,
                        FoldConstantRuleOnFE.VISITOR_INSTANCE
                )
        ));

        // test datetimev2 type
        assertRewriteAfterTypeCoercion("years_add(AA, 1) > '2021-01-01 00:00:00'", "(years_add(AA, 1) > '2021-01-01 00:00:00')");
        assertRewriteAfterTypeCoercion("years_sub(AA, 1) > '2021-01-01 00:00:00'", "(years_sub(AA, 1) > '2021-01-01 00:00:00')");
        assertRewriteAfterTypeCoercion("months_add(AA, 1) > '2021-01-01 00:00:00'", "(months_add(AA, 1) > '2021-01-01 00:00:00')");
        assertRewriteAfterTypeCoercion("months_sub(AA, 1) > '2021-01-01 00:00:00'", "(months_sub(AA, 1) > '2021-01-01 00:00:00')");
        assertRewriteAfterTypeCoercion("weeks_add(AA, 1) > '2021-01-01 00:00:00'", "(AA > '2020-12-25 00:00:00')");
        assertRewriteAfterTypeCoercion("weeks_sub(AA, 1) > '2021-01-01 00:00:00'", "(AA > '2021-01-08 00:00:00')");
        assertRewriteAfterTypeCoercion("days_add(AA, 1) > '2021-01-01 00:00:00'", "(AA > '2020-12-31 00:00:00')");
        assertRewriteAfterTypeCoercion("days_sub(AA, 1) > '2021-01-01 00:00:00'", "(AA > '2021-01-02 00:00:00')");
        assertRewriteAfterTypeCoercion("hours_add(AA, 1) > '2021-01-01 00:00:00'", "(AA > '2020-12-31 23:00:00')");
        assertRewriteAfterTypeCoercion("hours_sub(AA, 1) > '2021-01-01 00:00:00'", "(AA > '2021-01-01 01:00:00')");
        assertRewriteAfterTypeCoercion("minutes_add(AA, 1) > '2021-01-01 00:00:00'", "(AA > '2020-12-31 23:59:00')");
        assertRewriteAfterTypeCoercion("minutes_sub(AA, 1) > '2021-01-01 00:00:00'", "(AA > '2021-01-01 00:01:00')");
        assertRewriteAfterTypeCoercion("seconds_add(AA, 1) > '2021-01-01 00:00:00'", "(AA > '2020-12-31 23:59:59')");
        assertRewriteAfterTypeCoercion("seconds_sub(AA, 1) > '2021-01-01 00:00:00'", "(AA > '2021-01-01 00:00:01')");

        assertRewriteAfterTypeCoercion("years_add(AA, 1) > '2021-01-01'", "(years_add(AA, 1) > '2021-01-01 00:00:00')");
        assertRewriteAfterTypeCoercion("years_sub(AA, 1) > '2021-01-01'", "(years_sub(AA, 1) > '2021-01-01 00:00:00')");
        assertRewriteAfterTypeCoercion("months_add(AA, 1) > '2021-01-01'", "(months_add(AA, 1) > '2021-01-01 00:00:00')");
        assertRewriteAfterTypeCoercion("months_sub(AA, 1) > '2021-01-01'", "(months_sub(AA, 1) > '2021-01-01 00:00:00')");
        assertRewriteAfterTypeCoercion("weeks_add(AA, 1) > '2021-01-01'", "(AA > '2020-12-25 00:00:00')");
        assertRewriteAfterTypeCoercion("weeks_sub(AA, 1) > '2021-01-01'", "(AA > '2021-01-08 00:00:00')");
        assertRewriteAfterTypeCoercion("days_add(AA, 1) > '2021-01-01'", "(AA > '2020-12-31 00:00:00')");
        assertRewriteAfterTypeCoercion("days_sub(AA, 1) > '2021-01-01'", "(AA > '2021-01-02 00:00:00')");
        assertRewriteAfterTypeCoercion("hours_add(AA, 1) > '2021-01-01'", "(AA > '2020-12-31 23:00:00')");
        assertRewriteAfterTypeCoercion("hours_sub(AA, 1) > '2021-01-01'", "(AA > '2021-01-01 01:00:00')");
        assertRewriteAfterTypeCoercion("minutes_add(AA, 1) > '2021-01-01'", "(AA > '2020-12-31 23:59:00')");
        assertRewriteAfterTypeCoercion("minutes_sub(AA, 1) > '2021-01-01'", "(AA > '2021-01-01 00:01:00')");
        assertRewriteAfterTypeCoercion("seconds_add(AA, 1) > '2021-01-01'", "(AA > '2020-12-31 23:59:59')");
        assertRewriteAfterTypeCoercion("seconds_sub(AA, 1) > '2021-01-01'", "(AA > '2021-01-01 00:00:01')");

        // test date type
        assertRewriteAfterTypeCoercion("years_add(CA, 1) > '2021-01-01'", "(years_add(CA, 1) > date '2021-01-01')");
        assertRewriteAfterTypeCoercion("years_sub(CA, 1) > '2021-01-01'", "(years_sub(CA, 1) > date '2021-01-01')");
        assertRewriteAfterTypeCoercion("months_add(CA, 1) > '2021-01-01'", "(months_add(CA, 1) > date '2021-01-01')");
        assertRewriteAfterTypeCoercion("months_sub(CA, 1) > '2021-01-01'", "(months_sub(CA, 1) > date '2021-01-01')");
        assertRewriteAfterTypeCoercion("weeks_add(CA, 1) > '2021-01-01'", "(CA > date '2020-12-25')");
        assertRewriteAfterTypeCoercion("weeks_sub(CA, 1) > '2021-01-01'", "(CA > date '2021-01-08')");
        assertRewriteAfterTypeCoercion("days_add(CA, 1) > '2021-01-01'", "(CA > date '2020-12-31')");
        assertRewriteAfterTypeCoercion("days_sub(CA, 1) > '2021-01-01'", "(CA > date '2021-01-02')");
        assertRewriteAfterTypeCoercion("hours_add(CA, 1) > '2021-01-01'", "(cast(CA as DATETIMEV2(0)) > '2020-12-31 23:00:00')");
        assertRewriteAfterTypeCoercion("hours_sub(CA, 1) > '2021-01-01'", "(cast(CA as DATETIMEV2(0)) > '2021-01-01 01:00:00')");
        assertRewriteAfterTypeCoercion("minutes_add(CA, 1) > '2021-01-01'", "(cast(CA as DATETIMEV2(0)) > '2020-12-31 23:59:00')");
        assertRewriteAfterTypeCoercion("minutes_sub(CA, 1) > '2021-01-01'", "(cast(CA as DATETIMEV2(0)) > '2021-01-01 00:01:00')");
        assertRewriteAfterTypeCoercion("seconds_add(CA, 1) > '2021-01-01'", "(cast(CA as DATETIMEV2(0)) > '2020-12-31 23:59:59')");
        assertRewriteAfterTypeCoercion("seconds_sub(CA, 1) > '2021-01-01'", "(cast(CA as DATETIMEV2(0)) > '2021-01-01 00:00:01')");

        assertRewriteAfterTypeCoercion("years_add(CA, 1) > '2021-01-01 00:00:00'", "(years_add(CA, 1) > date '2021-01-01')");
        assertRewriteAfterTypeCoercion("years_sub(CA, 1) > '2021-01-01 00:00:00'", "(years_sub(CA, 1) > date '2021-01-01')");
        assertRewriteAfterTypeCoercion("months_add(CA, 1) > '2021-01-01 00:00:00'", "(months_add(CA, 1) > date '2021-01-01')");
        assertRewriteAfterTypeCoercion("months_sub(CA, 1) > '2021-01-01 00:00:00'", "(months_sub(CA, 1) > date '2021-01-01')");
        assertRewriteAfterTypeCoercion("weeks_add(CA, 1) > '2021-01-01 00:00:00'", "(CA > date '2020-12-25')");
        assertRewriteAfterTypeCoercion("weeks_sub(CA, 1) > '2021-01-01 00:00:00'", "(CA > date '2021-01-08')");
        assertRewriteAfterTypeCoercion("days_add(CA, 1) > '2021-01-01 00:00:00'", "(CA > date '2020-12-31')");
        assertRewriteAfterTypeCoercion("days_sub(CA, 1) > '2021-01-01 00:00:00'", "(CA > date '2021-01-02')");
        assertRewriteAfterTypeCoercion("hours_add(CA, 1) > '2021-01-01 00:00:00'", "(cast(CA as DATETIMEV2(0)) > '2020-12-31 23:00:00')");
        assertRewriteAfterTypeCoercion("hours_sub(CA, 1) > '2021-01-01 00:00:00'", "(cast(CA as DATETIMEV2(0)) > '2021-01-01 01:00:00')");
        assertRewriteAfterTypeCoercion("minutes_add(CA, 1) > '2021-01-01 00:00:00'", "(cast(CA as DATETIMEV2(0)) > '2020-12-31 23:59:00')");
        assertRewriteAfterTypeCoercion("minutes_sub(CA, 1) > '2021-01-01 00:00:00'", "(cast(CA as DATETIMEV2(0)) > '2021-01-01 00:01:00')");
        assertRewriteAfterTypeCoercion("seconds_add(CA, 1) > '2021-01-01 00:00:00'", "(cast(CA as DATETIMEV2(0)) > '2020-12-31 23:59:59')");
        assertRewriteAfterTypeCoercion("seconds_sub(CA, 1) > '2021-01-01 00:00:00'", "(cast(CA as DATETIMEV2(0)) > '2021-01-01 00:00:01')");
    }

    @Test
    public void testDateComparisonBoundaries() {
        // Use a fixed-offset session so the DAY inverse guard is exercised.
        cascadesContext.getConnectContext().getSessionVariable().setTimeZone("UTC");
        // Each expression needs one slot and one boundary. No table rows are needed.
        // The inverse operation exceeds the type range at both ends of that range.
        for (DataType type : ImmutableList.of(DateType.INSTANCE, DateTimeType.INSTANCE,
                DateV2Type.INSTANCE, DateTimeV2Type.of(0),
                DateTimeV2Type.of(6), TimeStampTzType.of(6), TimeStampNsType.INSTANCE)) {
            String minimum = "0000-01-01 00:00:00";
            String maximum = "9999-12-31 23:59:59.999999";
            if (type.isDateType() || type.isDateV2Type()) {
                minimum = "0000-01-01";
                maximum = "9999-12-31";
            } else if (type.isTimeStampNsType()) {
                minimum = "1677-09-21 00:12:43.145224192";
                maximum = "2262-04-11 23:47:16.854775807";
            } else if (type.isTimeStampTzType()) {
                minimum += "+00:00";
                maximum += "+00:00";
            } else if (type.isDateTimeType() || type.equals(DateTimeV2Type.of(0))) {
                maximum = "9999-12-31 23:59:59";
            }
            for (String unit : ImmutableList.of("weeks", "days", "hours", "minutes", "seconds")) {
                // Operations on hours, minutes, and seconds return DATETIME for DATE. Use its upper limit.
                String upperBoundary = (type.isDateType() || type.isDateV2Type())
                        && !unit.equals("weeks") && !unit.equals("days") ? "9999-12-31 23:59:59" : maximum;
                for (String operator : ImmutableList.of("<", "<=", ">", ">=", "=", "<=>")) {
                    assertDateComparisonUnchanged(unit + "_sub(AA, 1) " + operator + " '" + upperBoundary + "'", type);
                    assertDateComparisonUnchanged(unit + "_add(AA, 1) " + operator + " '" + minimum + "'", type);
                    // A negative interval changes which inverse operation exceeds the range.
                    assertDateComparisonUnchanged(unit + "_add(AA, -1) " + operator + " '" + upperBoundary + "'", type);
                    assertDateComparisonUnchanged(unit + "_sub(AA, -1) " + operator + " '" + minimum + "'", type);
                }
            }
            // A column can contain a boundary value. Planning cannot prove that its inverse is valid.
            assertDateComparisonUnchanged("days_sub(AA, 1) < AB", type);
            // NULL is not a date boundary. Keep the original null-safe comparison.
            assertDateComparisonUnchanged("days_sub(AA, 1) <=> NULL", type);
        }
    }

    @Test
    public void testTimestampComparisonWithinRange() {
        // Elapsed-time arithmetic keeps the existing optimization and fractional precision.
        cascadesContext.getConnectContext().getSessionVariable().setTimeZone("UTC");
        // TIMESTAMPTZ DAY arithmetic is deliberately excluded even in a fixed-offset session.
        for (DataType type : ImmutableList.of(TimeStampTzType.of(6), TimeStampNsType.INSTANCE)) {
            String fraction = type.isTimeStampNsType() ? ".123456789" : ".123456+00:00";
            Map<String, Slot> slots = Maps.newHashMap();
            slots.put("AA", new SlotReference("AA", type));
            ComparisonPredicate original = (ComparisonPredicate) typeCoercion(replaceUnboundSlot(
                    PARSER.parseExpression((type.isTimeStampTzType() ? "hours_sub(AA, 24)" : "days_sub(AA, 1)")
                            + " < '2026-11-13 15:03:12" + fraction + "'"), slots));
            Expression expected = typeCoercion(replaceUnboundSlot(
                    PARSER.parseExpression("AA < '2026-11-14 15:03:12" + fraction + "'"), slots));
            Expression actual = SimplifyArithmeticComparisonRule.simplify(original, context);
            Assertions.assertEquals(expected, FoldConstantRuleOnFE.evaluate(actual, context));
        }
    }

    private void assertDateComparisonUnchanged(String sql, DataType type) {
        Map<String, Slot> slots = Maps.newHashMap();
        slots.put("AA", new SlotReference("AA", type));
        slots.put("AB", new SlotReference("AB", type));
        ComparisonPredicate original = (ComparisonPredicate) typeCoercion(
                replaceUnboundSlot(PARSER.parseExpression(sql), slots));
        Assertions.assertEquals(original, SimplifyArithmeticComparisonRule.simplify(original, context),
                type + ": " + sql);
    }

    private void assertRewriteAfterSimplify(String expr, String expected) {
        Expression needRewriteExpression = PARSER.parseExpression(expr);
        needRewriteExpression = replaceUnboundSlot(needRewriteExpression, Maps.newHashMap());
        Expression rewritten = executor.rewrite(needRewriteExpression, context);
        Expression expectedExpression = PARSER.parseExpression(expected);
        Assertions.assertEquals(expectedExpression.toSql(), rewritten.toSql());
    }
}
