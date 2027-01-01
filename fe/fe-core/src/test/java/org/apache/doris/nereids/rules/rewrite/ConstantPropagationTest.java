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

package org.apache.doris.nereids.rules.rewrite;

import org.apache.doris.nereids.CascadesContext;
import org.apache.doris.nereids.analyzer.UnboundRelation;
import org.apache.doris.nereids.jobs.JobContext;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.properties.OrderKey;
import org.apache.doris.nereids.rules.expression.ExpressionRewriteContext;
import org.apache.doris.nereids.rules.expression.ExpressionRewriteTestHelper;
import org.apache.doris.nereids.trees.expressions.Add;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.Cast;
import org.apache.doris.nereids.trees.expressions.Divide;
import org.apache.doris.nereids.trees.expressions.EqualTo;
import org.apache.doris.nereids.trees.expressions.ExprId;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.GreaterThan;
import org.apache.doris.nereids.trees.expressions.InPredicate;
import org.apache.doris.nereids.trees.expressions.IsNull;
import org.apache.doris.nereids.trees.expressions.LessThan;
import org.apache.doris.nereids.trees.expressions.MatchAny;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.Not;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.functions.agg.Sum;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Abs;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Array;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Floor;
import org.apache.doris.nereids.trees.expressions.literal.BigIntLiteral;
import org.apache.doris.nereids.trees.expressions.literal.BooleanLiteral;
import org.apache.doris.nereids.trees.expressions.literal.DecimalV3Literal;
import org.apache.doris.nereids.trees.expressions.literal.DoubleLiteral;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLiteral;
import org.apache.doris.nereids.trees.expressions.literal.SmallIntLiteral;
import org.apache.doris.nereids.trees.expressions.literal.StringLiteral;
import org.apache.doris.nereids.trees.expressions.literal.TinyIntLiteral;
import org.apache.doris.nereids.trees.plans.JoinType;
import org.apache.doris.nereids.trees.plans.RelationId;
import org.apache.doris.nereids.trees.plans.logical.LogicalAggregate;
import org.apache.doris.nereids.trees.plans.logical.LogicalBlackholeSink;
import org.apache.doris.nereids.trees.plans.logical.LogicalFilter;
import org.apache.doris.nereids.trees.plans.logical.LogicalHaving;
import org.apache.doris.nereids.trees.plans.logical.LogicalJoin;
import org.apache.doris.nereids.trees.plans.logical.LogicalOlapScan;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.nereids.trees.plans.logical.LogicalProject;
import org.apache.doris.nereids.trees.plans.logical.LogicalSink;
import org.apache.doris.nereids.trees.plans.logical.LogicalSort;
import org.apache.doris.nereids.types.ArrayType;
import org.apache.doris.nereids.types.BigIntType;
import org.apache.doris.nereids.types.DataType;
import org.apache.doris.nereids.types.DecimalV2Type;
import org.apache.doris.nereids.types.DecimalV3Type;
import org.apache.doris.nereids.types.DoubleType;
import org.apache.doris.nereids.types.FloatType;
import org.apache.doris.nereids.types.IntegerType;
import org.apache.doris.nereids.types.MapType;
import org.apache.doris.nereids.types.SmallIntType;
import org.apache.doris.nereids.types.StringType;
import org.apache.doris.nereids.types.StructField;
import org.apache.doris.nereids.types.StructType;
import org.apache.doris.nereids.types.TinyIntType;
import org.apache.doris.nereids.util.ExpressionUtils;
import org.apache.doris.nereids.util.MemoTestUtils;
import org.apache.doris.nereids.util.PlanConstructor;
import org.apache.doris.nereids.util.TypeCoercionUtils;
import org.apache.doris.qe.ConnectContext;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

class ConstantPropagationTest {

    private final ConstantPropagation executor = new ConstantPropagation();
    private final NereidsParser parser = new NereidsParser();
    private final CascadesContext cascadesContext;

    private final JobContext jobContext;

    private final LogicalOlapScan student;
    private final SlotReference studentId;
    private final SlotReference studentGender;
    private final SlotReference studentAge;
    private final LogicalOlapScan score;
    private final SlotReference scoreSid;
    private final SlotReference scoreCid;
    private final SlotReference scoreGrade;
    private final LogicalFilter filter;

    ConstantPropagationTest() {
        cascadesContext = MemoTestUtils.createCascadesContext(
                new UnboundRelation(new RelationId(1), ImmutableList.of("tbl")));
        jobContext = new JobContext(cascadesContext, null);

        student = new LogicalOlapScan(PlanConstructor.getNextRelationId(), PlanConstructor.student, ImmutableList.of(""));
        studentId = (SlotReference) student.getOutput().get(0);
        studentGender = (SlotReference) student.getOutput().get(1);
        studentAge = (SlotReference) student.getOutput().get(3);

        score = new LogicalOlapScan(PlanConstructor.getNextRelationId(), PlanConstructor.score, ImmutableList.of(""));
        scoreSid = (SlotReference) score.getOutput().get(0);
        scoreCid = (SlotReference) score.getOutput().get(1);
        scoreGrade = (SlotReference) score.getOutput().get(2);

        filter = new LogicalFilter<>(ImmutableSet.of(BooleanLiteral.TRUE), student);
    }

    @Test
    public void testExpressionReplace() {
        assertRewrite("a = 1 and a = b", "a = 1 and b = 1");
        assertRewrite("a = 1 and a + b = 2 and b + c = 2 and c + d = 2 and d + e = 2 and e + f = 2",
                "a = 1 and b = 1 and c = 1 and d = 1 and e = 1 and f = 1");
        assertRewrite("(a = 1 and a + 1 = b or b = 2 and b + c = 5) and d = 4",
                "b = 2 and (a = 1 or c = 3) and d = 4");

        // Multiple equalities chained together
        assertRewrite("a = 10 and a = b and b = c", "a = 10 and b = 10 and c = 10");

        // Conflicting constants
        assertRewrite("a = 10 and a = 20", "false");
        assertRewrite("a = 10 and b = a and b = 20", "false");

        // Different data types
        assertRewrite("a = 1.5 and a = b", "cast(a as decimal(21, 1)) = cast(1.5 as decimal(21, 1)) and a = b");
        assertRewrite("SA = 'test' and SB = SA", "SA = 'test' and SB = 'test'");
        assertRewrite("BA = true and BB = BA", "BA = true and BB = true");

        // Complex arithmetic expressions
        assertRewrite("a = 10 and b = a + 5 and c = b * 2",
                "a = 10 and b = 15 and c = 30");
        assertRewrite("x = 5 and y = x * 2 and z = y + x",
                "x = 5 and y = 10 and z = 15");

        // OR conditions
        assertRewrite("(a = 1 and b = a) or (a = 2 and b = a)",
                "(a = 1 and b = 1) or (a = 2 and b = 2)");
        assertRewrite("a = 5 or (b = a and c = b)",
                "a = 5 or (b = a and c = b)");

        // Mixed AND/OR conditions
        assertRewrite("(a = 1 and b = a) or (c = 2 and d = c and e = d)",
                "(a = 1 and b = 1) or (c = 2 and d = 2 and e = 2)");

        // Multiple arithmetic operations
        assertRewrite("x = 10 and y = x + 5 and z = y * 2 and w = z - x",
                "x = 10 and y = 15 and z = 30 and w = 20");

        // Complex expressions with multiple variables
        assertRewrite("a = 5 and b = a and c = a + b and d = b + c",
                "a = 5 and c = 10 and d = 15 and b = 5");

        // Transitive equality relationships
        assertRewrite("x = y and y = z and z = 100",
                "z = 100 and x = 100 and y = 100");

        // Redundant conditions
        assertRewrite("a = 10 and a = 10 and b = a",
                "a = 10 and b = 10");

        // Mixed constant types in expressions
        assertRewrite("x = 10 and y = x/2 and z = y + 5",
                "x = 10 and y = 5 and z = 10");
    }

    @Test
    void testExpressionNotReplace() {
        // for `a = b`, if a and b's qualifier diff, will not rewrite it.
        assertRewrite("t.a = 1 and t.a = t.b", "a = 1 and b = 1");
        assertRewrite("t1.a = 1 and t1.a = t2.b", "a = 1 and a = b and b = 1");

        // for `a is not null`, if this Not isGeneratedIsNotNull, then will not rewrite it
        SlotReference a = new SlotReference("a", IntegerType.INSTANCE, true);
        Expression expr1 = ExpressionUtils.and(new EqualTo(a, new IntegerLiteral(1)), new Not(new IsNull(a), false));
        Expression rewrittenExpr1 = rewriteExpression(expr1, true);
        Expression expectExpr1 = new EqualTo(a, new IntegerLiteral(1));
        Assertions.assertEquals(expectExpr1, rewrittenExpr1);
        Expression expr2 = ExpressionUtils.and(new EqualTo(a, new IntegerLiteral(1)), new Not(new IsNull(a), true));
        Expression rewrittenExpr2 = rewriteExpression(expr2, true);
        Assertions.assertEquals(expr2, rewrittenExpr2);

        // for `a match_any xx`, don't replace it, because the match require left child is column, not literal
        SlotReference b = new SlotReference("b", StringType.INSTANCE, true);
        Expression expr3 = ExpressionUtils.and(new EqualTo(b, new StringLiteral("hello")), new MatchAny(b, new StringLiteral("%ll%")));
        Expression rewrittenExpr3 = rewriteExpression(expr3, true);
        Assertions.assertEquals(expr3, rewrittenExpr3);
    }

    @Test
    void testDecimalCastChildIsNotReplacedByConstant() {
        DecimalV3Type type = DecimalV3Type.createDecimalV3Type(38, 37);
        SlotReference value = new SlotReference("v", type, true);
        SlotReference other = new SlotReference("other", type, true);
        Expression knownValue = new EqualTo(value, new DecimalV3Literal(type, new BigDecimal("3")));
        for (DataType target :
                ImmutableList.of(DoubleType.INSTANCE, DecimalV2Type.SYSTEM_DEFAULT)) {
            Expression castComparison = new EqualTo(new Cast(value, target), new Cast(other, target));
            Expression rewritten = rewriteExpression(ExpressionUtils.and(knownValue, castComparison), true);
            Assertions.assertTrue(ExpressionUtils.extractConjunction(rewritten).contains(castComparison));
            Expression arrayComparison = new EqualTo(
                    new Cast(new Array(value), ArrayType.of(target)),
                    new Cast(new Array(other), ArrayType.of(target)));
            Expression rewrittenArray = rewriteExpression(ExpressionUtils.and(knownValue, arrayComparison), true);
            Assertions.assertTrue(ExpressionUtils.extractConjunction(rewrittenArray).contains(arrayComparison));
        }

        DecimalV3Type midpointType = DecimalV3Type.createDecimalV3Type(26, 25);
        SlotReference midpoint = new SlotReference("midpoint", midpointType, true);
        SlotReference otherMidpoint = new SlotReference("other_midpoint", midpointType, true);
        Expression knownMidpoint = new EqualTo(midpoint, new DecimalV3Literal(midpointType,
                new BigDecimal("1.0000000596046447753906251")));
        for (Expression floatComparison : ImmutableList.of(
                new EqualTo(new Cast(midpoint, FloatType.INSTANCE), new Cast(otherMidpoint, FloatType.INSTANCE)),
                new EqualTo(new Cast(new Array(midpoint), ArrayType.of(FloatType.INSTANCE)),
                        new Cast(new Array(otherMidpoint), ArrayType.of(FloatType.INSTANCE))))) {
            Expression rewritten = rewriteExpression(ExpressionUtils.and(knownMidpoint, floatComparison), true);
            Assertions.assertTrue(ExpressionUtils.extractConjunction(rewritten).contains(floatComparison));
        }
    }

    private static boolean requiresBeDecimalCast(DataType source, DataType target) {
        return new Cast(new SlotReference("source", source), target).requiresBeDecimalCast();
    }

    @Test
    void testDecimalFloatingCastOnlyFoldsWhenFeAndBeAgree() {
        DecimalV3Type shortDecimal = DecimalV3Type.createDecimalV3Type(2, 1);
        Cast shortCast = new Cast(new SlotReference("source", shortDecimal), DoubleType.INSTANCE);
        Assertions.assertTrue(shortCast.hasSameFeAndBeFloatingValue(
                new DecimalV3Literal(shortDecimal, new BigDecimal("1.0"))));
        Cast shortFloatCast = new Cast(new SlotReference("source", shortDecimal), FloatType.INSTANCE);
        Assertions.assertTrue(shortFloatCast.hasSameFeAndBeFloatingValue(
                new DecimalV3Literal(shortDecimal, new BigDecimal("1.0"))));

        DecimalV3Type longDecimal = DecimalV3Type.createDecimalV3Type(38, 37);
        Cast longCast = new Cast(new SlotReference("source", longDecimal), DoubleType.INSTANCE);
        Assertions.assertTrue(longCast.hasSameFeAndBeFloatingValue(
                new DecimalV3Literal(longDecimal, new BigDecimal("1"))));
        Assertions.assertFalse(longCast.hasSameFeAndBeFloatingValue(
                new DecimalV3Literal(longDecimal, new BigDecimal("3"))));

        DecimalV3Type midpointType = DecimalV3Type.createDecimalV3Type(26, 25);
        Cast midpointCast = new Cast(new SlotReference("source", midpointType), FloatType.INSTANCE);
        Assertions.assertFalse(midpointCast.hasSameFeAndBeFloatingValue(new DecimalV3Literal(midpointType,
                new BigDecimal("1.0000000596046447753906251"))));

        Cast sameInteger = new Cast(new Cast(new DecimalV3Literal(longDecimal, new BigDecimal("1.5")),
                DoubleType.INSTANCE), TinyIntType.INSTANCE);
        Assertions.assertFalse(ExpressionUtils.hasUnprovenBeDecimalCast(sameInteger, Optional.empty()));
        DecimalV3Type differentIntegerType = DecimalV3Type.createDecimalV3Type(38, 36);
        Cast differentInteger = new Cast(new Cast(new DecimalV3Literal(differentIntegerType,
                new BigDecimal("7")), DoubleType.INSTANCE), TinyIntType.INSTANCE);
        Assertions.assertTrue(ExpressionUtils.hasUnprovenBeDecimalCast(differentInteger, Optional.empty()));
        Cast sameFloat = new Cast(new Cast(new DecimalV3Literal(longDecimal, new BigDecimal("3")),
                DoubleType.INSTANCE), FloatType.INSTANCE);
        Assertions.assertFalse(ExpressionUtils.hasUnprovenBeDecimalCast(sameFloat, Optional.empty()));
    }

    @Test
    void testWideDecimalIntegerBoundUsesStableOperandsAndInterval() {
        ConnectContext previous = ConnectContext.get();
        ConnectContext context = cascadesContext.getConnectContext();
        boolean previousDecimal256 = context.getSessionVariable().enableDecimal256;
        context.getSessionVariable().enableDecimal256 = true;
        context.setThreadLocalInfo();
        try {
            DecimalV3Type highScale = DecimalV3Type.createDecimalV3Type(76, 75);
            Cast one = new Cast(new Cast(new DecimalV3Literal(highScale, new BigDecimal("1.5")),
                    DoubleType.INSTANCE), TinyIntType.INSTANCE);
            Assertions.assertFalse(ExpressionUtils.hasUnprovenBeDecimalCast(one, Optional.empty()));

            DecimalV3Type singleLimb = DecimalV3Type.createDecimalV3Type(39, 16);
            Cast ten = new Cast(new Cast(new DecimalV3Literal(singleLimb, new BigDecimal("10")),
                    DoubleType.INSTANCE), TinyIntType.INSTANCE);
            Assertions.assertFalse(ExpressionUtils.hasUnprovenBeDecimalCast(ten, Optional.empty()));

            DecimalV3Type boundaryType = DecimalV3Type.createDecimalV3Type(76, 74);
            Cast boundary = new Cast(new Cast(new DecimalV3Literal(boundaryType, new BigDecimal("10")),
                    DoubleType.INSTANCE), TinyIntType.INSTANCE);
            Assertions.assertFalse(ExpressionUtils.hasUnprovenBeDecimalCast(boundary, Optional.empty()));
            Assertions.assertTrue(((Cast) boundary.child()).hasSameFeAndBeFloatingValue(
                    new DecimalV3Literal(boundaryType, new BigDecimal("10"))));

            DecimalV3Type crossLimb = DecimalV3Type.createDecimalV3Type(39, 19);
            Cast crossLimbTen = new Cast(new Cast(new DecimalV3Literal(crossLimb, new BigDecimal("10")),
                    DoubleType.INSTANCE), TinyIntType.INSTANCE);
            Assertions.assertFalse(ExpressionUtils.hasUnprovenBeDecimalCast(crossLimbTen, Optional.empty()));

            DecimalV3Type wideMedium = DecimalV3Type.createDecimalV3Type(50, 20);
            Cast mediumTen = new Cast(new Cast(new DecimalV3Literal(wideMedium, new BigDecimal("10")),
                    DoubleType.INSTANCE), TinyIntType.INSTANCE);
            Assertions.assertFalse(ExpressionUtils.hasUnprovenBeDecimalCast(mediumTen, Optional.empty()));

            DecimalV3Type rounded = DecimalV3Type.createDecimalV3Type(76, 36);
            Cast roundedSeven = new Cast(new Cast(new DecimalV3Literal(rounded, new BigDecimal("7")),
                    DoubleType.INSTANCE), TinyIntType.INSTANCE);
            Assertions.assertTrue(ExpressionUtils.hasUnprovenBeDecimalCast(roundedSeven, Optional.empty()));

            SlotReference highValue = new SlotReference("high_value", highScale, false);
            SlotReference highBound = new SlotReference("high_bound", boundaryType, false);
            Expression knownHighBound = new EqualTo(highBound,
                    new DecimalV3Literal(boundaryType, new BigDecimal("10")));
            Expression highComparison = TypeCoercionUtils.processComparisonPredicate(new LessThan(highValue,
                    new Cast(new Cast(highBound, DoubleType.INSTANCE), TinyIntType.INSTANCE)));
            Assertions.assertTrue(ExpressionUtils.extractConjunction(
                    rewriteExpression(ExpressionUtils.and(knownHighBound, highComparison), true))
                    .contains(BooleanLiteral.TRUE));
        } finally {
            context.getSessionVariable().enableDecimal256 = previousDecimal256;
            ConnectContext.remove();
            if (previous != null) {
                previous.setThreadLocalInfo();
            }
        }
    }

    @Test
    void testKnownDecimalBoundRetainsImplicitComparisonRange() {
        DecimalV3Type narrowRange = DecimalV3Type.createDecimalV3Type(38, 38);
        DecimalV3Type boundType = DecimalV3Type.createDecimalV3Type(38, 37);
        SlotReference value = new SlotReference("v", narrowRange, true);
        SlotReference bound = new SlotReference("a", boundType, true);
        DecimalV3Literal three = new DecimalV3Literal(boundType, new BigDecimal("3"));
        Expression knownValue = new EqualTo(bound, three);
        Expression implicit = new LessThan(new Cast(value, DoubleType.INSTANCE).asComparisonCoercion(),
                new Cast(bound, DoubleType.INSTANCE).asComparisonCoercion());
        Expression rewritten = rewriteExpression(ExpressionUtils.and(knownValue, implicit), true);
        Assertions.assertFalse(rewritten.anyMatch(node -> node instanceof LessThan));
        Assertions.assertTrue(ExpressionUtils.extractConjunction(rewritten)
                .contains(new Not(new IsNull(value))), rewritten.toSql());
        Expression rewrittenNested = rewriteExpression(ExpressionUtils.and(knownValue, new Not(implicit)), true);
        Assertions.assertFalse(rewrittenNested.anyMatch(node -> node instanceof LessThan));
        Expression reversedPositive = new GreaterThan(new Cast(bound, DoubleType.INSTANCE).asComparisonCoercion(),
                new Cast(value, DoubleType.INSTANCE).asComparisonCoercion());
        Assertions.assertTrue(ExpressionUtils.extractConjunction(
                rewriteExpression(ExpressionUtils.and(knownValue, reversedPositive), true))
                .contains(new Not(new IsNull(value))));

        Expression negativeKnown = new EqualTo(bound,
                new DecimalV3Literal(boundType, new BigDecimal("-3")));
        Assertions.assertEquals(BooleanLiteral.FALSE,
                rewriteExpression(ExpressionUtils.and(negativeKnown, implicit), true));
        Assertions.assertEquals(BooleanLiteral.FALSE,
                rewriteExpression(ExpressionUtils.and(negativeKnown, reversedPositive), true));

        Expression explicit = new LessThan(new Cast(value, DoubleType.INSTANCE),
                new Cast(bound, DoubleType.INSTANCE));
        Expression rewrittenExplicit = rewriteExpression(ExpressionUtils.and(knownValue, explicit), true);
        Assertions.assertTrue(rewrittenExplicit.anyMatch(node -> node instanceof LessThan));

        DecimalV3Type shortBoundType = DecimalV3Type.createDecimalV3Type(2, 1);
        SlotReference shortBound = new SlotReference("short_bound", shortBoundType, true);
        Expression widenedBound = new Cast(shortBound, boundType);
        Expression implicitWidening = new LessThan(new Cast(value, DoubleType.INSTANCE).asComparisonCoercion(),
                new Cast(widenedBound, DoubleType.INSTANCE).asComparisonCoercion());
        Expression widenedKnown = new EqualTo(shortBound,
                new DecimalV3Literal(shortBoundType, new BigDecimal("1")));
        Expression rewrittenWidening = rewriteExpression(ExpressionUtils.and(widenedKnown, implicitWidening), true);
        Assertions.assertFalse(rewrittenWidening.anyMatch(node -> node instanceof LessThan));
        Expression reverseWidening = new GreaterThan(
                new Cast(widenedBound, DoubleType.INSTANCE).asComparisonCoercion(),
                new Cast(value, DoubleType.INSTANCE).asComparisonCoercion());
        Expression rewrittenReverse = rewriteExpression(ExpressionUtils.and(widenedKnown, reverseWidening), true);
        Assertions.assertFalse(rewrittenReverse.anyMatch(node -> node instanceof GreaterThan));

        DecimalV3Type roundedSourceType = DecimalV3Type.createDecimalV3Type(3, 2);
        DecimalV3Type roundedTargetType = DecimalV3Type.createDecimalV3Type(2, 1);
        SlotReference roundedSource = new SlotReference("rounded", roundedSourceType, true);
        Expression roundedBound = new Cast(roundedSource, roundedTargetType);
        Expression roundedComparison = new LessThan(new Cast(value, DoubleType.INSTANCE).asComparisonCoercion(),
                new Cast(roundedBound, DoubleType.INSTANCE).asComparisonCoercion());
        Expression roundedKnown = new EqualTo(roundedSource,
                new DecimalV3Literal(roundedSourceType, new BigDecimal("0.99")));
        Assertions.assertFalse(rewriteExpression(ExpressionUtils.and(roundedKnown, roundedComparison), true)
                .anyMatch(node -> node instanceof LessThan));

        Expression overflowingKnown = new EqualTo(roundedSource,
                new DecimalV3Literal(roundedSourceType, new BigDecimal("9.99")));
        Assertions.assertTrue(rewriteExpression(ExpressionUtils.and(overflowingKnown, roundedComparison), true)
                .anyMatch(node -> node instanceof LessThan));

        DecimalV3Type doubleRoundSourceType = DecimalV3Type.createDecimalV3Type(4, 3);
        SlotReference doubleRoundSource = new SlotReference("double_round", doubleRoundSourceType, true);
        Expression doubleRoundedBound = new Cast(new Cast(doubleRoundSource, roundedSourceType), roundedTargetType);
        Expression doubleRoundedComparison = new LessThan(
                new Cast(value, DoubleType.INSTANCE).asComparisonCoercion(),
                new Cast(doubleRoundedBound, DoubleType.INSTANCE).asComparisonCoercion());
        Expression doubleRoundedKnown = new EqualTo(doubleRoundSource,
                new DecimalV3Literal(doubleRoundSourceType, new BigDecimal("0.949")));
        Assertions.assertFalse(rewriteExpression(ExpressionUtils.and(doubleRoundedKnown,
                doubleRoundedComparison), true).anyMatch(node -> node instanceof LessThan));

        Expression nestedOverflow = new Cast(new Cast(roundedSource, roundedTargetType), roundedSourceType);
        Expression nestedOverflowComparison = new LessThan(
                new Cast(value, DoubleType.INSTANCE).asComparisonCoercion(),
                new Cast(nestedOverflow, DoubleType.INSTANCE).asComparisonCoercion());
        Assertions.assertTrue(rewriteExpression(ExpressionUtils.and(overflowingKnown,
                nestedOverflowComparison), true).anyMatch(node -> node instanceof LessThan));

        SlotReference integerSource = new SlotReference("integer_bound", TinyIntType.INSTANCE, true);
        Expression integerBound = new Cast(integerSource, roundedTargetType);
        Expression integerComparison = new LessThan(new Cast(value, DoubleType.INSTANCE).asComparisonCoercion(),
                new Cast(integerBound, DoubleType.INSTANCE).asComparisonCoercion());
        Expression integerKnown = new EqualTo(integerSource, new TinyIntLiteral((byte) 1));
        Assertions.assertFalse(rewriteExpression(ExpressionUtils.and(integerKnown, integerComparison), true)
                .anyMatch(node -> node instanceof LessThan));
    }

    @Test
    void testKnownDecimalBoundThroughFinalIntegerCast() {
        DecimalV3Type valueType = DecimalV3Type.createDecimalV3Type(38, 38);
        SlotReference value = new SlotReference("v", valueType, true);
        DecimalV3Type safeType = DecimalV3Type.createDecimalV3Type(38, 37);
        SlotReference safeSource = new SlotReference("safe", safeType, true);
        Expression safeInteger = new Cast(new Cast(safeSource, DoubleType.INSTANCE), TinyIntType.INSTANCE);
        Expression safeKnown = new EqualTo(safeSource,
                new DecimalV3Literal(safeType, new BigDecimal("1.5")));
        Expression safeComparison = new LessThan(new Cast(value, DoubleType.INSTANCE).asComparisonCoercion(),
                new Cast(safeInteger, DoubleType.INSTANCE).asComparisonCoercion());
        Expression safeRewritten = rewriteExpression(ExpressionUtils.and(safeKnown, safeComparison), true);
        Assertions.assertFalse(safeRewritten.anyMatch(node -> node instanceof LessThan));
        Expression reversed = new GreaterThan(new Cast(safeInteger, DoubleType.INSTANCE).asComparisonCoercion(),
                new Cast(value, DoubleType.INSTANCE).asComparisonCoercion());
        Assertions.assertFalse(rewriteExpression(ExpressionUtils.and(safeKnown, reversed), true)
                .anyMatch(node -> node instanceof GreaterThan));
        Expression nativeComparison = TypeCoercionUtils.processComparisonPredicate(new LessThan(value, safeInteger));
        Assertions.assertFalse(rewriteExpression(ExpressionUtils.and(safeKnown, nativeComparison), true)
                .anyMatch(node -> node instanceof LessThan));
        Expression wrappedInteger = new Cast(new Abs(new Cast(safeSource, DoubleType.INSTANCE)),
                TinyIntType.INSTANCE);
        Expression wrappedComparison = TypeCoercionUtils.processComparisonPredicate(
                new LessThan(value, wrappedInteger));
        Expression wrappedRewritten = rewriteExpression(ExpressionUtils.and(safeKnown, wrappedComparison), true);
        Assertions.assertTrue(ExpressionUtils.extractConjunction(wrappedRewritten)
                .contains(new Not(new IsNull(value))), wrappedRewritten.toSql());

        Expression dividedInteger = new Cast(new Divide(new Cast(safeSource, DoubleType.INSTANCE),
                new DoubleLiteral(2)), TinyIntType.INSTANCE);
        Expression dividedKnown = new EqualTo(safeSource,
                new DecimalV3Literal(safeType, new BigDecimal("3")));
        Expression dividedComparison = TypeCoercionUtils.processComparisonPredicate(
                new LessThan(value, dividedInteger));
        Expression dividedRewritten = rewriteExpression(ExpressionUtils.and(dividedKnown, dividedComparison), true);
        Assertions.assertTrue(ExpressionUtils.extractConjunction(dividedRewritten)
                .contains(new Not(new IsNull(value))), dividedRewritten.toSql());

        Expression zeroDivisor = new Cast(new Divide(new Cast(
                new DecimalV3Literal(safeType, new BigDecimal("3")), DoubleType.INSTANCE),
                new DoubleLiteral(0)), TinyIntType.INSTANCE);
        Assertions.assertTrue(ExpressionUtils.hasUnprovenBeDecimalCast(zeroDivisor,
                Optional.of(new ExpressionRewriteContext(cascadesContext))));
        Assertions.assertFalse(ExpressionUtils.checkUniformValue(zeroDivisor.child(0),
                Optional.of(new ExpressionRewriteContext(cascadesContext))).isPresent());

        DecimalV3Type unsafeType = DecimalV3Type.createDecimalV3Type(38, 36);
        SlotReference unsafeSource = new SlotReference("unsafe", unsafeType, true);
        Expression unsafeInteger = new Cast(new Cast(unsafeSource, DoubleType.INSTANCE), TinyIntType.INSTANCE);
        Expression unsafeKnown = new EqualTo(unsafeSource,
                new DecimalV3Literal(unsafeType, new BigDecimal("7")));
        Expression unsafeComparison = new LessThan(new Cast(value, DoubleType.INSTANCE).asComparisonCoercion(),
                new Cast(unsafeInteger, DoubleType.INSTANCE).asComparisonCoercion());
        Assertions.assertTrue(rewriteExpression(ExpressionUtils.and(unsafeKnown, unsafeComparison), true)
                .anyMatch(node -> node instanceof LessThan));
        Expression unsafeFloor = new Cast(new Floor(new Cast(
                new DecimalV3Literal(unsafeType, new BigDecimal("7")), DoubleType.INSTANCE)),
                TinyIntType.INSTANCE);
        Assertions.assertTrue(ExpressionUtils.hasUnprovenBeDecimalCast(unsafeFloor,
                Optional.of(new ExpressionRewriteContext(cascadesContext))));
    }

    @Test
    void testKnownDecimalBoundSkipsDisabledDecimal256() {
        ConnectContext previous = ConnectContext.get();
        ConnectContext context = cascadesContext.getConnectContext();
        boolean previousDecimal256 = context.getSessionVariable().enableDecimal256;
        context.getSessionVariable().enableDecimal256 = false;
        context.setThreadLocalInfo();
        try {
            DecimalV3Type wide = DecimalV3Type.createDecimalV3TypeNotCheck256(76, 10);
            SlotReference value = new SlotReference("int_value", IntegerType.INSTANCE, true);
            Expression integer = new Cast(new Cast(new Cast(value, wide), DoubleType.INSTANCE),
                    IntegerType.INSTANCE);
            Expression comparison = new EqualTo(integer, new IntegerLiteral(1));
            Expression known = new EqualTo(value, new IntegerLiteral(1));
            Assertions.assertTrue(rewriteExpression(ExpressionUtils.and(known, comparison), true)
                    .anyMatch(node -> node instanceof EqualTo && node.equals(comparison)));
        } finally {
            context.getSessionVariable().enableDecimal256 = previousDecimal256;
            ConnectContext.remove();
            if (previous != null) {
                previous.setThreadLocalInfo();
            }
        }
    }

    @Test
    void testFinalIntegerCastCanUseSymbolicUniformFromChildProject() {
        DecimalV3Type sourceType = DecimalV3Type.createDecimalV3Type(38, 37);
        Alias safeProjection = new Alias(new Cast(new DecimalV3Literal(sourceType, new BigDecimal("1.5")),
                DoubleType.INSTANCE), "safe_float");
        LogicalProject<?> safeProject = new LogicalProject<>(ImmutableList.of(studentId, safeProjection), student);
        Expression safePredicate = new EqualTo(new Cast(safeProjection.toSlot(), TinyIntType.INSTANCE),
                new TinyIntLiteral((byte) 1));
        LogicalFilter<?> safeFilter = new LogicalFilter<>(ImmutableSet.of(safePredicate), safeProject);
        Assertions.assertEquals(BooleanLiteral.TRUE,
                executor.replaceConstantsAndRewriteExpr(safeFilter, safePredicate, cascadesContext));

        Alias safeAbsProjection = new Alias(new Abs(new Cast(
                new DecimalV3Literal(sourceType, new BigDecimal("1.5")), DoubleType.INSTANCE)), "safe_abs");
        LogicalProject<?> safeAbsProject = new LogicalProject<>(ImmutableList.of(studentId, safeAbsProjection),
                student);
        Expression safeAbsPredicate = new EqualTo(new Cast(safeAbsProjection.toSlot(), TinyIntType.INSTANCE),
                new TinyIntLiteral((byte) 1));
        LogicalFilter<?> safeAbsFilter = new LogicalFilter<>(ImmutableSet.of(safeAbsPredicate), safeAbsProject);
        Assertions.assertEquals(BooleanLiteral.TRUE,
                executor.replaceConstantsAndRewriteExpr(safeAbsFilter, safeAbsPredicate, cascadesContext));

        Expression outerAbsPredicate = new EqualTo(
                new Cast(new Abs(safeProjection.toSlot()), TinyIntType.INSTANCE), new TinyIntLiteral((byte) 1));
        LogicalFilter<?> outerAbsFilter = new LogicalFilter<>(ImmutableSet.of(outerAbsPredicate), safeProject);
        Assertions.assertEquals(BooleanLiteral.TRUE,
                executor.replaceConstantsAndRewriteExpr(outerAbsFilter, outerAbsPredicate, cascadesContext));

        Expression widenedPredicate = new EqualTo(new Cast(new Cast(safeProjection.toSlot(),
                TinyIntType.INSTANCE), SmallIntType.INSTANCE), new SmallIntLiteral((short) 1));
        LogicalFilter<?> widenedFilter = new LogicalFilter<>(ImmutableSet.of(widenedPredicate), safeProject);
        Assertions.assertEquals(BooleanLiteral.TRUE,
                executor.replaceConstantsAndRewriteExpr(widenedFilter, widenedPredicate, cascadesContext));

        DecimalV3Type unsafeType = DecimalV3Type.createDecimalV3Type(38, 36);
        Alias unsafeProjection = new Alias(new Cast(new DecimalV3Literal(unsafeType, new BigDecimal("7")),
                DoubleType.INSTANCE), "unsafe_float");
        LogicalProject<?> unsafeProject = new LogicalProject<>(ImmutableList.of(studentId, unsafeProjection), student);
        Expression unsafePredicate = new EqualTo(new Cast(unsafeProjection.toSlot(), TinyIntType.INSTANCE),
                new TinyIntLiteral((byte) 7));
        LogicalFilter<?> unsafeFilter = new LogicalFilter<>(ImmutableSet.of(unsafePredicate), unsafeProject);
        Assertions.assertEquals(BooleanLiteral.TRUE,
                executor.replaceConstantsAndRewriteExpr(unsafeFilter, unsafePredicate, cascadesContext));
    }

    @Test
    void testNestedDecimalCastProofDoesNotRevisitSubtree() {
        DecimalV3Type type = DecimalV3Type.createDecimalV3Type(38, 36);
        Expression nested = new DecimalV3Literal(type, new BigDecimal("7"));
        for (int i = 0; i < 24; i++) {
            nested = new Cast(new Cast(new Cast(nested, DoubleType.INSTANCE), TinyIntType.INSTANCE), type);
        }
        Expression expression = nested;
        Assertions.assertTimeoutPreemptively(Duration.ofSeconds(5), () -> Assertions.assertTrue(
                ExpressionUtils.hasUnprovenBeDecimalCast(expression,
                        Optional.of(new ExpressionRewriteContext(cascadesContext)))));
    }

    @Test
    void testNonDecimalNestedCastProofDoesNotRescan() {
        Expression nested = new IntegerLiteral(1);
        for (int i = 0; i < 128; i++) {
            nested = new Cast(new Cast(nested, DoubleType.INSTANCE), IntegerType.INSTANCE);
        }
        Expression expression = nested;
        Optional<ExpressionRewriteContext> context = Optional.of(new ExpressionRewriteContext(cascadesContext));
        Assertions.assertTimeoutPreemptively(Duration.ofSeconds(5), () -> {
            Assertions.assertFalse(ExpressionUtils.hasUnprovenBeDecimalCast(expression, context));
            Assertions.assertTrue(ExpressionUtils.checkConstantExpr(expression, context).isPresent());
            Assertions.assertTrue(ExpressionUtils.checkUniformValue(expression, context).isPresent());
        });
    }

    @Test
    void testSuccessfulNestedDecimalCastProofReusesVerifiedValues() {
        DecimalV3Type type = DecimalV3Type.createDecimalV3Type(9, 2);
        Expression nested = new DecimalV3Literal(type, new BigDecimal("1.5"));
        for (int i = 0; i < 128; i++) {
            nested = new Cast(new Cast(new Cast(nested, DoubleType.INSTANCE), TinyIntType.INSTANCE), type);
        }
        Expression expression = nested;
        Optional<ExpressionRewriteContext> context = Optional.of(new ExpressionRewriteContext(cascadesContext));
        Assertions.assertTimeoutPreemptively(Duration.ofSeconds(5), () -> {
            Assertions.assertTrue(ExpressionUtils.checkConstantExpr(expression, context).isPresent());
            Assertions.assertTrue(ExpressionUtils.checkUniformValue(expression, context).isPresent());
        });
    }

    @Test
    void testSuccessfulWrappedDecimalCastProofReusesVerifiedValues() {
        DecimalV3Type type = DecimalV3Type.createDecimalV3Type(9, 2);
        Expression nested = new DecimalV3Literal(type, new BigDecimal("1.5"));
        for (int i = 0; i < 128; i++) {
            nested = new Cast(new Cast(new Abs(new Cast(nested, DoubleType.INSTANCE)),
                    TinyIntType.INSTANCE), type);
        }
        Expression expression = nested;
        Optional<ExpressionRewriteContext> context = Optional.of(new ExpressionRewriteContext(cascadesContext));
        Assertions.assertTimeoutPreemptively(Duration.ofSeconds(5), () -> {
            Assertions.assertTrue(ExpressionUtils.checkConstantExpr(expression, context).isPresent());
            Assertions.assertTrue(ExpressionUtils.checkUniformValue(expression, context).isPresent());
        });
    }

    @Test
    void testFloatToBigIntProofUsesStoredBinaryValue() {
        DecimalV3Type type = DecimalV3Type.createDecimalV3Type(12, 0);
        Expression integer = new Cast(new Cast(new Cast(
                new DecimalV3Literal(type, new BigDecimal("100000000000")), DoubleType.INSTANCE),
                FloatType.INSTANCE), BigIntType.INSTANCE);
        Optional<ExpressionRewriteContext> context = Optional.of(new ExpressionRewriteContext(cascadesContext));
        BigIntLiteral expected = new BigIntLiteral(99999997952L);
        Assertions.assertEquals(expected, ExpressionUtils.checkConstantExpr(integer, context).get());
        Assertions.assertEquals(expected, ExpressionUtils.checkUniformValue(integer, context).get());
    }

    @Test
    void testNestedDecimalCastIsNotSafeForConstantReplacement() {
        DecimalV3Type decimal = DecimalV3Type.createDecimalV3Type(38, 37);
        for (DataType target : ImmutableList.of(FloatType.INSTANCE, DoubleType.INSTANCE,
                DecimalV2Type.SYSTEM_DEFAULT)) {
            Assertions.assertTrue(requiresBeDecimalCast(decimal, target));
            Assertions.assertTrue(requiresBeDecimalCast(
                    ArrayType.of(decimal), ArrayType.of(target)));
            Assertions.assertTrue(requiresBeDecimalCast(
                    MapType.of(IntegerType.INSTANCE, decimal), MapType.of(IntegerType.INSTANCE, target)));
            Assertions.assertTrue(requiresBeDecimalCast(
                    MapType.of(decimal, IntegerType.INSTANCE), MapType.of(target, IntegerType.INSTANCE)));
            Assertions.assertTrue(requiresBeDecimalCast(
                    new StructType(ImmutableList.of(new StructField("x", ArrayType.of(decimal), true, ""))),
                    new StructType(ImmutableList.of(new StructField("x", ArrayType.of(target), true, "")))));
        }
        Assertions.assertFalse(requiresBeDecimalCast(
                ArrayType.of(decimal), ArrayType.of(decimal)));
        Assertions.assertFalse(requiresBeDecimalCast(
                MapType.of(IntegerType.INSTANCE, decimal), MapType.of(IntegerType.INSTANCE, decimal)));
    }

    @Test
    void testDeferredDecimalComparisonKeepsSourceRangeAfterIntegerSubstitution() {
        SlotReference value = new SlotReference("v", DecimalV3Type.createDecimalV3Type(38, 38), false);
        SlotReference integer = new SlotReference("i", TinyIntType.INSTANCE, false);
        Expression knownInteger = new EqualTo(integer, new TinyIntLiteral((byte) 1));
        Expression lessThan = TypeCoercionUtils.processComparisonPredicate(new LessThan(value, integer));
        Assertions.assertTrue(((Cast) lessThan.child(0)).preservesComparisonRange());
        Expression rewritten = rewriteExpression(ExpressionUtils.and(knownInteger, lessThan), true);
        Assertions.assertTrue(ExpressionUtils.extractConjunction(rewritten).contains(knownInteger));
        Assertions.assertTrue(ExpressionUtils.extractConjunction(rewritten).contains(BooleanLiteral.TRUE));

        InPredicate in = (InPredicate) TypeCoercionUtils.processInPredicate(
                new InPredicate(value, ImmutableList.of(integer, integer)));
        Assertions.assertTrue(((Cast) in.getCompareExpr()).preservesComparisonRange());
        Expression rewrittenIn = rewriteExpression(ExpressionUtils.and(knownInteger, in), true);
        Assertions.assertTrue(ExpressionUtils.extractConjunction(rewrittenIn).contains(BooleanLiteral.FALSE));

        Expression implicit = TypeCoercionUtils.processComparisonPredicate(new EqualTo(value, integer));
        Expression explicit = TypeCoercionUtils.processComparisonPredicate(
                new EqualTo(new Cast(value, implicit.child(0).getDataType()), integer));
        Assertions.assertNotEquals(explicit, implicit);
        for (Expression conjunction : ImmutableList.of(
                ExpressionUtils.and(explicit, implicit), ExpressionUtils.and(implicit, explicit))) {
            Assertions.assertEquals(2, ExpressionUtils.extractConjunction(conjunction).size());
            Assertions.assertEquals(BooleanLiteral.FALSE,
                    rewriteExpression(ExpressionUtils.and(knownInteger, conjunction), true));
        }
    }

    @Test
    void testUseInnerInferConstants() {
        // `a = 1` will propagate to `a * 3 = 10` => `3 * 3 = 10` => `FALSE`
        assertRewrite("a = 1 and a * 3 = 10", "FALSE", true);
        // `a = 1` will not propagate.
        assertRewrite("a = 1 and a * 3 = 10", "a = 1 and a * 3 = 10", false);
    }

    @Test
    void testLogicalFilter() {
        Set<Expression> conjunctions1 = ImmutableSet.of(
                new EqualTo(studentId, new IntegerLiteral(1)),
                new EqualTo(studentId, studentAge)
        );
        Set<Expression> expectConjunctions1 = ImmutableSet.of(
                new EqualTo(studentId, new IntegerLiteral(1)),
                new EqualTo(studentAge, new IntegerLiteral(1))
        );
        LogicalFilter filter1 = new LogicalFilter<>(conjunctions1, student);
        LogicalFilter rewrittenFilter1 = (LogicalFilter) executor.rewriteRoot(filter1, jobContext);
        Assertions.assertEquals(expectConjunctions1, rewrittenFilter1.getConjuncts());

        Set<Expression> conjunctions2 = ImmutableSet.of(
                new EqualTo(new Add(studentAge, new IntegerLiteral(10)),
                        new Cast(studentGender, BigIntType.INSTANCE))
        );
        Set<Expression> expectConjunctions2 = ImmutableSet.of(
                new EqualTo(studentGender, new IntegerLiteral(11))
        );
        LogicalFilter filter2 = new LogicalFilter<>(conjunctions2, filter1);
        LogicalFilter rewrittenFilter2 = (LogicalFilter) executor.rewriteRoot(filter2, jobContext);
        Assertions.assertEquals(expectConjunctions2, rewrittenFilter2.getConjuncts());
    }

    @Test
    void testLogicalHaving() {
        Set<Expression> conjunctions1 = ImmutableSet.of(
                new EqualTo(studentId, new IntegerLiteral(1)),
                new EqualTo(studentId, studentAge)
        );
        Set<Expression> expectConjunctions1 = ImmutableSet.of(
                new EqualTo(studentId, new IntegerLiteral(1)),
                new EqualTo(studentAge, new IntegerLiteral(1))
        );
        LogicalHaving having1 = new LogicalHaving<>(conjunctions1, student);
        LogicalHaving rewrittenHaving1 = (LogicalHaving) executor.rewriteRoot(having1, jobContext);
        Assertions.assertEquals(expectConjunctions1, rewrittenHaving1.getConjuncts());

        Set<Expression> conjunctions2 = ImmutableSet.of(
                new EqualTo(new Add(studentAge, new IntegerLiteral(10)),
                        new Cast(studentGender, BigIntType.INSTANCE))
        );
        Set<Expression> expectConjunctions2 = ImmutableSet.of(
                new EqualTo(studentGender, new IntegerLiteral(11))
        );
        LogicalHaving having2 = new LogicalHaving<>(conjunctions2, having1);
        LogicalHaving rewrittenHaving2 = (LogicalHaving) executor.rewriteRoot(having2, jobContext);
        Assertions.assertEquals(expectConjunctions2, rewrittenHaving2.getConjuncts());
    }

    @Test
    void testLogicalProject() {
        Set<Expression> conjunctions = ImmutableSet.of(
                new EqualTo(studentId, new IntegerLiteral(1))
        );
        List<NamedExpression> projection = ImmutableList.of(
                // don't replace
                studentId,
                new Alias(new Cast(studentId, StringType.INSTANCE)),

                // replace
                new Alias(new Add(studentId, new IntegerLiteral(10))),
                new Alias(new Add(studentId, new IntegerLiteral(20)), "b")
        );
        List<NamedExpression> expectProjection = ImmutableList.of(
                studentId,
                projection.get(1),
                (NamedExpression) projection.get(2).withChildren(new IntegerLiteral(11)),
                (NamedExpression) projection.get(3).withChildren(new IntegerLiteral(21))
        );
        LogicalFilter filter = new LogicalFilter<>(conjunctions, student);
        LogicalProject project = new LogicalProject<>(projection, filter);
        LogicalProject rewrittenProject = (LogicalProject) executor.rewriteRoot(project, jobContext);
        Assertions.assertEquals(expectProjection, rewrittenProject.getProjects());
    }

    @Test
    void testLogicalSort() {
        Set<Expression> conjunctions = ImmutableSet.of(
                new EqualTo(studentId, new IntegerLiteral(1))
        );
        List<OrderKey> keys1 = ImmutableList.of(
                new OrderKey(studentId, true, false),
                new OrderKey(studentAge, true, false),
                new OrderKey(new Add(studentId, new IntegerLiteral(10)), true, false),
                new OrderKey(new Add(studentId, studentAge), true, false)
        );
        List<OrderKey> expectKeys1 = ImmutableList.of(
                new OrderKey(studentAge, true, false),
                new OrderKey(new Add(new IntegerLiteral(1), studentAge), true, false)
        );
        LogicalFilter filter = new LogicalFilter<>(conjunctions, student);
        LogicalSort sort1 = new LogicalSort<>(keys1, filter);
        LogicalSort rewrittenSort1 = (LogicalSort) executor.rewriteRoot(sort1, jobContext);
        Assertions.assertEquals(expectKeys1, rewrittenSort1.getOrderKeys());

        List<OrderKey> keys2 = ImmutableList.of(
                new OrderKey(studentId, true, false),
                new OrderKey(new Add(studentId, new IntegerLiteral(10)), true, false)
        );
        LogicalSort sort2 = new LogicalSort<>(keys2, filter);
        Assertions.assertEquals(filter, executor.rewriteRoot(sort2, jobContext));
    }

    @Test
    void testLogicalAggregate() {
        Set<Expression> conjunctions1 = ImmutableSet.of(
                new EqualTo(studentId, new IntegerLiteral(1))
        );
        List<NamedExpression> projection = Lists.newArrayList(
                new Alias(new Add(studentId, new IntegerLiteral(10))),
                new Alias(new Add(studentAge, new IntegerLiteral(10))),
                new Alias(new Add(studentId, studentAge))
        );
        projection.addAll(student.getOutput());
        LogicalFilter filter1 = new LogicalFilter<>(conjunctions1, student);
        List<Expression> groupby = ImmutableList.of(
                studentId,
                studentAge,
                projection.get(0).toSlot(),
                projection.get(1).toSlot(),
                projection.get(2).toSlot()
        );
        List<Expression> expectGroupby1 = ImmutableList.of(
                groupby.get(1),
                groupby.get(3),
                (new Alias(((SlotReference) groupby.get(4)).getExprId(),
                        new Add(new IntegerLiteral(1), studentAge))).toSlot()
        );
        List<NamedExpression> aggOutput = Lists.newArrayList(
                new Alias(new Sum(studentId)),
                new Alias(new Sum(studentAge)),
                new Alias(new Sum(new Add(studentId, new IntegerLiteral(1)))),
                new Alias(new Sum(new Add(studentAge, new IntegerLiteral(1)))),
                new Alias(new Sum(new Add(studentId, studentAge)))
        );
        aggOutput.addAll((List) groupby);
        List<NamedExpression> expectAggOutput1 = ImmutableList.of(
                (NamedExpression) aggOutput.get(0).withChildren(new Sum(new IntegerLiteral(1))),
                aggOutput.get(1),
                (NamedExpression) aggOutput.get(2).withChildren(new Sum(new IntegerLiteral(2))),
                aggOutput.get(3),
                (NamedExpression) aggOutput.get(4).withChildren(new Sum(new Add(new IntegerLiteral(1), studentAge))),

                // for output also in group by, if is not constant, then just keep it
                aggOutput.get(6),
                aggOutput.get(8),
                aggOutput.get(9)
        );
        List<NamedExpression> expectProjection1 = ImmutableList.of(
                expectAggOutput1.get(0).toSlot(),
                expectAggOutput1.get(1).toSlot(),
                expectAggOutput1.get(2).toSlot(),
                expectAggOutput1.get(3).toSlot(),
                expectAggOutput1.get(4).toSlot(),
                new Alias(aggOutput.get(5).getExprId(), new IntegerLiteral(1), aggOutput.get(5).getName()),
                // for output also in group by, if is not constant, then just keep it
                expectAggOutput1.get(5).toSlot(),
                new Alias(aggOutput.get(7).getExprId(), new IntegerLiteral(11), aggOutput.get(7).getName()),
                expectAggOutput1.get(6).toSlot(),
                expectAggOutput1.get(7).toSlot()
        );
        LogicalAggregate agg1 = new LogicalAggregate<>(groupby, aggOutput, new LogicalProject<>(projection, filter1));
        LogicalProject rewrittenProject1 = (LogicalProject) executor.rewriteRoot(agg1, jobContext);
        LogicalAggregate rewrittenAgg1 = (LogicalAggregate) rewrittenProject1.child();
        Assertions.assertEquals(expectGroupby1, rewrittenAgg1.getGroupByExpressions());
        Assertions.assertEquals(expectAggOutput1, rewrittenAgg1.getOutputExpressions());
        // the constant outputs above the aggregate are materialized with a fresh exprId, so that one exprId
        // does not describe both the output slot of the aggregate and the constant
        List<NamedExpression> actualProjects1 = rewrittenProject1.getProjects();
        Assertions.assertEquals(expectProjection1.subList(0, 5), actualProjects1.subList(0, 5));
        // the aggregate removes these two constant grouping keys from its outputs, so the project item is the only
        // definition of their exprIds and the ids are kept
        assertKeptConstantProjectItem(actualProjects1.get(5), aggOutput.get(5).getExprId(),
                new IntegerLiteral(1), aggOutput.get(5).getName());
        Assertions.assertEquals(expectProjection1.get(6), actualProjects1.get(6));
        assertKeptConstantProjectItem(actualProjects1.get(7), aggOutput.get(7).getExprId(),
                new IntegerLiteral(11), aggOutput.get(7).getName());
        Assertions.assertEquals(expectProjection1.subList(8, 10), actualProjects1.subList(8, 10));

        Set<Expression> conjunctions2 = ImmutableSet.of(
                new EqualTo(studentId, new IntegerLiteral(3)),
                new EqualTo(studentAge, new IntegerLiteral(3))
        );
        List<Expression> expectGroupby2 = ImmutableList.of(
                groupby.get(0)
        );
        List<NamedExpression> expectAggOutput2 = ImmutableList.of(
                (NamedExpression) aggOutput.get(0).withChildren(new Sum(new IntegerLiteral(3))),
                (NamedExpression) aggOutput.get(1).withChildren(new Sum(new IntegerLiteral(3))),
                (NamedExpression) aggOutput.get(2).withChildren(new Sum(new IntegerLiteral(4))),
                (NamedExpression) aggOutput.get(3).withChildren(new Sum(new IntegerLiteral(4))),
                (NamedExpression) aggOutput.get(4).withChildren(new Sum(new IntegerLiteral(6))),
                aggOutput.get(5)
        );
        List<NamedExpression> expectProjection2 = ImmutableList.of(
                expectAggOutput2.get(0).toSlot(),
                expectAggOutput2.get(1).toSlot(),
                expectAggOutput2.get(2).toSlot(),
                expectAggOutput2.get(3).toSlot(),
                expectAggOutput2.get(4).toSlot(),
                new Alias(expectAggOutput2.get(5).getExprId(), new IntegerLiteral(3)),
                new Alias(aggOutput.get(6).getExprId(), new IntegerLiteral(3), aggOutput.get(6).getName()),
                new Alias(aggOutput.get(7).getExprId(), new IntegerLiteral(13), aggOutput.get(7).getName()),
                new Alias(aggOutput.get(8).getExprId(), new IntegerLiteral(13), aggOutput.get(8).getName()),
                new Alias(aggOutput.get(9).getExprId(), new IntegerLiteral(6), aggOutput.get(9).getName())
        );
        LogicalFilter filter2 = new LogicalFilter<>(conjunctions2, student);
        LogicalAggregate agg2 = new LogicalAggregate<>(groupby, aggOutput, new LogicalProject<>(projection, filter2));
        LogicalProject rewrittenProject2 = (LogicalProject) executor.rewriteRoot(agg2, jobContext);
        LogicalAggregate rewrittenAgg2 = (LogicalAggregate) rewrittenProject2.child();
        Assertions.assertEquals(expectGroupby2, rewrittenAgg2.getGroupByExpressions());
        Assertions.assertEquals(expectAggOutput2, rewrittenAgg2.getOutputs());
        List<NamedExpression> actualProjects2 = rewrittenProject2.getProjects();
        Assertions.assertEquals(expectProjection2.subList(0, 5), actualProjects2.subList(0, 5));
        // all grouping keys are constant, so the aggregate keeps the first one; the constant is still materialized
        // above it, with the exprId of the aggregate output
        assertKeptConstantProjectItem(actualProjects2.get(5), expectAggOutput2.get(5).getExprId(),
                new IntegerLiteral(3), null);
        // the other keys are removed from the aggregate, their exprIds are kept
        assertKeptConstantProjectItem(actualProjects2.get(6), aggOutput.get(6).getExprId(),
                new IntegerLiteral(3), aggOutput.get(6).getName());
        assertKeptConstantProjectItem(actualProjects2.get(7), aggOutput.get(7).getExprId(),
                new IntegerLiteral(13), aggOutput.get(7).getName());
        assertKeptConstantProjectItem(actualProjects2.get(8), aggOutput.get(8).getExprId(),
                new IntegerLiteral(13), aggOutput.get(8).getName());
        assertKeptConstantProjectItem(actualProjects2.get(9), aggOutput.get(9).getExprId(),
                new IntegerLiteral(6), aggOutput.get(9).getName());
    }

    @Test
    void testConstantGroupByKeyKeepsExprIdWhenTheAggregateDropsIt() {
        // positive gate for the materialized view shape which this PR must not change: the constant is materialized
        // above the aggregate with the exprId of the aggregate output, no fresh exprId and no refresh of the plan
        // above, so the identity of the column is kept (the MV matching relies on it)
        LogicalFilter<LogicalOlapScan> filter = new LogicalFilter<>(ImmutableSet.of(
                new EqualTo(studentId, new IntegerLiteral(5))), student);
        List<Expression> groupby = ImmutableList.of(studentId, studentGender);
        List<NamedExpression> aggOutput = ImmutableList.of(
                new Alias(new Sum(studentAge), "sum_age"),
                studentGender,
                studentId);
        LogicalAggregate<LogicalFilter<LogicalOlapScan>> aggregate
                = new LogicalAggregate<>(groupby, aggOutput, filter);

        LogicalProject<?> rewrittenProject = (LogicalProject<?>) executor.rewriteRoot(aggregate, jobContext);
        NamedExpression constantItem = rewrittenProject.getProjects().get(2);
        assertKeptConstantProjectItem(constantItem, studentId.getExprId(), new IntegerLiteral(5), studentId.getName());
        // the aggregate dropped the key, so nothing below the project defines this column any more
        Assertions.assertFalse(rewrittenProject.child().getOutput().stream()
                .anyMatch(slot -> slot.getExprId().equals(studentId.getExprId())));
    }

    @Test
    public void testProjectItemShadowingAChildSlotWithSameNullabilityKeepsTheExprId() {
        // a project item which re-defines a column which its child still outputs and which does not change the
        // nullability of the column keeps the exprId, so the sink above keeps referencing it
        LogicalFilter<LogicalOlapScan> filter = new LogicalFilter<>(ImmutableSet.of(
                new EqualTo(studentId, new IntegerLiteral(5))), student);
        LogicalProject<LogicalFilter<LogicalOlapScan>> project = new LogicalProject<>(ImmutableList.of(
                new Alias(studentId.getExprId(), new Add(studentId, new IntegerLiteral(0)), studentId.getName()),
                studentGender), filter);
        List<NamedExpression> sinkOutputExprs = ImmutableList.of(studentId, studentGender);
        LogicalBlackholeSink<LogicalProject<LogicalFilter<LogicalOlapScan>>> sink
                = new LogicalBlackholeSink<>(sinkOutputExprs, project);

        LogicalSink<?> rewrittenSink = (LogicalSink<?>) executor.rewriteRoot(sink, jobContext);
        // the constant does not change the nullability of the column, so the exprId is kept and the consumers
        // which rely on the identity of the column keep working
        NamedExpression constantItem = ((LogicalProject<?>) rewrittenSink.child()).getProjects().get(0);
        Assertions.assertEquals(new IntegerLiteral(5), ((Alias) constantItem).child());
        Assertions.assertEquals(studentId.getExprId(), constantItem.getExprId());
        // and the sink follows it, otherwise it would reference a slot which its child no longer outputs
        Assertions.assertEquals(constantItem.getExprId(), rewrittenSink.getOutputExprs().get(0).getExprId());
        List<ExprId> childOutputIds = rewrittenSink.child().getOutput().stream()
                .map(Slot::getExprId).collect(Collectors.toList());
        for (NamedExpression outputExpr : rewrittenSink.getOutputExprs()) {
            Assertions.assertTrue(childOutputIds.contains(outputExpr.getExprId()),
                    "the sink expects " + outputExpr + " which its child does not output: "
                            + rewrittenSink.child().getOutput());
        }
    }

    @Test
    public void testBlackholeSinkKeepsTheOutputExprIds() {
        // `warm up select` is planned with a blackhole sink which takes its output expressions from its child, so
        // the sink has to follow the fresh exprIds of the constants materialized below it, otherwise it expects a
        // slot which the rewritten child does not output any more
        LogicalFilter<LogicalOlapScan> filter = new LogicalFilter<>(ImmutableSet.of(
                new EqualTo(studentId, new IntegerLiteral(5)),
                new EqualTo(studentGender, new StringLiteral("F"))), student);
        // all grouping keys are constant, so the aggregate keeps the first one (and drops the other), the constant
        // above the kept key shadows it and must get a fresh exprId
        List<Expression> groupby = ImmutableList.of(studentId, studentGender);
        List<NamedExpression> aggOutput = ImmutableList.of(
                new Alias(new Sum(studentAge), "sum_age"),
                studentId,
                studentGender);
        LogicalAggregate<LogicalFilter<LogicalOlapScan>> aggregate
                = new LogicalAggregate<>(groupby, aggOutput, filter);
        List<NamedExpression> sinkOutputExprs = ImmutableList.copyOf(aggregate.getOutput());
        LogicalBlackholeSink<LogicalAggregate<LogicalFilter<LogicalOlapScan>>> sink
                = new LogicalBlackholeSink<>(sinkOutputExprs, aggregate);

        LogicalSink<?> rewrittenSink = (LogicalSink<?>) executor.rewriteRoot(sink, jobContext);
        List<ExprId> childOutputIds = rewrittenSink.child().getOutput().stream()
                .map(Slot::getExprId).collect(java.util.stream.Collectors.toList());
        for (NamedExpression outputExpr : rewrittenSink.getOutputExprs()) {
            Assertions.assertTrue(childOutputIds.contains(outputExpr.getExprId()),
                    "the sink expects " + outputExpr + " which its child does not output: "
                            + rewrittenSink.child().getOutput());
        }
        // the constant column of the sink is refreshed to the fresh exprId of the constant project
        // constant propagation keeps the exprIds here, the sink still references the output of its child
        Assertions.assertEquals(studentId.getExprId(),
                rewrittenSink.getOutputExprs().get(1).getExprId());
    }

    /**
     * The aggregate still outputs the replaced column, so the constant project item would shadow it and must be
     * materialized with a fresh exprId.
     */
    private static void assertFreshConstantProjectItem(NamedExpression actual, ExprId replacedExprId,
            Expression expectedExpr, String expectedName) {
        Alias alias = assertConstantProjectItem(actual, expectedExpr, expectedName);
        Assertions.assertNotEquals(replacedExprId, alias.getExprId(),
                "the constant project item must not reuse the exprId of an output which the aggregate still has");
    }

    /**
     * The aggregate removed the constant grouping key from its outputs, so the project item is the only definition
     * of the column: its exprId is kept, rules and consumers such as the materialized view matching rely on it.
     */
    private static void assertKeptConstantProjectItem(NamedExpression actual, ExprId replacedExprId,
            Expression expectedExpr, String expectedName) {
        Alias alias = assertConstantProjectItem(actual, expectedExpr, expectedName);
        Assertions.assertEquals(replacedExprId, alias.getExprId(),
                "the constant project item is the only definition, it must keep the exprId of the column");
    }

    private static Alias assertConstantProjectItem(NamedExpression actual, Expression expectedExpr,
            String expectedName) {
        Assertions.assertTrue(actual instanceof Alias, actual.toString());
        Alias alias = (Alias) actual;
        Assertions.assertEquals(expectedExpr, alias.child());
        if (expectedName != null) {
            Assertions.assertEquals(expectedName, alias.getName());
        }
        return alias;
    }

    @Test
    void testLogicalJoin() {
        Set<Expression> conjunctions1 = ImmutableSet.of(
                new EqualTo(studentId, new IntegerLiteral(1))
        );
        Set<Expression> conjunctions2 = ImmutableSet.of(
                new EqualTo(scoreCid, new IntegerLiteral(2))
        );
        LogicalFilter left = new LogicalFilter<>(conjunctions1, student);
        LogicalFilter right = new LogicalFilter<>(conjunctions2, score);

        List<Expression> hashConjuncts1 = ImmutableList.of(
                new EqualTo(studentId, scoreSid),
                TypeCoercionUtils.processComparisonPredicate(
                        new EqualTo(
                                TypeCoercionUtils.processBinaryArithmetic(new Add(studentId, new IntegerLiteral(10))),
                                scoreGrade))
        );
        List<Expression> expectHashConjuncts1 = ImmutableList.of(
                new EqualTo(studentId, scoreSid)
        );
        List<Expression> otherConjuncts1 = ImmutableList.of(
                new EqualTo(TypeCoercionUtils.processBinaryArithmetic(new Add(studentId, studentAge)), new BigIntLiteral(50L))
        );
        List<Expression> expectOtherConjuncts1 = ImmutableList.of(
                new EqualTo(scoreGrade, new DoubleLiteral(11)),
                new EqualTo(studentAge, new IntegerLiteral(49)),
                new EqualTo(scoreSid, new IntegerLiteral(1))
        );
        LogicalJoin join1 = new LogicalJoin<>(JoinType.CROSS_JOIN, hashConjuncts1, otherConjuncts1, left, right, null);
        LogicalJoin rewrittenJoin1 = (LogicalJoin) executor.rewriteRoot(join1, jobContext);
        Assertions.assertEquals(JoinType.INNER_JOIN, rewrittenJoin1.getJoinType());
        Assertions.assertEquals(expectHashConjuncts1, rewrittenJoin1.getHashJoinConjuncts());
        Assertions.assertEquals(expectOtherConjuncts1, rewrittenJoin1.getOtherJoinConjuncts());
    }

    @Test
    void testAsofJoinDisableConstantPropagation() {
        Set<Expression> conjunctions1 = ImmutableSet.of(
                new EqualTo(studentId, new IntegerLiteral(1))
        );
        Set<Expression> conjunctions2 = ImmutableSet.of(
                new EqualTo(scoreCid, new IntegerLiteral(2))
        );
        LogicalFilter left = new LogicalFilter<>(conjunctions1, student);
        LogicalFilter right = new LogicalFilter<>(conjunctions2, score);

        List<Expression> hashConjuncts = ImmutableList.of(
                new EqualTo(studentId, scoreSid)
        );
        List<Expression> otherConjuncts = ImmutableList.of(
                new GreaterThan(studentId, studentAge)
        );

        LogicalJoin asofJoin = new LogicalJoin<>(JoinType.ASOF_LEFT_INNER_JOIN, hashConjuncts, otherConjuncts, left, right, null);
        LogicalJoin rewrittenAsofJoin = (LogicalJoin) executor.rewriteRoot(asofJoin, jobContext);

        // For ASOF join, constant propagation should be disabled and no rewrite should happen.
        Assertions.assertEquals(JoinType.ASOF_LEFT_INNER_JOIN, rewrittenAsofJoin.getJoinType());
        Assertions.assertEquals(hashConjuncts, rewrittenAsofJoin.getHashJoinConjuncts());
        Assertions.assertEquals(otherConjuncts, rewrittenAsofJoin.getOtherJoinConjuncts());
    }

    private void assertRewrite(String expression, String expected) {
        assertRewrite(expression, expected, true);
    }

    private void assertRewrite(String expression, String expected, boolean useInnerInferConstants) {
        Expression rewriteExpression = parser.parseExpression(expression);
        rewriteExpression = ExpressionRewriteTestHelper.typeCoercion(
                ExpressionRewriteTestHelper.replaceUnboundSlot(rewriteExpression, Maps.newHashMap()));
        rewriteExpression = rewriteExpression(rewriteExpression, useInnerInferConstants);
        Expression expectedExpression = parser.parseExpression(expected);
        Assertions.assertEquals(expectedExpression.toSql(), rewriteExpression.toSql());
    }

    private Expression rewriteExpression(Expression expression, boolean useInnerInferConstants) {
        LogicalPlan plan = useInnerInferConstants ? filter : student;
        return executor.replaceConstantsAndRewriteExpr(plan, expression, cascadesContext);
    }

}
