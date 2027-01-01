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

package org.apache.doris.nereids.spm;

import org.apache.doris.nereids.rules.expression.rules.SimplifyComparisonPredicate;
import org.apache.doris.nereids.spm.placeholder.SpmConstList;
import org.apache.doris.nereids.spm.placeholder.SpmConstVar;
import org.apache.doris.nereids.stats.FilterEstimation;
import org.apache.doris.nereids.trees.expressions.Add;
import org.apache.doris.nereids.trees.expressions.And;
import org.apache.doris.nereids.trees.expressions.CaseWhen;
import org.apache.doris.nereids.trees.expressions.Cast;
import org.apache.doris.nereids.trees.expressions.EqualTo;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.GreaterThan;
import org.apache.doris.nereids.trees.expressions.GreaterThanEqual;
import org.apache.doris.nereids.trees.expressions.InPredicate;
import org.apache.doris.nereids.trees.expressions.LessThan;
import org.apache.doris.nereids.trees.expressions.LessThanEqual;
import org.apache.doris.nereids.trees.expressions.Like;
import org.apache.doris.nereids.trees.expressions.Or;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.WhenClause;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Abs;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Date;
import org.apache.doris.nereids.trees.expressions.functions.scalar.If;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Length;
import org.apache.doris.nereids.trees.expressions.functions.scalar.MonthsAdd;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Random;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ShortCircuitIf;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Soundex;
import org.apache.doris.nereids.trees.expressions.literal.DateV2Literal;
import org.apache.doris.nereids.trees.expressions.literal.DecimalV3Literal;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLiteral;
import org.apache.doris.nereids.trees.expressions.literal.NullLiteral;
import org.apache.doris.nereids.trees.expressions.literal.TinyIntLiteral;
import org.apache.doris.nereids.trees.expressions.literal.VarcharLiteral;
import org.apache.doris.nereids.types.DateTimeV2Type;
import org.apache.doris.nereids.types.DecimalV3Type;
import org.apache.doris.nereids.types.IntegerType;
import org.apache.doris.nereids.types.VarcharType;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.SessionVariable;
import org.apache.doris.statistics.model.ColumnStatisticBuilder;
import org.apache.doris.statistics.model.Statistics;
import org.apache.doris.statistics.model.StatisticsBuilder;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.math.BigDecimal;
import java.util.List;
import java.util.Map;

class SPMFilterEstimationTest {
    private final SlotReference key = new SlotReference("k", IntegerType.INSTANCE);

    private Statistics input(boolean skew) {
        ColumnStatisticBuilder stats = new ColumnStatisticBuilder(10000)
                .setMinValue(0).setMaxValue(9999).setNdv(skew ? 996 : 10000).setNumNulls(0).setAvgSizeByte(4);
        if (skew) {
            stats.setHotValues(Map.of(new IntegerLiteral(1), 0.9f));
        }
        StatisticsBuilder builder = new StatisticsBuilder().setRowCount(10000);
        builder.putColumnStatistics(key, stats.build());
        return builder.build();
    }

    private void check(Expression plain, Expression marked, boolean skew) {
        FilterEstimation estimator = new FilterEstimation();
        double expected = estimator.estimate(plain, input(skew)).getRowCount();
        String before = marked.toSql();
        try (MockedStatic<SPMOptimizer> capture = Mockito.mockStatic(SPMOptimizer.class, Mockito.CALLS_REAL_METHODS)) {
            capture.when(SPMOptimizer::isCaptureInProgress).thenReturn(true);
            Assertions.assertEquals(expected, estimator.estimate(marked, input(skew)).getRowCount(), 0.001);
        }
        Assertions.assertEquals(before, marked.toSql());
        Assertions.assertTrue(marked.containsType(SpmConstVar.class, SpmConstList.class));
        Assertions.assertFalse(marked.child(1).foldable());
        Assertions.assertFalse(marked.child(1).isLiteral());
    }

    @Test
    void estimateOnlyTheTrueRowsOfConditionalComparisons() {
        Expression outer = new LessThan(key, SpmConstVar.of(1, new IntegerLiteral(20)));
        Expression guard = new LessThan(key, SpmConstVar.of(2, new IntegerLiteral(10)));
        Expression limit = SpmConstVar.of(3, new IntegerLiteral(100));
        Expression nil = new NullLiteral(IntegerType.INSTANCE);
        CaseWhen branch = new CaseWhen(List.of(new WhenClause(guard, key)), nil);
        Expression predicate = new And(outer, new LessThan(branch, limit));
        Expression expected = new LessThan(key, new IntegerLiteral(10));
        check(expected, predicate, false);
        // 100 > CASE WHEN k < 10 THEN k END keeps the same rows with the operands reversed.
        check(expected, new GreaterThan(limit, branch), false);
        check(expected, new LessThan(new If(guard, key, nil), limit), false);
        Expression fixedNull = new Cast(SpmConstVar.of(4, new NullLiteral()), IntegerType.INSTANCE);
        check(expected, new LessThan(new If(guard, key, fixedNull), limit), false);
        try (MockedStatic<SPMOptimizer> capture = Mockito.mockStatic(SPMOptimizer.class, Mockito.CALLS_REAL_METHODS)) {
            capture.when(SPMOptimizer::isCaptureInProgress).thenReturn(true);
            Assertions.assertEquals(expected, SPMFilterStatistics.forEstimation(predicate));
            Assertions.assertSame(branch, predicate.child(1).child(0));
            // ABS prevents range simplification. Equal guards still count only once after restoration.
            Expression guarded = new If(guard, new Abs(key), nil);
            Expression repeated = new And(new LessThan(key, SpmConstVar.of(4, new IntegerLiteral(10))),
                    new LessThan(guarded, limit));
            Expression once = new And(expected, new LessThan(new Abs(key), new IntegerLiteral(100)));
            Assertions.assertEquals(once, SPMFilterStatistics.forEstimation(repeated));
            Expression shortCircuit = new ShortCircuitIf(guard, key, nil);
            Expression nestedConstant = new If(guard, new Add(key, new Abs(limit)), nil);
            for (Expression keep : List.of(shortCircuit, nestedConstant, new If(guard, key, new IntegerLiteral(500)))) {
                Expression result = SPMFilterStatistics.forEstimation(new LessThan(keep, limit));
                Assertions.assertSame(keep, result.child(0));
            }
        }
    }

    @Test
    void hotValueInCoercedComparison() {
        Expression marker = SpmConstVar.of(1, new TinyIntLiteral((byte) 1));
        check(new EqualTo(key, new IntegerLiteral(1)),
                new EqualTo(key, new Cast(marker, IntegerType.INSTANCE).withSpmImplicitCoercion()), true);
    }

    @Test
    void arithmeticRange() {
        Expression sum = new Add(SpmConstVar.of(1, new IntegerLiteral(5)), SpmConstVar.of(2, new IntegerLiteral(5)));
        Assertions.assertTrue(sum.isConstant());
        check(new LessThan(key, new IntegerLiteral(10)), new LessThan(key, sum), false);
    }

    @Test
    void dateBoundsOnlyAffectTheEstimate() {
        DateTimeV2Type type = DateTimeV2Type.of(6);
        SlotReference ts = new SlotReference("ts", type);
        DateV2Literal leapDay = new DateV2Literal(2024, 2, 29);
        Date date = new Date(ts);
        Expression marker = SpmConstVar.of(1, leapDay);
        EqualTo predicate = new EqualTo(date, marker);
        Assertions.assertSame(predicate, SPMFilterStatistics.forEstimation(predicate));
        ConnectContext ctx = new ConnectContext();
        SessionVariable session = new SessionVariable();
        ctx.setSessionVariable(session);
        ctx.setThreadLocalInfo();
        try (MockedStatic<SPMOptimizer> capture = Mockito.mockStatic(SPMOptimizer.class, Mockito.CALLS_REAL_METHODS)) {
            capture.when(SPMOptimizer::isCaptureInProgress).thenReturn(true);
            Expression lower = new GreaterThanEqual(ts, leapDay.toBeginOfTheDay(type));
            Expression upper = new LessThanEqual(ts, leapDay.toEndOfTheDay(type));
            Assertions.assertEquals(new And(lower, upper), SPMFilterStatistics.forEstimation(predicate));
            Assertions.assertEquals(upper, SPMFilterStatistics.forEstimation(new LessThanEqual(date, marker)));
            Assertions.assertSame(marker, predicate.right());
            session.setDisableNereidsExpressionRules("DATE_FUNCTION_REWRITE");
            Assertions.assertEquals(new EqualTo(date, leapDay), SPMFilterStatistics.forEstimation(predicate));
        } finally {
            ConnectContext.remove();
        }
    }

    @Test
    void dateRangeWithInterval() {
        DateV2Literal start = new DateV2Literal(1995, 9, 1);
        Expression end = new MonthsAdd(SpmConstVar.of(1, start), SpmConstVar.of(2, new IntegerLiteral(1)));
        Expression range = new LessThan(new SlotReference("d", start.getDataType()), end);
        Assertions.assertSame(range, SPMFilterStatistics.forEstimation(range));
        try (MockedStatic<SPMOptimizer> capture = Mockito.mockStatic(SPMOptimizer.class, Mockito.CALLS_REAL_METHODS)) {
            capture.when(SPMOptimizer::isCaptureInProgress).thenReturn(true);
            Assertions.assertEquals(new DateV2Literal(1995, 10, 1), SPMFilterStatistics.forEstimation(range).child(1));
        }
        Assertions.assertSame(end, range.child(1));
    }

    @Test
    void listWithCoercionAndDuplicates() {
        List<Expression> options = List.of(new TinyIntLiteral((byte) 1), new TinyIntLiteral((byte) 2),
                new TinyIntLiteral((byte) 3), new TinyIntLiteral((byte) 1));
        Expression list = new Cast(SpmConstList.of(1, options), IntegerType.INSTANCE);
        Assertions.assertFalse(list.isConstant());
        check(new InPredicate(key, List.of(new IntegerLiteral(1), new IntegerLiteral(2), new IntegerLiteral(3))),
                new InPredicate(key, List.of(list)), false);
    }

    @Test
    void constantFunctionsAndOverlappingBounds() {
        Expression upper = new Abs(SpmConstVar.of(1, new IntegerLiteral(-20)));
        Expression length = new Length(SpmConstVar.of(2, new VarcharLiteral("abcde")));
        check(new LessThan(key, new IntegerLiteral(20)), new LessThan(key, upper), false);
        check(new LessThan(key, new IntegerLiteral(5)), new LessThan(key, length), false);
        check(new LessThan(key, new IntegerLiteral(5)),
                new And(new LessThan(key, upper), new LessThan(key, length)), false);
    }

    @Test
    void comparisonAndArithmeticOnlyChangeEstimationCopy() {
        DecimalV3Type decimal = DecimalV3Type.createDecimalV3Type(11, 1);
        LessThan comparison = new LessThan(new Cast(key, decimal).withSpmImplicitCoercion(),
                SpmConstVar.of(1, new DecimalV3Literal(decimal, new BigDecimal("1.5"))));
        Expression one = SpmConstVar.of(1, new IntegerLiteral(1));
        Expression two = SpmConstVar.of(2, new IntegerLiteral(2));
        Expression sum = new Add(new Add(key, one), two);
        Expression arithmetic = new LessThan(sum, SpmConstVar.of(3, new IntegerLiteral(23)));
        try (MockedStatic<SPMOptimizer> capture = Mockito.mockStatic(SPMOptimizer.class, Mockito.CALLS_REAL_METHODS)) {
            capture.when(SPMOptimizer::isCaptureInProgress).thenReturn(true);
            Assertions.assertSame(comparison, SimplifyComparisonPredicate.simplify(comparison));
            Assertions.assertEquals(new LessThan(key, new IntegerLiteral(2)),
                    SPMFilterStatistics.forEstimation(comparison));
            LessThan wider = new LessThan(comparison.child(0),
                    SpmConstVar.of(2, new DecimalV3Literal(decimal, new BigDecimal("9000.5"))));
            for (And bounds : List.of(new And(wider, comparison), new And(comparison, wider))) {
                Assertions.assertEquals(new LessThan(key, new IntegerLiteral(2)),
                        SPMFilterStatistics.forEstimation(bounds));
            }
            Expression moved = SPMFilterStatistics.forEstimation(arithmetic);
            Assertions.assertEquals(key, moved.child(0));
            Assertions.assertEquals("20", moved.child(1).toSql());
            Assertions.assertSame(one, arithmetic.child(0).child(0).child(1));
            Assertions.assertSame(two, arithmetic.child(0).child(1));
        }
    }

    @Test
    void identityCastAndOrOnlyChangeEstimationCopy() {
        IntegerLiteral ten = new IntegerLiteral(10);
        Expression marker = SpmConstVar.of(1, ten);
        Cast identity = new Cast(key, key.getDataType());
        check(new LessThan(key, ten), new LessThan(identity, marker), false);
        Expression other = SpmConstVar.of(2, new IntegerLiteral(12));
        SlotReference flag = new SlotReference("flag", IntegerType.INSTANCE);
        Expression first = new LessThan(flag, SpmConstVar.of(3, ten));
        Expression second = new LessThan(flag, SpmConstVar.of(4, ten));
        Or or = new Or(new And(new EqualTo(key, marker), first), new And(new EqualTo(key, other), second));
        try (MockedStatic<SPMOptimizer> capture = Mockito.mockStatic(SPMOptimizer.class, Mockito.CALLS_REAL_METHODS)) {
            capture.when(SPMOptimizer::isCaptureInProgress).thenReturn(true);
            Expression copy = SPMFilterStatistics.forEstimation(or);
            Assertions.assertTrue(copy.containsType(InPredicate.class), copy.toSql());
            Assertions.assertFalse(copy.containsType(SpmConstVar.class));
            Assertions.assertSame(first, or.child(0).child(1));
            Assertions.assertSame(second, or.child(1).child(1));
        }
    }

    @Test
    void likeAndSessionExclusions() {
        SlotReference text = new SlotReference("s", VarcharType.SYSTEM_DEFAULT);
        Expression pattern = new VarcharLiteral("abc");
        Like like = new Like(text, SpmConstVar.of(1, pattern));
        Like wildcard = new Like(text, SpmConstVar.of(1, new VarcharLiteral("a%")));
        Expression abs = new Abs(SpmConstVar.of(1, new IntegerLiteral(-20)));
        ConnectContext ctx = new ConnectContext();
        SessionVariable session = new SessionVariable();
        ctx.setSessionVariable(session);
        ctx.setThreadLocalInfo();
        try (MockedStatic<SPMOptimizer> capture = Mockito.mockStatic(SPMOptimizer.class, Mockito.CALLS_REAL_METHODS)) {
            capture.when(SPMOptimizer::isCaptureInProgress).thenReturn(true);
            Assertions.assertEquals(new EqualTo(text, pattern), SPMFilterStatistics.forEstimation(like));
            Assertions.assertInstanceOf(Like.class, SPMFilterStatistics.forEstimation(wildcard));
            Assertions.assertInstanceOf(Random.class, SPMFilterStatistics.forEstimation(new Random(abs.child(0))));
            Expression unsupported = new Soundex(SpmConstVar.of(1, new VarcharLiteral("é")));
            Assertions.assertInstanceOf(Soundex.class, SPMFilterStatistics.forEstimation(unsupported));
            Expression branch = new CaseWhen(List.of(new WhenClause(new LessThan(key, abs), key)));
            for (String rule : List.of("CASE_WHEN_TO_IF", "PUSH_INTO_CASE_WHEN_BRANCH",
                    "IF_TO_COMPOUND_PREDICATE", "FOLD_CONSTANT_ON_FE")) {
                session.setDisableNereidsExpressionRules(rule);
                Assertions.assertSame(branch, SPMFilterStatistics.forEstimation(
                        new LessThan(branch, new IntegerLiteral(3))).child(0), rule);
            }
            session.setDisableNereidsExpressionRules("LIKE_TO_EQUAL,FOLD_CONSTANT_ON_FE");
            Assertions.assertInstanceOf(Like.class, SPMFilterStatistics.forEstimation(like));
            Assertions.assertInstanceOf(Abs.class, SPMFilterStatistics.forEstimation(abs));
        } finally {
            ConnectContext.remove();
        }
    }
}
