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

package org.apache.doris.nereids.stats;

import org.apache.doris.analysis.IntLiteral;
import org.apache.doris.catalog.Type;
import org.apache.doris.common.Pair;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.And;
import org.apache.doris.nereids.trees.expressions.Cast;
import org.apache.doris.nereids.trees.expressions.ComparisonPredicate;
import org.apache.doris.nereids.trees.expressions.EqualTo;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.GreaterThan;
import org.apache.doris.nereids.trees.expressions.GreaterThanEqual;
import org.apache.doris.nereids.trees.expressions.InPredicate;
import org.apache.doris.nereids.trees.expressions.IsNull;
import org.apache.doris.nereids.trees.expressions.LessThan;
import org.apache.doris.nereids.trees.expressions.LessThanEqual;
import org.apache.doris.nereids.trees.expressions.Like;
import org.apache.doris.nereids.trees.expressions.Not;
import org.apache.doris.nereids.trees.expressions.NullSafeEqual;
import org.apache.doris.nereids.trees.expressions.Or;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Abs;
import org.apache.doris.nereids.trees.expressions.functions.scalar.If;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Left;
import org.apache.doris.nereids.trees.expressions.functions.scalar.NonNullable;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Sqrt;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Substring;
import org.apache.doris.nereids.trees.expressions.literal.BigIntLiteral;
import org.apache.doris.nereids.trees.expressions.literal.BooleanLiteral;
import org.apache.doris.nereids.trees.expressions.literal.DateLiteral;
import org.apache.doris.nereids.trees.expressions.literal.DateTimeLiteral;
import org.apache.doris.nereids.trees.expressions.literal.DateTimeV2Literal;
import org.apache.doris.nereids.trees.expressions.literal.DecimalV3Literal;
import org.apache.doris.nereids.trees.expressions.literal.DoubleLiteral;
import org.apache.doris.nereids.trees.expressions.literal.FloatLiteral;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLiteral;
import org.apache.doris.nereids.trees.expressions.literal.Literal;
import org.apache.doris.nereids.trees.expressions.literal.StringLiteral;
import org.apache.doris.nereids.trees.expressions.literal.TimeStampNsLiteral;
import org.apache.doris.nereids.trees.expressions.literal.TimestampTzLiteral;
import org.apache.doris.nereids.trees.expressions.literal.VarcharLiteral;
import org.apache.doris.nereids.types.BigIntType;
import org.apache.doris.nereids.types.BooleanType;
import org.apache.doris.nereids.types.DateTimeType;
import org.apache.doris.nereids.types.DateTimeV2Type;
import org.apache.doris.nereids.types.DateType;
import org.apache.doris.nereids.types.DecimalV3Type;
import org.apache.doris.nereids.types.DoubleType;
import org.apache.doris.nereids.types.FloatType;
import org.apache.doris.nereids.types.IntegerType;
import org.apache.doris.nereids.types.StringType;
import org.apache.doris.nereids.types.TimeStampTzType;
import org.apache.doris.nereids.types.VarcharType;
import org.apache.doris.statistics.model.ColumnStatistic;
import org.apache.doris.statistics.model.ColumnStatisticBuilder;
import org.apache.doris.statistics.model.Statistics;
import org.apache.doris.statistics.model.StatisticsBuilder;
import org.apache.doris.statistics.util.StatisticsUtil;

import com.google.common.collect.Lists;
import org.apache.commons.math3.util.Precision;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

class FilterEstimationTest {
    @Test
    public void testNestedOrEstimationWork() {
        double rowCount = 1_000_000;
        ColumnStatistic columnStats = new ColumnStatisticBuilder(rowCount)
                .setNdv(100).setAvgSizeByte(4).setNumNulls(0)
                .setMinValue(0).setMaxValue(100).build();
        StatisticsBuilder builder = new StatisticsBuilder().setRowCount(rowCount);
        SlotReference leafSlot = new SlotReference("leaf", IntegerType.INSTANCE);
        builder.putColumnStatistics(leafSlot, columnStats);
        ComparisonPredicate leaf = new GreaterThan(leafSlot, new IntegerLiteral(50));
        Expression firstBranch = leaf;
        Expression laterBranch = leaf;
        double selectivity = 0.5;
        for (int i = 0; i < 5; i++) {
            SlotReference a = new SlotReference("a" + i, IntegerType.INSTANCE);
            SlotReference b = new SlotReference("b" + i, IntegerType.INSTANCE);
            builder.putColumnStatistics(a, columnStats).putColumnStatistics(b, columnStats);
            Expression aPredicate = new GreaterThan(a, new IntegerLiteral(50));
            Expression bPredicate = new GreaterThan(b, new IntegerLiteral(50));
            firstBranch = new Or(new And(bPredicate, firstBranch), aPredicate);
            laterBranch = new Or(aPredicate, new And(bPredicate, laterBranch));
            // P(A or (B and previous)) for independent predicates.
            selectivity = 0.5 + 0.25 * selectivity;
        }
        SlotReference nullable = new SlotReference("nullable", IntegerType.INSTANCE);
        builder.putColumnStatistics(nullable, new ColumnStatisticBuilder(columnStats).setNumNulls(10_000).build());

        CountingFilterEstimation first = new CountingFilterEstimation(leaf);
        Statistics firstResult = first.estimate(firstBranch, builder.build());
        CountingFilterEstimation later = new CountingFilterEstimation(leaf);
        Statistics laterResult = later.estimate(laterBranch, builder.build());

        Assertions.assertEquals(rowCount * selectivity, firstResult.getRowCount(), 0.01);
        Assertions.assertEquals(firstResult.getRowCount(), laterResult.getRowCount(), 0.01);
        Assertions.assertEquals(10_000 * selectivity, laterResult.findColumnStatistics(nullable).numNulls, 0.01);
        Assertions.assertEquals(100, laterResult.findColumnStatistics(nullable).ndv, 0.01);
        Assertions.assertEquals(1, first.visits);
        Assertions.assertTrue(later.visits <= 8, "Nested OR repeatedly estimated the same leaf: " + later.visits);

        // NOT and IS NULL can also recursively estimate a filter, so wrapping a nested OR
        // with either must not disable the overlap work bound.
        Expression outerLeft = new GreaterThan(nullable, new IntegerLiteral(50));
        for (Expression wrapped : new Expression[] {new Not(laterBranch), new IsNull(laterBranch)}) {
            CountingFilterEstimation estimator = new CountingFilterEstimation(leaf);
            estimator.estimate(new Or(outerLeft, wrapped), builder.build());
            Assertions.assertTrue(estimator.visits > 0 && estimator.visits <= 8);
        }

        StatisticsBuilder emptyInput = new StatisticsBuilder().setRowCount(0);
        for (Map.Entry<Expression, ColumnStatistic> entry : builder.getExpressionColumnStatsEntries()) {
            emptyInput.putColumnStatistics(entry.getKey(), ColumnStatistic.UNKNOWN);
        }
        Statistics emptyResult = new FilterEstimation().estimate(laterBranch, emptyInput.build());
        Assertions.assertEquals(0, emptyResult.getRowCount());
    }

    @Test
    public void testShallowOrPreservesCorrelatedOverlap() {
        SlotReference a = new SlotReference("a", IntegerType.INSTANCE);
        SlotReference b = new SlotReference("b", IntegerType.INSTANCE);
        ColumnStatistic columnStats = new ColumnStatisticBuilder(1000)
                .setNdv(10).setNumNulls(0).setMinValue(1).setMaxValue(10).build();
        Statistics input = new StatisticsBuilder().setRowCount(1000)
                .putColumnStatistics(a, columnStats).putColumnStatistics(b, columnStats).build();
        Expression aEquals = new EqualTo(a, new IntegerLiteral(1));
        Expression predicate = new Or(aEquals, new And(aEquals, new EqualTo(b, new IntegerLiteral(1))));
        // The right branch is a subset of the left branch, not an independent predicate.
        Assertions.assertEquals(100, new FilterEstimation().estimate(predicate, input).getRowCount(), 0.01);
    }

    @Test
    public void testDeepScalarConditionPreservesCorrelatedOverlap() {
        double rowCount = 1000;
        SlotReference a = new SlotReference("a", IntegerType.INSTANCE);
        SlotReference v1 = new SlotReference("v1", IntegerType.INSTANCE);
        SlotReference v2 = new SlotReference("v2", IntegerType.INSTANCE);
        ColumnStatistic columnStats = new ColumnStatisticBuilder(rowCount)
                .setNdv(100).setNumNulls(0).setMinValue(0).setMaxValue(100).build();
        Statistics input = new StatisticsBuilder().setRowCount(rowCount)
                .putColumnStatistics(a, columnStats)
                .putColumnStatistics(v1, columnStats)
                .putColumnStatistics(v2, columnStats).build();

        Expression scalarPredicate = deepScalarComparison(v1, v2);
        Expression left = new LessThan(a, new IntegerLiteral(50));
        Expression right = new And(new GreaterThan(a, new IntegerLiteral(50)), scalarPredicate);
        // The OR is in a scalar IF condition, not a recursively estimated filter. The ranges on a
        // are disjoint, so the union must not subtract any overlap.
        Assertions.assertEquals(750, new FilterEstimation().estimate(new Or(left, right), input).getRowCount(), 0.01);
    }

    @Test
    public void testShallowFilterOrWithDeepScalarConditionPreservesOverlap() {
        double rowCount = 1000;
        SlotReference a = new SlotReference("a", IntegerType.INSTANCE);
        SlotReference b = new SlotReference("b", IntegerType.INSTANCE);
        SlotReference v1 = new SlotReference("v1", IntegerType.INSTANCE);
        SlotReference v2 = new SlotReference("v2", IntegerType.INSTANCE);
        ColumnStatistic columnStats = new ColumnStatisticBuilder(rowCount)
                .setNdv(100).setNumNulls(0).setMinValue(0).setMaxValue(100).build();
        Statistics input = new StatisticsBuilder().setRowCount(rowCount)
                .putColumnStatistics(a, columnStats).putColumnStatistics(b, columnStats)
                .putColumnStatistics(v1, columnStats).putColumnStatistics(v2, columnStats).build();

        Expression left = new LessThan(a, new IntegerLiteral(50));
        Expression right = new And(new GreaterThan(a, new IntegerLiteral(50)),
                new Or(new GreaterThan(b, new IntegerLiteral(50)), deepScalarComparison(v1, v2)));
        // Only the inner filter OR contributes to repeated estimation; the deep IF condition does not.
        // The ranges on a are disjoint: 500 + 500 * (0.5 + 0.5 - 0.25) = 875.
        Assertions.assertEquals(875, new FilterEstimation().estimate(new Or(left, right), input).getRowCount(), 0.01);
    }

    @Test
    public void testIndependentOverlapAtCap() {
        double rowCount = 1_000_000;
        SlotReference a = new SlotReference("a", IntegerType.INSTANCE, false);
        SlotReference b = new SlotReference("b", IntegerType.INSTANCE, false);
        ColumnStatistic columnStats = new ColumnStatisticBuilder(rowCount)
                .setNdv(100).setNumNulls(0).setMinValue(0).setMaxValue(100).build();
        StatisticsBuilder builder = new StatisticsBuilder().setRowCount(rowCount)
                .putColumnStatistics(a, columnStats).putColumnStatistics(b, columnStats);
        // Independent, disjoint and correlated branches all use the same approximation at the cap.
        // It is exact for independent selectivities but may under- or overestimate correlated predicates.
        for (ComparisonPredicate right : new ComparisonPredicate[] {
                new GreaterThan(b, new IntegerLiteral(60)),
                new GreaterThan(a, new IntegerLiteral(60)),
                new LessThan(a, new IntegerLiteral(40))}) {
            assertOrEstimateAtCap(new LessThan(a, new IntegerLiteral(40)), right,
                    builder, columnStats, 0.64);
        }
        assertOrEstimateAtCap(new LessThan(a, new IntegerLiteral(50)),
                new GreaterThan(a, new IntegerLiteral(50)), builder, columnStats, 0.75);
        assertOrEstimateAtCap(new LessThanEqual(a, new IntegerLiteral(50)),
                new GreaterThanEqual(a, new IntegerLiteral(50)), builder, columnStats, 0.75);
        assertOrEstimateAtCap(new LessThan(a, new IntegerLiteral(51)),
                new GreaterThan(a, new IntegerLiteral(50)), builder, columnStats, 0.51 + 0.5 - 0.51 * 0.5);
    }

    @Test
    public void testNonInjectiveCastOrRangesAtCap() {
        double rowCount = 375_000;
        SlotReference s = new SlotReference("s", StringType.INSTANCE, false);
        StringLiteral min = new StringLiteral("01");
        StringLiteral max = new StringLiteral("02");
        ColumnStatistic stringStats = new ColumnStatisticBuilder(rowCount)
                .setNdv(2).setNumNulls(0)
                .setMinValue(min.getDouble()).setMinExpr(min.toLegacyLiteral())
                .setMaxValue(max.getDouble()).setMaxExpr(max.toLegacyLiteral()).build();
        ColumnStatistic guardStats = new ColumnStatisticBuilder(rowCount)
                .setNdv(100).setNumNulls(0).setMinValue(0).setMaxValue(100).build();
        StatisticsBuilder builder = new StatisticsBuilder().setRowCount(rowCount)
                .putColumnStatistics(s, stringStats);
        // Approximate overlap from row counts, not the cast's back-propagated string bounds.
        assertOrEstimateAtCap(new EqualTo(s, min), new EqualTo(new Cast(s, IntegerType.INSTANCE),
                new IntegerLiteral(1)), builder, guardStats, 0.75);
    }

    @Test
    public void testOrUnionBoundedByInput() {
        double rowCount = 310_000;
        SlotReference a = new SlotReference("a", IntegerType.INSTANCE, false);
        ColumnStatistic guardStats = new ColumnStatisticBuilder(rowCount)
                .setNdv(100).setNumNulls(0).setMinValue(0).setMaxValue(100).build();
        ColumnStatistic aStats = new ColumnStatisticBuilder(guardStats).setNdv(10).build();
        StatisticsBuilder builder = new StatisticsBuilder().setRowCount(rowCount).putColumnStatistics(a, aStats);
        Expression in = new InPredicate(a, Lists.newArrayList(new IntegerLiteral(1), new IntegerLiteral(2),
                new IntegerLiteral(3), new IntegerLiteral(4), new IntegerLiteral(5)));
        ComparisonPredicate target = new GreaterThan(a, new IntegerLiteral(10));
        Expression predicate = new Or(in, target);
        // The ordinary estimator sees disjoint ranges, but the estimated branches sum to 0.5 + 0.9.
        // Bound the union even on the conditioned path; the capped path uses independence instead.
        CountingFilterEstimation estimator = new CountingFilterEstimation(target);
        Assertions.assertEquals(rowCount, estimator.estimate(predicate, builder.build()).getRowCount(), 0.01);
        Assertions.assertEquals(2, estimator.visits);
        assertPredicateEstimateAtCap(predicate, target, builder, guardStats, 0.5 + 0.9 - 0.5 * 0.9);
    }

    @Test
    public void testLiteralInOrRangesAtCap() {
        double rowCount = 400_000;
        SlotReference a = new SlotReference("a", IntegerType.INSTANCE, false);
        SlotReference b = new SlotReference("b", IntegerType.INSTANCE, false);
        ColumnStatistic guardStats = new ColumnStatisticBuilder(rowCount)
                .setNdv(100).setNumNulls(0).setMinValue(0).setMaxValue(100).build();
        ColumnStatistic aStats = new ColumnStatisticBuilder(guardStats).setNdv(10).build();
        StatisticsBuilder builder = new StatisticsBuilder().setRowCount(rowCount)
                .putColumnStatistics(a, aStats).putColumnStatistics(b, guardStats);
        ComparisonPredicate target = new GreaterThan(a, new IntegerLiteral(60));
        Expression right = new And(target, new GreaterThan(b, new IntegerLiteral(10)));
        // Literal IN is treated the same as any other branch at the cap.
        Expression in = new InPredicate(a, Lists.newArrayList(new IntegerLiteral(10), new IntegerLiteral(40),
                new IntegerLiteral(20), new IntegerLiteral(30)));
        assertPredicateEstimateAtCap(new Or(in, right), target, builder, guardStats, 0.4 + 0.36 - 0.4 * 0.36);
    }

    @Test
    public void testApproximateOverlapWithIncompleteStatisticsAtCap() {
        double rowCount = 390_000;
        SlotReference a = new SlotReference("a", IntegerType.INSTANCE, false);
        SlotReference b = new SlotReference("b", IntegerType.INSTANCE, false);
        ColumnStatistic guardStats = new ColumnStatisticBuilder(rowCount)
                .setNdv(100).setNumNulls(0).setMinValue(0).setMaxValue(100).build();
        ColumnStatistic missingMin = new ColumnStatisticBuilder(guardStats)
                .setMinValue(Double.NEGATIVE_INFINITY).build();
        ColumnStatistic missingMax = new ColumnStatisticBuilder(guardStats)
                .setMaxValue(Double.POSITIVE_INFINITY).build();
        ColumnStatistic missingBoth = new ColumnStatisticBuilder(missingMin)
                .setMaxValue(Double.POSITIVE_INFINITY).build();
        ColumnStatistic invalid = new ColumnStatisticBuilder(guardStats).setMinValue(Double.NaN).build();
        for (ColumnStatistic aStats : new ColumnStatistic[] {
                missingMin, missingMax, missingBoth, ColumnStatistic.UNKNOWN, invalid}) {
            StatisticsBuilder builder = new StatisticsBuilder().setRowCount(rowCount)
                    .putColumnStatistics(a, aStats).putColumnStatistics(b, guardStats);
            ComparisonPredicate target = new GreaterThan(a, new IntegerLiteral(60));
            Expression right = new And(target, new GreaterThan(b, new IntegerLiteral(10)));
            // The 50% and 45% estimates use independence, regardless of which endpoints are known.
            assertPredicateEstimateAtCap(new Or(new LessThan(a, new IntegerLiteral(40)), right),
                    target, builder, guardStats, 0.5 + 0.45 - 0.5 * 0.45);
        }
    }

    @Test
    public void testAccumulatedOrApproximationAtCap() {
        double rowCount = 1_000_000;
        SlotReference a = new SlotReference("a", IntegerType.INSTANCE, false);
        ColumnStatistic columnStats = new ColumnStatisticBuilder(rowCount)
                .setNdv(100).setNumNulls(0).setMinValue(0).setMaxValue(100).build();
        StatisticsBuilder builder = new StatisticsBuilder().setRowCount(rowCount).putColumnStatistics(a, columnStats);
        ComparisonPredicate first = new LessThan(a, new IntegerLiteral(20));
        ComparisonPredicate second = new GreaterThan(a, new IntegerLiteral(80));
        ComparisonPredicate third = new GreaterThan(a, new IntegerLiteral(60));
        // Combine the first two approximate estimates (0.36), then use that accumulated union
        // instead of just the preceding branch to estimate overlap with the third.
        assertPredicateEstimateAtCap(new Or(Lists.newArrayList(first, second, third)), third,
                builder, columnStats, 0.36 + 0.4 - 0.36 * 0.4);
    }

    @Test
    public void testApproximateOverlapWithCommonNullsAtCap() {
        double rowCount = 1_000_000;
        SlotReference a = new SlotReference("a", IntegerType.INSTANCE, true);
        SlotReference b = new SlotReference("b", IntegerType.INSTANCE, true);
        SlotReference c = new SlotReference("c", IntegerType.INSTANCE, true);
        ColumnStatistic columnStats = new ColumnStatisticBuilder(rowCount)
                .setNdv(100).setNumNulls(0).setMinValue(0).setMaxValue(100).build();
        ColumnStatistic aStats = new ColumnStatisticBuilder(columnStats).setNumNulls(100_000).build();
        ColumnStatistic bStats = new ColumnStatisticBuilder(aStats).setNdv(40).setMaxValue(40).build();
        ColumnStatistic cStats = new ColumnStatisticBuilder(aStats).setNdv(40).setMinValue(60).build();
        StatisticsBuilder builder = new StatisticsBuilder().setRowCount(rowCount)
                .putColumnStatistics(a, aStats).putColumnStatistics(b, bStats).putColumnStatistics(c, cStats);
        // Both NULL-safe equalities have selectivity 0.01 + 0.1; include both parts in the approximation.
        assertOrEstimateAtCap(new NullSafeEqual(a, b), new NullSafeEqual(a, c),
                builder, columnStats, 0.11 + 0.11 - 0.11 * 0.11);
    }

    @Test
    public void testNestedAndDoubleOrApproximationAtCap() {
        double rowCount = 400_000;
        SlotReference a = new SlotReference("a", IntegerType.INSTANCE, false);
        SlotReference b = new SlotReference("b", IntegerType.INSTANCE, false);
        SlotReference c = new SlotReference("c", IntegerType.INSTANCE, false);
        SlotReference d = new SlotReference("d", DoubleType.INSTANCE, false);
        ColumnStatistic columnStats = new ColumnStatisticBuilder(rowCount)
                .setNdv(100).setNumNulls(0).setMinValue(0).setMaxValue(100).build();
        StatisticsBuilder builder = new StatisticsBuilder().setRowCount(rowCount)
                .putColumnStatistics(a, columnStats).putColumnStatistics(b, columnStats)
                .putColumnStatistics(c, columnStats).putColumnStatistics(d, columnStats);
        ComparisonPredicate nestedTarget = new EqualTo(a, new IntegerLiteral(55));
        Expression nested = new Or(new GreaterThan(a, new IntegerLiteral(60)), nestedTarget);
        Expression predicate = new Or(new LessThan(a, new IntegerLiteral(40)),
                new And(new GreaterThan(b, new IntegerLiteral(10)), nested));
        // Both the nested OR and its containing OR use independence at the cap.
        double rightSel = 0.9 * (0.4 + 0.01 - 0.4 * 0.01);
        assertPredicateEstimateAtCap(predicate, nestedTarget, builder, columnStats, 0.4 + rightSel - 0.4 * rightSel);

        ComparisonPredicate doubleTarget = new GreaterThan(d, new DoubleLiteral(60.0));
        predicate = new Or(new And(new LessThan(d, new DoubleLiteral(40.0)),
                new GreaterThan(b, new IntegerLiteral(10))),
                new And(doubleTarget, new GreaterThan(c, new IntegerLiteral(10))));
        // The approximation is independent of endpoint type or the ability to prove disjointness.
        assertPredicateEstimateAtCap(predicate, doubleTarget, builder, columnStats, 0.36 + 0.36 - 0.36 * 0.36);
    }

    @Test
    public void testDisjointOuterGuardsConsumeReplayBudget() {
        double rowCount = 360_000;
        SlotReference a = new SlotReference("a", IntegerType.INSTANCE, false);
        SlotReference b = new SlotReference("b", IntegerType.INSTANCE, false);
        ColumnStatistic columnStats = new ColumnStatisticBuilder(rowCount)
                .setNdv(100).setNumNulls(0).setMinValue(0).setMaxValue(100).build();
        StatisticsBuilder builder = new StatisticsBuilder().setRowCount(rowCount)
                .putColumnStatistics(a, columnStats).putColumnStatistics(b, columnStats);
        ComparisonPredicate target = new GreaterThan(a, new IntegerLiteral(20));
        Expression predicate = new Or(new And(new GreaterThan(a, new IntegerLiteral(10)),
                new GreaterThan(b, new IntegerLiteral(20))),
                new And(target, new GreaterThan(b, new IntegerLiteral(10))));
        double selectivity = 0.72 + 0.72 - 0.72 * 0.72;
        for (int i = 0; i < 3; i++) {
            SlotReference x = new SlotReference("x" + i, IntegerType.INSTANCE, false);
            builder.putColumnStatistics(x, columnStats);
            predicate = new Or(new LessThan(x, new IntegerLiteral(10)),
                    new And(new GreaterThan(x, new IntegerLiteral(20)), predicate));
            selectivity = 0.1 + 0.8 * selectivity;
        }
        // No separate predicate analysis is performed to save the budget; the normal path reaches
        // the cap, even though the three conditioned branches estimate zero rows.
        CountingFilterEstimation estimator = new CountingFilterEstimation(target);
        Assertions.assertEquals(rowCount * selectivity, estimator.estimate(predicate, builder.build()).getRowCount(),
                0.01);
        Assertions.assertEquals(4, estimator.visits);
    }

    private static void assertOrEstimateAtCap(Expression left, ComparisonPredicate right,
            StatisticsBuilder builder, ColumnStatistic columnStats, double selectivity) {
        assertPredicateEstimateAtCap(new Or(left, right), right, builder, columnStats, selectivity);
    }

    private static void assertPredicateEstimateAtCap(Expression predicate, ComparisonPredicate target,
            StatisticsBuilder builder, ColumnStatistic columnStats, double selectivity) {
        builder = new StatisticsBuilder(builder.build());
        for (int i = 0; i < 3; i++) {
            SlotReference x = new SlotReference("x" + i, IntegerType.INSTANCE, false);
            SlotReference y = new SlotReference("y" + i, IntegerType.INSTANCE, false);
            builder.putColumnStatistics(x, columnStats).putColumnStatistics(y, columnStats);
            predicate = new Or(new LessThan(x, new IntegerLiteral(10)),
                    new And(new GreaterThan(y, new IntegerLiteral(10)), predicate));
            // Independent outer predicates preserve the expected inner selectivity.
            selectivity = 0.1 + 0.81 * selectivity;
        }
        Statistics input = builder.build();
        CountingFilterEstimation estimator = new CountingFilterEstimation(target);
        Assertions.assertEquals(input.getRowCount() * selectivity, estimator.estimate(predicate, input).getRowCount(),
                0.01);
        // The inner OR runs at the cap; its right branch must not be re-estimated for overlap.
        Assertions.assertEquals(8, estimator.visits);
    }

    @Test
    public void testZeroLeftOverlapPreservesNestedOrBudget() {
        double rowCount = 1000;
        SlotReference a = new SlotReference("a", IntegerType.INSTANCE, false);
        SlotReference b = new SlotReference("b", IntegerType.INSTANCE, false);
        ColumnStatistic columnStats = new ColumnStatisticBuilder(rowCount)
                .setNdv(100).setNumNulls(0).setMinValue(0).setMaxValue(100).build();
        StatisticsBuilder builder = new StatisticsBuilder().setRowCount(rowCount)
                .putColumnStatistics(a, columnStats).putColumnStatistics(b, columnStats);

        ComparisonPredicate innerRight = new GreaterThan(b, new IntegerLiteral(50));
        Expression predicate = new Or(new LessThan(a, new IntegerLiteral(40)),
                new And(new GreaterThan(a, new IntegerLiteral(60)), innerRight));
        double expectedRows = rowCount * 0.6;
        for (int i = 0; i < 3; i++) {
            SlotReference x = new SlotReference("x" + i, IntegerType.INSTANCE, false);
            SlotReference y = new SlotReference("y" + i, IntegerType.INSTANCE, false);
            builder.putColumnStatistics(x, columnStats).putColumnStatistics(y, columnStats);
            predicate = new Or(new LessThan(x, new IntegerLiteral(-1)),
                    new And(new GreaterThan(y, new IntegerLiteral(10)), predicate));
            expectedRows *= 0.9;
        }

        // The outer left branches are empty, so only the inner OR needs conditioned overlap.
        // Its two a ranges are disjoint and must retain a zero overlap.
        CountingFilterEstimation estimator = new CountingFilterEstimation(innerRight);
        Assertions.assertEquals(expectedRows, estimator.estimate(predicate, builder.build()).getRowCount(), 0.01);
        Assertions.assertEquals(2, estimator.visits);
    }

    @Test
    public void testZeroAccumulatedLeftOverlapVisitsOnce() {
        double rowCount = 1000;
        SlotReference a = new SlotReference("a", IntegerType.INSTANCE, false);
        SlotReference b = new SlotReference("b", IntegerType.INSTANCE, false);
        ColumnStatistic columnStats = new ColumnStatisticBuilder(rowCount)
                .setNdv(100).setNumNulls(0).setMinValue(0).setMaxValue(100).build();
        Statistics input = new StatisticsBuilder().setRowCount(rowCount)
                .putColumnStatistics(a, columnStats).putColumnStatistics(b, columnStats).build();

        ComparisonPredicate target = new LessThan(a, new IntegerLiteral(40));
        ComparisonPredicate last = new LessThan(b, new IntegerLiteral(20));
        Expression predicate = new Or(Lists.newArrayList(new LessThan(a, new IntegerLiteral(-1)),
                new LessThan(b, new IntegerLiteral(-1)), target, last));
        CountingFilterEstimation estimator = new CountingFilterEstimation(target);
        // Both leading branches estimate zero. The third branch is visited once, and the final
        // branch still needs the normal conditioned overlap since the accumulated left is nonzero.
        Assertions.assertEquals(520, estimator.estimate(predicate, input).getRowCount(), 0.01);
        Assertions.assertEquals(1, estimator.visits);
        CountingFilterEstimation lastEstimator = new CountingFilterEstimation(last);
        Assertions.assertEquals(520, lastEstimator.estimate(predicate, input).getRowCount(), 0.01);
        Assertions.assertEquals(2, lastEstimator.visits);
    }

    @Test
    public void testUnknownIsNullSkipsNestedOrEstimation() {
        double rowCount = 1000;
        SlotReference a = new SlotReference("a", IntegerType.INSTANCE);
        SlotReference b = new SlotReference("b", IntegerType.INSTANCE);
        SlotReference u = new SlotReference("u", IntegerType.INSTANCE, true);
        ColumnStatistic columnStats = new ColumnStatisticBuilder(rowCount)
                .setNdv(100).setNumNulls(0).setMinValue(0).setMaxValue(100).build();
        Statistics input = new StatisticsBuilder().setRowCount(rowCount)
                .putColumnStatistics(a, columnStats).putColumnStatistics(b, columnStats)
                .putColumnStatistics(u, ColumnStatistic.UNKNOWN).build();

        ComparisonPredicate unknownPredicate = new GreaterThan(u, new IntegerLiteral(0));
        Expression nested = new GreaterThan(b, new IntegerLiteral(50));
        for (int i = 0; i < 4; i++) {
            nested = new Or(new LessThan(b, new IntegerLiteral(25)),
                    new And(new GreaterThan(b, new IntegerLiteral(75)), nested));
        }
        Expression p = new Or(unknownPredicate, nested);
        Expression left = new LessThan(a, new IntegerLiteral(50));
        Expression right = new And(new Not(new IsNull(p)), new GreaterThan(a, new IntegerLiteral(50)));
        CountingFilterEstimation estimator = new CountingFilterEstimation(unknownPredicate);
        // The scalar estimate of p is unknown, so IS NULL falls back without invoking FilterEstimation on p.
        // The a ranges are disjoint: 500 + 1000 * (1 - 0.005) * 0.5 = 997.5.
        Assertions.assertEquals(997.5, estimator.estimate(new Or(left, right), input).getRowCount(), 0.01);
        Assertions.assertEquals(0, estimator.visits);
    }

    private static Expression deepScalarComparison(SlotReference v1, SlotReference v2) {
        Expression condition = new Or(new EqualTo(v1, new IntegerLiteral(1)),
                new EqualTo(v2, new IntegerLiteral(2)));
        for (int i = 0; i < 4; i++) {
            condition = new Not(condition);
        }
        return new GreaterThan(new If(condition, v1, v2), new IntegerLiteral(5));
    }

    private static class CountingFilterEstimation extends FilterEstimation {
        private final ComparisonPredicate target;
        private int visits;

        CountingFilterEstimation(ComparisonPredicate target) {
            this.target = target;
        }

        @Override
        public Statistics visitComparisonPredicate(ComparisonPredicate predicate, EstimationContext context) {
            if (predicate == target) {
                visits++;
            }
            return super.visitComparisonPredicate(predicate, context);
        }
    }

    // a > 500 or b < 100
    // b isNaN
    @Test
    public void testOrNaN() {
        SlotReference a = new SlotReference("a", IntegerType.INSTANCE);
        IntegerLiteral int500 = new IntegerLiteral(500);
        GreaterThan greaterThan1 = new GreaterThan(a, int500);
        SlotReference b = new SlotReference("b", IntegerType.INSTANCE);
        IntegerLiteral int100 = new IntegerLiteral(100);
        LessThan lessThan = new LessThan(b, int100);
        Or or = new Or(greaterThan1, lessThan);
        Map<Expression, ColumnStatistic> columnStat = new HashMap<>();
        ColumnStatistic aStats = new ColumnStatisticBuilder(500).setNdv(500).setAvgSizeByte(4)
                .setNumNulls(0).setDataSize(0)
                .setMinValue(0).setMaxValue(1000).setMinExpr(null).build();
        ColumnStatistic bStats = new ColumnStatisticBuilder(500).setNdv(500).setAvgSizeByte(4)
                .setNumNulls(0).setDataSize(0)
                .setMinValue(0).setMaxValue(1000).setMinExpr(null).setIsUnknown(true).build();
        columnStat.put(a, aStats);
        columnStat.put(b, bStats);

        Statistics stat = new Statistics(1000, columnStat);
        FilterEstimation filterEstimation = new FilterEstimation();
        Statistics expected = filterEstimation.estimate(or, stat);
        Assertions.assertTrue(
                Precision.equals(expected.getRowCount(), 750,
                         0.01));
    }

    // a > 500 and b < 100
    // b isNaN
    @Test
    public void testAndNaN() {
        SlotReference a = new SlotReference("a", IntegerType.INSTANCE);
        IntegerLiteral int500 = new IntegerLiteral(500);
        GreaterThan greaterThan1 = new GreaterThan(a, int500);
        SlotReference b = new SlotReference("b", IntegerType.INSTANCE);
        IntegerLiteral int100 = new IntegerLiteral(100);
        LessThan lessThan = new LessThan(b, int100);
        And and = new And(greaterThan1, lessThan);
        Map<Expression, ColumnStatistic> columnStat = new HashMap<>();
        ColumnStatistic aStats = new ColumnStatisticBuilder(500).setNdv(500)
                .setAvgSizeByte(4).setNumNulls(0).setDataSize(0)
                .setMinValue(0).setMaxValue(1000).setMinExpr(null).build();
        ColumnStatistic bStats = new ColumnStatisticBuilder(500).setNdv(500)
                .setAvgSizeByte(4).setNumNulls(0).setDataSize(0)
                .setMinValue(0).setMaxValue(1000).setMinExpr(null).setIsUnknown(true).build();
        columnStat.put(a, aStats);
        columnStat.put(b, bStats);

        Statistics stat = new Statistics(1000, columnStat);
        FilterEstimation filterEstimation = new FilterEstimation();
        Statistics expected = filterEstimation.estimate(and, stat);
        Assertions.assertTrue(
                Precision.equals(expected.getRowCount(), 250,
                        0.01));
    }

    @Test
    public void testInNaN() {
        SlotReference a = new SlotReference("a", IntegerType.INSTANCE);
        IntegerLiteral int500 = new IntegerLiteral(500);
        InPredicate in = new InPredicate(a, Lists.newArrayList(int500));
        Map<Expression, ColumnStatistic> slotToColumnStat = new HashMap<>();
        ColumnStatisticBuilder builder = new ColumnStatisticBuilder()
                .setNdv(500)
                .setIsUnknown(true);
        slotToColumnStat.put(a, builder.build());
        Statistics stat = new Statistics(1000, slotToColumnStat);
        FilterEstimation filterEstimation = new FilterEstimation();
        Statistics expected = filterEstimation.estimate(in, stat);
        Assertions.assertTrue(Precision.equals(333.33, expected.getRowCount(), 0.01));
    }

    @Test
    public void testNotInNaN() {
        SlotReference a = new SlotReference("a", IntegerType.INSTANCE);
        IntegerLiteral int500 = new IntegerLiteral(500);
        InPredicate in = new InPredicate(a, Lists.newArrayList(int500));
        Not notIn = new Not(in);
        Map<Expression, ColumnStatistic> slotToColumnStat = new HashMap<>();
        ColumnStatisticBuilder builder = new ColumnStatisticBuilder()
                .setNdv(500)
                .setMaxValue(0)
                .setMinValue(0)
                .setIsUnknown(false);
        slotToColumnStat.put(a, builder.build());
        Statistics stat = new Statistics(1000, slotToColumnStat);
        FilterEstimation filterEstimation = new FilterEstimation();
        Statistics expected = filterEstimation.estimate(notIn, stat);
        Assertions.assertTrue(Precision.equals(1000, expected.getRowCount(), 0.01));
    }

    /**
     * pre-condition: a in (0,300)
     * predicate: a > 100 and a < 200
     *
     */
    @Test
    public void testRelatedAnd() {
        SlotReference a = new SlotReference("a", IntegerType.INSTANCE);
        IntegerLiteral int100 = new IntegerLiteral(100);
        IntegerLiteral int200 = new IntegerLiteral(200);
        GreaterThan ge = new GreaterThan(a, int100);
        LessThan le = new LessThan(a, int200);
        And and = new And(ge, le);
        Map<Expression, ColumnStatistic> slotToColumnStat = new HashMap<>();
        ColumnStatistic aStats = new ColumnStatisticBuilder(300).setNdv(30)
                .setAvgSizeByte(4).setNumNulls(0).setDataSize(0)
                .setMinValue(0).setMaxValue(300).build();
        slotToColumnStat.put(a, aStats);
        Statistics stats = new Statistics(300, slotToColumnStat);
        FilterEstimation filterEstimation = new FilterEstimation();
        Statistics result = filterEstimation.estimate(and, stats);
        Assertions.assertEquals(100, result.getRowCount());
        ColumnStatistic aStatsEst = result.findColumnStatistics(a);
        Assertions.assertEquals(100, aStatsEst.minValue);
        Assertions.assertEquals(200, aStatsEst.maxValue);
        Assertions.assertEquals(10, aStatsEst.ndv);
    }

    @Test
    public void knownEqualToUnknown() {
        SlotReference ym = new SlotReference("a", new VarcharType(7));
        double rowCount = 404962.0;
        double ndv = 14.0;
        ColumnStatistic ymStats = new ColumnStatisticBuilder(rowCount)
                .setNdv(ndv)
                .setMinExpr(new StringLiteral("2023-07").toLegacyLiteral())
                .setMinValue(14126741000630328.000000)
                .setMaxExpr(new StringLiteral("2024-08").toLegacyLiteral())
                .setMaxValue(14126741017407544.000000)
                .setAvgSizeByte(7)
                .build();
        Statistics stats = new StatisticsBuilder()
                .setRowCount(404962).putColumnStatistics(ym, ymStats)
                .build();

        EqualTo predicate = new EqualTo(ym,
                new Left(new StringLiteral("2024-08-14"),
                        new IntegerLiteral(7))
        );
        FilterEstimation filterEstimation = new FilterEstimation();
        Statistics outStats = filterEstimation.estimate(predicate, stats);
        Assertions.assertEquals(rowCount / ndv, outStats.getRowCount());
    }

    @Test
    public void knownEqualToUnknownWithLittleNdv() {
        SlotReference ym = new SlotReference("a", new VarcharType(7));
        double rowCount = 404962.0;
        double ndv = 0.5;
        ColumnStatistic ymStats = new ColumnStatisticBuilder(rowCount)
                .setNdv(ndv)
                .setMinExpr(new StringLiteral("2023-07").toLegacyLiteral())
                .setMinValue(14126741000630328.000000)
                .setMaxExpr(new StringLiteral("2024-08").toLegacyLiteral())
                .setMaxValue(14126741017407544.000000)
                .setAvgSizeByte(7)
                .build();
        Statistics stats = new StatisticsBuilder()
                .setRowCount(404962).putColumnStatistics(ym, ymStats)
                .build();

        EqualTo predicate = new EqualTo(ym,
                new Left(new StringLiteral("2024-08-14"),
                        new IntegerLiteral(7))
        );
        FilterEstimation filterEstimation = new FilterEstimation();
        Statistics outStats = filterEstimation.estimate(predicate, stats);
        Assertions.assertEquals(rowCount * FilterEstimation.DEFAULT_INEQUALITY_COEFFICIENT,
                outStats.getRowCount());
    }

    @Test
    public void unknownEqualToUnknown() {
        SlotReference ym = new SlotReference("a", new VarcharType(7));
        ColumnStatistic ymStats = ColumnStatistic.UNKNOWN;
        double rowCount = 404962.0;
        Statistics stats = new StatisticsBuilder()
                .setRowCount(rowCount).putColumnStatistics(ym, ymStats)
                .build();

        EqualTo predicate = new EqualTo(ym,
                new Left(new org.apache.doris.nereids.trees.expressions.literal.StringLiteral("2024-08-14"),
                        new IntegerLiteral(7))
        );
        FilterEstimation filterEstimation = new FilterEstimation();
        Statistics outStats = filterEstimation.estimate(predicate, stats);
        Assertions.assertEquals(rowCount * FilterEstimation.DEFAULT_INEQUALITY_COEFFICIENT,
                outStats.getRowCount());
    }

    // a > 500 and b < 100 or a = c
    @Test
    public void test1() {
        SlotReference a = new SlotReference("a", IntegerType.INSTANCE);
        IntegerLiteral int500 = new IntegerLiteral(500);
        GreaterThan greaterThan1 = new GreaterThan(a, int500);
        SlotReference b = new SlotReference("b", IntegerType.INSTANCE);
        IntegerLiteral int100 = new IntegerLiteral(100);
        LessThan lessThan = new LessThan(b, int100);
        SlotReference c = new SlotReference("c", IntegerType.INSTANCE);
        EqualTo equalTo = new EqualTo(a, c);
        And and = new And(greaterThan1, lessThan);
        Or or = new Or(and, equalTo);
        Map<Expression, ColumnStatistic> slotToColumnStat = new HashMap<>();
        ColumnStatistic aStats = new ColumnStatisticBuilder(500).setNdv(500)
                .setAvgSizeByte(4).setNumNulls(0).setDataSize(0)
                .setMinValue(0).setMaxValue(1000).setMinExpr(null).build();
        ColumnStatistic bStats = new ColumnStatisticBuilder(500).setNdv(500)
                .setAvgSizeByte(4).setNumNulls(0).setDataSize(0)
                .setMinValue(0).setMaxValue(1000).setMinExpr(null).build();
        ColumnStatistic cStats = new ColumnStatisticBuilder(500).setNdv(500)
                .setAvgSizeByte(4).setNumNulls(0).setDataSize(0)
                .setMinValue(0).setMaxValue(1000).setMinExpr(null).build();
        slotToColumnStat.put(a, aStats);
        slotToColumnStat.put(b, bStats);
        slotToColumnStat.put(c, cStats);
        Statistics stat = new Statistics(1000, slotToColumnStat);
        FilterEstimation filterEstimation = new FilterEstimation();
        Statistics expected = filterEstimation.estimate(or, stat);
        Assertions.assertEquals(51, expected.getRowCount(), 1);
    }

    // a > 500 and b < 100 or a > c
    @Test
    public void test2() {
        SlotReference a = new SlotReference("a", IntegerType.INSTANCE);
        IntegerLiteral int500 = new IntegerLiteral(500);
        GreaterThan greaterThan1 = new GreaterThan(a, int500);
        SlotReference b = new SlotReference("b", IntegerType.INSTANCE);
        IntegerLiteral int100 = new IntegerLiteral(100);
        LessThan lessThan = new LessThan(b, int100);
        SlotReference c = new SlotReference("c", IntegerType.INSTANCE);
        GreaterThan greaterThan = new GreaterThan(a, c);
        And and = new And(greaterThan1, lessThan);
        Or or = new Or(and, greaterThan);
        Map<Expression, ColumnStatistic> slotToColumnStat = new HashMap<>();
        ColumnStatisticBuilder aBuilder = new ColumnStatisticBuilder()
                .setNdv(500)
                .setAvgSizeByte(4)
                .setNumNulls(500)
                .setMinValue(0)
                .setMaxValue(1000);
        slotToColumnStat.put(a, aBuilder.build());
        slotToColumnStat.put(b, aBuilder.build());
        slotToColumnStat.put(c, aBuilder.build());
        Statistics stat = new Statistics(1000, slotToColumnStat);
        FilterEstimation filterEstimation = new FilterEstimation();
        Statistics expected = filterEstimation.estimate(or, stat);
        Assertions.assertTrue(
                Precision.equals(506.25,
                        expected.getRowCount(), 0.01));
    }

    // a >= 500
    // a belongs to [0, 500]
    @Test
    public void test3() {
        double rowCount = 1000;
        SlotReference a = new SlotReference("a", IntegerType.INSTANCE);
        IntegerLiteral int500 = new IntegerLiteral(500);
        GreaterThanEqual ge = new GreaterThanEqual(a, int500);
        Map<Expression, ColumnStatistic> slotToColumnStat = new HashMap<>();
        ColumnStatisticBuilder builder = new ColumnStatisticBuilder()
                .setNdv(500)
                .setAvgSizeByte(4)
                .setNumNulls(100)
                .setMinValue(0)
                .setMaxValue(500);
        slotToColumnStat.put(a, builder.build());
        Statistics stat = new Statistics(rowCount, slotToColumnStat);
        FilterEstimation filterEstimation = new FilterEstimation();
        Statistics expected = filterEstimation.estimate(ge, stat);
        Assertions.assertEquals(rowCount
                * (1.0 / 500) * (1 - builder.getNumNulls() / rowCount), expected.getRowCount(), 0.1);
    }

    // a <= 500
    // a belongs to [500, 1000]
    @Test
    public void test4() {
        double rowCount = 1000;
        SlotReference a = new SlotReference("a", IntegerType.INSTANCE);
        IntegerLiteral int500 = new IntegerLiteral(500);
        LessThanEqual le = new LessThanEqual(a, int500);
        Map<Expression, ColumnStatistic> slotToColumnStat = new HashMap<>();
        ColumnStatisticBuilder builder = new ColumnStatisticBuilder()
                .setNdv(500)
                .setAvgSizeByte(4)
                .setNumNulls(100)
                .setMinValue(500)
                .setMaxValue(1000);
        slotToColumnStat.put(a, builder.build());
        Statistics stat = new Statistics(1000, slotToColumnStat);
        FilterEstimation filterEstimation = new FilterEstimation();
        Statistics expected = filterEstimation.estimate(le, stat);
        Assertions.assertEquals(rowCount
                * (1.0 / 500) * (1 - builder.getNumNulls() / rowCount), expected.getRowCount(), 0.1);
    }

    // a < 500
    // a belongs to [500, 1000]
    @Test
    public void test5() {
        double rowCount = 1000;
            {
                SlotReference a = new SlotReference("a", IntegerType.INSTANCE);
                IntegerLiteral int500 = new IntegerLiteral(500);
                LessThan less = new LessThan(a, int500);
                Map<Expression, ColumnStatistic> slotToColumnStat = new HashMap<>();
                ColumnStatisticBuilder builder = new ColumnStatisticBuilder()
                        .setNdv(500)
                        .setAvgSizeByte(4)
                        .setNumNulls(500)
                        .setMinValue(500)
                        .setMaxValue(1000);
                slotToColumnStat.put(a, builder.build());
                Statistics stat = new Statistics(rowCount, slotToColumnStat);
                FilterEstimation filterEstimation = new FilterEstimation();
                Statistics expected = filterEstimation.estimate(less, stat);
                Assertions.assertEquals(0, expected.getRowCount());
            }
            {
                SlotReference a = new SlotReference("a", IntegerType.INSTANCE);
                IntegerLiteral int500 = new IntegerLiteral(500);
                LessThanEqual less = new LessThanEqual(a, int500);
                Map<Expression, ColumnStatistic> slotToColumnStat = new HashMap<>();
                ColumnStatisticBuilder builder = new ColumnStatisticBuilder()
                        .setNdv(500)
                        .setAvgSizeByte(4)
                        .setNumNulls(500)
                        .setMinValue(500)
                        .setMaxValue(1000);
                slotToColumnStat.put(a, builder.build());
                Statistics stat = new Statistics(rowCount, slotToColumnStat);
                FilterEstimation filterEstimation = new FilterEstimation();
                Statistics expected = filterEstimation.estimate(less, stat);
                Assertions.assertEquals(1, expected.getRowCount());
            }
    }

    // a > 1000
    // a belongs to [500, 1000]
    @Test
    public void test6() {
        double rowCount = 1000;
        SlotReference a = new SlotReference("a", IntegerType.INSTANCE);
        IntegerLiteral int1000 = new IntegerLiteral(1000);
        Map<Expression, ColumnStatistic> slotToColumnStat = new HashMap<>();
        ColumnStatisticBuilder builder = new ColumnStatisticBuilder()
                .setNdv(500)
                .setAvgSizeByte(4)
                .setNumNulls(500)
                .setMinValue(500)
                .setMaxValue(1000);
        slotToColumnStat.put(a, builder.build());
        Statistics stat = new Statistics(rowCount, slotToColumnStat);
        FilterEstimation filterEstimation = new FilterEstimation();

        GreaterThan greaterThan = new GreaterThan(a, int1000);
        Statistics expected = filterEstimation.estimate(greaterThan, stat);
        Assertions.assertEquals(0, expected.getRowCount());

        GreaterThanEqual greaterThanEqual = new GreaterThanEqual(a, int1000);
        Statistics expected2 = filterEstimation.estimate(greaterThanEqual, stat);
        Assertions.assertEquals(1, expected2.getRowCount());
    }

    // a > b
    // a belongs to [0, 500]
    // b belongs to [501, 100]
    @Test
    public void test7() {
        SlotReference a = new SlotReference("a", IntegerType.INSTANCE);
        SlotReference b = new SlotReference("b", IntegerType.INSTANCE);
        GreaterThan ge = new GreaterThan(a, b);
        Map<Expression, ColumnStatistic> slotToColumnStat = new HashMap<>();
        ColumnStatisticBuilder builder1 = new ColumnStatisticBuilder()
                .setNdv(500)
                .setAvgSizeByte(4)
                .setNumNulls(0)
                .setMinValue(0)
                .setMaxValue(500);
        ColumnStatisticBuilder builder2 = new ColumnStatisticBuilder()
                .setNdv(500)
                .setAvgSizeByte(4)
                .setNumNulls(0)
                .setMinValue(501)
                .setMaxValue(1000);
        slotToColumnStat.put(a, builder1.build());
        slotToColumnStat.put(b, builder2.build());
        Statistics stat = new Statistics(1000, slotToColumnStat);
        FilterEstimation filterEstimation = new FilterEstimation();
        Statistics expected = filterEstimation.estimate(ge, stat);
        Assertions.assertEquals(0, expected.getRowCount());
    }

    // a < b
    // a belongs to [0, 500]
    // b belongs to [501, 100]
    @Test
    public void test8() {
        SlotReference a = new SlotReference("a", IntegerType.INSTANCE);
        SlotReference b = new SlotReference("b", IntegerType.INSTANCE);
        LessThan less = new LessThan(a, b);
        Map<Expression, ColumnStatistic> slotToColumnStat = new HashMap<>();
        ColumnStatisticBuilder builder1 = new ColumnStatisticBuilder()
                .setNdv(500)
                .setAvgSizeByte(4)
                .setNumNulls(0)
                .setMinValue(0)
                .setMaxValue(500);
        ColumnStatisticBuilder builder2 = new ColumnStatisticBuilder()
                .setNdv(500)
                .setAvgSizeByte(4)
                .setNumNulls(0)
                .setMinValue(501)
                .setMaxValue(1000);
        slotToColumnStat.put(a, builder1.build());
        slotToColumnStat.put(b, builder2.build());
        Statistics stat = new Statistics(1000, slotToColumnStat);
        FilterEstimation filterEstimation = new FilterEstimation();
        Statistics esimated = filterEstimation.estimate(less, stat);
        Assertions.assertEquals(1000, esimated.getRowCount());
    }

    // a > b
    // a belongs to [501, 1000]
    // b belongs to [0, 500]
    @Test
    public void test9() {
        SlotReference a = new SlotReference("a", IntegerType.INSTANCE);
        SlotReference b = new SlotReference("b", IntegerType.INSTANCE);
        GreaterThan ge = new GreaterThan(a, b);
        Map<Expression, ColumnStatistic> slotToColumnStat = new HashMap<>();
        ColumnStatisticBuilder builder1 = new ColumnStatisticBuilder()
                .setNdv(500)
                .setAvgSizeByte(4)
                .setNumNulls(0)
                .setMinValue(501)
                .setMaxValue(1000);
        ColumnStatisticBuilder builder2 = new ColumnStatisticBuilder()
                .setNdv(500)
                .setAvgSizeByte(4)
                .setNumNulls(500)
                .setMinValue(0)
                .setMaxValue(500);
        slotToColumnStat.put(a, builder1.build());
        slotToColumnStat.put(b, builder2.build());
        Statistics stat = new Statistics(1000, slotToColumnStat);
        FilterEstimation filterEstimation = new FilterEstimation();
        Statistics estimated = filterEstimation.estimate(ge, stat);
        Assertions.assertEquals(500, estimated.getRowCount());
    }

    // a in (1, 3, 5)
    // a belongs to [1, 10]
    @Test
    public void test10() {
        SlotReference a = new SlotReference("a", IntegerType.INSTANCE);
        IntegerLiteral i1 = new IntegerLiteral(1);
        IntegerLiteral i3 = new IntegerLiteral(3);
        IntegerLiteral i5 = new IntegerLiteral(5);
        InPredicate inPredicate = new InPredicate(a, Lists.newArrayList(i1, i3, i5));
        Map<Expression, ColumnStatistic> slotToColumnStat = new HashMap<>();
        ColumnStatisticBuilder builder = new ColumnStatisticBuilder()
                .setNdv(10)
                .setAvgSizeByte(4)
                .setNumNulls(0)
                .setMinValue(1)
                .setMinExpr(new IntLiteral(1))
                .setMaxValue(10)
                .setMaxExpr(new IntLiteral(10));
        slotToColumnStat.put(a, builder.build());
        Statistics stat = new Statistics(1000, slotToColumnStat);
        FilterEstimation filterEstimation = new FilterEstimation();
        Statistics estimated = filterEstimation.estimate(inPredicate, stat);
        Assertions.assertEquals(1000 * 3.0 / 10.0, estimated.getRowCount());
    }

    // a not in (1, 3, 5)
    // a belongs to [1, 10]
    @Test
    public void test11() {
        SlotReference a = new SlotReference("a", IntegerType.INSTANCE);
        IntegerLiteral i1 = new IntegerLiteral(1);
        IntegerLiteral i3 = new IntegerLiteral(3);
        IntegerLiteral i5 = new IntegerLiteral(5);
        InPredicate inPredicate = new InPredicate(a, Lists.newArrayList(i1, i3, i5));
        Not not = new Not(inPredicate);
        Map<Expression, ColumnStatistic> slotToColumnStat = new HashMap<>();
        ColumnStatisticBuilder builder = new ColumnStatisticBuilder()
                .setNdv(10)
                .setAvgSizeByte(4)
                .setNumNulls(0)
                .setMinValue(1)
                .setMaxValue(10);
        slotToColumnStat.put(a, builder.build());
        Statistics stat = new Statistics(1000, slotToColumnStat);
        FilterEstimation filterEstimation = new FilterEstimation();
        Statistics estimated = filterEstimation.estimate(not, stat);
        Assertions.assertEquals(1000 * 7.0 / 10.0, estimated.getRowCount());
    }

    // a not in (1, 2, ..., 10)
    // a belongs to [1, 10], ndv = 10, the options cover the whole ndv
    // [in rows] is over-estimated as full coverage, so [not in rows] falls back to a default coefficient
    // instead of being estimated as 0 (see visitNot).
    @Test
    public void testNotInFullCoverage() {
        SlotReference a = new SlotReference("a", IntegerType.INSTANCE);
        ArrayList<Expression> options = new ArrayList<>();
        for (int i = 1; i <= 10; i++) {
            options.add(new IntegerLiteral(i));
        }
        InPredicate inPredicate = new InPredicate(a, options);
        Not not = new Not(inPredicate);
        Map<Expression, ColumnStatistic> slotToColumnStat = new HashMap<>();
        ColumnStatisticBuilder builder = new ColumnStatisticBuilder()
                .setNdv(10)
                .setAvgSizeByte(4)
                .setNumNulls(0)
                .setMinValue(1)
                .setMinExpr(new IntLiteral(1))
                .setMaxValue(10)
                .setMaxExpr(new IntLiteral(10));
        slotToColumnStat.put(a, builder.build());
        Statistics stat = new Statistics(1000, slotToColumnStat);
        FilterEstimation filterEstimation = new FilterEstimation();
        Statistics estimated = filterEstimation.estimate(not, stat);
        Assertions.assertEquals(1000 * (1 - FilterEstimation.DEFAULT_IN_COEFFICIENT),
                estimated.getRowCount(), 0.01);
    }

    // a not in (1, 2, ..., 9)
    // a belongs to [1, 10], ndv = 10, the options cover 9/10 of the ndv
    // [not in rows] should still be estimated as [total rows] - [in rows] without fall back
    @Test
    public void testNotInAlmostFullCoverage() {
        SlotReference a = new SlotReference("a", IntegerType.INSTANCE);
        ArrayList<Expression> options = new ArrayList<>();
        for (int i = 1; i <= 9; i++) {
            options.add(new IntegerLiteral(i));
        }
        InPredicate inPredicate = new InPredicate(a, options);
        Not not = new Not(inPredicate);
        Map<Expression, ColumnStatistic> slotToColumnStat = new HashMap<>();
        ColumnStatisticBuilder builder = new ColumnStatisticBuilder()
                .setNdv(10)
                .setAvgSizeByte(4)
                .setNumNulls(0)
                .setMinValue(1)
                .setMinExpr(new IntLiteral(1))
                .setMaxValue(10)
                .setMaxExpr(new IntLiteral(10));
        slotToColumnStat.put(a, builder.build());
        Statistics stat = new Statistics(1000, slotToColumnStat);
        FilterEstimation filterEstimation = new FilterEstimation();
        Statistics estimated = filterEstimation.estimate(not, stat);
        Assertions.assertEquals(1000 * 1.0 / 10.0, estimated.getRowCount(), 0.01);
    }

    // c>100
    // a is primary-key, a.ndv is reduced
    // b is normal, b.ndv is smaller: newNdv = ndv * (1 - Math.pow(1 - selectivity, rowCount / ndv));
    // c.selectivity is still 1, but its range becomes half
    @Test
    public void test12() {
        SlotReference a = new SlotReference("a", IntegerType.INSTANCE);
        SlotReference b = new SlotReference("b", IntegerType.INSTANCE);
        SlotReference c = new SlotReference("c", IntegerType.INSTANCE);
        IntegerLiteral i100 = new IntegerLiteral(100);
        GreaterThan ge = new GreaterThan(c, i100);
        Map<Expression, ColumnStatistic> slotToColumnStat = new HashMap<>();
        ColumnStatisticBuilder builderA = new ColumnStatisticBuilder()
                .setNdv(1000)
                .setAvgSizeByte(4)
                .setNumNulls(0)
                .setMinValue(1000)
                .setMaxValue(10000);
        ColumnStatisticBuilder builderB = new ColumnStatisticBuilder()
                .setNdv(100)
                .setAvgSizeByte(4)
                .setNumNulls(0)
                .setMinValue(0)
                .setMaxValue(500);
        ColumnStatisticBuilder builderC = new ColumnStatisticBuilder()
                .setNdv(100)
                .setAvgSizeByte(4)
                .setNumNulls(0)
                .setMinValue(0)
                .setMaxValue(200);
        slotToColumnStat.put(a, builderA.build());
        slotToColumnStat.put(b, builderB.build());
        slotToColumnStat.put(c, builderC.build());
        Statistics stat = new Statistics(1000, slotToColumnStat);
        FilterEstimation filterEstimation = new FilterEstimation();
        Statistics estimated = filterEstimation.estimate(ge, stat);
        ColumnStatistic statsA = estimated.findColumnStatistics(a);
        Assertions.assertEquals(500, statsA.ndv);
        ColumnStatistic statsB = estimated.findColumnStatistics(b);
        Assertions.assertEquals(100, statsB.ndv, 0.1);
        ColumnStatistic statsC = estimated.findColumnStatistics(c);
        Assertions.assertEquals(50, statsC.ndv);
        Assertions.assertEquals(100, statsC.minValue);
        Assertions.assertEquals(200, statsC.maxValue);
    }

    /**
     * test filter estimation, like 20>c>10, c in (0,40)
     * filter range has intersection with (c.min, c.max)
     *      rows = 100
     *     a primary key, a.ndv reduced by 1/4
     *     b normal field, b.ndv=20
     *     c.ndv = 10/40 * c.ndv
     */
    @Test
    public void testFilterInsideMinMax() {
        SlotReference a = new SlotReference("a", IntegerType.INSTANCE);
        SlotReference b = new SlotReference("b", IntegerType.INSTANCE);
        SlotReference c = new SlotReference("c", IntegerType.INSTANCE);
        IntegerLiteral i10 = new IntegerLiteral(10);
        IntegerLiteral i20 = new IntegerLiteral(20);
        GreaterThan ge1 = new GreaterThan(c, i10);
        //GreaterThan ge2 = new GreaterThan(i20, c);
        LessThan le1 = new LessThan(c, i20);
        And and = new And(ge1, le1);
        Map<Expression, ColumnStatistic> slotToColumnStat = new HashMap<>();
        ColumnStatisticBuilder builderA = new ColumnStatisticBuilder()
                .setNdv(100)
                .setAvgSizeByte(4)
                .setNumNulls(0)
                .setMinValue(0)
                .setMaxValue(100);
        ColumnStatisticBuilder builderB = new ColumnStatisticBuilder()
                .setNdv(20)
                .setAvgSizeByte(4)
                .setNumNulls(0)
                .setMinValue(0)
                .setMaxValue(500);
        ColumnStatisticBuilder builderC = new ColumnStatisticBuilder()
                .setNdv(40)
                .setAvgSizeByte(4)
                .setNumNulls(0)
                .setMinValue(0)
                .setMaxValue(40);
        slotToColumnStat.put(a, builderA.build());
        slotToColumnStat.put(b, builderB.build());
        slotToColumnStat.put(c, builderC.build());
        Statistics stat = new Statistics(100, slotToColumnStat);
        FilterEstimation filterEstimation = new FilterEstimation();
        Statistics estimated = filterEstimation.estimate(and, stat);
        Assertions.assertEquals(25, estimated.getRowCount());
        ColumnStatistic statsA = estimated.findColumnStatistics(a);
        Assertions.assertEquals(25, statsA.ndv, 0.1);
        //Assertions.assertEquals(0.25, statsA.selectivity);
        Assertions.assertEquals(0, statsA.minValue);
        Assertions.assertEquals(100, statsA.maxValue);

        ColumnStatistic statsB = estimated.findColumnStatistics(b);
        Assertions.assertEquals(20, statsB.ndv, 0.1);
        Assertions.assertEquals(0, statsB.minValue);
        Assertions.assertEquals(500, statsB.maxValue);

        ColumnStatistic statsC = estimated.findColumnStatistics(c);
        Assertions.assertEquals(10, statsC.ndv);
        Assertions.assertEquals(10, statsC.minValue);
        Assertions.assertEquals(20, statsC.maxValue);
    }


    /**
     *  test filter estimation, c > 300, where 300 is out of c's range (0,200)
     *  after filter
     *     c.ndv=a.ndv=b.ndv=0
     */

    @Test
    public void testFilterOutofMinMax() {
        double origNdv = 1000;
        SlotReference a = new SlotReference("a", IntegerType.INSTANCE);
        SlotReference b = new SlotReference("b", IntegerType.INSTANCE);
        SlotReference c = new SlotReference("c", IntegerType.INSTANCE);
        IntegerLiteral i300 = new IntegerLiteral(300);
        GreaterThan ge = new GreaterThan(c, i300);
        Map<Expression, ColumnStatistic> slotToColumnStat = new HashMap<>();
        ColumnStatisticBuilder builderA = new ColumnStatisticBuilder(1000)
                .setNdv(origNdv)
                .setAvgSizeByte(4)
                .setNumNulls(0)
                .setMinValue(1000)
                .setMaxValue(10000);
        ColumnStatisticBuilder builderB = new ColumnStatisticBuilder(1000)
                .setNdv(origNdv)
                .setAvgSizeByte(4)
                .setNumNulls(0)
                .setMinValue(0)
                .setMaxValue(500);
        ColumnStatisticBuilder builderC = new ColumnStatisticBuilder(1000)
                .setNdv(origNdv)
                .setAvgSizeByte(4)
                .setNumNulls(0)
                .setMinValue(0)
                .setMaxValue(200);
        slotToColumnStat.put(a, builderA.build());
        slotToColumnStat.put(b, builderB.build());
        slotToColumnStat.put(c, builderC.build());
        Statistics stat = new Statistics(1000, slotToColumnStat);
        FilterEstimation filterEstimation = new FilterEstimation();
        Statistics estimated = filterEstimation.estimate(ge, stat);
        ColumnStatistic statsA = estimated.findColumnStatistics(a);
        Assertions.assertEquals(0, statsA.ndv);
        ColumnStatistic statsB = estimated.findColumnStatistics(b);
        Assertions.assertEquals(0, statsB.ndv);
        ColumnStatistic statsC = estimated.findColumnStatistics(c);
        Assertions.assertEquals(0, statsC.ndv);
        Assertions.assertEquals(300, statsC.minValue, 0.1);
        Assertions.assertTrue(Double.isInfinite(statsC.maxValue));
    }

    /**
     * table rows 100
     * before
     * A: ndv 100, (0, 100), selectivity=1.0, primary-key
     * B: ndv 20,  (0, 500), selectivity=1.0,
     * C: ndv 40,  (0, 40),  selectivity=1.0,
     *
     * filter: c in (10 ,20)
     *
     * after
     * A: ndv 5, (0, 100),  selectivity=2/40,  primary-key
     * B: ndv 5,  (0, 500),  selectivity=0.25,
     * C: ndv 2,  (10, 20),   selectivity=0.2,
     *
     * C.selectivity=0.2:
     * before filter, 40 distinct values distributed evenly in range (0, 40),
     * after filter, the range shrinks to (10,20), there are 10 distinct values in (10,20).
     * there are two value, e.g. 10 and 20, are in (10, 20).
     * the selectivity is 2 / 10.
     *
     * A.selectivity = 2/40:
     * the table after filter keeps 2/40 rows
     *
     * B.selectivity = 5/20
     * after filter, there are 5 rows => B.ndv at most is 5. from 20 to 5, B.selectivity at most 5/20
     */
    @Test
    public void testInPredicateEstimationForColumns() {
        SlotReference a = new SlotReference("a", IntegerType.INSTANCE);
        SlotReference b = new SlotReference("b", IntegerType.INSTANCE);
        SlotReference c = new SlotReference("c", IntegerType.INSTANCE);
        IntegerLiteral i10 = new IntegerLiteral(10);
        IntegerLiteral i20 = new IntegerLiteral(20);
        Map<Expression, ColumnStatistic> slotToColumnStat = new HashMap<>();

        ColumnStatisticBuilder builderA = new ColumnStatisticBuilder()
                .setNdv(100)
                .setAvgSizeByte(4)
                .setNumNulls(0)
                .setMinValue(0)
                .setMaxValue(100);
        ColumnStatisticBuilder builderB = new ColumnStatisticBuilder()
                .setNdv(20)
                .setAvgSizeByte(4)
                .setNumNulls(0)
                .setMinValue(0)
                .setMaxValue(500);
        ColumnStatisticBuilder builderC = new ColumnStatisticBuilder()
                .setNdv(40)
                .setAvgSizeByte(4)
                .setNumNulls(0)
                .setMinValue(0)
                .setMaxValue(40);
        slotToColumnStat.put(a, builderA.build());
        slotToColumnStat.put(b, builderB.build());
        slotToColumnStat.put(c, builderC.build());
        Statistics stat = new Statistics(100, slotToColumnStat);
        FilterEstimation filterEstimation = new FilterEstimation();

        InPredicate inPredicate = new InPredicate(c, Lists.newArrayList(i10, i20));
        Statistics estimated = filterEstimation.estimate(inPredicate, stat);
        ColumnStatistic statsA = estimated.findColumnStatistics(a);
        ColumnStatistic statsB = estimated.findColumnStatistics(b);
        ColumnStatistic statsC = estimated.findColumnStatistics(c);
        Assertions.assertEquals(5, statsA.ndv, 0.1);
        Assertions.assertEquals(0, statsA.minValue);
        Assertions.assertEquals(100, statsA.maxValue);
        Assertions.assertEquals(5, statsB.ndv, 0.1);
        Assertions.assertEquals(0, statsB.minValue);
        Assertions.assertEquals(500, statsB.maxValue);
        Assertions.assertEquals(2, statsC.ndv);
        Assertions.assertEquals(10, statsC.minValue);
        Assertions.assertEquals(20, statsC.maxValue);
    }

    /**
     * table rows 100
     * before
     * A: ndv 100, (0, 100), selectivity=1.0, primary-key
     * B: ndv 20,  (0, 500), selectivity=1.0,
     * C: ndv 40,  (0, 40),  selectivity=1.0,
     *
     * filter: c in (10, 15, 200)
     *
     * after
     * A: ndv 5, (0, 100),  selectivity=2/40,  primary-key
     * B: ndv 5,  (0, 500),  selectivity=0.25,
     * C: ndv 2,  (10, 15),  selectivity=0.4,
     *
     * c.selectivity=0.4:
     *      distinct c value count in range (10,15) is 5,
     *      only 2 values are selected, so selectivity is 2 / 5
     */
    @Test
    public void testInPredicateEstimationForColumnsOutofRange() {
        SlotReference a = new SlotReference("a", IntegerType.INSTANCE);
        SlotReference b = new SlotReference("b", IntegerType.INSTANCE);
        SlotReference c = new SlotReference("c", IntegerType.INSTANCE);
        IntegerLiteral i10 = new IntegerLiteral(10);
        IntegerLiteral i15 = new IntegerLiteral(15);
        IntegerLiteral i200 = new IntegerLiteral(200);
        Map<Expression, ColumnStatistic> slotToColumnStat = new HashMap<>();

        ColumnStatisticBuilder builderA = new ColumnStatisticBuilder(100)
                .setNdv(100)
                .setAvgSizeByte(4)
                .setNumNulls(0)
                .setMinValue(0)
                .setMaxValue(100);
        ColumnStatisticBuilder builderB = new ColumnStatisticBuilder(100)
                .setNdv(20)
                .setAvgSizeByte(4)
                .setNumNulls(0)
                .setMinValue(0)
                .setMaxValue(500);
        ColumnStatisticBuilder builderC = new ColumnStatisticBuilder(100)
                .setNdv(40)
                .setAvgSizeByte(4)
                .setNumNulls(0)
                .setMinValue(0)
                .setMaxValue(40);
        slotToColumnStat.put(a, builderA.build());
        slotToColumnStat.put(b, builderB.build());
        slotToColumnStat.put(c, builderC.build());
        Statistics stat = new Statistics(100, slotToColumnStat);
        FilterEstimation filterEstimation = new FilterEstimation();

        InPredicate inPredicate = new InPredicate(c, Lists.newArrayList(i10, i15, i200));
        Statistics estimated = filterEstimation.estimate(inPredicate, stat);
        ColumnStatistic statsA = estimated.findColumnStatistics(a);
        ColumnStatistic statsB = estimated.findColumnStatistics(b);
        ColumnStatistic statsC = estimated.findColumnStatistics(c);
        System.out.println(statsA);
        System.out.println(statsB);
        System.out.println(statsC);
        Assertions.assertEquals(5, statsA.ndv, 0.1);
        Assertions.assertEquals(0, statsA.minValue);
        Assertions.assertEquals(100, statsA.maxValue);
        Assertions.assertEquals(5, statsB.ndv, 0.1);
        Assertions.assertEquals(0, statsB.minValue);
        Assertions.assertEquals(500, statsB.maxValue);
        Assertions.assertEquals(2, statsC.ndv);
        Assertions.assertEquals(10, statsC.minValue);
        Assertions.assertEquals(15, statsC.maxValue);
    }

    /**
     * table rows 100
     * before
     * A: ndv 100, (0, 100), selectivity=1.0, primary-key
     * B: ndv 20,  (0, 500), selectivity=1.0,
     * C: ndv 40,  (0, 40),  selectivity=1.0,
     *
     * filter: c > 10
     *
     * after
     * rows = 30
     * A: ndv 75, (0, 100),  selectivity= 30/40,  primary-key
     * B: ndv 20,  (0, 500),  selectivity=1.0,
     * C: ndv 30,  (10, 40),  selectivity=1.0,
     */
    @Test
    public void testFilterEstimationForColumnsNotChanged() {
        SlotReference a = new SlotReference("a", IntegerType.INSTANCE);
        SlotReference b = new SlotReference("b", IntegerType.INSTANCE);
        SlotReference c = new SlotReference("c", IntegerType.INSTANCE);
        IntegerLiteral i10 = new IntegerLiteral(10);
        Map<Expression, ColumnStatistic> slotToColumnStat = new HashMap<>();

        ColumnStatisticBuilder builderA = new ColumnStatisticBuilder(100)
                .setNdv(100)
                .setAvgSizeByte(4)
                .setNumNulls(0)
                .setMinValue(0)
                .setMaxValue(100);
        ColumnStatisticBuilder builderB = new ColumnStatisticBuilder(100)
                .setNdv(20)
                .setAvgSizeByte(4)
                .setNumNulls(0)
                .setMinValue(0)
                .setMaxValue(500);
        ColumnStatisticBuilder builderC = new ColumnStatisticBuilder(100)
                .setNdv(40)
                .setAvgSizeByte(4)
                .setNumNulls(0)
                .setMinValue(0)
                .setMaxValue(40);
        slotToColumnStat.put(a, builderA.build());
        slotToColumnStat.put(b, builderB.build());
        slotToColumnStat.put(c, builderC.build());
        Statistics stat = new Statistics(100, slotToColumnStat);
        FilterEstimation filterEstimation = new FilterEstimation();

        GreaterThan greaterThan = new GreaterThan(c, i10);
        Statistics estimated = filterEstimation.estimate(greaterThan, stat);
        ColumnStatistic statsA = estimated.findColumnStatistics(a);
        ColumnStatistic statsB = estimated.findColumnStatistics(b);
        ColumnStatistic statsC = estimated.findColumnStatistics(c);
        Assertions.assertEquals(75, statsA.ndv);
        Assertions.assertEquals(0, statsA.minValue);
        Assertions.assertEquals(100, statsA.maxValue);
        Assertions.assertEquals(20, statsB.ndv, 0.1);
        Assertions.assertEquals(0, statsB.minValue);
        Assertions.assertEquals(500, statsB.maxValue);
        Assertions.assertEquals(30, statsC.ndv);
        Assertions.assertEquals(10, statsC.minValue);
        Assertions.assertEquals(40, statsC.maxValue);
    }

    @Test
    public void testBetweenCastFilter() {
        SlotReference a = new SlotReference("a", IntegerType.INSTANCE);
        ColumnStatisticBuilder builder = new ColumnStatisticBuilder(100)
                .setNdv(100)
                .setAvgSizeByte(4)
                .setNumNulls(0)
                .setMaxExpr(new IntLiteral(100))
                .setMaxValue(100)
                .setMinExpr(new IntLiteral(0))
                .setMinValue(0);
        DoubleLiteral begin = new DoubleLiteral(40.0);
        DoubleLiteral end = new DoubleLiteral(50.0);
        LessThan less = new LessThan(new Cast(a, DoubleType.INSTANCE), end);
        GreaterThan greater = new GreaterThan(new Cast(a, DoubleType.INSTANCE), begin);
        And and = new And(less, greater);
        Statistics stats = new Statistics(100, new HashMap<>());
        stats.addColumnStats(a, builder.build());
        FilterEstimation filterEstimation = new FilterEstimation();
        Statistics result = filterEstimation.estimate(and, stats);
        Assertions.assertEquals(10, result.getRowCount(), 0.01);
        ColumnStatistic colStats = result.findColumnStatistics(a);
        Assertions.assertTrue(colStats != null);
        Assertions.assertEquals(10, colStats.ndv, 0.1);
    }

    @Test
    public void testDateRangeSelectivity() {
        DateLiteral from = new DateLiteral("1990-01-01");
        DateLiteral to = new DateLiteral("2000-01-01");
        SlotReference a = new SlotReference("a", DateType.INSTANCE);
        ColumnStatisticBuilder builder = new ColumnStatisticBuilder(100)
                .setNdv(100)
                .setAvgSizeByte(4)
                .setNumNulls(0)
                .setMaxValue(to.getDouble())
                .setMinValue(from.getDouble());
        DateLiteral mid = new DateLiteral("1999-01-01");
        GreaterThan greaterThan = new GreaterThan(a, mid);
        Statistics stats = new Statistics(100, new HashMap<>());
        stats.addColumnStats(a, builder.build());
        FilterEstimation filterEstimation = new FilterEstimation();
        Statistics result = filterEstimation.estimate(greaterThan, stats);
        Assertions.assertEquals(result.getRowCount(), 10, 0.1);
    }

    @Test
    public void testIsNull() {
        SlotReference a = new SlotReference("a", IntegerType.INSTANCE);
        ColumnStatisticBuilder builder = new ColumnStatisticBuilder(100)
                .setNdv(100)
                .setAvgSizeByte(4)
                .setNumNulls(10)
                .setMaxValue(100)
                .setMinValue(0);
        IsNull isNull = new IsNull(a);
        Statistics stats = new Statistics(100, new HashMap<>());
        stats.addColumnStats(a, builder.build());
        FilterEstimation filterEstimation = new FilterEstimation();
        Statistics result = filterEstimation.estimate(isNull, stats);
        Assertions.assertEquals(result.getRowCount(), 10);
    }

    @Test
    public void testIsNotNull() {
        SlotReference a = new SlotReference("a", IntegerType.INSTANCE);
        ColumnStatisticBuilder builder = new ColumnStatisticBuilder(100)
                .setNdv(100)
                .setAvgSizeByte(4)
                .setNumNulls(10)
                .setMaxValue(100)
                .setMinValue(0);
        IsNull isNull = new IsNull(a);
        Not not = new Not(isNull);
        Statistics stats = new Statistics(100, new HashMap<>());
        stats.addColumnStats(a, builder.build());
        FilterEstimation filterEstimation = new FilterEstimation();
        Statistics result = filterEstimation.estimate(not, stats);
        Assertions.assertEquals(result.getRowCount(), 90);
    }

    /**
     * `ss_customer_sk is null and ss_sold_date_sk is not null`
     *
     * <p>The first predicate keeps the rows whose `ss_customer_sk` is null, the second one keeps the rows
     * whose `ss_sold_date_sk` is not null among them. The null count of `ss_sold_date_sk` must be scaled
     * down together with the row count, otherwise the two almost equal base-table null counts cancel each
     * other and the filter is estimated to output only a few rows.
     */
    @Test
    public void testIsNullAndIsNotNull() {
        double rowCount = 28_799_983_563D;
        SlotReference customer = new SlotReference("ss_customer_sk", IntegerType.INSTANCE);
        SlotReference soldDate = new SlotReference("ss_sold_date_sk", IntegerType.INSTANCE);
        ColumnStatistic customerStats = new ColumnStatisticBuilder(rowCount)
                .setNdv(66_253_740).setAvgSizeByte(4).setNumNulls(1_296_000_270D)
                .setMinValue(1).setMaxValue(65_000_000).build();
        ColumnStatistic soldDateStats = new ColumnStatisticBuilder(rowCount)
                .setNdv(1_829).setAvgSizeByte(4).setNumNulls(1_296_010_052D)
                .setMinValue(2_450_816).setMaxValue(2_452_642).build();
        Statistics inputStats = new StatisticsBuilder()
                .setRowCount(rowCount)
                .putColumnStatistics(customer, customerStats)
                .putColumnStatistics(soldDate, soldDateStats)
                .build();

        Expression predicate = new And(new IsNull(customer), new Not(new IsNull(soldDate)));
        Statistics outputStats = new FilterEstimation().estimate(predicate, inputStats);

        double rowsAfterIsNull = customerStats.numNulls;
        double expected = rowsAfterIsNull * (1 - soldDateStats.numNulls / rowCount);
        Assertions.assertEquals(expected, outputStats.getRowCount(), expected * 0.001);
    }

    /**
     * `a in (1, ..., 10) and b is null`
     *
     * <p>The in predicate keeps 10% of the rows, so the null count of `b` must be scaled by the same ratio
     * before the is-null predicate uses it. Otherwise `b is null` is estimated with the null count of the
     * base relation and is 10x too large.
     */
    @Test
    public void testInPredicateScalesNumNulls() {
        SlotReference a = new SlotReference("a", IntegerType.INSTANCE);
        SlotReference b = new SlotReference("b", IntegerType.INSTANCE);
        ColumnStatistic aStats = new ColumnStatisticBuilder(10_000)
                .setNdv(100).setAvgSizeByte(4).setNumNulls(0)
                .setMinValue(1).setMaxValue(100).build();
        ColumnStatistic bStats = new ColumnStatisticBuilder(10_000)
                .setNdv(100).setAvgSizeByte(4).setNumNulls(500)
                .setMinValue(1).setMaxValue(1_000).build();
        Statistics inputStats = new StatisticsBuilder()
                .setRowCount(10_000)
                .putColumnStatistics(a, aStats)
                .putColumnStatistics(b, bStats)
                .build();

        List<Expression> options = new ArrayList<>();
        for (int i = 1; i <= 10; i++) {
            options.add(new IntegerLiteral(i));
        }
        Statistics inStats = new FilterEstimation().estimate(new InPredicate(a, options), inputStats);
        Assertions.assertEquals(1_000, inStats.getRowCount(), 0.01);
        // only 10% of the 500 nulls are expected within the rows kept by the in predicate
        Assertions.assertEquals(50, inStats.findColumnStatistics(b).numNulls, 0.01);

        Statistics result = new FilterEstimation().estimate(new IsNull(b), inStats);
        Assertions.assertEquals(50, result.getRowCount(), 0.01);
    }

    /**
     * `not (a in (1, ..., 90)) and b is null`
     *
     * <p>The not predicate keeps 10% of the rows, so the null count of `b` must be scaled by the same
     * ratio before the is-null predicate uses it.
     */
    @Test
    public void testNotPredicateScalesNumNulls() {
        SlotReference a = new SlotReference("a", IntegerType.INSTANCE);
        SlotReference b = new SlotReference("b", IntegerType.INSTANCE);
        ColumnStatistic aStats = new ColumnStatisticBuilder(10_000)
                .setNdv(100).setAvgSizeByte(4).setNumNulls(0)
                .setMinValue(1).setMaxValue(100).build();
        ColumnStatistic bStats = new ColumnStatisticBuilder(10_000)
                .setNdv(100).setAvgSizeByte(4).setNumNulls(500)
                .setMinValue(1).setMaxValue(1_000).build();
        Statistics inputStats = new StatisticsBuilder()
                .setRowCount(10_000)
                .putColumnStatistics(a, aStats)
                .putColumnStatistics(b, bStats)
                .build();

        List<Expression> options = new ArrayList<>();
        for (int i = 1; i <= 90; i++) {
            options.add(new IntegerLiteral(i));
        }
        Statistics notStats = new FilterEstimation().estimate(
                new Not(new InPredicate(a, options)), inputStats);
        Assertions.assertEquals(1_000, notStats.getRowCount(), 0.01);
        Assertions.assertEquals(50, notStats.findColumnStatistics(b).numNulls, 0.01);

        Statistics result = new FilterEstimation().estimate(new IsNull(b), notStats);
        Assertions.assertEquals(50, result.getRowCount(), 0.01);
    }

    /**
     * `a like 'x%' and b is null`
     *
     * <p>The like predicate keeps 20% of the rows, so the null count of `b` must be scaled by the same
     * ratio before the is-null predicate uses it.
     */
    @Test
    public void testLikePredicateScalesNumNulls() {
        SlotReference a = new SlotReference("a", new VarcharType(10));
        SlotReference b = new SlotReference("b", IntegerType.INSTANCE);
        ColumnStatistic aStats = new ColumnStatisticBuilder(10_000)
                .setNdv(100).setAvgSizeByte(8).setNumNulls(0).build();
        ColumnStatistic bStats = new ColumnStatisticBuilder(10_000)
                .setNdv(100).setAvgSizeByte(4).setNumNulls(500)
                .setMinValue(1).setMaxValue(1_000).build();
        Statistics inputStats = new StatisticsBuilder()
                .setRowCount(10_000)
                .putColumnStatistics(a, aStats)
                .putColumnStatistics(b, bStats)
                .build();

        Statistics likeStats = new FilterEstimation().estimate(
                new Like(a, new StringLiteral("x%")), inputStats);
        Assertions.assertEquals(2_000, likeStats.getRowCount(), 0.01);
        Assertions.assertEquals(100, likeStats.findColumnStatistics(b).numNulls, 0.01);

        Statistics result = new FilterEstimation().estimate(new IsNull(b), likeStats);
        Assertions.assertEquals(100, result.getRowCount(), 0.01);
    }

    /**
     * `a = b and c is null`
     *
     * <p>The equality of two columns keeps only `1 / max(ndv)` of the rows, so the null count of `c` must
     * be scaled by the same ratio before the is-null predicate uses it.
     */
    @Test
    public void testColumnToColumnScalesNumNulls() {
        SlotReference a = new SlotReference("a", IntegerType.INSTANCE);
        SlotReference b = new SlotReference("b", IntegerType.INSTANCE);
        SlotReference c = new SlotReference("c", IntegerType.INSTANCE);
        ColumnStatistic aStats = new ColumnStatisticBuilder(10_000)
                .setNdv(100).setAvgSizeByte(4).setNumNulls(0)
                .setMinValue(1).setMaxValue(100).build();
        ColumnStatistic bStats = new ColumnStatisticBuilder(10_000)
                .setNdv(100).setAvgSizeByte(4).setNumNulls(0)
                .setMinValue(1).setMaxValue(100).build();
        ColumnStatistic cStats = new ColumnStatisticBuilder(10_000)
                .setNdv(10).setAvgSizeByte(4).setNumNulls(500)
                .setMinValue(1).setMaxValue(1_000).build();
        Statistics inputStats = new StatisticsBuilder()
                .setRowCount(10_000)
                .putColumnStatistics(a, aStats)
                .putColumnStatistics(b, bStats)
                .putColumnStatistics(c, cStats)
                .build();

        Statistics equalStats = new FilterEstimation().estimate(new EqualTo(a, b), inputStats);
        Assertions.assertEquals(100, equalStats.getRowCount(), 0.01);
        Assertions.assertEquals(5, equalStats.findColumnStatistics(c).numNulls, 0.01);

        Statistics result = new FilterEstimation().estimate(new IsNull(c), equalStats);
        Assertions.assertEquals(5, result.getRowCount(), 0.01);
    }

    /**
     * `((a in (1, 2) or b in (1, 2)) and e is not null) or c is null`
     *
     * <p>The left child of the outer OR is compound and reduces the row count while restoring the input
     * null count of `c`, which it does not touch. The outer `c is null` then estimates its overlap with
     * the base-table null count and the union is wrong. The null count inherited by the OR output has to
     * be scaled with the OR selectivity.
     */
    @Test
    public void testNestedOrScalesInheritedNumNulls() {
        double rowCount = 1_000_000;
        SlotReference a = new SlotReference("a", IntegerType.INSTANCE);
        SlotReference b = new SlotReference("b", IntegerType.INSTANCE);
        SlotReference c = new SlotReference("c", IntegerType.INSTANCE);
        SlotReference e = new SlotReference("e", IntegerType.INSTANCE);
        ColumnStatistic aStats = new ColumnStatisticBuilder(rowCount)
                .setNdv(100).setAvgSizeByte(4).setNumNulls(0)
                .setMinValue(1).setMaxValue(100).build();
        ColumnStatistic bStats = new ColumnStatisticBuilder(rowCount)
                .setNdv(100).setAvgSizeByte(4).setNumNulls(0)
                .setMinValue(1).setMaxValue(100).build();
        ColumnStatistic cStats = new ColumnStatisticBuilder(rowCount)
                .setNdv(100).setAvgSizeByte(4).setNumNulls(20_000)
                .setMinValue(1).setMaxValue(100).build();
        ColumnStatistic eStats = new ColumnStatisticBuilder(rowCount)
                .setNdv(100).setAvgSizeByte(4).setNumNulls(0)
                .setMinValue(1).setMaxValue(100).build();
        Statistics inputStats = new StatisticsBuilder()
                .setRowCount(rowCount)
                .putColumnStatistics(a, aStats)
                .putColumnStatistics(b, bStats)
                .putColumnStatistics(c, cStats)
                .putColumnStatistics(e, eStats)
                .build();

        List<Expression> options = Lists.newArrayList(new IntegerLiteral(1), new IntegerLiteral(2));
        Or innerOr = new Or(new InPredicate(a, options), new InPredicate(b, options));
        Statistics innerStats = new FilterEstimation().estimate(innerOr, inputStats);
        Assertions.assertEquals(39_600, innerStats.getRowCount(), 0.01);
        // 20,000 * 39,600 / 1,000,000: the null count of `c` follows the rows kept by the inner OR
        Assertions.assertEquals(792, innerStats.findColumnStatistics(c).numNulls, 0.01);

        Expression predicate = new Or(new And(innerOr, new Not(new IsNull(e))), new IsNull(c));
        Statistics result = new FilterEstimation().estimate(predicate, inputStats);
        // 39,600 + 20,000 - 792
        Assertions.assertEquals(58_808, result.getRowCount(), 0.01);
    }

    /**
     * a = 1
     */
    @Test
    public void testNumNullsEqualTo() {
        SlotReference a = new SlotReference("a", IntegerType.INSTANCE);
        ColumnStatisticBuilder builder = new ColumnStatisticBuilder(10)
                .setNdv(2)
                .setAvgSizeByte(4)
                .setNumNulls(8)
                .setMaxValue(2)
                .setMinValue(1);
        IntegerLiteral int1 = new IntegerLiteral(1);
        EqualTo equalTo = new EqualTo(a, int1);
        Statistics stats = new Statistics(10, new HashMap<>());
        stats.addColumnStats(a, builder.build());
        FilterEstimation filterEstimation = new FilterEstimation();
        Statistics result = filterEstimation.estimate(equalTo, stats);
        Assertions.assertEquals(result.getRowCount(), 1.0, 0.01);
    }

    /**
     * a > 1
     */
    @Test
    public void testNumNullsComparable() {
        SlotReference a = new SlotReference("a", IntegerType.INSTANCE);
        ColumnStatisticBuilder builder = new ColumnStatisticBuilder(10)
                .setNdv(2)
                .setAvgSizeByte(4)
                .setNumNulls(8)
                .setMaxValue(2)
                .setMinValue(1);
        IntegerLiteral int1 = new IntegerLiteral(1);
        GreaterThan greaterThan = new GreaterThan(a, int1);
        Statistics stats = new Statistics(10, new HashMap<>());
        stats.addColumnStats(a, builder.build());
        FilterEstimation filterEstimation = new FilterEstimation();
        Statistics result = filterEstimation.estimate(greaterThan, stats);
        Assertions.assertEquals(result.getRowCount(), 2.0, 0.01);
    }

    /**
     * a in (1, 2)
     */
    @Test
    public void testNumNullsIn() {
        SlotReference a = new SlotReference("a", IntegerType.INSTANCE);
        ColumnStatisticBuilder builder = new ColumnStatisticBuilder(10)
                .setNdv(2)
                .setAvgSizeByte(4)
                .setNumNulls(8)
                .setMaxValue(2)
                .setMinValue(1);
        IntegerLiteral int1 = new IntegerLiteral(1);
        IntegerLiteral int2 = new IntegerLiteral(2);
        InPredicate in = new InPredicate(a, Lists.newArrayList(int1, int2));
        Statistics stats = new Statistics(10, new HashMap<>());
        stats.addColumnStats(a, builder.build());
        FilterEstimation filterEstimation = new FilterEstimation();
        Statistics result = filterEstimation.estimate(in, stats);
        Assertions.assertEquals(result.getRowCount(), 2.0, 0.01);
    }

    /**
     * not a = 1
     */
    @Test
    public void testNumNullsNotEqualTo() {
        SlotReference a = new SlotReference("a", IntegerType.INSTANCE);
        ColumnStatisticBuilder builder = new ColumnStatisticBuilder(10)
                .setNdv(2)
                .setAvgSizeByte(4)
                .setNumNulls(8)
                .setMaxValue(2)
                .setMinValue(1);
        IntegerLiteral int1 = new IntegerLiteral(1);
        EqualTo equalTo = new EqualTo(a, int1);
        Not not = new Not(equalTo);
        Statistics stats = new Statistics(10, new HashMap<>());
        stats.addColumnStats(a, builder.build());
        FilterEstimation filterEstimation = new FilterEstimation();
        Statistics result = filterEstimation.estimate(not, stats);
        Assertions.assertEquals(result.getRowCount(), 1.0, 0.01);
    }

    /**
     * a not in (1, 2)
     */
    @Test
    public void testNumNullsNotIn() {
        SlotReference a = new SlotReference("a", IntegerType.INSTANCE);
        ColumnStatisticBuilder builder = new ColumnStatisticBuilder(10)
                .setNdv(2)
                .setAvgSizeByte(4)
                .setNumNulls(8)
                .setMaxValue(2)
                .setMinValue(1);
        IntegerLiteral int1 = new IntegerLiteral(1);
        IntegerLiteral int2 = new IntegerLiteral(2);
        InPredicate in = new InPredicate(a, Lists.newArrayList(int1, int2));
        Not not = new Not(in);
        Statistics stats = new Statistics(10, new HashMap<>());
        stats.addColumnStats(a, builder.build());
        FilterEstimation filterEstimation = new FilterEstimation();
        Statistics result = filterEstimation.estimate(not, stats);
        Assertions.assertEquals(result.getRowCount(), 1.0, 0.01);
    }

    /**
     * a >= 1 and a <= 2
     */
    @Test
    public void testNumNullsAnd() {
        SlotReference a = new SlotReference("a", IntegerType.INSTANCE);
        ColumnStatisticBuilder builder = new ColumnStatisticBuilder(10)
                .setNdv(2)
                .setAvgSizeByte(4)
                .setNumNulls(8)
                .setMaxValue(2)
                .setMinValue(1);
        IntegerLiteral int1 = new IntegerLiteral(1);
        IntegerLiteral int2 = new IntegerLiteral(2);
        GreaterThanEqual greaterThanEqual = new GreaterThanEqual(a, int1);
        LessThanEqual lessThanEqual = new LessThanEqual(a, int2);
        And and = new And(greaterThanEqual, lessThanEqual);
        Statistics stats = new Statistics(10, new HashMap<>());
        stats.addColumnStats(a, builder.build());
        FilterEstimation filterEstimation = new FilterEstimation();
        Statistics result = filterEstimation.estimate(and, stats);
        Assertions.assertEquals(result.getRowCount(), 2.0, 0.01);
    }

    /**
     * a = 1 and b is not null
     */
    @Test
    public void testNumNullsAndTwoCol() {
        SlotReference a = new SlotReference("a", IntegerType.INSTANCE);
        ColumnStatisticBuilder builderA = new ColumnStatisticBuilder(10)
                .setNdv(2)
                .setAvgSizeByte(4)
                .setNumNulls(0)
                .setMaxValue(2)
                .setMinValue(1);
        IntegerLiteral int1 = new IntegerLiteral(1);
        EqualTo equalTo = new EqualTo(a, int1);
        SlotReference b = new SlotReference("a", IntegerType.INSTANCE);
        ColumnStatisticBuilder builderB = new ColumnStatisticBuilder(10)
                .setNdv(2)
                .setAvgSizeByte(4)
                .setNumNulls(8)
                .setMaxValue(2)
                .setMinValue(1);
        Not isNotNull = new Not(new IsNull(b));
        And and = new And(equalTo, isNotNull);
        Statistics stats = new Statistics(10, new HashMap<>());
        stats.addColumnStats(a, builderA.build());
        stats.addColumnStats(b, builderB.build());
        FilterEstimation filterEstimation = new FilterEstimation();
        Statistics result = filterEstimation.estimate(and, stats);
        // result 1.0->2.0 bc happens because the calculation from normalization of
        // "Math.min(columnStatistic.numNulls * factor, rowCount - ndv);"
        Assertions.assertEquals(result.getRowCount(), 2.0, 0.01);
    }

    /**
     * dt BETWEEN "2020-05-25 00:00:00" and "2020-05-25 23:59:59"
     * and day BETWEEN "2020-05-24" and "2020-05-26"
     * and game="mus" and plat = "37wan";
     */
    @Test
    void testMultiAndWithNull() {
        SlotReference dt = new SlotReference("dt", DateTimeType.INSTANCE);
        ColumnStatisticBuilder dtBuilder = new ColumnStatisticBuilder(1000000)
                .setNdv(783813.0)
                .setNumNulls(50833.0)
                .setMaxValue(new DateTimeLiteral("2020-05-31 07:59:59").getDouble())
                .setMinValue(new DateTimeLiteral("2020-05-01 08:00:04").getDouble());
        DateLiteral dtMin = new DateTimeLiteral("2020-05-25 00:00:00");
        DateLiteral dtMax = new DateTimeLiteral("2020-05-25 23:59:59");
        GreaterThanEqual dtGreater = new GreaterThanEqual(dt, dtMin);
        LessThan dtLess = new LessThan(dt, dtMax);
        And dtAnd = new And(dtLess, dtGreater);

        SlotReference day = new SlotReference("day", DateType.INSTANCE);
        ColumnStatisticBuilder dayBuilder = new ColumnStatisticBuilder(1000000)
                .setNdv(31.0)
                .setNumNulls(49699.0)
                .setMaxValue(new DateLiteral("2020-05-31").getDouble())
                .setMinValue(new DateLiteral("2020-05-01").getDouble());
        DateLiteral dayMin = new DateLiteral("2020-05-24");
        DateLiteral dayMax = new DateLiteral("2020-05-26");
        GreaterThanEqual dayGreater = new GreaterThanEqual(day, dayMin);
        LessThan dayLess = new LessThan(day, dayMax);
        And dayAnd = new And(dayLess, dayGreater);

        SlotReference game = new SlotReference("game", new VarcharType(500));
        ColumnStatisticBuilder gameBuilder = new ColumnStatisticBuilder(1000000)
                .setNdv(1.0)
                .setNumNulls(49813.0)
                .setMaxExpr(new StringLiteral("mus").toLegacyLiteral())
                .setMaxValue(new VarcharLiteral("mus").getDouble())
                .setMinExpr(new StringLiteral("mus").toLegacyLiteral())
                .setMinValue(new VarcharLiteral("mus").getDouble());
        VarcharLiteral mus = new VarcharLiteral("mus");
        EqualTo gameEqualTo = new EqualTo(game, mus);

        SlotReference plat = new SlotReference("plat", new VarcharType(500));
        ColumnStatisticBuilder platBuilder = new ColumnStatisticBuilder(1000000)
                .setNdv(1.0)
                .setNumNulls(49691.0)
                .setMaxExpr(new StringLiteral("37wan").toLegacyLiteral())
                .setMaxValue(new VarcharLiteral("37wan").getDouble())
                .setMinExpr(new StringLiteral("37wan").toLegacyLiteral())
                .setMinValue(new VarcharLiteral("37wan").getDouble());
        VarcharLiteral wan = new VarcharLiteral("37wan");
        EqualTo wanEqualTo = new EqualTo(plat, wan);
        And equalAnd = new And(gameEqualTo, wanEqualTo);

        And partialAnd = new And(dtAnd, dayAnd);
        And allAnd = new And(partialAnd, equalAnd);

        Statistics stats = new Statistics(1000000, new HashMap<>());
        stats.addColumnStats(dt, dtBuilder.build());
        stats.addColumnStats(day, dayBuilder.build());
        stats.addColumnStats(game, gameBuilder.build());
        stats.addColumnStats(plat, platBuilder.build());

        FilterEstimation filterEstimation = new FilterEstimation();
        Statistics result = filterEstimation.estimate(allAnd, stats);
        Assertions.assertEquals(result.getRowCount(), 1809, 10);
    }

    /**
     * a >= 2 or a <= 1
     */
    @Test
    public void testNumNullsOr() {
        SlotReference a = new SlotReference("a", IntegerType.INSTANCE);
        ColumnStatisticBuilder builder = new ColumnStatisticBuilder(10)
                .setNdv(2)
                .setAvgSizeByte(4)
                .setNumNulls(8)
                .setMaxValue(2)
                .setMinValue(1);
        IntegerLiteral int1 = new IntegerLiteral(1);
        IntegerLiteral int2 = new IntegerLiteral(2);
        GreaterThanEqual greaterThanEqual = new GreaterThanEqual(a, int2);
        LessThanEqual lessThanEqual = new LessThanEqual(a, int1);
        Or or = new Or(greaterThanEqual, lessThanEqual);
        Statistics stats = new Statistics(10, new HashMap<>());
        stats.addColumnStats(a, builder.build());
        FilterEstimation filterEstimation = new FilterEstimation();
        Statistics result = filterEstimation.estimate(or, stats);
        Assertions.assertEquals(2.0, result.getRowCount(), 0.01);
    }

    /**
     * a >= 1 or a is null
     */
    @Test
    public void testNumNullsOrIsNull() {
        SlotReference a = new SlotReference("a", IntegerType.INSTANCE);
        ColumnStatisticBuilder builder = new ColumnStatisticBuilder(10)
                .setNdv(2)
                .setAvgSizeByte(4)
                .setNumNulls(8)
                .setMaxValue(2)
                .setMinValue(1);
        ColumnStatistic origin = builder.build();
        builder.setOriginal(origin);
        IntegerLiteral int1 = new IntegerLiteral(1);
        GreaterThanEqual greaterThanEqual = new GreaterThanEqual(a, int1);
        IsNull isNull = new IsNull(a);
        Or or = new Or(greaterThanEqual, isNull);
        Statistics stats = new Statistics(10, new HashMap<>());
        stats.addColumnStats(a, builder.build());
        FilterEstimation filterEstimation = new FilterEstimation();
        Statistics result = filterEstimation.estimate(or, stats);
        Assertions.assertEquals(10.0, result.getRowCount(), 0.01);
    }

    @Test
    public void testNullSafeEqual() {
        ColumnStatisticBuilder columnStatisticBuilder = new ColumnStatisticBuilder(10)
                .setNdv(2)
                .setAvgSizeByte(4)
                .setNumNulls(8)
                .setMaxValue(2)
                .setMinValue(1);
        ColumnStatistic aStats = columnStatisticBuilder.build();
        SlotReference a = new SlotReference("a", IntegerType.INSTANCE);

        ColumnStatisticBuilder columnStatisticBuilder2 = new ColumnStatisticBuilder(10)
                .setNdv(2)
                .setAvgSizeByte(4)
                .setNumNulls(7)
                .setMaxValue(2)
                .setMinValue(1);
        ColumnStatistic bStats = columnStatisticBuilder2.build();
        SlotReference b = new SlotReference("b", IntegerType.INSTANCE);

        StatisticsBuilder statsBuilder = new StatisticsBuilder();
        statsBuilder.setRowCount(100);
        statsBuilder.putColumnStatistics(a, aStats);
        statsBuilder.putColumnStatistics(b, bStats);

        NullSafeEqual nse = new NullSafeEqual(a, b);
        FilterEstimation estimator = new FilterEstimation();
        Statistics resultNse = estimator.estimate(nse, statsBuilder.build());

        EqualTo eq = new EqualTo(a, b);
        Statistics resultEq = estimator.estimate(eq, statsBuilder.build());
        Assertions.assertEquals(7, resultNse.getRowCount() - resultEq.getRowCount());
    }

    /**
     * `(a = b) or (a <=> b)`
     *
     * <p>`a = b` is a subset of `a <=> b`, so the OR has to be estimated like the null-safe equality:
     * 1000 rows with ndv 1000 give one row. The equality leaves key statistics whose ndv (1000) is larger
     * than its output row count (1); if they are not repaired before the overlap is estimated, the
     * overlap becomes 1/1000 row and the union is estimated as 1.999 rows.
     */
    @Test
    public void testOrEqualAndNullSafeEqualOverlap() {
        SlotReference a = new SlotReference("a", IntegerType.INSTANCE);
        SlotReference b = new SlotReference("b", IntegerType.INSTANCE);
        ColumnStatistic aStats = new ColumnStatisticBuilder(1000).setNdv(1000).setAvgSizeByte(4)
                .setNumNulls(0).setDataSize(0).setMinValue(1).setMaxValue(1000).build();
        ColumnStatistic bStats = new ColumnStatisticBuilder(1000).setNdv(1000).setAvgSizeByte(4)
                .setNumNulls(0).setDataSize(0).setMinValue(1).setMaxValue(1000).build();
        StatisticsBuilder statsBuilder = new StatisticsBuilder();
        statsBuilder.setRowCount(1000);
        statsBuilder.putColumnStatistics(a, aStats);
        statsBuilder.putColumnStatistics(b, bStats);

        Or or = new Or(new EqualTo(a, b), new NullSafeEqual(a, b));
        Statistics result = new FilterEstimation().estimate(or, statsBuilder.build());
        Assertions.assertEquals(1.0, result.getRowCount(), 0.01);
    }

    /**
     * `(a < b) or (a = 5)`
     *
     * <p>The column-to-column comparison leaves the ndv of `a` (1000) larger than the 500 rows it
     * estimates. The following `a = 5` has to be estimated with the valid ndv (500), otherwise the
     * overlap is 0.5 row instead of one row and the union is estimated as 500.5 rows.
     */
    @Test
    public void testOrColumnComparisonUsesValidKeyStatistics() {
        SlotReference a = new SlotReference("a", IntegerType.INSTANCE);
        SlotReference b = new SlotReference("b", IntegerType.INSTANCE);
        ColumnStatistic aStats = new ColumnStatisticBuilder(1000).setNdv(1000).setAvgSizeByte(4)
                .setNumNulls(0).setDataSize(0).setMinValue(1).setMaxValue(1000).build();
        ColumnStatistic bStats = new ColumnStatisticBuilder(1000).setNdv(1000).setAvgSizeByte(4)
                .setNumNulls(0).setDataSize(0).setMinValue(1).setMaxValue(1000).build();
        StatisticsBuilder statsBuilder = new StatisticsBuilder();
        statsBuilder.setRowCount(1000);
        statsBuilder.putColumnStatistics(a, aStats);
        statsBuilder.putColumnStatistics(b, bStats);

        Or or = new Or(new LessThan(a, b), new EqualTo(a, new IntegerLiteral(5)));
        Statistics result = new FilterEstimation().estimate(or, statsBuilder.build());
        Assertions.assertEquals(500.0, result.getRowCount(), 0.01);
    }

    /**
     * for string literal, min-max range is only used for coverage, not for percentage
     */
    @Test
    public void testStringRangeColToLiteral() {
        SlotReference a = new SlotReference("a", new VarcharType(25));
        ColumnStatisticBuilder columnStatisticBuilder = new ColumnStatisticBuilder(100)
                .setNdv(100)
                .setAvgSizeByte(25)
                .setNumNulls(0)
                .setMaxExpr(new StringLiteral("200").toLegacyLiteral())
                .setMaxValue(new VarcharLiteral("200").getDouble())
                .setMinExpr(new StringLiteral("100").toLegacyLiteral())
                .setMinValue(new VarcharLiteral("100").getDouble());
        StatisticsBuilder statsBuilder = new StatisticsBuilder();
        statsBuilder.setRowCount(100);
        statsBuilder.putColumnStatistics(a, columnStatisticBuilder.build());
        Statistics baseStats = statsBuilder.build();
        VarcharLiteral i500 = new VarcharLiteral("500");
        Statistics filter500 = new FilterEstimation().estimate(new LessThan(a, i500), baseStats);
        Assertions.assertEquals(100, filter500.getRowCount());

        VarcharLiteral i10 = new VarcharLiteral("10");
        Statistics filter10 = new FilterEstimation().estimate(new LessThan(i10, a), baseStats);
        Assertions.assertEquals(100, filter10.getRowCount());

        VarcharLiteral i199 = new VarcharLiteral("199");
        Statistics filter199 = new FilterEstimation().estimate(new GreaterThan(a, i199), baseStats);
        Assertions.assertEquals(50, filter199.getRowCount(), 0.01);
    }

    @Test
    public void testStringRangeColToLiteralWithHotValue() {
        double rowCont = 1000;
        Pair<Expression, ArrayList<SlotReference>> pair = StatsTestUtil.instance.createExpr("ia >= '2025-09-01'");
        Expression expr = pair.first;
        ArrayList<SlotReference> slots = pair.second;
        ColumnStatistic iaStats = StatsTestUtil.instance.createColumnStatistic("ia", 10, rowCont,
                "2023-09-01", "2023-09-08", 0, new String[]{"2023-09-08"});
        StatisticsBuilder statsBuilder = new StatisticsBuilder();
        statsBuilder.putColumnStatistics(slots.get(0), iaStats).setRowCount(rowCont);
        Statistics stats = new FilterEstimation().estimate(expr, statsBuilder.build());
        Assertions.assertEquals(0, stats.getRowCount(), 0.1);
        Assertions.assertNull(stats.findColumnStatistics(slots.get(0)).getHotValues());
    }

    @Test
    public void testStringRangeColToDateLiteral() {
        SlotReference a = new SlotReference("a", new VarcharType(25));
        ColumnStatisticBuilder columnStatisticBuilder = new ColumnStatisticBuilder(100)
                .setNdv(100)
                .setAvgSizeByte(25)
                .setNumNulls(0)
                .setMaxExpr(new StringLiteral("2022-01-01").toLegacyLiteral())
                .setMaxValue(new VarcharLiteral("2022-01-01").getDouble())
                .setMinExpr(new StringLiteral("2020-01-01").toLegacyLiteral())
                .setMinValue(new VarcharLiteral("2020-01-01").getDouble());
        StatisticsBuilder statsBuilder = new StatisticsBuilder();
        statsBuilder.setRowCount(100);
        statsBuilder.putColumnStatistics(a, columnStatisticBuilder.build());
        Statistics baseStats = statsBuilder.build();
        VarcharLiteral year2030 = new VarcharLiteral("2030-01-01");
        Statistics filter2030 = new FilterEstimation().estimate(new LessThan(a, year2030), baseStats);
        Assertions.assertEquals(100, filter2030.getRowCount());

        VarcharLiteral year2000 = new VarcharLiteral("2000-01-01");
        Statistics filter2k = new FilterEstimation().estimate(new LessThan(year2000, a), baseStats);
        Assertions.assertEquals(100, filter2k.getRowCount());

        VarcharLiteral year2021 = new VarcharLiteral("2021-12-01");
        Statistics filter2021 = new FilterEstimation().estimate(new GreaterThan(a, year2021), baseStats);
        Assertions.assertEquals(4.24, filter2021.getRowCount(), 0.01);
    }

    @Test
    public void testStringRangeColToTimeStampNsLiteral() {
        SlotReference timestamp = new SlotReference("timestamp", new VarcharType(30));
        ColumnStatistic timestampStats = new ColumnStatisticBuilder(100)
                .setNdv(100)
                .setAvgSizeByte(30)
                .setNumNulls(0)
                .setMaxExpr(new StringLiteral(
                        "2020-2-01 00:00:00.000000002").toLegacyLiteral())
                .setMaxValue(new VarcharLiteral(
                        "2020-2-01 00:00:00.000000002").getDouble())
                .setMinExpr(new StringLiteral(
                        "2020-1-01 00:00:00.000000001").toLegacyLiteral())
                .setMinValue(new VarcharLiteral(
                        "2020-1-01 00:00:00.000000001").getDouble())
                .build();
        Statistics baseStats = new StatisticsBuilder()
                .setRowCount(100)
                .putColumnStatistics(timestamp, timestampStats)
                .build();

        VarcharLiteral october = new VarcharLiteral("2020-10-01 00:00:00.000000003");
        Statistics result = new FilterEstimation().estimate(
                new LessThan(timestamp, october), baseStats);

        Assertions.assertEquals(100, result.getRowCount());
    }

    @Test
    public void testStringRangeColToCol() {
        SlotReference a = new SlotReference("a", new VarcharType(25));
        ColumnStatisticBuilder columnStatisticBuilderA = new ColumnStatisticBuilder(100)
                .setNdv(100)
                .setAvgSizeByte(25)
                .setNumNulls(0)
                .setMaxExpr(new StringLiteral("2022-01-01").toLegacyLiteral())
                .setMaxValue(new VarcharLiteral("2022-01-01").getDouble())
                .setMinExpr(new StringLiteral("2020-01-01").toLegacyLiteral())
                .setMinValue(new VarcharLiteral("2020-01-01").getDouble());

        SlotReference b = new SlotReference("b", new VarcharType(25));
        ColumnStatisticBuilder columnStatisticBuilderB = new ColumnStatisticBuilder(100)
                .setNdv(100)
                .setAvgSizeByte(25)
                .setNumNulls(0)
                .setMaxExpr(new StringLiteral("2012-01-01").toLegacyLiteral())
                .setMaxValue(new VarcharLiteral("2012-01-01").getDouble())
                .setMinExpr(new StringLiteral("2010-01-01").toLegacyLiteral())
                .setMinValue(new VarcharLiteral("2010-01-01").getDouble());

        SlotReference c = new SlotReference("c", new VarcharType(25));
        ColumnStatisticBuilder columnStatisticBuilderC = new ColumnStatisticBuilder(100)
                .setNdv(100)
                .setAvgSizeByte(25)
                .setNumNulls(0)
                .setMaxExpr(new StringLiteral("2021-01-01").toLegacyLiteral())
                .setMaxValue(new VarcharLiteral("2021-01-01").getDouble())
                .setMinExpr(new StringLiteral("2010-01-01").toLegacyLiteral())
                .setMinValue(new VarcharLiteral("2010-01-01").getDouble());

        StatisticsBuilder statsBuilder = new StatisticsBuilder();
        statsBuilder.setRowCount(100);
        statsBuilder.putColumnStatistics(a, columnStatisticBuilderA.build());
        statsBuilder.putColumnStatistics(b, columnStatisticBuilderB.build());
        statsBuilder.putColumnStatistics(c, columnStatisticBuilderC.build());
        Statistics baseStats = statsBuilder.build();

        // (2020-2022) > (2010,2012), sel=1
        // string type, use conservative way to do estimation: sel = DEFAULT (0.5)
        Statistics agrtb = new FilterEstimation().estimate(new GreaterThan(a, b), baseStats);
        Assertions.assertEquals(50, agrtb.getRowCount());
        // (2020-2022) < (2010,2012), sel=0
        // string type, use conservative way to do estimation: sel = DEFAULT (0.5)
        Statistics alessb = new FilterEstimation().estimate(new LessThan(a, b), baseStats);
        Assertions.assertEquals(50, alessb.getRowCount());

        // (2020-2022) > (2010-2021), sel = DEFAULT (0.5)
        Statistics agrtc = new FilterEstimation().estimate(new GreaterThan(a, c), baseStats);
        Assertions.assertEquals(50, agrtc.getRowCount());
    }

    @Test
    public void testStringRangeColToColDateType() {
        SlotReference a = new SlotReference("a", DateType.INSTANCE);
        ColumnStatisticBuilder columnStatisticBuilderA = new ColumnStatisticBuilder(100)
                .setNdv(100)
                .setAvgSizeByte(25)
                .setNumNulls(0)
                .setMaxExpr(new StringLiteral("2022-01-01").toLegacyLiteral())
                .setMaxValue(new DateLiteral("2022-01-01").getDouble())
                .setMinExpr(new StringLiteral("2020-01-01").toLegacyLiteral())
                .setMinValue(new DateLiteral("2020-01-01").getDouble());

        SlotReference b = new SlotReference("b", DateType.INSTANCE);
        ColumnStatisticBuilder columnStatisticBuilderB = new ColumnStatisticBuilder(100)
                .setNdv(100)
                .setAvgSizeByte(25)
                .setNumNulls(0)
                .setMaxExpr(new StringLiteral("2012-01-01").toLegacyLiteral())
                .setMaxValue(new DateLiteral("2012-01-01").getDouble())
                .setMinExpr(new StringLiteral("2010-01-01").toLegacyLiteral())
                .setMinValue(new DateLiteral("2010-01-01").getDouble());

        SlotReference c = new SlotReference("c", DateType.INSTANCE);
        ColumnStatisticBuilder columnStatisticBuilderC = new ColumnStatisticBuilder(100)
                .setNdv(100)
                .setAvgSizeByte(25)
                .setNumNulls(0)
                .setMaxExpr(new StringLiteral("2021-01-01").toLegacyLiteral())
                .setMaxValue(new DateLiteral("2021-01-01").getDouble())
                .setMinExpr(new StringLiteral("2010-01-01").toLegacyLiteral())
                .setMinValue(new DateLiteral("2010-01-01").getDouble());

        StatisticsBuilder statsBuilder = new StatisticsBuilder();
        statsBuilder.setRowCount(100);
        statsBuilder.putColumnStatistics(a, columnStatisticBuilderA.build());
        statsBuilder.putColumnStatistics(b, columnStatisticBuilderB.build());
        statsBuilder.putColumnStatistics(c, columnStatisticBuilderC.build());
        Statistics baseStats = statsBuilder.build();

        // (2020-2022) > (2010,2012), sel=1
        Statistics agrtb = new FilterEstimation().estimate(new GreaterThan(a, b), baseStats);
        Assertions.assertEquals(100, agrtb.getRowCount());
        // (2020-2022) < (2010,2012), sel=0
        Statistics alessb = new FilterEstimation().estimate(new LessThan(a, b), baseStats);
        Assertions.assertEquals(0, alessb.getRowCount());

        // (2020-2022) > (2010-2021), sel = 97.72
        Statistics agrtc = new FilterEstimation().estimate(new GreaterThan(a, c), baseStats);
        Assertions.assertTrue(Precision.equals(97.72, agrtc.getRowCount(), 0.01));
    }

    @Test
    public void testLargeRange() {
        SlotReference a = new SlotReference("a", IntegerType.INSTANCE);
        long tenB = 1000000000;
        long row = 1600000000;
        ColumnStatistic colStats = new ColumnStatisticBuilder(row)
                .setAvgSizeByte(10)
                .setNdv(10000)
                .setMinExpr(new IntLiteral(0))
                .setMinValue(0)
                .setMaxExpr(new IntLiteral(tenB))
                .setMaxValue(tenB)
                .build();
        Statistics stats = new StatisticsBuilder()
                .setRowCount(row)
                .putColumnStatistics(a, colStats)
                .build();
        Expression less = new LessThan(a, new IntegerLiteral(50000));
        FilterEstimation estimation = new FilterEstimation();
        Statistics out = estimation.estimate(less, stats);
        Assertions.assertEquals(out.getRowCount(), row * FilterEstimation.RANGE_SELECTIVITY_THRESHOLD);

        Expression greater = new GreaterThan(a, new BigIntLiteral(tenB - 5000L));
        out = estimation.estimate(greater, stats);
        Assertions.assertEquals(out.getRowCount(), row * FilterEstimation.RANGE_SELECTIVITY_THRESHOLD);
    }

    @Test
    void testAndWithInfinity() {
        Double row = 1000.0;
        SlotReference a = new SlotReference("a", new VarcharType(25));
        ColumnStatisticBuilder columnStatisticBuilderA = new ColumnStatisticBuilder(row)
                .setNdv(10)
                .setAvgSizeByte(4)
                .setNumNulls(0);

        SlotReference b = new SlotReference("b", IntegerType.INSTANCE);
        ColumnStatisticBuilder columnStatisticBuilderB = new ColumnStatisticBuilder(row)
                .setNdv(488)
                .setAvgSizeByte(25)
                .setNumNulls(0);
        StatisticsBuilder statsBuilder = new StatisticsBuilder();
        statsBuilder.setRowCount(row);
        statsBuilder.putColumnStatistics(a, columnStatisticBuilderA.build());
        statsBuilder.putColumnStatistics(b, columnStatisticBuilderB.build());
        Expression strGE = new GreaterThanEqual(a,
                new org.apache.doris.nereids.trees.expressions.literal.StringLiteral("2024-05-14"));
        Statistics strStats = new FilterEstimation().estimate(strGE, statsBuilder.build());
        Assertions.assertEquals(500, strStats.getRowCount());

        Expression intGE = new GreaterThan(b, new IntegerLiteral(0));
        Statistics intStats = new FilterEstimation().estimate(intGE, statsBuilder.build());
        Assertions.assertEquals(500, intStats.getRowCount());

        Expression predicate = new And(strGE, intGE);

        Statistics stats = new FilterEstimation().estimate(predicate, statsBuilder.build());
        Assertions.assertEquals(250, stats.getRowCount());
    }

    @Test
    void testEqualAndIsNull() {
        // avoid to normalize num-nulls twice
        Double row = 1000.0;
        SlotReference a = new SlotReference("a", IntegerType.INSTANCE);
        ColumnStatisticBuilder columnStatisticBuilderA = new ColumnStatisticBuilder(row)
                .setNdv(10)
                .setAvgSizeByte(4)
                .setNumNulls(0);

        SlotReference b = new SlotReference("b", IntegerType.INSTANCE);
        ColumnStatisticBuilder columnStatisticBuilderB = new ColumnStatisticBuilder(row)
                .setNdv(10)
                .setAvgSizeByte(4)
                .setNumNulls(90);

        StatisticsBuilder statsBuilder = new StatisticsBuilder();
        statsBuilder.setRowCount(row);
        statsBuilder.putColumnStatistics(a, columnStatisticBuilderA.build());
        statsBuilder.putColumnStatistics(b, columnStatisticBuilderB.build());

        Expression expr = new And(
                new EqualTo(a, new IntegerLiteral(1)),
                new IsNull(b)
        );

        Statistics result = new FilterEstimation().estimate(expr, statsBuilder.build());
        Assertions.assertEquals(9, result.getRowCount());
    }

    /**
     * estimate base on deltaRows, keep column statistics
     * if the column is not used in expression which leads to zero row count
     * for example:
     * B = 10 and A > '2020-01-03'
     * because analyze job runs on 2020-01-01, so the column stats of A.max is 2020-01-01, and hence
     * estimated output rows is zero.
     * But after 2020-01-01, some rows are inserted, called delta rows.
     * we will estimate output based on deltaRows, and assume all column stats are unknown.
     * after estimation, we will put col stats back except A, and run Statistics.enforceValid().
     */
    @Test
    void testDeltaRow() {
        double row = 1000.0;
        SlotReference a = new SlotReference("a", DateType.INSTANCE);
        ColumnStatisticBuilder columnStatisticBuilderA = new ColumnStatisticBuilder(row)
                .setNdv(10)
                .setAvgSizeByte(4)
                .setNumNulls(0)
                .setMaxExpr(new org.apache.doris.analysis.DateLiteral(2020, 1, 1))
                .setMaxValue(new DateLiteral(2020, 1, 1).getDouble());
        SlotReference b = new SlotReference("b", IntegerType.INSTANCE);
        ColumnStatisticBuilder columnStatisticBuilderB = new ColumnStatisticBuilder(row)
                .setNdv(10)
                .setAvgSizeByte(4)
                .setNumNulls(0);
        Expression expr = new And(
                new EqualTo(b, new IntegerLiteral(1)),
                new GreaterThan(a, new DateLiteral(2020, 1, 2)));
        StatisticsBuilder statsBuilder = new StatisticsBuilder();
        statsBuilder.setRowCount(row)
                .setDeltaRowCount(100)
                .putColumnStatistics(a, columnStatisticBuilderA.build())
                .putColumnStatistics(b, columnStatisticBuilderB.build());
        Statistics stats = new FilterEstimation().estimate(expr, statsBuilder.build());
        Assertions.assertTrue(stats.findColumnStatistics(a).isUnKnown());
        Assertions.assertFalse(stats.findColumnStatistics(b).isUnKnown());
    }

    @Test
    public void testSkewFilterEqual() {
        double rowCont = 1000;
        Pair<Expression, ArrayList<SlotReference>> pair = StatsTestUtil.instance.createExpr("ia = 10");
        Expression expr = pair.first;
        ArrayList<SlotReference> slots = pair.second;
        ColumnStatistic iaStats = StatsTestUtil.instance.createColumnStatistic("ia", 100, rowCont, "0", "1000", 0, new String[]{"10"});
        StatisticsBuilder statsBuilder = new StatisticsBuilder();
        statsBuilder.putColumnStatistics(slots.get(0), iaStats).setRowCount(rowCont);
        Statistics stats = new FilterEstimation().estimate(expr, statsBuilder.build());
        Assertions.assertEquals(StatsTestUtil.HOT_VALUE_PERCENTAGE * rowCont, stats.getRowCount(), 0.1);
    }

    @Test
    public void testSkewFilterGreater() {
        double rowCount = 1000;
            {
                Pair<Expression, ArrayList<SlotReference>> pair = StatsTestUtil.instance.createExpr("ia > 80");
                Expression expr = pair.first;
                ArrayList<SlotReference> slots = pair.second;
                ColumnStatistic iaStats = StatsTestUtil.instance.createColumnStatistic("ia", 100, rowCount, "0", "100", 0, new String[] {"1", "90"});
                StatisticsBuilder statsBuilder = new StatisticsBuilder();
                statsBuilder.putColumnStatistics(slots.get(0), iaStats).setRowCount(rowCount);
                Statistics stats = new FilterEstimation().estimate(expr, statsBuilder.build());
                Assertions.assertEquals((0.4 * 0.2 + StatsTestUtil.HOT_VALUE_PERCENTAGE) * rowCount,
                        stats.getRowCount(), 0.1);
                Assertions.assertEquals((100 - 2) * 0.2 + 1, // (leftStats.ndv - hotValueCount) * selectivity + matchedHotValues.size();
                        stats.findColumnStatistics(slots.get(0)).ndv, 0.1);
            }
            {
                Pair<Expression, ArrayList<SlotReference>> pair = StatsTestUtil.instance.createExpr("ia > 10");
                Expression expr = pair.first;
                ArrayList<SlotReference> slots = pair.second;
                ColumnStatistic iaStats = StatsTestUtil.instance.createColumnStatistic("ia", 100, rowCount, "0", "10", 0, new String[]{"1", "10"});
                StatisticsBuilder statsBuilder = new StatisticsBuilder();
                statsBuilder.putColumnStatistics(slots.get(0), iaStats).setRowCount(rowCount);
                Statistics stats = new FilterEstimation().estimate(expr, statsBuilder.build());
                Assertions.assertEquals(0, stats.getRowCount(), 0.1);
            }
            {
                Pair<Expression, ArrayList<SlotReference>> pair = StatsTestUtil.instance.createExpr("ia >= 10");
                Expression expr = pair.first;
                ArrayList<SlotReference> slots = pair.second;
                ColumnStatistic iaStats = StatsTestUtil.instance.createColumnStatistic("ia", 100, rowCount, "0", "10", 0, new String[]{"1", "10"});
                StatisticsBuilder statsBuilder = new StatisticsBuilder();
                statsBuilder.putColumnStatistics(slots.get(0), iaStats).setRowCount(rowCount);
                Statistics stats = new FilterEstimation().estimate(expr, statsBuilder.build());
                Assertions.assertEquals((0.4 * 0.01 + StatsTestUtil.HOT_VALUE_PERCENTAGE) * rowCount,
                        stats.getRowCount(), 0.1);
            }
    }

    @Test
    public void testSkewFilterLess() {
        double rowCount = 1000;
            {
                Pair<Expression, ArrayList<SlotReference>> pair = StatsTestUtil.instance.createExpr("ia < 80");
                Expression expr = pair.first;
                ArrayList<SlotReference> slots = pair.second;
                ColumnStatistic iaStats = StatsTestUtil.instance.createColumnStatistic("ia", 100, rowCount, "0", "100", 0, new String[] {"0", "100"});
                StatisticsBuilder statsBuilder = new StatisticsBuilder();
                statsBuilder.putColumnStatistics(slots.get(0), iaStats).setRowCount(rowCount);
                Statistics stats = new FilterEstimation().estimate(expr, statsBuilder.build());
                Assertions.assertEquals((0.4 * 0.8 + StatsTestUtil.HOT_VALUE_PERCENTAGE) * rowCount,
                        stats.getRowCount(), 0.1);
            }

            {
                Pair<Expression, ArrayList<SlotReference>> pair = StatsTestUtil.instance.createExpr("ia < 0");
                Expression expr = pair.first;
                ArrayList<SlotReference> slots = pair.second;
                ColumnStatistic iaStats = StatsTestUtil.instance.createColumnStatistic("ia", 100, rowCount, "0", "100", 0, new String[]{"0", "100"});
                StatisticsBuilder statsBuilder = new StatisticsBuilder();
                statsBuilder.putColumnStatistics(slots.get(0), iaStats).setRowCount(rowCount);
                Statistics stats = new FilterEstimation().estimate(expr, statsBuilder.build());
                Assertions.assertEquals(0, stats.getRowCount(), 0.1);
            }
            {
                Pair<Expression, ArrayList<SlotReference>> pair = StatsTestUtil.instance.createExpr("ia <= 0");
                Expression expr = pair.first;
                ArrayList<SlotReference> slots = pair.second;
                ColumnStatistic iaStats = StatsTestUtil.instance.createColumnStatistic("ia", 100, rowCount, "0", "100", 0, new String[]{"0", "100"});
                StatisticsBuilder statsBuilder = new StatisticsBuilder();
                statsBuilder.putColumnStatistics(slots.get(0), iaStats).setRowCount(rowCount);
                Statistics stats = new FilterEstimation().estimate(expr, statsBuilder.build());
                Assertions.assertEquals((0.4 * 0.01 + StatsTestUtil.HOT_VALUE_PERCENTAGE) * rowCount, stats.getRowCount(), 0.1);
            }
    }

    @Test
    public void testSkewedEqualityAndInUseRemainingDistribution() {
        SlotReference slot = new SlotReference("value", IntegerType.INSTANCE);
        IntegerLiteral hot = new IntegerLiteral(0);
        IntegerLiteral cold = new IntegerLiteral(2);
        IntegerLiteral anotherCold = new IntegerLiteral(3);
        // The zero-frequency entry can come from statistics written with two-decimal precision.
        ColumnStatistic column = new ColumnStatisticBuilder(1_600).setNdv(5).setNumNulls(320)
                .setMinValue(0).setMaxValue(4).setHotValues(Map.of(hot, 0.875f, cold, 0.0f)).build();
        Statistics input = new StatisticsBuilder().setRowCount(1_600).putColumnStatistics(slot, column).build();
        FilterEstimation estimator = new FilterEstimation();

        Assertions.assertEquals(40, estimator.estimate(new EqualTo(slot, cold), input).getRowCount(), 0.001);
        Assertions.assertEquals(80,
                estimator.estimate(new InPredicate(slot, List.of(cold, anotherCold)), input).getRowCount(), 0.001);
        Assertions.assertEquals(1_160,
                estimator.estimate(new InPredicate(slot, List.of(hot, cold)), input).getRowCount(), 0.001);
        Assertions.assertEquals(1_120, estimator.estimate(new EqualTo(slot, hot), input).getRowCount(), 0.001);
    }

    @Test
    public void testSkewEstimationDiscardsInputHotValuesForTransformedExpressions() {
        SlotReference slot = new SlotReference("value", DoubleType.INSTANCE);
        DoubleLiteral low = new DoubleLiteral(0.1);
        DoubleLiteral high = new DoubleLiteral(1.1);
        ColumnStatistic column = new ColumnStatisticBuilder(1_000).setNdv(2)
                .setMinValue(0.1).setMinExpr(low.toLegacyLiteral())
                .setMaxValue(1.1).setMaxExpr(high.toLegacyLiteral())
                .setHotValues(Map.of(low, 0.5f, high, 0.5f)).build();
        Statistics input = new StatisticsBuilder().setRowCount(1_000).putColumnStatistics(slot, column).build();
        Cast cast = new Cast(slot, IntegerType.INSTANCE);
        FilterEstimation estimator = new FilterEstimation();
        IntegerLiteral one = new IntegerLiteral(1);

        Assertions.assertEquals(500, estimator.estimate(new EqualTo(cast, one), input).getRowCount(), 0.001);
        Assertions.assertEquals(500, estimator.estimate(
                new InPredicate(cast, List.of(one, new IntegerLiteral(2))), input).getRowCount(), 0.001);
        Assertions.assertNull(ExpressionEstimation.estimate(new Alias(cast, "cast_value"), input).getHotValues());
        Assertions.assertNull(ExpressionEstimation.estimate(new Sqrt(slot), input).getHotValues());
        Assertions.assertEquals(column.getHotValues(),
                ExpressionEstimation.estimate(new Alias(slot, "value_alias"), input).getHotValues());
    }

    @Test
    public void testColdPredicatesAfterNdvIsCapped() {
        SlotReference a = new SlotReference("a", IntegerType.INSTANCE);
        SlotReference b = new SlotReference("b", IntegerType.INSTANCE);
        Map<Literal, Float> hotValues = new HashMap<>();
        for (int value = 0; value < 10; value++) {
            hotValues.put(new IntegerLiteral(value), 0.09f);
        }
        ColumnStatistic aStats = new ColumnStatisticBuilder(10_000).setNdv(1_000)
                .setMinValue(0).setMaxValue(999).build();
        ColumnStatistic bStats = new ColumnStatisticBuilder(10_000).setNdv(20)
                .setMinValue(0).setMaxValue(19).setHotValues(hotValues).build();
        Statistics input = new StatisticsBuilder().setRowCount(10_000)
                .putColumnStatistics(a, aStats).putColumnStatistics(b, bStats).build();
        FilterEstimation estimator = new FilterEstimation();
        Expression first = new EqualTo(a, new IntegerLiteral(1));
        IntegerLiteral cold = new IntegerLiteral(19);

        Assertions.assertEquals(1, estimator.estimate(new And(first, new EqualTo(b, cold)), input)
                .getRowCount(), 0.001);
        Assertions.assertEquals(2, estimator.estimate(
                new And(first, new InPredicate(b, List.of(new IntegerLiteral(18), cold))), input)
                .getRowCount(), 0.001);
    }

    @Test
    public void testColdPredicatesWithExhaustedRoundedFrequency() {
        SlotReference slot = new SlotReference("value", IntegerType.INSTANCE);
        IntegerLiteral hot = new IntegerLiteral(0);
        IntegerLiteral roundedToZero = new IntegerLiteral(1);
        IntegerLiteral omitted = new IntegerLiteral(19);
        ColumnStatistic column = new ColumnStatisticBuilder(120_000).setNdv(21).setNumNulls(20_000)
                .setMinValue(0).setMaxValue(20).setHotValues(Map.of(hot, 1.0f, roundedToZero, 0.0f)).build();
        Statistics input = new StatisticsBuilder().setRowCount(120_000).putColumnStatistics(slot, column).build();
        FilterEstimation estimator = new FilterEstimation();

        Assertions.assertEquals(1, estimator.estimate(new EqualTo(slot, omitted), input).getRowCount(), 0.001);
        Assertions.assertEquals(1, estimator.estimate(new EqualTo(slot, roundedToZero), input).getRowCount(), 0.001);
        Assertions.assertEquals(2, estimator.estimate(
                new InPredicate(slot, List.of(roundedToZero, omitted)), input).getRowCount(), 0.001);
        Assertions.assertEquals(100_000, estimator.estimate(
                new InPredicate(slot, List.of(hot, omitted)), input).getRowCount(), 0.001);
    }

    @Test
    public void testSkewedEqualityWithAllValuesRecorded() {
        SlotReference slot = new SlotReference("value", IntegerType.INSTANCE);
        ColumnStatistic column = new ColumnStatisticBuilder(1_600).setNdv(2).setMinValue(0).setMaxValue(2)
                .setHotValues(Map.of(new IntegerLiteral(0), 0.75f, new IntegerLiteral(2), 0.25f)).build();
        Statistics input = new StatisticsBuilder().setRowCount(1_600).putColumnStatistics(slot, column).build();
        Statistics output = new FilterEstimation().estimate(new EqualTo(slot, new IntegerLiteral(1)), input);
        Assertions.assertEquals(0, output.getRowCount());
    }

    @Test
    public void testTimestampTzHotValueScale() throws Exception {
        TimeStampTzType type = TimeStampTzType.of(1);
        assertHotValueEstimates("2020-01-01 00:00:00.1 :0.75 ;2020-01-01 00:00:02.1 :0.25",
                new TimestampTzLiteral(type, "2020-01-01 00:00:00.1"),
                new TimestampTzLiteral(type, "2020-01-01 00:00:02.1"));
    }

    @Test
    public void testPositiveResidualBelowFloatUlp() {
        SlotReference v = new SlotReference("v", IntegerType.INSTANCE);
        long rows = 1L << 40;
        ColumnStatistic column = new ColumnStatisticBuilder(rows).setNdv(2).setMinValue(0).setMaxValue(1)
                .setHotValues(Map.of(new IntegerLiteral(0), Math.nextDown(1.0f))).build();
        Statistics input = new Statistics(rows, Map.of(v, column));
        Assertions.assertEquals(65_536, new FilterEstimation().estimate(
                new EqualTo(v, new IntegerLiteral(1)), input).getRowCount());
    }

    @Test
    public void testSignedZeroPredicates() {
        SlotReference v = new SlotReference("v", DoubleType.INSTANCE);
        DoubleLiteral zero = new DoubleLiteral(0.0);
        DoubleLiteral minusZero = new DoubleLiteral(-0.0);
        DoubleLiteral one = new DoubleLiteral(1);
        ColumnStatistic column = new ColumnStatisticBuilder(100).setNdv(2).setMinValue(0).setMaxValue(1)
                .setHotValues(Map.of(zero, 0.75f, one, 0.25f)).build();
        Statistics input = new Statistics(100, Map.of(v, column));
        FilterEstimation estimator = new FilterEstimation();
        for (Expression predicate : List.of(new EqualTo(v, minusZero), new InPredicate(v, List.of(minusZero)))) {
            Assertions.assertEquals(75, estimator.estimate(predicate, input).getRowCount());
            Statistics complement = estimator.estimate(new Not(predicate), input);
            Assertions.assertEquals(25, complement.getRowCount());
            Assertions.assertEquals(Map.of(one, 1.0f), complement.findColumnStatistics(v).getHotValues());
        }
    }

    @Test
    public void testInWithUnreliableBounds() throws Exception {
        FilterEstimation estimator = new FilterEstimation();
        SlotReference b = new SlotReference("b", BooleanType.INSTANCE);
        ColumnStatistic booleans = new ColumnStatisticBuilder(100).setNdv(2).setMinValue(0).setMaxValue(0)
                .setHotValues(Map.of(BooleanLiteral.TRUE, 0.99f, BooleanLiteral.FALSE, 0.01f)).build();
        Assertions.assertEquals(100, estimator.estimate(new InPredicate(b, List.of(BooleanLiteral.TRUE,
                BooleanLiteral.FALSE)), new Statistics(100, Map.of(b, booleans))).getRowCount(), 0.001);
        Assertions.assertEquals(99, estimator.estimate(new EqualTo(b, BooleanLiteral.TRUE),
                new Statistics(100, Map.of(b, booleans))).getRowCount(), 0.001);
        Assertions.assertEquals(1, StatisticsUtil.convertToDouble(Type.BOOLEAN, "1"));
        TimeStampNsLiteral ns = new TimeStampNsLiteral("2020-01-01 00:00:00.125");
        Assertions.assertEquals(ns.getDouble(),
                StatisticsUtil.convertToDouble(ns.getDataType().toCatalogDataType(), ns.getStringValue()));

        Assertions.assertEquals(0.75, ns.getDataType().rangeLength(20200101000000.875, 20200101000000.125));

        SlotReference x = new SlotReference("x", DoubleType.INSTANCE);
        DoubleLiteral one = new DoubleLiteral(1);
        ColumnStatistic doubles = new ColumnStatisticBuilder(100).setNdv(2).setMinValue(1).setMaxValue(Double.NaN)
                .setHotValues(Map.of(one, 0.75f)).build();
        Assertions.assertEquals(100, estimator.estimate(new InPredicate(x, List.of(one, new DoubleLiteral(2))),
                new Statistics(100, Map.of(x, doubles))).getRowCount());
    }

    @Test
    public void testInRetainsKnownSurvivorsWithoutLowerBound() {
        SlotReference v = new SlotReference("v", StringType.INSTANCE);
        StringLiteral a = new StringLiteral("NULL");
        StringLiteral b = new StringLiteral("ZZZ");
        ColumnStatistic column = new ColumnStatisticBuilder(100_000).setNdv(2)
                .setMinValue(Double.NEGATIVE_INFINITY).setMaxValue(b.getDouble())
                .setHotValues(Map.of(a, 0.99f, b, 0.01f)).build();
        FilterEstimation estimator = new FilterEstimation();
        Statistics filtered = estimator.estimate(new InPredicate(v, List.of(a, b)),
                new Statistics(100_000, Map.of(v, column)));
        Assertions.assertEquals(1_000, estimator.estimate(new EqualTo(v, b), filtered).getRowCount(), 0.01);
    }

    @Test
    public void testCappedNdvPreservesMatchedMass() {
        SlotReference v = new SlotReference("v", IntegerType.INSTANCE);
        IntegerLiteral zero = new IntegerLiteral(0);
        IntegerLiteral one = new IntegerLiteral(1);
        Map<Literal, Float> keys = new HashMap<>();
        keys.put(zero, 0.5f);
        keys.put(one, 0.25f);
        for (int i = 2; i < 256; i++) {
            keys.put(new IntegerLiteral(i), 0.0005f);
        }
        ColumnStatistic original = new ColumnStatisticBuilder(16_384).setNdv(1_304)
                .setMinValue(0).setMaxValue(1_303).setHotValues(keys).build();
        Statistics input = new Statistics(256, new HashMap<>(Map.of(v, original)));
        input.enforceValid();
        Statistics result = new FilterEstimation().estimate(new InPredicate(v, List.of(zero, one,
                new IntegerLiteral(256))), input);
        Assertions.assertEquals(193, result.getRowCount());
        Assertions.assertEquals(128, result.findColumnStatistics(v).getHotValues().get(zero)
                * result.getRowCount(), 0.001);
    }

    @Test
    public void testFractionalDateTimeRange() {
        DateTimeV2Type type = DateTimeV2Type.of(3);
        SlotReference v = new SlotReference("v", type);
        DateTimeV2Literal lo = new DateTimeV2Literal(type, "2020-01-01 00:00:00.125");
        DateTimeV2Literal hi = new DateTimeV2Literal(type, "2020-01-01 00:00:00.875");
        DateTimeV2Literal mid = new DateTimeV2Literal(type, "2020-01-01 00:00:00.500");
        ColumnStatistic column = new ColumnStatisticBuilder(100_000).setNdv(2)
                .setMinValue(lo.getDouble()).setMaxValue(hi.getDouble())
                .setHotValues(Map.of(lo, 0.99f, hi, 0.01f)).build();
        Statistics input = new Statistics(100_000, Map.of(v, column));
        Assertions.assertEquals(1_000, new FilterEstimation().estimate(new GreaterThan(v, mid), input)
                .getRowCount(), 0.01);
    }

    @Test
    public void testExactRangeSurvivors() {
        SlotReference v = new SlotReference("v", BigIntType.INSTANCE);
        long x = 1L << 60;
        ColumnStatistic column = new ColumnStatisticBuilder(1_000_000).setNdv(102).setMinValue(x)
                .setMaxValue(x + 100_000).setHotValues(Map.of(new BigIntLiteral(x + 1), 0.01f)).build();
        Statistics input = new Statistics(1_000_000, Map.of(v, column));
        FilterEstimation estimator = new FilterEstimation();
        Assertions.assertNull(estimator.estimate(new LessThanEqual(v, new BigIntLiteral(x)), input)
                .findColumnStatistics(v).getHotValues());

        SlotReference s = new SlotReference("s", StringType.INSTANCE);
        StringLiteral first = new StringLiteral("2020-01-01");
        StringLiteral last = new StringLiteral("2020-02-01");
        ColumnStatistic dates = new ColumnStatisticBuilder(100_000).setNdv(3)
                .setMinValue(first.getDouble()).setMaxValue(last.getDouble())
                .setMinExpr(first.toLegacyLiteral()).setMaxExpr(last.toLegacyLiteral())
                .setHotValues(Map.of(first, 0.75f)).build();
        Statistics filtered = estimator.estimate(new LessThan(s, new StringLiteral("2020-02-02")),
                new Statistics(100_000, Map.of(s, dates)));
        Assertions.assertEquals(75_000, estimator.estimate(new EqualTo(s, first), filtered).getRowCount());
    }

    @Test
    public void testInvalidateHotValuesAfterOrAndColumnComparison() {
        SlotReference v = new SlotReference("v", IntegerType.INSTANCE);
        SlotReference w = new SlotReference("w", IntegerType.INSTANCE);
        ColumnStatistic column = new ColumnStatisticBuilder(100_000).setNdv(11).setMinValue(0).setMaxValue(10)
                .setHotValues(Map.of(new IntegerLiteral(5), 0.99f)).build();
        Statistics input = new Statistics(100_000, Map.of(v, column, w, column));
        FilterEstimation estimator = new FilterEstimation();
        Or or = new Or(new LessThan(v, new IntegerLiteral(2)), new GreaterThan(v, new IntegerLiteral(8)));
        Assertions.assertNull(estimator.estimate(or, input).findColumnStatistics(v).getHotValues());
        Statistics comparison = estimator.estimate(new LessThan(v, w), input);
        Assertions.assertNull(comparison.findColumnStatistics(v).getHotValues());
        Assertions.assertNull(comparison.findColumnStatistics(w).getHotValues());
        Assertions.assertEquals(column.getHotValues(), input.findColumnStatistics(v).getHotValues());
    }

    @Test
    public void testCastPredicateClearsSourceKeys() {
        SlotReference v = new SlotReference("v", IntegerType.INSTANCE);
        ColumnStatistic column = new ColumnStatisticBuilder(100_000).setNdv(3).setMinValue(0).setMaxValue(2)
                .setHotValues(Map.of(new IntegerLiteral(0), 0.98f, new IntegerLiteral(2), 0.01f)).build();
        Statistics input = new Statistics(100_000, Map.of(v, column));
        Cast cast = new Cast(v, BigIntType.INSTANCE);
        FilterEstimation estimator = new FilterEstimation();
        for (Expression predicate : List.of(new Not(new EqualTo(cast, new BigIntLiteral(0))),
                new InPredicate(cast, List.of(new BigIntLiteral(1), new BigIntLiteral(2))))) {
            Assertions.assertNull(estimator.estimate(predicate, input).findColumnStatistics(v).getHotValues());
        }
        SlotReference s = new SlotReference("s", StringType.INSTANCE);
        Statistics strings = new Statistics(100_000, Map.of(s, new ColumnStatisticBuilder(100_000).setNdv(2).build()));
        Statistics filtered = estimator.estimate(new EqualTo(new Cast(s, BigIntType.INSTANCE), new BigIntLiteral(1)),
                strings);
        Assertions.assertEquals(50_000, estimator.estimate(new EqualTo(s, new StringLiteral("1")), filtered)
                .getRowCount());
    }

    @Test
    public void testNotConditionalFrequencies() {
        SlotReference v = new SlotReference("v", IntegerType.INSTANCE);
        IntegerLiteral zero = new IntegerLiteral(0);
        IntegerLiteral one = new IntegerLiteral(1);
        ColumnStatistic column = new ColumnStatisticBuilder(2_000_000).setNdv(3).setNumNulls(1_000_000)
                .setMinValue(0).setMaxValue(2).setHotValues(Map.of(zero, 0.9f, one, 0.0999f)).build();
        FilterEstimation estimator = new FilterEstimation();
        Statistics filtered = estimator.estimate(new Not(new NullSafeEqual(v, zero)),
                new Statistics(2_000_000, Map.of(v, column)));
        Assertions.assertEquals(100, estimator.estimate(new EqualTo(v, new IntegerLiteral(2)), filtered)
                .getRowCount(), 0.1);
    }

    @Test
    public void testNotLikeSurvivors() {
        SlotReference s = new SlotReference("s", VarcharType.SYSTEM_DEFAULT);
        VarcharLiteral a = new VarcharLiteral("a0000");
        VarcharLiteral z = new VarcharLiteral("z0000");
        ColumnStatistic strings = new ColumnStatisticBuilder(100_000).setNdv(1_000)
                .setHotValues(Map.of(a, 0.75f, z, 0.1f)).build();
        FilterEstimation estimator = new FilterEstimation();
        Statistics filtered = estimator.estimate(new Not(new Like(s, new VarcharLiteral("z%"))),
                new Statistics(100_000, Map.of(s, strings)));
        Assertions.assertEquals(Map.of(a, 0.9375f), filtered.findColumnStatistics(s).getHotValues());
        Assertions.assertEquals(75_000, estimator.estimate(new EqualTo(s, a), filtered).getRowCount(), 0.01);
    }

    @Test
    public void testInjectiveNumericAndIdentityProjections() {
        DecimalV3Type narrow = DecimalV3Type.createDecimalV3Type(12, 2);
        DecimalV3Type wide = DecimalV3Type.createDecimalV3Type(18, 4);
        SlotReference d = new SlotReference("d", narrow);
        SlotReference f = new SlotReference("f", FloatType.INSTANCE);
        SlotReference i = new SlotReference("i", IntegerType.INSTANCE);
        SlotReference s = new SlotReference("s", VarcharType.createVarcharType(65533));
        ColumnStatisticBuilder column = new ColumnStatisticBuilder(100_000).setNdv(1_000)
                .setMinValue(0).setMaxValue(999);
        VarcharLiteral key = new VarcharLiteral("abc");
        Statistics input = new Statistics(100_000, Map.of(
                d, column.setHotValues(Map.of(new DecimalV3Literal(narrow, new BigDecimal("100.25")), 0.9f)).build(),
                f, column.setHotValues(Map.of(new FloatLiteral(0.5f), 0.9f)).build(),
                i, column.setHotValues(Map.of(new IntegerLiteral(0), 0.9f)).build(),
                s, column.setHotValues(Map.of(key, 0.9f)).build()));
        Assertions.assertEquals(Map.of(new DecimalV3Literal(wide, new BigDecimal("100.2500")), 0.9f),
                ExpressionEstimation.estimate(new Cast(d, wide), input).getHotValues());
        Assertions.assertEquals(Map.of(new DoubleLiteral(0.5), 0.9f),
                ExpressionEstimation.estimate(new Cast(f, DoubleType.INSTANCE), input).getHotValues());
        Assertions.assertEquals(Map.of(new BigIntLiteral(0), 0.9f),
                ExpressionEstimation.estimate(new Abs(i), input).getHotValues());
        IntegerLiteral start = new IntegerLiteral(1);
        Assertions.assertEquals(Map.of(key, 0.9f), ExpressionEstimation.estimate(
                new Substring(s, start, new IntegerLiteral(65533)), input).getHotValues());
        Assertions.assertNull(ExpressionEstimation.estimate(new Substring(s, start, start), input).getHotValues());
        Statistics mixed = new Statistics(100_000, Map.of(i, column.setMinValue(-10)
                .setHotValues(Map.of(new IntegerLiteral(-1), 0.9f)).build()));
        Assertions.assertNull(ExpressionEstimation.estimate(new Abs(i), mixed).getHotValues());
    }

    @Test
    public void testDateTimeHotValueScale() throws Exception {
        DateTimeV2Type type = DateTimeV2Type.of(1);
        assertHotValueEstimates("2020-01-01 00:00:00.1 :0.75 ;2020-01-01 00:00:00.2 :0.25",
                new DateTimeV2Literal(type, "2020-01-01 00:00:00.1"),
                new DateTimeV2Literal(type, "2020-01-01 00:00:00.2"));
    }

    @Test
    public void testDecimalHotValueScale() throws Exception {
        DecimalV3Type type = DecimalV3Type.createDecimalV3Type(38, 12);
        assertHotValueEstimates("1.123456789001 :0.75 ;1.123456789002 :0.25",
                new DecimalV3Literal(type, new BigDecimal("1.123456789001")),
                new DecimalV3Literal(type, new BigDecimal("1.123456789002")));
    }

    private void assertHotValueEstimates(String encoded, Literal first, Literal second) throws Exception {
        SlotReference slot = new SlotReference("v", first.getDataType());
        Type type = slot.getDataType().toCatalogDataType();
        Map<Literal, Float> hotValues = StatisticsUtil.getHotValues(encoded, type);
        Assertions.assertEquals(Map.of(first, 0.75f, second, 0.25f), hotValues);

        ColumnStatistic column = new ColumnStatisticBuilder(1_000).setNdv(2).setHotValues(hotValues)
                .setMinValue(StatisticsUtil.convertToDouble(type, first.getStringValue()))
                .setMaxValue(StatisticsUtil.convertToDouble(type, second.getStringValue()))
                .build();
        Statistics input = new StatisticsBuilder().setRowCount(1_000).putColumnStatistics(slot, column).build();
        FilterEstimation estimator = new FilterEstimation();
        Assertions.assertEquals(750, estimator.estimate(new EqualTo(slot, first), input).getRowCount());
        Assertions.assertEquals(250, estimator.estimate(new EqualTo(slot, second), input).getRowCount());
    }

    @Test
    public void testInWithRuntimeOption() {
        SlotReference a = new SlotReference("a", IntegerType.INSTANCE);
        SlotReference b = new SlotReference("b", IntegerType.INSTANCE);
        ColumnStatistic column = new ColumnStatisticBuilder(1_000).setNdv(2).setMinValue(0).setMaxValue(2)
                .setHotValues(Map.of(new IntegerLiteral(0), 0.75f, new IntegerLiteral(2), 0.25f)).build();
        Statistics input = new StatisticsBuilder().setRowCount(1_000)
                .putColumnStatistics(a, column).putColumnStatistics(b, column).build();
        // Above the extraction limit, b remains in the list and may match either hot key.
        List<Expression> options = new ArrayList<>();
        options.add(b);
        for (int i = 1; i < 400; i += 2) {
            options.add(new IntegerLiteral(i));
        }
        FilterEstimation estimator = new FilterEstimation();
        Assertions.assertEquals(1_000, estimator.estimate(new InPredicate(a, options), input).getRowCount());

        options.set(1, new IntegerLiteral(0));
        Statistics mixed = estimator.estimate(new InPredicate(a, options), input);
        Assertions.assertEquals(1_000, mixed.getRowCount());
        Assertions.assertEquals(Map.of(new IntegerLiteral(0), 0.75f), mixed.findColumnStatistics(a).getHotValues());
        options.set(2, new IntegerLiteral(2));
        Assertions.assertEquals(column.getHotValues(), estimator.estimate(new InPredicate(a, options), input)
                .findColumnStatistics(a).getHotValues());
        options.set(2, new IntegerLiteral(3));

        // The runtime option can match both keys omitted by the literal list.
        ColumnStatistic complete = new ColumnStatisticBuilder(100_000).setNdv(3).setMinValue(0).setMaxValue(2)
                .setHotValues(Map.of(new IntegerLiteral(0), 0.01f, new IntegerLiteral(1), 0.1f,
                        new IntegerLiteral(2), 0.89f)).build();
        input = new Statistics(100_000, Map.of(a, complete, b, complete));
        Assertions.assertEquals(100_000, estimator.estimate(new InPredicate(a, options), input).getRowCount());

        // A partial map distinguishes the uniform estimate from the residual cold frequency.
        options.set(1, new IntegerLiteral(1));
        ColumnStatistic partial = new ColumnStatisticBuilder(1_000).setNdv(4).setMinValue(0).setMaxValue(4)
                .setHotValues(Map.of(new IntegerLiteral(0), 0.7f)).build();
        input = new StatisticsBuilder().setRowCount(1_000)
                .putColumnStatistics(a, partial).putColumnStatistics(b, partial).build();
        Assertions.assertEquals(750, estimator.estimate(new InPredicate(a, options), input).getRowCount());
        options.set(1, new IntegerLiteral(0));
        Assertions.assertEquals(900, estimator.estimate(new InPredicate(a, options), input).getRowCount(), 0.001);
    }

    @Test
    public void testCastStringToDateTimeHotValues() {
        SlotReference slot = new SlotReference("s", StringType.INSTANCE);
        StringLiteral hot = new StringLiteral("2020-01-01");
        ColumnStatisticBuilder column = new ColumnStatisticBuilder(100_000).setNdv(1_000)
                .setMinExpr(hot.toLegacyLiteral()).setMaxExpr(new StringLiteral("2023-01-01").toLegacyLiteral())
                .setHotValues(Map.of(hot, 0.9f));
        Statistics input = new StatisticsBuilder().setRowCount(100_000)
                .putColumnStatistics(slot, column.build()).build();
        DateTimeV2Type type = DateTimeV2Type.of(0);
        Cast cast = new Cast(slot, type);
        DateTimeV2Literal midnight = new DateTimeV2Literal(type, "2020-01-01 00:00:00");
        Assertions.assertEquals(Map.of(midnight, 0.9f), ExpressionEstimation.estimate(cast, input).getHotValues());
        Assertions.assertEquals(90_000, new FilterEstimation().estimate(new EqualTo(cast, midnight), input)
                .getRowCount(), 0.01);

        column.setHotValues(Map.of(hot, 0.5f, new StringLiteral("2020-01-01 00:00:00"), 0.25f));
        input = new StatisticsBuilder().setRowCount(100_000).putColumnStatistics(slot, column.build()).build();
        Assertions.assertEquals(Map.of(midnight, 0.75f), ExpressionEstimation.estimate(cast, input).getHotValues());

        column.setNdv(3);
        input = new Statistics(100_000, Map.of(slot, column.build()));
        Assertions.assertEquals(2, ExpressionEstimation.estimate(cast, input).ndv);
        Assertions.assertEquals(25_000, new FilterEstimation().estimate(new EqualTo(cast,
                new DateTimeV2Literal(type, "2020-02-01 00:00:00")), input).getRowCount());

        column.setHotValues(Map.of(new StringLiteral("2020年01月01"), 0.9f));
        input = new Statistics(100_000, Map.of(slot, column.build()));
        Assertions.assertNull(ExpressionEstimation.estimate(cast, input).getHotValues());

        column.setHotValues(Map.of(hot, 0.5f, new StringLiteral("invalid-date"), 0.25f));
        input = new StatisticsBuilder().setRowCount(100_000).putColumnStatistics(slot, column.build()).build();
        Assertions.assertNull(ExpressionEstimation.estimate(cast, input).getHotValues());
    }

    @Test
    public void testCastMixedDateTimeFormats() {
        SlotReference slot = new SlotReference("s", StringType.INSTANCE);
        StringLiteral noon = new StringLiteral("2020-01-01 12:00:00");
        StringLiteral compact = new StringLiteral("20200101000000");
        ColumnStatistic column = new ColumnStatisticBuilder(100_000).setNdv(2)
                .setMinExpr(noon.toLegacyLiteral()).setMaxExpr(compact.toLegacyLiteral())
                .setHotValues(Map.of(noon, 0.25f, compact, 0.75f)).build();
        Statistics input = new StatisticsBuilder().setRowCount(100_000).putColumnStatistics(slot, column).build();
        DateTimeV2Type type = DateTimeV2Type.of(0);
        Cast cast = new Cast(slot, type);
        DateTimeV2Literal midnight = new DateTimeV2Literal(type, "2020-01-01 00:00:00");
        FilterEstimation estimator = new FilterEstimation();
        Assertions.assertEquals(75_000, estimator.estimate(new EqualTo(cast, midnight), input).getRowCount());
        DateTimeV2Literal missing = new DateTimeV2Literal(type, "2020-01-01 06:00:00");
        Assertions.assertEquals(75_000, estimator.estimate(
                new InPredicate(cast, List.of(midnight, missing)), input).getRowCount());
    }

    @Test
    public void testCastStringToFractionalDateTimeHotValue() {
        SlotReference slot = new SlotReference("s", StringType.INSTANCE);
        StringLiteral hot = new StringLiteral("2020-01-01 12:34:56.1");
        ColumnStatistic column = new ColumnStatisticBuilder(1_000).setNdv(10)
                .setMinExpr(new StringLiteral("2020-01-01 00:00:00.0").toLegacyLiteral())
                .setMaxExpr(hot.toLegacyLiteral()).setHotValues(Map.of(hot, 0.75f)).build();
        Statistics input = new StatisticsBuilder().setRowCount(1_000).putColumnStatistics(slot, column).build();
        DateTimeV2Type type = DateTimeV2Type.of(1);
        Cast cast = new Cast(slot, type);
        DateTimeV2Literal literal = new DateTimeV2Literal(type, hot.getValue());
        Assertions.assertEquals(750, new FilterEstimation().estimate(new EqualTo(cast, literal), input).getRowCount());
    }

    @Test
    public void testNonNullablePreservesOnlyValidHotValues() {
        SlotReference slot = new SlotReference("d", DoubleType.INSTANCE);
        DoubleLiteral hot = new DoubleLiteral(0.1);
        ColumnStatistic column = new ColumnStatisticBuilder(100_000).setNdv(1_000)
                .setMinValue(0.1).setMinExpr(hot.toLegacyLiteral()).setMaxValue(1000)
                .setMaxExpr(new DoubleLiteral(1000).toLegacyLiteral()).setHotValues(Map.of(hot, 0.9f)).build();
        Statistics input = new StatisticsBuilder().setRowCount(100_000).putColumnStatistics(slot, column).build();
        NonNullable wrapped = new NonNullable(slot);
        Assertions.assertEquals(90_000, new FilterEstimation().estimate(new EqualTo(wrapped, hot), input)
                .getRowCount(), 0.01);
        Assertions.assertEquals(column.getHotValues(),
                ExpressionEstimation.estimate(new Alias(wrapped, "join_key"), input).getHotValues());
        NonNullable nested = new NonNullable(new Cast(slot, IntegerType.INSTANCE));
        Assertions.assertNull(ExpressionEstimation.estimate(nested, input).getHotValues());
    }

    @Test
    public void testInPredicateSkew() {
        double rowCount = 1000;
        Pair<Expression, ArrayList<SlotReference>> pair = StatsTestUtil.instance.createExpr("ia in (1, 2, 3)");
        Expression expr = pair.first;
        ArrayList<SlotReference> slots = pair.second;

        ColumnStatistic iaStats = StatsTestUtil.instance.createColumnStatistic("ia", 102, rowCount, "0", "100", 0, new String[]{"0", "1"});
        StatisticsBuilder statsBuilder = new StatisticsBuilder();
        statsBuilder.putColumnStatistics(slots.get(0), iaStats).setRowCount(rowCount);
        Statistics stats = new FilterEstimation().estimate(expr, statsBuilder.build());
        Assertions.assertEquals(rowCount * (0.3 + 0.4 * 0.02), stats.getRowCount(), 0.1);
        // check the hot value: 1
        Assertions.assertEquals("1", stats.findColumnStatistics(slots.get(0))
                .getHotValues().keySet().iterator().next().toString());
    }

    @Test
    public void testAndSkew() {
        double rowCount = 1000;
        Pair<Expression, ArrayList<SlotReference>> pair = StatsTestUtil.instance.createExpr("ia > 10 and ia < 80");
        Expression expr = pair.first;
        SlotReference slotA = pair.second.get(0);

        ColumnStatistic iaStats = StatsTestUtil.instance.createColumnStatistic("ia", 100, rowCount, "0", "100", 0, new String[]{"0", "90"});
        StatisticsBuilder statsBuilder = new StatisticsBuilder();
        statsBuilder.putColumnStatistics(slotA, iaStats).setRowCount(rowCount);
        Statistics stats = new FilterEstimation().estimate(expr, statsBuilder.build());
        Assertions.assertEquals(330, stats.getRowCount(), 1);
        Assertions.assertEquals(90, stats.findColumnStatistics(slotA).ndv, 1);
    }

    @Test
    public void testOrSkew() {
        SlotReference slot = new SlotReference("ia", IntegerType.INSTANCE);
        Or predicate = new Or(new GreaterThan(slot, new IntegerLiteral(10)),
                new LessThan(slot, new IntegerLiteral(80)));
        ColumnStatistic column = StatsTestUtil.instance.createColumnStatistic("ia", 100, 1_000,
                "0", "100", 0, new String[] {"0", "90"});
        Statistics input = new Statistics(1_000, Map.of(slot, column));
        Statistics stats = new FilterEstimation().estimate(predicate, input);
        Assertions.assertEquals(column.getHotValues().keySet(),
                stats.findColumnStatistics(slot).getHotValues().keySet());
    }

    @Test
    public void testColdValueAfterNot() {
        SlotReference v = new SlotReference("v", IntegerType.INSTANCE);
        SlotReference x = new SlotReference("x", IntegerType.INSTANCE);
        IntegerLiteral zero = new IntegerLiteral(0);
        Map<Literal, Float> hotValues = new HashMap<>();
        hotValues.put(zero, 0.999f);
        for (int i = 1; i <= 9; i++) {
            hotValues.put(new IntegerLiteral(i), 0.0001f);
        }
        ColumnStatistic column = new ColumnStatisticBuilder(1_000_000).setNdv(11)
                .setMinValue(0).setMaxValue(10).setHotValues(hotValues).build();
        Statistics input = new StatisticsBuilder().setRowCount(1_000_000).putColumnStatistics(v, column)
                .putColumnStatistics(x, new ColumnStatisticBuilder().setNdv(1).setMinValue(0).setMaxValue(0).build())
                .build();
        FilterEstimation estimator = new FilterEstimation();
        Not nonzero = new Not(new EqualTo(v, zero));
        Or predicate = new Or(new EqualTo(v, new IntegerLiteral(10)), new EqualTo(x, new IntegerLiteral(-1)));
        Assertions.assertEquals(100, estimator.estimate(new And(nonzero, predicate), input).getRowCount(), 0.1);
        Statistics survivors = estimator.estimate(nonzero, input);
        Assertions.assertEquals(100, estimator.estimate(new EqualTo(v, new IntegerLiteral(1)), survivors)
                .getRowCount(), 0.1);
        Assertions.assertEquals(0.0001f, column.getHotValues().get(new IntegerLiteral(1)));
    }

    @Test
    public void testHotFrequenciesAfterFilteringNullableColumn() {
        SlotReference v = new SlotReference("v", IntegerType.INSTANCE);
        IntegerLiteral zero = new IntegerLiteral(0);
        IntegerLiteral one = new IntegerLiteral(1);
        IntegerLiteral two = new IntegerLiteral(2);
        ColumnStatistic column = new ColumnStatisticBuilder(1_200).setNdv(3).setNumNulls(200)
                .setMinValue(0).setMaxValue(2).setHotValues(Map.of(zero, 0.5f, one, 0.25f, two, 0.25f)).build();
        Statistics input = new StatisticsBuilder().setRowCount(1_200).putColumnStatistics(v, column).build();
        FilterEstimation estimator = new FilterEstimation();
        Statistics uniform = new StatisticsBuilder().setRowCount(1_200)
                .putColumnStatistics(v, new ColumnStatisticBuilder(column).setHotValues(null).build()).build();
        Statistics nonzero = estimator.estimate(new Not(new EqualTo(v, zero)), uniform);
        Assertions.assertNull(nonzero.findColumnStatistics(v).getHotValues());

        for (Expression predicate : List.of(new InPredicate(v, List.of(one, two)), new GreaterThan(v, zero),
                new Not(new InPredicate(v, List.of(zero))))) {
            Statistics survivors = estimator.estimate(predicate, input);
            Assertions.assertEquals(500, survivors.getRowCount(), 0.01);
            Assertions.assertEquals(Map.of(one, 0.5f, two, 0.5f), survivors.findColumnStatistics(v).getHotValues());
        }
    }

    @Test
    public void testNotSkew() {
        double rowCount = 1000;
        Pair<Expression, ArrayList<SlotReference>> pair = StatsTestUtil.instance.createExpr("not ia in (80, 90)");
        Expression expr = pair.first;
        SlotReference slotA = pair.second.get(0);

        ColumnStatistic iaStats = StatsTestUtil.instance.createColumnStatistic("ia", 100, rowCount, "0", "100", 0,
                new String[]{"10", "20", "30", "40", "50", "60", "70", "80", "90"});
        StatisticsBuilder statsBuilder = new StatisticsBuilder();
        statsBuilder.putColumnStatistics(slotA, iaStats).setRowCount(rowCount);
        Statistics stats = new FilterEstimation().estimate(expr, statsBuilder.build());
        ColumnStatistic iaStats2 = stats.findColumnStatistics(slotA);
        Assertions.assertEquals(7, iaStats2.getHotValues().size());
    }

    @Test
    public void testIsNullSkew() {
        // no hot values after is_null
        double rowCount = 1000;
        Pair<Expression, ArrayList<SlotReference>> pair = StatsTestUtil.instance.createExpr("ia is null");
        Expression expr = pair.first;
        SlotReference slotA = pair.second.get(0);

        ColumnStatistic iaStats = StatsTestUtil.instance.createColumnStatistic("ia", 100, rowCount, "0", "100", 0,
                new String[]{"10", "20", "30", "40", "50", "60", "70", "80", "90"});
        StatisticsBuilder statsBuilder = new StatisticsBuilder();
        statsBuilder.putColumnStatistics(slotA, iaStats).setRowCount(rowCount);
        Statistics stats = new FilterEstimation().estimate(expr, statsBuilder.build());
        ColumnStatistic iaStats2 = stats.findColumnStatistics(slotA);
        Assertions.assertNull(iaStats2.getHotValues());
    }

    @Test
    public void testNotIsNullSkew() {
        // no hot values after is_null
        double rowCount = 1000;
        Pair<Expression, ArrayList<SlotReference>> pair = StatsTestUtil.instance.createExpr("ia is not null");
        Expression expr = pair.first;
        SlotReference slotA = pair.second.get(0);

        ColumnStatistic iaStats = StatsTestUtil.instance.createColumnStatistic("ia", 100, rowCount, "0", "100", 0,
                new String[]{"10", "20", "30", "40", "50", "60", "70", "80", "90"});
        StatisticsBuilder statsBuilder = new StatisticsBuilder();
        statsBuilder.putColumnStatistics(slotA, iaStats).setRowCount(rowCount);
        Statistics stats = new FilterEstimation().estimate(expr, statsBuilder.build());
        ColumnStatistic iaStats2 = stats.findColumnStatistics(slotA);
        Assertions.assertEquals(iaStats.getHotValues(), iaStats2.getHotValues());
    }

    // TODO: after implementing const fold for like predicate, we can add more test cases here.
    // @Test
    // public void testLikeSkew() {
    //     double rowCount = 1000;
    //     Pair<Expression, ArrayList<SlotReference>> pair = StatsTestUtil.instance.createExpr("strA like 'ab%'");
    //     Expression expr = pair.first;
    //     SlotReference slotA = pair.second.get(0);
    //     ColumnStatistic iaStats = StatsTestUtil.instance.createColumnStatistic("ia", 100, rowCount, "0", "100", 0,
    //             new String[] {"ab", "abc", "ddd"});
    //     StatisticsBuilder statsBuilder = new StatisticsBuilder();
    //     statsBuilder.putColumnStatistics(slotA, iaStats).setRowCount(rowCount);
    //     Statistics stats = new FilterEstimation().estimate(expr, statsBuilder.build());
    //     ColumnStatistic iaStats2 = stats.findColumnStatistics(slotA);
    //     Assertions.assertEquals(2, iaStats2.getHotValues().size());
    // }
    //
    // @Test
    // public void testNotLikeSkew() {
    //     double rowCount = 1000;
    //     Pair<Expression, ArrayList<SlotReference>> pair = StatsTestUtil.instance.createExpr("strA not like 'ab%'");
    //     Expression expr = pair.first;
    //     SlotReference slotA = pair.second.get(0);
    //     ColumnStatistic iaStats = StatsTestUtil.instance.createColumnStatistic("ia", 100, rowCount, "0", "100", 0,
    //             new String[] {"ab", "abc", "ddd"});
    //     StatisticsBuilder statsBuilder = new StatisticsBuilder();
    //     statsBuilder.putColumnStatistics(slotA, iaStats).setRowCount(rowCount);
    //     Statistics stats = new FilterEstimation().estimate(expr, statsBuilder.build());
    //     ColumnStatistic iaStats2 = stats.findColumnStatistics(slotA);
    //     Assertions.assertEquals(1, iaStats2.getHotValues().size());
    // }

    @Test
    public void testColEqualColSkew() {
        double rowCount = 1000;
        Pair<Expression, ArrayList<SlotReference>> pair = StatsTestUtil.instance.createExpr("ia = ib");
        Expression expr = pair.first;
        SlotReference slotA = pair.second.get(0);
        ColumnStatistic iaStats = StatsTestUtil.instance.createColumnStatistic("ia", 100, rowCount, "0", "100", 0,
                new String[] {"10", "20"});
        SlotReference slotB = pair.second.get(1);
        ColumnStatistic ibStats = StatsTestUtil.instance.createColumnStatistic("ib", 100, rowCount, "0", "100", 0,
                new String[] {"80", "90"});
        StatisticsBuilder statsBuilder = new StatisticsBuilder();
        Statistics inputStats = statsBuilder
                .putColumnStatistics(slotA, iaStats)
                .putColumnStatistics(slotB, ibStats)
                .setRowCount(rowCount)
                .build();
        Statistics outputStats = new FilterEstimation().estimate(expr, inputStats);
        ColumnStatistic iaStats2 = outputStats.findColumnStatistics(slotA);
        ColumnStatistic ibStats2 = outputStats.findColumnStatistics(slotB);
        Assertions.assertNull(iaStats2.getHotValues());
        Assertions.assertNull(ibStats2.getHotValues());
    }

    @Test
    public void testColEqualColOverlapSkew() {
        double rowCount = 1000;
        Pair<Expression, ArrayList<SlotReference>> pair = StatsTestUtil.instance.createExpr("ia = ib");
        Expression expr = pair.first;
        SlotReference slotA = pair.second.get(0);
        ColumnStatistic iaStats = StatsTestUtil.instance.createColumnStatistic("ia", 100, rowCount, "0", "100", 0,
                new String[] {"10", "20"});
        SlotReference slotB = pair.second.get(1);
        ColumnStatistic ibStats = StatsTestUtil.instance.createColumnStatistic("ib", 100, rowCount, "0", "100", 0,
                new String[] {"20", "90"});
        StatisticsBuilder statsBuilder = new StatisticsBuilder();
        Statistics inputStats = statsBuilder
                .putColumnStatistics(slotA, iaStats)
                .putColumnStatistics(slotB, ibStats)
                .setRowCount(rowCount)
                .build();
        Statistics outputStats = new FilterEstimation().estimate(expr, inputStats);
        ColumnStatistic iaStats2 = outputStats.findColumnStatistics(slotA);
        ColumnStatistic ibStats2 = outputStats.findColumnStatistics(slotB);
        Assertions.assertEquals(1, iaStats2.getHotValues().size());
        Assertions.assertEquals(iaStats2.getHotValues(), ibStats2.getHotValues());
    }

    @Test
    public void testAvoidNegativeRowCount() {
        Double row = 0.0;
        SlotReference a = new SlotReference("a", IntegerType.INSTANCE);
        ColumnStatisticBuilder columnStatisticBuilderA = new ColumnStatisticBuilder(row)
                .setNdv(1)
                .setAvgSizeByte(4)
                .setNumNulls(0);
        Statistics inputStats = new StatisticsBuilder()
                .setRowCount(row)
                .putColumnStatistics(a, columnStatisticBuilderA.build())
                .build();
        FilterEstimation filterEstimation = new FilterEstimation();
        Statistics outputStats = filterEstimation.estimate(new IsNull(a), inputStats);
        // make sure when input is 0, output is also 0
        Assertions.assertEquals(0.0, outputStats.getRowCount());
    }
}
