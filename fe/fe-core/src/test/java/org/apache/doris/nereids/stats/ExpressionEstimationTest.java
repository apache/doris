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

import org.apache.doris.analysis.DateLiteral;
import org.apache.doris.analysis.StringLiteral;
import org.apache.doris.nereids.trees.expressions.Add;
import org.apache.doris.nereids.trees.expressions.And;
import org.apache.doris.nereids.trees.expressions.CaseWhen;
import org.apache.doris.nereids.trees.expressions.Cast;
import org.apache.doris.nereids.trees.expressions.Divide;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.GreaterThan;
import org.apache.doris.nereids.trees.expressions.LessThan;
import org.apache.doris.nereids.trees.expressions.Multiply;
import org.apache.doris.nereids.trees.expressions.Or;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.Subtract;
import org.apache.doris.nereids.trees.expressions.WhenClause;
import org.apache.doris.nereids.trees.expressions.functions.agg.Max;
import org.apache.doris.nereids.trees.expressions.functions.agg.Min;
import org.apache.doris.nereids.trees.expressions.functions.agg.Sum;
import org.apache.doris.nereids.trees.expressions.functions.agg.Sum0;
import org.apache.doris.nereids.trees.expressions.functions.scalar.If;
import org.apache.doris.nereids.trees.expressions.functions.scalar.NonNullable;
import org.apache.doris.nereids.trees.expressions.literal.BigIntLiteral;
import org.apache.doris.nereids.trees.expressions.literal.BooleanLiteral;
import org.apache.doris.nereids.trees.expressions.literal.DateTimeLiteral;
import org.apache.doris.nereids.trees.expressions.literal.DateV2Literal;
import org.apache.doris.nereids.trees.expressions.literal.DecimalLiteral;
import org.apache.doris.nereids.trees.expressions.literal.DoubleLiteral;
import org.apache.doris.nereids.trees.expressions.literal.NullLiteral;
import org.apache.doris.nereids.trees.expressions.literal.VarcharLiteral;
import org.apache.doris.nereids.types.BigIntType;
import org.apache.doris.nereids.types.DateType;
import org.apache.doris.nereids.types.DoubleType;
import org.apache.doris.nereids.types.FileType;
import org.apache.doris.nereids.types.GeographyType;
import org.apache.doris.nereids.types.GeometryType;
import org.apache.doris.nereids.types.IntegerType;
import org.apache.doris.nereids.types.StringType;
import org.apache.doris.statistics.model.ColumnStatistic;
import org.apache.doris.statistics.model.ColumnStatisticBuilder;
import org.apache.doris.statistics.model.Statistics;

import org.apache.commons.math3.util.Precision;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

class ExpressionEstimationTest {

    @Test
    public void testSpatialLiteralStatisticsAreUnknown() {
        Assertions.assertSame(ColumnStatistic.UNKNOWN, ExpressionEstimation.estimate(
                new NullLiteral(new GeometryType("EPSG:3857")), null));
        Assertions.assertSame(ColumnStatistic.UNKNOWN, ExpressionEstimation.estimate(
                new NullLiteral(new GeographyType("projjson:my_crs", "karney")), null));
    }

    @Test
    public void testFileNullLiteralUsesUnknownStatistics() {
        Statistics statistics = new Statistics(1, new HashMap<>());
        Assertions.assertSame(ColumnStatistic.UNKNOWN,
                ExpressionEstimation.estimate(new NullLiteral(FileType.INSTANCE), statistics));
    }

    // MAX(a)
    // a belongs to [0, 500]
    @Test
    public void test1() {
        SlotReference a = new SlotReference("a", IntegerType.INSTANCE);
        Max max = new Max(a);
        Map<Expression, ColumnStatistic> slotToColumnStat = new HashMap<>();

        ColumnStatisticBuilder builder = new ColumnStatisticBuilder()
                .setNdv(500)
                .setAvgSizeByte(4)
                .setNumNulls(0)
                .setMinValue(0)
                .setMaxValue(500);
        slotToColumnStat.put(a, builder.build());
        Statistics stat = new Statistics(1000, slotToColumnStat);

        //min/max not changed. select min(A) as X from T group by B. X.max is A.max, not A.min
        ColumnStatistic estimated = ExpressionEstimation.estimate(max, stat);
        Assertions.assertEquals(0, estimated.minValue);
        Assertions.assertEquals(500, estimated.maxValue);
        Assertions.assertEquals(500, estimated.ndv);
    }

    // MIN(a)
    // a belongs to [0, 500]
    @Test
    public void test2() {
        SlotReference a = new SlotReference("a", IntegerType.INSTANCE);
        Map<Expression, ColumnStatistic> slotToColumnStat = new HashMap<>();

        ColumnStatisticBuilder builder = new ColumnStatisticBuilder()
                .setNdv(500)
                .setAvgSizeByte(4)
                .setNumNulls(0)
                .setMinValue(0)
                .setMaxValue(1000);
        slotToColumnStat.put(a, builder.build());
        Statistics stat = new Statistics(1000, slotToColumnStat);
        Min max = new Min(a);
        //min/max not changed. select max(A) as X from T group by B. X.min is A.min, not A.max
        ColumnStatistic estimated = ExpressionEstimation.estimate(max, stat);
        Assertions.assertEquals(0, estimated.minValue);
        Assertions.assertEquals(1000, estimated.maxValue);
        Assertions.assertEquals(500, estimated.ndv);
    }

    // a + b
    // a belongs to [0, 500]
    // b belongs to [300, 1000]
    @Test
    public void test3() {
        SlotReference a = new SlotReference("a", IntegerType.INSTANCE);
        Map<Expression, ColumnStatistic> slotToColumnStat = new HashMap<>();

        ColumnStatisticBuilder builder = new ColumnStatisticBuilder()
                .setNdv(500)
                .setAvgSizeByte(4)
                .setNumNulls(0)
                .setMinValue(0)
                .setMaxValue(500);
        ColumnStatisticBuilder builder1 = new ColumnStatisticBuilder()
                .setNdv(500)
                .setAvgSizeByte(4)
                .setNumNulls(0)
                .setMinValue(300)
                .setMaxValue(1000);
        slotToColumnStat.put(a, builder.build());
        Statistics stat = new Statistics(1000, slotToColumnStat);
        SlotReference b = new SlotReference("b", IntegerType.INSTANCE);
        slotToColumnStat.put(b, builder1.build());
        Add add = new Add(a, b);
        ColumnStatistic estimated = ExpressionEstimation.estimate(add, stat);
        Assertions.assertEquals(300, estimated.minValue);
        Assertions.assertEquals(1500, estimated.maxValue);
    }

    // a - b
    // a belongs to [0, 500]
    // b belongs to [300, 1000]
    @Test
    public void test4() {
        SlotReference a = new SlotReference("a", IntegerType.INSTANCE);
        Map<Expression, ColumnStatistic> slotToColumnStat = new HashMap<>();
        ColumnStatisticBuilder builder = new ColumnStatisticBuilder()
                .setNdv(500)
                .setAvgSizeByte(4)
                .setNumNulls(0)
                .setMinValue(0)
                .setMaxValue(500);
        slotToColumnStat.put(a, builder.build());
        Statistics stat = new Statistics(1000, slotToColumnStat);
        SlotReference b = new SlotReference("b", IntegerType.INSTANCE);
        builder.setMinValue(300);
        builder.setMaxValue(1000);
        slotToColumnStat.put(b, builder.build());
        Subtract subtract = new Subtract(a, b);
        ColumnStatistic estimated = ExpressionEstimation.estimate(subtract, stat);
        Assertions.assertEquals(-1000, estimated.minValue);
        Assertions.assertEquals(200, estimated.maxValue);
    }

    // a * b
    // a belongs to [-200, -100]
    // b belongs to [-300, 1000]
    @Test
    public void test5() {
        SlotReference a = new SlotReference("a", IntegerType.INSTANCE);
        Map<Expression, ColumnStatistic> slotToColumnStat = new HashMap<>();
        ColumnStatisticBuilder builder = new ColumnStatisticBuilder()
                .setNdv(500)
                .setAvgSizeByte(4)
                .setNumNulls(0)
                .setMinValue(-200)
                .setMaxValue(-100);
        slotToColumnStat.put(a, builder.build());
        Statistics stat = new Statistics(1000, slotToColumnStat);
        SlotReference b = new SlotReference("b", IntegerType.INSTANCE);
        builder.setMinValue(-300);
        builder.setMaxValue(1000);
        slotToColumnStat.put(b, builder.build());
        Multiply multiply = new Multiply(a, b);
        ColumnStatistic estimated = ExpressionEstimation.estimate(multiply, stat);
        Assertions.assertEquals(-200 * 1000, estimated.minValue);
        Assertions.assertEquals(-200 * -300, estimated.maxValue);
    }

    // a * b
    // a belongs to [-200, -100]
    // b belongs to [-1000, -300]
    @Test
    public void test6() {
        SlotReference a = new SlotReference("a", IntegerType.INSTANCE);
        Map<Expression, ColumnStatistic> slotToColumnStat = new HashMap<>();
        ColumnStatisticBuilder builder = new ColumnStatisticBuilder()
                .setNdv(500)
                .setAvgSizeByte(4)
                .setNumNulls(0)
                .setMinValue(-200)
                .setMaxValue(-100);
        slotToColumnStat.put(a, builder.build());
        Statistics stat = new Statistics(1000, slotToColumnStat);
        SlotReference b = new SlotReference("b", IntegerType.INSTANCE);
        builder.setMinValue(-1000);
        builder.setMaxValue(-300);
        slotToColumnStat.put(b, builder.build());
        Multiply multiply = new Multiply(a, b);
        ColumnStatistic estimated = ExpressionEstimation.estimate(multiply, stat);
        Assertions.assertEquals(-100 * -300, estimated.minValue);
        Assertions.assertEquals(-200 * -1000, estimated.maxValue);
    }

    // a / b
    // a belongs to [-200, -100]
    // b belongs to [-300, 1000]
    @Test
    public void test7() {
        SlotReference a = new SlotReference("a", IntegerType.INSTANCE);
        Map<Expression, ColumnStatistic> slotToColumnStat = new HashMap<>();

        ColumnStatisticBuilder builder = new ColumnStatisticBuilder()
                .setNdv(500)
                .setAvgSizeByte(4)
                .setNumNulls(0)
                .setMinValue(-200)
                .setMaxValue(-100);
        ColumnStatisticBuilder builder1 = new ColumnStatisticBuilder()
                .setNdv(500)
                .setAvgSizeByte(4)
                .setNumNulls(0)
                .setMinValue(-300)
                .setMaxValue(1000);
        slotToColumnStat.put(a, builder.build());
        Statistics stat = new Statistics(1000, slotToColumnStat);
        SlotReference b = new SlotReference("b", IntegerType.INSTANCE);
        slotToColumnStat.put(b, builder1.build());
        Divide divide = new Divide(a, b);
        ColumnStatistic estimated = ExpressionEstimation.estimate(divide, stat);
        Assertions.assertTrue(Precision.equals(-0.2, estimated.minValue, 0.001));
        Assertions.assertTrue(Precision.equals(0.666, estimated.maxValue, 0.001));
    }

    // a / b
    // a belongs to [-200, -100]
    // b belongs to [-1000, -100]
    @Test
    public void test8() {
        SlotReference a = new SlotReference("a", IntegerType.INSTANCE);
        Map<Expression, ColumnStatistic> slotToColumnStat = new HashMap<>();

        ColumnStatisticBuilder builder = new ColumnStatisticBuilder()
                .setNdv(500)
                .setAvgSizeByte(4)
                .setNumNulls(500)
                .setMinValue(-200)
                .setMaxValue(-100);
        ColumnStatisticBuilder builder1 = new ColumnStatisticBuilder()
                .setNdv(500)
                .setAvgSizeByte(4)
                .setNumNulls(0)
                .setMinValue(-1000)
                .setMaxValue(-100);
        slotToColumnStat.put(a, builder.build());
        Statistics stat = new Statistics(1000, slotToColumnStat);
        SlotReference b = new SlotReference("b", IntegerType.INSTANCE);
        slotToColumnStat.put(b, builder1.build());
        Divide divide = new Divide(a, b);
        ColumnStatistic estimated = ExpressionEstimation.estimate(divide, stat);
        Assertions.assertTrue(Precision.equals(0.1, estimated.minValue, 0.001));
        Assertions.assertEquals(2, estimated.maxValue);
    }

    // cast(str to double) = double
    @Test
    public void testCastStrToDouble() {
        SlotReference a = new SlotReference("a", StringType.INSTANCE);
        Map<Expression, ColumnStatistic> slotToColumnStat = new HashMap<>();
        ColumnStatisticBuilder builder = new ColumnStatisticBuilder()
                .setNdv(100)
                .setMinExpr(new StringLiteral("01"))
                .setMinValue(13333333)
                .setMaxExpr(new StringLiteral("A9"))
                .setMaxValue(23333333);
        slotToColumnStat.put(a, builder.build());
        Statistics stats = new Statistics(1000, slotToColumnStat);
        Cast cast = new Cast(a, DoubleType.INSTANCE);
        ColumnStatistic est = ExpressionEstimation.estimate(cast, stats);
        Assertions.assertTrue(Double.isInfinite(est.minValue));
        Assertions.assertTrue(Double.isInfinite(est.maxValue));
        Assertions.assertNull(est.minExpr);
        Assertions.assertNull(est.maxExpr);
    }

    // cast(str to date) = date
    // both min and max can be converted to date
    @Test
    public void testCastStrToDateSuccess() {
        SlotReference a = new SlotReference("a", StringType.INSTANCE);
        Map<Expression, ColumnStatistic> slotToColumnStat = new HashMap<>();
        ColumnStatisticBuilder builder = new ColumnStatisticBuilder()
                .setNdv(100)
                .setMinExpr(new StringLiteral("2020-01-01"))
                .setMinValue(20200101000000.0)
                .setMaxExpr(new StringLiteral("2021-01-01"))
                .setMaxValue(20210101000000.0);
        slotToColumnStat.put(a, builder.build());
        Statistics stats = new Statistics(1000, slotToColumnStat);
        Cast cast = new Cast(a, DateType.INSTANCE);
        ColumnStatistic est = ExpressionEstimation.estimate(cast, stats);
        Assertions.assertTrue(est.minExpr instanceof DateLiteral);
        Assertions.assertTrue(est.maxExpr instanceof DateLiteral);
        Assertions.assertEquals(est.minValue, 20200101000000.0);
        Assertions.assertEquals(est.maxValue, 20210101000000.0);
    }

    // cast(str to date) = date
    // min or max cannot be converted to date
    @Test
    public void testCastStrToDateFail() {
        SlotReference a = new SlotReference("a", StringType.INSTANCE);
        Map<Expression, ColumnStatistic> slotToColumnStat = new HashMap<>();
        ColumnStatisticBuilder builder = new ColumnStatisticBuilder()
                .setNdv(100)
                .setMinExpr(new StringLiteral("2020-01-01"))
                .setMinValue(20200101000000.0)
                .setMaxExpr(new StringLiteral("2021abcdefg"))
                .setMaxValue(20210101000000.0);
        slotToColumnStat.put(a, builder.build());
        Statistics stats = new Statistics(1000, slotToColumnStat);
        Cast cast = new Cast(a, DateType.INSTANCE);
        ColumnStatistic est = ExpressionEstimation.estimate(cast, stats);
        Assertions.assertTrue(Double.isInfinite(est.minValue));
        Assertions.assertTrue(Double.isInfinite(est.maxValue));
        Assertions.assertNull(est.minExpr);
        Assertions.assertNull(est.maxExpr);
    }

    @Test
    public void testCaseWhen() {
        SlotReference a = new SlotReference("a", StringType.INSTANCE);
        Map<Expression, ColumnStatistic> slotToColumnStat = new HashMap<>();
        ColumnStatisticBuilder builder = new ColumnStatisticBuilder()
                .setNdv(100)
                .setMinExpr(new StringLiteral("2020-01-01"))
                .setMinValue(20200101000000.0)
                .setMaxExpr(new StringLiteral("2021abcdefg"))
                .setMaxValue(20210101000000.0);
        slotToColumnStat.put(a, builder.build());
        SlotReference b = new SlotReference("b", StringType.INSTANCE);
        builder = new ColumnStatisticBuilder()
                .setNdv(10)
                .setMinExpr(new StringLiteral("2020-01-01"))
                .setMinValue(20200101000000.0)
                .setMaxExpr(new StringLiteral("2021abcdefg"))
                .setMaxValue(20210101000000.0);
        slotToColumnStat.put(b, builder.build());
        Statistics stats = new Statistics(1000, slotToColumnStat);

        WhenClause when1 = new WhenClause(BooleanLiteral.TRUE, a);
        WhenClause when2 = new WhenClause(BooleanLiteral.FALSE, b);
        List<WhenClause> whens = new ArrayList<>();
        whens.add(when1);
        whens.add(when2);
        CaseWhen caseWhen = new CaseWhen(whens);
        ColumnStatistic est = ExpressionEstimation.estimate(caseWhen, stats);
        Assertions.assertEquals(est.ndv, 100);
        Assertions.assertEquals(est.avgSizeByte, 16);
    }

    @Test
    public void testIf() {
        SlotReference a = new SlotReference("a", StringType.INSTANCE);
        Map<Expression, ColumnStatistic> slotToColumnStat = new HashMap<>();
        ColumnStatisticBuilder builder = new ColumnStatisticBuilder()
                .setNdv(100)
                .setMinExpr(new StringLiteral("2020-01-01"))
                .setMinValue(20200101000000.0)
                .setMaxExpr(new StringLiteral("2021abcdefg"))
                .setMaxValue(20210101000000.0);
        slotToColumnStat.put(a, builder.build());
        SlotReference b = new SlotReference("b", StringType.INSTANCE);
        builder = new ColumnStatisticBuilder()
                .setNdv(10)
                .setMinExpr(new StringLiteral("2020-01-01"))
                .setMinValue(20200101000000.0)
                .setMaxExpr(new StringLiteral("2021abcdefg"))
                .setMaxValue(20210101000000.0);
        slotToColumnStat.put(b, builder.build());
        Statistics stats = new Statistics(1000, slotToColumnStat);

        If ifClause = new If(BooleanLiteral.TRUE, a, b);
        ColumnStatistic est = ExpressionEstimation.estimate(ifClause, stats);
        Assertions.assertEquals(est.ndv, 100);
        Assertions.assertEquals(est.avgSizeByte, 16);
    }

    @Test
    public void testNonNullable() {
        SlotReference a = new SlotReference("a", StringType.INSTANCE);
        Map<Expression, ColumnStatistic> slotToColumnStat = new HashMap<>();
        ColumnStatisticBuilder builder = new ColumnStatisticBuilder()
                .setNdv(100)
                .setMinExpr(new StringLiteral("2020-01-01"))
                .setMinValue(20200101000000.0)
                .setMaxExpr(new StringLiteral("2021abcdefg"))
                .setNumNulls(10)
                .setMaxValue(20210101000000.0);
        slotToColumnStat.put(a, builder.build());
        Statistics stats = new Statistics(1000, slotToColumnStat);

        ColumnStatistic est = ExpressionEstimation.estimate(a, stats);
        Assertions.assertEquals(10, est.numNulls);

        est = ExpressionEstimation.estimate(new NonNullable(a), stats);
        Assertions.assertEquals(0, est.numNulls);
    }

    @Test
    public void testSumAndSum0Width() {
        Statistics stats = new Statistics(1000, new HashMap<>());
        SlotReference value = new SlotReference("v", BigIntType.INSTANCE);

        // a materialized view stores COUNT as a BIGINT column and the rollup reads it back
        // through sum0, so sum0 must be estimated as wide as the sum it replaced
        Assertions.assertEquals(8, ExpressionEstimation.estimate(new Sum(value), stats).avgSizeByte);
        Assertions.assertEquals(8, ExpressionEstimation.estimate(new Sum0(value), stats).avgSizeByte);
    }

    @Test
    public void testLiteral() {
        Statistics stats = new Statistics(1000, new HashMap<>());

        BigIntLiteral l1 = new BigIntLiteral(1000000);
        ColumnStatistic est = ExpressionEstimation.estimate(l1, stats);
        Assertions.assertEquals(est.ndv, 1);
        Assertions.assertEquals(est.avgSizeByte, 8);
        Assertions.assertEquals(est.numNulls, 0);

        VarcharLiteral l2 = new VarcharLiteral("abcdefghij");
        est = ExpressionEstimation.estimate(l2, stats);
        Assertions.assertEquals(est.ndv, 1);
        Assertions.assertEquals(est.avgSizeByte, 10);
        Assertions.assertEquals(est.numNulls, 0);

        DoubleLiteral l3 = new DoubleLiteral(0.01);
        est = ExpressionEstimation.estimate(l3, stats);
        Assertions.assertEquals(est.ndv, 1);
        Assertions.assertEquals(est.avgSizeByte, 8);
        Assertions.assertEquals(est.numNulls, 0);

        DateV2Literal l4 = new DateV2Literal("2024-09-10");
        est = ExpressionEstimation.estimate(l4, stats);
        Assertions.assertEquals(est.ndv, 1);
        Assertions.assertEquals(est.avgSizeByte, 4);
        Assertions.assertEquals(est.numNulls, 0);

        DateTimeLiteral l5 = new DateTimeLiteral("2024-09-10 00:00:00");
        est = ExpressionEstimation.estimate(l5, stats);
        Assertions.assertEquals(est.ndv, 1);
        Assertions.assertEquals(est.avgSizeByte, 16);
        Assertions.assertEquals(est.numNulls, 0);

        BooleanLiteral l6 = BooleanLiteral.TRUE;
        est = ExpressionEstimation.estimate(l6, stats);
        Assertions.assertEquals(est.ndv, 1);
        Assertions.assertEquals(est.avgSizeByte, 1);
        Assertions.assertEquals(est.numNulls, 0);

        DecimalLiteral l7 = new DecimalLiteral(BigDecimal.valueOf(2024.0928));
        est = ExpressionEstimation.estimate(l7, stats);
        Assertions.assertEquals(est.ndv, 1);
        Assertions.assertEquals(est.avgSizeByte, 16);
        Assertions.assertEquals(est.numNulls, 0);

        NullLiteral l8 = new NullLiteral();
        est = ExpressionEstimation.estimate(l8, stats);
        Assertions.assertEquals(est.ndv, 0);
        Assertions.assertEquals(est.avgSizeByte, 1);
        Assertions.assertEquals(est.numNulls, 1);
    }

    @Test
    public void testThrowException() {
        SlotReference a = new SlotReference("a", StringType.INSTANCE);
        Cast cast = new Cast(a, DateType.INSTANCE);
        // do not throw any exception
        ColumnStatistic est = ExpressionEstimation.estimate(cast, null);
        Assertions.assertTrue(est.isUnKnown());
    }

    // OR(a > 1, b < 2)
    // a: 100 rows, 10 nulls; b: 100 rows, 20 nulls
    // OR is null only when BOTH operands are null: P(null_a) * P(null_b) * rowCount
    // = (10/100) * (20/100) * 100 = 2.0
    @Test
    public void testOrNullPropagation() {
        SlotReference a = new SlotReference("a", IntegerType.INSTANCE);
        SlotReference b = new SlotReference("b", IntegerType.INSTANCE);
        Map<Expression, ColumnStatistic> slotStats = new HashMap<>();
        slotStats.put(a, new ColumnStatisticBuilder().setNdv(50).setAvgSizeByte(4)
                .setNumNulls(10).setMinValue(0).setMaxValue(100).build());
        slotStats.put(b, new ColumnStatisticBuilder().setNdv(50).setAvgSizeByte(4)
                .setNumNulls(20).setMinValue(0).setMaxValue(100).build());
        Statistics stats = new Statistics(100, slotStats);

        Or or = new Or(new GreaterThan(a, new DoubleLiteral(1.0)),
                new LessThan(b, new DoubleLiteral(2.0)));
        ColumnStatistic est = ExpressionEstimation.estimate(or, stats);

        Assertions.assertEquals(2, est.ndv);
        // (10/100) * (20/100) * 100 = 2.0
        Assertions.assertEquals(2.0, est.numNulls, 1e-6);
    }

    // AND(a > 1, b < 2)
    // a: 100 rows, 10 nulls; b: 100 rows, 20 nulls
    // AND is null when at least one operand is null:
    // P(null) = 1 - (1 - 10/100) * (1 - 20/100) = 1 - 0.9 * 0.8 = 0.28 -> numNulls = 28.0
    @Test
    public void testAndNullPropagation() {
        SlotReference a = new SlotReference("a", IntegerType.INSTANCE);
        SlotReference b = new SlotReference("b", IntegerType.INSTANCE);
        Map<Expression, ColumnStatistic> slotStats = new HashMap<>();
        slotStats.put(a, new ColumnStatisticBuilder().setNdv(50).setAvgSizeByte(4)
                .setNumNulls(10).setMinValue(0).setMaxValue(100).build());
        slotStats.put(b, new ColumnStatisticBuilder().setNdv(50).setAvgSizeByte(4)
                .setNumNulls(20).setMinValue(0).setMaxValue(100).build());
        Statistics stats = new Statistics(100, slotStats);

        And and = new And(new GreaterThan(a, new DoubleLiteral(1.0)),
                new LessThan(b, new DoubleLiteral(2.0)));
        ColumnStatistic est = ExpressionEstimation.estimate(and, stats);

        Assertions.assertEquals(2, est.ndv);
        // 1 - (1 - 0.1) * (1 - 0.2) = 0.28 -> 28.0
        Assertions.assertEquals(28.0, est.numNulls, 1e-6);
    }

    // OR with no nulls: result should have 0 numNulls
    @Test
    public void testOrNoNulls() {
        SlotReference a = new SlotReference("a", IntegerType.INSTANCE);
        SlotReference b = new SlotReference("b", IntegerType.INSTANCE);
        Map<Expression, ColumnStatistic> slotStats = new HashMap<>();
        slotStats.put(a, new ColumnStatisticBuilder().setNdv(50).setAvgSizeByte(4)
                .setNumNulls(0).setMinValue(0).setMaxValue(100).build());
        slotStats.put(b, new ColumnStatisticBuilder().setNdv(50).setAvgSizeByte(4)
                .setNumNulls(0).setMinValue(0).setMaxValue(100).build());
        Statistics stats = new Statistics(100, slotStats);

        Or or = new Or(new GreaterThan(a, new DoubleLiteral(1.0)),
                new LessThan(b, new DoubleLiteral(2.0)));
        ColumnStatistic est = ExpressionEstimation.estimate(or, stats);

        Assertions.assertEquals(2, est.ndv);
        Assertions.assertEquals(0.0, est.numNulls, 1e-6);
    }

    // AND with no nulls: result should have 0 numNulls
    @Test
    public void testAndNoNulls() {
        SlotReference a = new SlotReference("a", IntegerType.INSTANCE);
        SlotReference b = new SlotReference("b", IntegerType.INSTANCE);
        Map<Expression, ColumnStatistic> slotStats = new HashMap<>();
        slotStats.put(a, new ColumnStatisticBuilder().setNdv(50).setAvgSizeByte(4)
                .setNumNulls(0).setMinValue(0).setMaxValue(100).build());
        slotStats.put(b, new ColumnStatisticBuilder().setNdv(50).setAvgSizeByte(4)
                .setNumNulls(0).setMinValue(0).setMaxValue(100).build());
        Statistics stats = new Statistics(100, slotStats);

        And and = new And(new GreaterThan(a, new DoubleLiteral(1.0)),
                new LessThan(b, new DoubleLiteral(2.0)));
        ColumnStatistic est = ExpressionEstimation.estimate(and, stats);

        Assertions.assertEquals(2, est.ndv);
        Assertions.assertEquals(0.0, est.numNulls, 1e-6);
    }
}
