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

import org.apache.doris.analysis.PartitionValue;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.ListPartitionItem;
import org.apache.doris.catalog.PartitionItem;
import org.apache.doris.catalog.PartitionKey;
import org.apache.doris.catalog.PrimitiveType;
import org.apache.doris.catalog.RangePartitionItem;
import org.apache.doris.catalog.Type;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.Pair;
import org.apache.doris.nereids.CascadesContext;
import org.apache.doris.nereids.rules.expression.ExpressionRewriteContext;
import org.apache.doris.nereids.rules.expression.rules.ColumnRange;
import org.apache.doris.nereids.rules.expression.rules.OneListPartitionEvaluator;
import org.apache.doris.nereids.rules.expression.rules.OnePartitionEvaluator;
import org.apache.doris.nereids.rules.expression.rules.OneRangePartitionEvaluator;
import org.apache.doris.nereids.rules.expression.rules.PartitionPruner;
import org.apache.doris.nereids.rules.expression.rules.PartitionPruner.PartitionPruneResult;
import org.apache.doris.nereids.rules.expression.rules.PartitionPruner.PartitionTableType;
import org.apache.doris.nereids.trees.expressions.And;
import org.apache.doris.nereids.trees.expressions.EqualTo;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.GreaterThan;
import org.apache.doris.nereids.trees.expressions.GreaterThanEqual;
import org.apache.doris.nereids.trees.expressions.InPredicate;
import org.apache.doris.nereids.trees.expressions.IsNull;
import org.apache.doris.nereids.trees.expressions.LessThan;
import org.apache.doris.nereids.trees.expressions.Not;
import org.apache.doris.nereids.trees.expressions.Or;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.functions.RangeInferable;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Abs;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Coalesce;
import org.apache.doris.nereids.trees.expressions.functions.scalar.MonthsAdd;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Year;
import org.apache.doris.nereids.trees.expressions.functions.scalar.YearsAdd;
import org.apache.doris.nereids.trees.expressions.functions.scalar.YearsSub;
import org.apache.doris.nereids.trees.expressions.literal.BigIntLiteral;
import org.apache.doris.nereids.trees.expressions.literal.BooleanLiteral;
import org.apache.doris.nereids.trees.expressions.literal.DateTimeV2Literal;
import org.apache.doris.nereids.trees.expressions.literal.DateV2Literal;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLiteral;
import org.apache.doris.nereids.trees.expressions.literal.Literal;
import org.apache.doris.nereids.trees.expressions.literal.NullLiteral;
import org.apache.doris.nereids.trees.expressions.literal.SmallIntLiteral;
import org.apache.doris.nereids.trees.expressions.literal.TimestampTzLiteral;
import org.apache.doris.nereids.types.DateTimeV2Type;
import org.apache.doris.nereids.types.DateV2Type;
import org.apache.doris.nereids.types.IntegerType;
import org.apache.doris.nereids.types.TimeStampTzType;
import org.apache.doris.nereids.types.VarcharType;
import org.apache.doris.nereids.util.ExpressionUtils;
import org.apache.doris.utframe.TestWithFeService;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Range;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;

public class PartitionPrunerTest extends TestWithFeService {
    private Method canBePrunedOutMethod;
    private final Column partitionColumn = new Column("a", PrimitiveType.INT);
    private CascadesContext cascadesContext;
    private final SlotReference slotA = new SlotReference("a", IntegerType.INSTANCE);
    private final SlotReference slotB = new SlotReference("b", IntegerType.INSTANCE);
    private final SlotReference slotC = new SlotReference("c", IntegerType.INSTANCE);
    private final SlotReference slotD = new SlotReference("d", IntegerType.INSTANCE);

    @Override
    protected void runBeforeAll() throws Exception {
        Class<?> clazz = PartitionPruner.class;
        canBePrunedOutMethod = clazz.getDeclaredMethod("canBePrunedOut", Expression.class, OnePartitionEvaluator.class);
        canBePrunedOutMethod.setAccessible(true);
        cascadesContext = createCascadesContext("select * from t1");
    }

    @Test
    public void testCalendarRangeBoundsRetainSafePartitionPruning() throws Exception {
        SlotReference date = new SlotReference("dt", DateTimeV2Type.SYSTEM_DEFAULT);
        Expression month = new MonthsAdd(date, new IntegerLiteral(1));
        Expression year = new YearsAdd(date, new IntegerLiteral(1));
        assertCalendarRangePruned(date, "2023-01-28 10:00:00", "2023-01-31 23:59:59",
                new LessThan(month, new DateTimeV2Literal("2023-02-28 10:00:00")), false);
        assertCalendarRangePruned(date, "2023-01-27 00:00:00", "2023-01-31 00:00:00",
                new GreaterThan(month, new DateTimeV2Literal("2023-02-28 12:00:00")), false);
        assertCalendarRangePruned(date, "2017-01-01 00:00:00", "2018-01-01 00:00:00",
                new GreaterThan(year, new DateTimeV2Literal("2019-01-01 00:00:00")), true);
        assertCalendarRangePruned(date, "2018-01-01 00:00:00", "2019-01-01 00:00:00",
                new GreaterThan(year, new DateTimeV2Literal("2019-01-01 00:00:00")), false);
        assertCalendarRangePruned(date, "2023-01-01 00:00:00", "2023-02-01 00:00:00",
                new EqualTo(month, new DateTimeV2Literal("2023-11-15 10:00:00")), true);
        assertCalendarRangePruned(date, "2023-10-01 00:00:00", "2023-11-01 00:00:00",
                new EqualTo(month, new DateTimeV2Literal("2023-11-15 10:00:00")), false);
    }

    private void assertCalendarRangePruned(SlotReference date, String lower, String upper,
            Expression predicate, boolean expectedPruned) throws Exception {
        List<Column> columns = ImmutableList.of(new Column("dt", date.getDataType().toCatalogDataType()));
        PartitionKey lowerKey = PartitionKey.createPartitionKey(ImmutableList.of(new PartitionValue(lower)), columns);
        PartitionKey upperKey = PartitionKey.createPartitionKey(ImmutableList.of(new PartitionValue(upper)), columns);
        OneRangePartitionEvaluator<String> evaluator = new OneRangePartitionEvaluator<>(
                "p1", ImmutableList.of(date), new RangePartitionItem(Range.closedOpen(lowerKey, upperKey)),
                cascadesContext, 0);
        Pair<Boolean, Boolean> result =
                (Pair<Boolean, Boolean>) canBePrunedOutMethod.invoke(null, predicate, evaluator);
        Assertions.assertEquals(expectedPruned, result.first, predicate.toSql());
    }

    @Test
    public void testTimestampTzYearPruningUsesSessionCalendar() throws Exception {
        String previousZone = connectContext.getSessionVariable().getTimeZone();
        SlotReference date = new SlotReference("ts", TimeStampTzType.of(6));
        try {
            connectContext.getSessionVariable().setTimeZone("+08:00");
            for (int years : new int[] {1, -1}) {
                for (Expression year : Arrays.asList(new YearsAdd(date, new IntegerLiteral(years)),
                        new YearsSub(date, new IntegerLiteral(-years)))) {
                    Expression predicate = new EqualTo(year, new TimestampTzLiteral(TimeStampTzType.of(6),
                            (2024 + years) + "-02-27 16:30:00 +00:00"));
                    // The interior UTC February 28 16:30 is local February 29 00:30.
                    assertCalendarRangePruned(date, "2024-02-28 12:00:00 +00:00", "2024-03-01 00:00:00 +00:00",
                            predicate, false);
                    assertCalendarRangePruned(date, "2024-02-28 12:00:00 +00:00", "2024-02-28 20:00:00 +00:00",
                            predicate, false);
                }
            }
            connectContext.getSessionVariable().setTimeZone("America/New_York");
            for (Expression year : Arrays.asList(new YearsAdd(date, new IntegerLiteral(1)),
                    new YearsSub(date, new IntegerLiteral(-1)))) {
                // The repeated input hour resets the local clock inside this UTC range.
                assertCalendarRangePruned(date, "2024-11-03 05:45:00 +00:00", "2024-11-03 06:45:00 +00:00",
                        new EqualTo(year, new TimestampTzLiteral(TimeStampTzType.of(6),
                                "2025-11-03 06:15:00 +00:00")), false);
                // A target DST gap clamps to the transition but preserves microseconds.
                assertCalendarRangePruned(date, "2023-03-10 07:10:00.900000 +00:00",
                        "2023-03-10 07:50:00.900000 +00:00",
                        new EqualTo(year, new TimestampTzLiteral(TimeStampTzType.of(6),
                                "2024-03-10 07:00:00.100000 +00:00")), false);
            }
        } finally {
            connectContext.getSessionVariable().setTimeZone(previousZone);
        }
    }

    @Test
    public void testRangeInferenceWithoutMonotonicityInterface() throws Exception {
        PartitionKey lower = PartitionKey.createPartitionKey(ImmutableList.of(new PartitionValue("-5")),
                ImmutableList.of(partitionColumn));
        PartitionKey upper = PartitionKey.createPartitionKey(ImmutableList.of(new PartitionValue("11")),
                ImmutableList.of(partitionColumn));
        Expression absolute = new RangeOnlyAbs(slotA);
        for (int value : new int[] {5, 12}) {
            OneRangePartitionEvaluator<String> evaluator = new OneRangePartitionEvaluator<>(
                    "p1", ImmutableList.of(slotA), new RangePartitionItem(Range.closedOpen(lower, upper)),
                    cascadesContext, 0);
            Expression predicate = new EqualTo(absolute, new BigIntLiteral(value));
            Pair<Boolean, Boolean> result =
                    (Pair<Boolean, Boolean>) canBePrunedOutMethod.invoke(null, predicate, evaluator);
            Assertions.assertEquals(value == 12, result.first);
        }
    }

    // Test a range capability that does not implement Monotonic and crosses ABS's turning point.
    private static class RangeOnlyAbs extends Abs implements RangeInferable {
        RangeOnlyAbs(Expression child) {
            super(child);
        }

        @Override
        public int getRangeInputChildIndex() {
            return 0;
        }

        @Override
        public Expression withConstantArgs(Expression literal) {
            return new Abs(literal);
        }

        @Override
        public RangeOnlyAbs withChildren(List<Expression> children) {
            return new RangeOnlyAbs(children.get(0));
        }

        @Override
        public Optional<ColumnRange> inferRange(Literal lower, Literal upper, ExpressionRewriteContext context) {
            long max = Math.max(Math.abs(((IntegerLiteral) lower).getIntValue()),
                    Math.abs(((IntegerLiteral) upper).getIntValue()));
            return Optional.of(ColumnRange.between(new BigIntLiteral(0), new BigIntLiteral(max)));
        }
    }

    // test canBePrunedOut res
    // list partition p1, partition value is 1
    // predicate: a = 1
    @Test
    public void testEqualPredicate()
            throws AnalysisException, InvocationTargetException, IllegalAccessException {
        PartitionValue partitionValue = new PartitionValue("1");
        PartitionKey partitionKey = PartitionKey.createPartitionKey(ImmutableList.of(partitionValue), ImmutableList.of(partitionColumn));
        List<PartitionKey> partitionKeys = ImmutableList.of(partitionKey);
        ListPartitionItem partitionItem = new ListPartitionItem(partitionKeys);
        OneListPartitionEvaluator<String> partitionEvaluator = new OneListPartitionEvaluator<>(
                "p1", ImmutableList.of(slotA), partitionItem, cascadesContext);
        Expression predicate = new EqualTo(slotA, Literal.of(1));
        Pair<Boolean, Boolean> result = (Pair<Boolean, Boolean>) canBePrunedOutMethod.invoke(null, predicate, partitionEvaluator);
        Assertions.assertFalse(result.first);
        Assertions.assertTrue(result.second);
    }

    // list partition p1, partition value is 1, 2
    // predicate: a = 1
    @Test
    public void testEqualPredicate2()
            throws AnalysisException, InvocationTargetException, IllegalAccessException {
        PartitionValue partitionValue1 = new PartitionValue("1");
        PartitionValue partitionValue2 = new PartitionValue("2");
        PartitionKey partitionKey1 = PartitionKey.createPartitionKey(ImmutableList.of(partitionValue1),
                ImmutableList.of(partitionColumn));
        PartitionKey partitionKey2 = PartitionKey.createPartitionKey(ImmutableList.of(partitionValue2),
                ImmutableList.of(partitionColumn));
        List<PartitionKey> partitionKeys = ImmutableList.of(partitionKey1, partitionKey2);
        ListPartitionItem partitionItem = new ListPartitionItem(partitionKeys);
        OneListPartitionEvaluator<String> partitionEvaluator = new OneListPartitionEvaluator<>(
                "p1", ImmutableList.of(slotA), partitionItem, cascadesContext);
        Expression predicate = new EqualTo(slotA, Literal.of(1));
        Pair<Boolean, Boolean> result = (Pair<Boolean, Boolean>) canBePrunedOutMethod.invoke(null, predicate, partitionEvaluator);
        Assertions.assertFalse(result.first);
        Assertions.assertFalse(result.second);
    }

    // list partition p1, partition value is 1
    // predicate: a = 2
    @Test
    public void testEqualPredicate3()
            throws AnalysisException, InvocationTargetException, IllegalAccessException {
        PartitionValue partitionValue = new PartitionValue("1");
        PartitionKey partitionKey = PartitionKey.createPartitionKey(ImmutableList.of(partitionValue), ImmutableList.of(partitionColumn));
        List<PartitionKey> partitionKeys = ImmutableList.of(partitionKey);
        ListPartitionItem partitionItem = new ListPartitionItem(partitionKeys);
        OneListPartitionEvaluator<String> partitionEvaluator = new OneListPartitionEvaluator<>(
                "p1", ImmutableList.of(slotA), partitionItem, cascadesContext);
        Expression predicate = new EqualTo(slotA, Literal.of(2));
        Pair<Boolean, Boolean> result = (Pair<Boolean, Boolean>) canBePrunedOutMethod.invoke(null, predicate, partitionEvaluator);
        Assertions.assertTrue(result.first);
        Assertions.assertFalse(result.second);
    }

    // list partition p1, partition value is 1
    // predicate: a = NULL
    @Test
    public void testNullPredicate()
            throws AnalysisException, InvocationTargetException, IllegalAccessException {
        PartitionValue partitionValue = new PartitionValue("1");
        PartitionKey partitionKey = PartitionKey.createPartitionKey(ImmutableList.of(partitionValue), ImmutableList.of(partitionColumn));
        List<PartitionKey> partitionKeys = ImmutableList.of(partitionKey);
        ListPartitionItem partitionItem = new ListPartitionItem(partitionKeys);
        OneListPartitionEvaluator<String> partitionEvaluator = new OneListPartitionEvaluator<>(
                "p1", ImmutableList.of(slotA), partitionItem, cascadesContext);

        Expression predicate = new EqualTo(slotA, NullLiteral.INSTANCE);
        Pair<Boolean, Boolean> result = (Pair<Boolean, Boolean>) canBePrunedOutMethod.invoke(null, predicate, partitionEvaluator);
        Assertions.assertTrue(result.first);
        Assertions.assertFalse(result.second);
    }

    // list partition p1, partition value is 1, 2, 3
    // predicate: a IN (1, 2)
    @Test
    public void testInPredicate()
            throws AnalysisException, InvocationTargetException, IllegalAccessException {
        PartitionValue partitionValue1 = new PartitionValue("1");
        PartitionValue partitionValue2 = new PartitionValue("2");
        PartitionValue partitionValue3 = new PartitionValue("3");
        PartitionKey partitionKey1 = PartitionKey.createPartitionKey(ImmutableList.of(partitionValue1), ImmutableList.of(partitionColumn));
        PartitionKey partitionKey2 = PartitionKey.createPartitionKey(ImmutableList.of(partitionValue2), ImmutableList.of(partitionColumn));
        PartitionKey partitionKey3 = PartitionKey.createPartitionKey(ImmutableList.of(partitionValue3), ImmutableList.of(partitionColumn));
        List<PartitionKey> partitionKeys = ImmutableList.of(partitionKey1, partitionKey2, partitionKey3);
        ListPartitionItem partitionItem = new ListPartitionItem(partitionKeys);
        OneListPartitionEvaluator<String> partitionEvaluator = new OneListPartitionEvaluator<>(
                "p1", ImmutableList.of(slotA), partitionItem, cascadesContext);

        Expression predicate = new InPredicate(slotA, ImmutableList.of(Literal.of(1), Literal.of(2)));
        Pair<Boolean, Boolean> result = (Pair<Boolean, Boolean>) canBePrunedOutMethod.invoke(null, predicate, partitionEvaluator);
        Assertions.assertFalse(result.first);
        Assertions.assertFalse(result.second);
    }

    // list partition p1, partition value is 1, 2
    // predicate: a IN (1, 2)
    @Test
    public void testInPredicateExactMatch()
            throws AnalysisException, InvocationTargetException, IllegalAccessException {
        PartitionValue partitionValue1 = new PartitionValue("1");
        PartitionValue partitionValue2 = new PartitionValue("2");
        PartitionKey partitionKey1 = PartitionKey.createPartitionKey(ImmutableList.of(partitionValue1), ImmutableList.of(partitionColumn));
        PartitionKey partitionKey2 = PartitionKey.createPartitionKey(ImmutableList.of(partitionValue2), ImmutableList.of(partitionColumn));
        List<PartitionKey> partitionKeys = ImmutableList.of(partitionKey1, partitionKey2);
        ListPartitionItem partitionItem = new ListPartitionItem(partitionKeys);
        OneListPartitionEvaluator<String> partitionEvaluator = new OneListPartitionEvaluator<>(
                "p1", ImmutableList.of(slotA), partitionItem, cascadesContext);

        Expression predicate = new InPredicate(slotA, ImmutableList.of(Literal.of(1), Literal.of(2)));
        Pair<Boolean, Boolean> result = (Pair<Boolean, Boolean>) canBePrunedOutMethod.invoke(null, predicate, partitionEvaluator);
        Assertions.assertFalse(result.first);
        Assertions.assertTrue(result.second);
    }


    // list partition p1, partition value (1, "a"), (2, "b")
    // predicate: a = 1 AND b = "a"
    @Test
    public void testMultiColumnPartition()
            throws AnalysisException, InvocationTargetException, IllegalAccessException {
        Column partitionColumn2 = new Column("b", PrimitiveType.VARCHAR);
        SlotReference slot2 = new SlotReference("b", VarcharType.createVarcharType(10));

        PartitionValue partitionValue1a = new PartitionValue("1");
        PartitionValue partitionValue1b = new PartitionValue("a");
        PartitionValue partitionValue2a = new PartitionValue("2");
        PartitionValue partitionValue2b = new PartitionValue("b");

        PartitionKey partitionKey1 = PartitionKey.createPartitionKey(
                ImmutableList.of(partitionValue1a, partitionValue1b),
                ImmutableList.of(partitionColumn, partitionColumn2));
        PartitionKey partitionKey2 = PartitionKey.createPartitionKey(
                ImmutableList.of(partitionValue2a, partitionValue2b),
                ImmutableList.of(partitionColumn, partitionColumn2));

        List<PartitionKey> partitionKeys = ImmutableList.of(partitionKey1, partitionKey2);
        ListPartitionItem partitionItem = new ListPartitionItem(partitionKeys);

        OneListPartitionEvaluator<String> partitionEvaluator = new OneListPartitionEvaluator<>(
                "p1", ImmutableList.of(slotA, slot2), partitionItem, cascadesContext);

        Expression predicate = new And(
                new EqualTo(slotA, Literal.of(1)),
                new EqualTo(slot2, Literal.of("a"))
        );
        Pair<Boolean, Boolean> result = (Pair<Boolean, Boolean>) canBePrunedOutMethod.invoke(null, predicate, partitionEvaluator);
        Assertions.assertFalse(result.first);
        Assertions.assertFalse(result.second);
    }

    // list partition p1, partition value is 1, 2
    // predicate: a = 1 OR a = 3
    @Test
    public void testOrPredicate()
            throws AnalysisException, InvocationTargetException, IllegalAccessException {
        PartitionValue partitionValue1 = new PartitionValue("1");
        PartitionValue partitionValue2 = new PartitionValue("2");
        PartitionKey partitionKey1 = PartitionKey.createPartitionKey(ImmutableList.of(partitionValue1), ImmutableList.of(partitionColumn));
        PartitionKey partitionKey2 = PartitionKey.createPartitionKey(ImmutableList.of(partitionValue2), ImmutableList.of(partitionColumn));
        List<PartitionKey> partitionKeys = ImmutableList.of(partitionKey1, partitionKey2);
        ListPartitionItem partitionItem = new ListPartitionItem(partitionKeys);
        OneListPartitionEvaluator<String> partitionEvaluator = new OneListPartitionEvaluator<>(
                "p1", ImmutableList.of(slotA), partitionItem, cascadesContext);

        Expression predicate = new Or(
                new EqualTo(slotA, Literal.of(1)),
                new EqualTo(slotA, Literal.of(3))
        );
        Pair<Boolean, Boolean> result = (Pair<Boolean, Boolean>) canBePrunedOutMethod.invoke(null, predicate, partitionEvaluator);
        Assertions.assertFalse(result.first);
        Assertions.assertFalse(result.second);
    }

    // list partition p1, partition value is 1
    // predicate: NOT (a = 1)
    @Test
    public void testNotPredicate()
            throws AnalysisException, InvocationTargetException, IllegalAccessException {
        PartitionValue partitionValue = new PartitionValue("1");
        PartitionKey partitionKey = PartitionKey.createPartitionKey(ImmutableList.of(partitionValue), ImmutableList.of(partitionColumn));
        List<PartitionKey> partitionKeys = ImmutableList.of(partitionKey);
        ListPartitionItem partitionItem = new ListPartitionItem(partitionKeys);
        OneListPartitionEvaluator<String> partitionEvaluator = new OneListPartitionEvaluator<>(
                "p1", ImmutableList.of(slotA), partitionItem, cascadesContext);

        Expression predicate = new Not(new EqualTo(slotA, Literal.of(1)));
        Pair<Boolean, Boolean> result = (Pair<Boolean, Boolean>) canBePrunedOutMethod.invoke(null, predicate, partitionEvaluator);
        Assertions.assertTrue(result.first);
        Assertions.assertFalse(result.second);
    }

    // list partition p1, partition value is 1, 2, 3
    // predicate: a > 2
    @Test
    public void testGreaterThanPredicate()
            throws AnalysisException, InvocationTargetException, IllegalAccessException {
        PartitionValue partitionValue1 = new PartitionValue("1");
        PartitionValue partitionValue2 = new PartitionValue("2");
        PartitionValue partitionValue3 = new PartitionValue("3");
        PartitionKey partitionKey1 = PartitionKey.createPartitionKey(ImmutableList.of(partitionValue1), ImmutableList.of(partitionColumn));
        PartitionKey partitionKey2 = PartitionKey.createPartitionKey(ImmutableList.of(partitionValue2), ImmutableList.of(partitionColumn));
        PartitionKey partitionKey3 = PartitionKey.createPartitionKey(ImmutableList.of(partitionValue3), ImmutableList.of(partitionColumn));
        List<PartitionKey> partitionKeys = ImmutableList.of(partitionKey1, partitionKey2, partitionKey3);
        ListPartitionItem partitionItem = new ListPartitionItem(partitionKeys);
        OneListPartitionEvaluator<String> partitionEvaluator = new OneListPartitionEvaluator<>(
                "p1", ImmutableList.of(slotA), partitionItem, cascadesContext);

        Expression predicate = new GreaterThan(slotA, Literal.of(2));
        Pair<Boolean, Boolean> result = (Pair<Boolean, Boolean>) canBePrunedOutMethod.invoke(null, predicate, partitionEvaluator);
        Assertions.assertFalse(result.first);
        Assertions.assertFalse(result.second);
    }

    // list partition p1, partition value is 1, 2, 3
    // predicate: (a = 1 OR a = 2) AND a > 0
    @Test
    public void testComplexNestedPredicate()
            throws AnalysisException, InvocationTargetException, IllegalAccessException {
        PartitionValue partitionValue1 = new PartitionValue("1");
        PartitionValue partitionValue2 = new PartitionValue("2");
        PartitionValue partitionValue3 = new PartitionValue("3");
        PartitionKey partitionKey1 = PartitionKey.createPartitionKey(ImmutableList.of(partitionValue1), ImmutableList.of(partitionColumn));
        PartitionKey partitionKey2 = PartitionKey.createPartitionKey(ImmutableList.of(partitionValue2), ImmutableList.of(partitionColumn));
        PartitionKey partitionKey3 = PartitionKey.createPartitionKey(ImmutableList.of(partitionValue3), ImmutableList.of(partitionColumn));
        List<PartitionKey> partitionKeys = ImmutableList.of(partitionKey1, partitionKey2, partitionKey3);
        ListPartitionItem partitionItem = new ListPartitionItem(partitionKeys);
        OneListPartitionEvaluator<String> partitionEvaluator = new OneListPartitionEvaluator<>(
                "p1", ImmutableList.of(slotA), partitionItem, cascadesContext);

        Expression predicate = new And(
                new Or(
                        new EqualTo(slotA, Literal.of(1)),
                        new EqualTo(slotA, Literal.of(2))
                ),
                new GreaterThan(slotA, Literal.of(0))
        );
        Pair<Boolean, Boolean> result = (Pair<Boolean, Boolean>) canBePrunedOutMethod.invoke(null, predicate, partitionEvaluator);
        Assertions.assertFalse(result.first);
        Assertions.assertFalse(result.second);
    }

    @Test
    public void testPruneWithResultIgnoresNonPruningPartitionPredicate() throws AnalysisException {
        Map<String, PartitionItem> idToPartitions = ImmutableMap.of(
                "p1", createListPartitionItem("1"),
                "p2", createListPartitionItem("2"));

        PartitionPruneResult<String> result = PartitionPruner.pruneWithResult(
                ImmutableList.of(slotA), new Not(new IsNull(slotA)), idToPartitions, cascadesContext,
                PartitionTableType.OLAP, Optional.empty());

        Assertions.assertEquals(2, result.partitions.size());
        Assertions.assertFalse(result.hasPartitionPredicate);
    }

    @Test
    public void testPruneWithResultMarksEffectivePartitionPredicate() throws AnalysisException {
        Map<String, PartitionItem> idToPartitions = ImmutableMap.of(
                "p1", createListPartitionItem("1"),
                "p2", createListPartitionItem("2"));

        PartitionPruneResult<String> result = PartitionPruner.pruneWithResult(
                ImmutableList.of(slotA), new EqualTo(slotA, Literal.of(1)), idToPartitions, cascadesContext,
                PartitionTableType.OLAP, Optional.empty());

        Assertions.assertEquals(1, result.partitions.size());
        Assertions.assertTrue(result.hasPartitionPredicate);
    }

    /**
     * Verify lower/upper boundary transitions for a three-column partition in both evaluator paths.
     *
     * <p>The low threshold leaves the RANGE coordinate unexpanded, while the high threshold expands
     * it into literals. The witness tuples cover divergence in a suffix coordinate, an exactly equal
     * lower endpoint, and tuples at or beyond the exclusive upper endpoint.
     */
    @Test
    public void testThreeColumnLexicographicRangeBoundaries()
            throws AnalysisException, InvocationTargetException, IllegalAccessException {
        List<Column> columns = ImmutableList.of(
                new Column("a", PrimitiveType.INT),
                new Column("b", PrimitiveType.INT),
                new Column("c", PrimitiveType.INT));
        List<Slot> slots = ImmutableList.of(slotA, slotB, slotC);
        RangePartitionItem partitionItem = createRangePartitionItem(
                columns, new int[] {1, 10, 100}, new int[] {100, 20, 200});

        for (int expandThreshold : new int[] {1, 200}) {
            assertRangeTuplePruned(partitionItem, slots, expandThreshold, false, 1, 11, 50);
            assertRangeTuplePruned(partitionItem, slots, expandThreshold, false, 100, 19, 250);
            assertRangeTuplePruned(partitionItem, slots, expandThreshold, false, 100, 20, 199);
            assertRangeTuplePruned(partitionItem, slots, expandThreshold, false, 1, 10, 100);

            assertRangeTuplePruned(partitionItem, slots, expandThreshold, true, 1, 10, 99);
            assertRangeTuplePruned(partitionItem, slots, expandThreshold, true, 100, 20, 200);
            assertRangeTuplePruned(partitionItem, slots, expandThreshold, true, 100, 20, 250);
        }
    }

    /**
     * Verify that only the first unresolved coordinate receives a lexicographic endpoint constraint.
     *
     * <p>Four columns exercise divergence at the first, middle, and final coordinates. Extreme suffix
     * values demonstrate that once an earlier coordinate differs, later columns are intentionally
     * unbounded; exact-prefix cases verify inclusive lower and exclusive upper semantics at the end.
     */
    @Test
    public void testFourColumnLexicographicRangeBoundaries()
            throws AnalysisException, InvocationTargetException, IllegalAccessException {
        List<Column> columns = ImmutableList.of(
                new Column("a", PrimitiveType.INT),
                new Column("b", PrimitiveType.INT),
                new Column("c", PrimitiveType.INT),
                new Column("d", PrimitiveType.INT));
        List<Slot> slots = ImmutableList.of(slotA, slotB, slotC, slotD);
        RangePartitionItem partitionItem = createRangePartitionItem(
                columns, new int[] {1, 10, 100, 1000}, new int[] {4, 20, 200, 2000});

        for (int expandThreshold : new int[] {1, 10}) {
            // Once an earlier column diverges, all suffix columns are unbounded.
            assertRangeTuplePruned(partitionItem, slots, expandThreshold, false, 2, -1000, -1000, -1000);
            assertRangeTuplePruned(partitionItem, slots, expandThreshold, false, 3, 9999, 9999, 9999);
            assertRangeTuplePruned(partitionItem, slots, expandThreshold, false, 1, 11, -1, -1);
            assertRangeTuplePruned(partitionItem, slots, expandThreshold, false, 4, 19, 9999, 9999);
            assertRangeTuplePruned(partitionItem, slots, expandThreshold, false, 1, 10, 101, -1);
            assertRangeTuplePruned(partitionItem, slots, expandThreshold, false, 4, 20, 199, 9999);

            // An equal prefix leaves the final column to decide the inclusive lower and exclusive upper bounds.
            assertRangeTuplePruned(partitionItem, slots, expandThreshold, false, 1, 10, 100, 1000);
            assertRangeTuplePruned(partitionItem, slots, expandThreshold, false, 4, 20, 200, 1999);
            assertRangeTuplePruned(partitionItem, slots, expandThreshold, true, 1, 10, 100, 999);
            assertRangeTuplePruned(partitionItem, slots, expandThreshold, true, 4, 20, 200, 2000);
            assertRangeTuplePruned(partitionItem, slots, expandThreshold, true, 4, 20, 200, 2001);
        }
    }

    /**
     * A range copied only from the partition projection must not become part of a predicate result.
     *
     * <p>This is the reduced tree produced by the Date-IN partition-pruning rewrite for
     * {@code NOT(date(c) IN (day2, day3))}. For expanded {@code a = 1}, the predicate constrains only
     * {@code c}; injecting the default {@code b >= 10} range would let {@code NOT} complement it and
     * incorrectly turn the entire partition into false.
     */
    @Test
    public void testNotDoesNotComplementDefaultOnlySuffixRange()
            throws AnalysisException, InvocationTargetException, IllegalAccessException {
        List<Column> columns = ImmutableList.of(
                new Column("a", PrimitiveType.INT),
                new Column("b", PrimitiveType.INT),
                new Column("c", PrimitiveType.INT));
        List<Slot> slots = ImmutableList.of(slotA, slotB, slotC);
        RangePartitionItem partitionItem = createRangePartitionItem(
                columns, new int[] {1, 10, 1}, new int[] {2, 20, 4});
        Expression predicate = new Not(new Or(
                new And(new GreaterThanEqual(slotC, Literal.of(2)), new LessThan(slotC, Literal.of(3))),
                new And(new GreaterThanEqual(slotC, Literal.of(3)), new LessThan(slotC, Literal.of(4)))));
        OneRangePartitionEvaluator<String> evaluator = new OneRangePartitionEvaluator<>(
                "p1", slots, partitionItem, cascadesContext, 200);

        Pair<Boolean, Boolean> result =
                (Pair<Boolean, Boolean>) canBePrunedOutMethod.invoke(null, predicate, evaluator);

        Assertions.assertFalse(result.first);
    }

    /**
     * The MIN_VALUE partition of a nullable DATE column holds the NULL rows. A range small enough to be
     * expanded into literals must still keep it for {@code IS NULL}.
     */
    @Test
    public void testIsNullKeepsExpandableMinValueDatePartition()
            throws AnalysisException, InvocationTargetException, IllegalAccessException {
        Column column = new Column("d", Type.DATEV2, false, null, true, null, "");
        SlotReference nullableSlot = new SlotReference("d", DateV2Type.INSTANCE, true);
        SlotReference notNullSlot = new SlotReference("d", DateV2Type.INSTANCE, false);
        for (String upper : new String[] {"0000-01-02", "0000-01-08"}) {
            PartitionKey lowerKey = PartitionKey.createPartitionKey(
                    ImmutableList.of(new PartitionValue("0000-01-01")), ImmutableList.of(column));
            PartitionKey upperKey = PartitionKey.createPartitionKey(
                    ImmutableList.of(new PartitionValue(upper)), ImmutableList.of(column));
            Assertions.assertTrue(lowerKey.isMinValue());
            RangePartitionItem item = new RangePartitionItem(Range.closedOpen(lowerKey, upperKey));

            Assertions.assertFalse(isPrunedOut(new IsNull(nullableSlot), nullableSlot, item), upper);
            Assertions.assertFalse(isPrunedOut(new Not(new IsNull(nullableSlot)), nullableSlot, item), upper);
            Assertions.assertTrue(isPrunedOut(
                    new EqualTo(nullableSlot, new DateV2Literal("2024-01-01")), nullableSlot, item), upper);
            Assertions.assertFalse(isPrunedOut(
                    new EqualTo(nullableSlot, new DateV2Literal("0000-01-01")), nullableSlot, item), upper);
            // A NOT NULL column has no NULL rows to keep.
            Assertions.assertTrue(isPrunedOut(new IsNull(notNullSlot), notNullSlot, item), upper);
        }
    }

    /**
     * A function over the nullable slot of the MIN_VALUE partition is NULL on the NULL rows, so a one-value
     * inferred range, e.g. YEAR(d) in [0, 0] for [MIN_VALUE, '0000-01-02'), must not replace it with a literal.
     */
    @Test
    public void testNullableFunctionWithSingletonRangeKeepsMinValueDatePartition()
            throws AnalysisException, InvocationTargetException, IllegalAccessException {
        Column column = new Column("d", Type.DATEV2, false, null, true, null, "");
        SlotReference nullableSlot = new SlotReference("d", DateV2Type.INSTANCE, true);
        SlotReference notNullSlot = new SlotReference("d", DateV2Type.INSTANCE, false);
        SmallIntLiteral minusOne = new SmallIntLiteral((short) -1);
        // a one-day, a one-week and a one-month range: YEAR(d) is 0 on every non-NULL value of each
        for (String upper : new String[] {"0000-01-02", "0000-01-08", "0000-02-01"}) {
            PartitionKey lowerKey = PartitionKey.createPartitionKey(
                    ImmutableList.of(new PartitionValue("0000-01-01")), ImmutableList.of(column));
            PartitionKey upperKey = PartitionKey.createPartitionKey(
                    ImmutableList.of(new PartitionValue(upper)), ImmutableList.of(column));
            Assertions.assertTrue(lowerKey.isMinValue());
            RangePartitionItem item = new RangePartitionItem(Range.closedOpen(lowerKey, upperKey));

            Year year = new Year(nullableSlot);
            Assertions.assertFalse(isPrunedOut(
                    new EqualTo(new Coalesce(year, minusOne), minusOne), nullableSlot, item), upper);
            Assertions.assertFalse(isPrunedOut(new IsNull(year), nullableSlot, item), upper);
            Assertions.assertFalse(isPrunedOut(new Not(new IsNull(year)), nullableSlot, item), upper);
            // the inferred range still prunes a predicate that no row of the partition can satisfy
            Assertions.assertFalse(isPrunedOut(
                    new EqualTo(year, new SmallIntLiteral((short) 0)), nullableSlot, item), upper);
            Assertions.assertTrue(isPrunedOut(
                    new EqualTo(year, new SmallIntLiteral((short) 2024)), nullableSlot, item), upper);
        }

        // A NOT NULL column has no NULL rows: its one-day range expands to '0000-01-01' and YEAR folds to 0.
        PartitionKey lowerKey = PartitionKey.createPartitionKey(
                ImmutableList.of(new PartitionValue("0000-01-01")), ImmutableList.of(column));
        PartitionKey upperKey = PartitionKey.createPartitionKey(
                ImmutableList.of(new PartitionValue("0000-01-02")), ImmutableList.of(column));
        RangePartitionItem item = new RangePartitionItem(Range.closedOpen(lowerKey, upperKey));
        Assertions.assertTrue(isPrunedOut(
                new EqualTo(new Coalesce(new Year(notNullSlot), minusOne), minusOne), notNullSlot, item));
    }

    /**
     * A comparison that no value of the partition satisfies folds to FALSE, but it is NULL on the NULL rows of
     * the MIN_VALUE partition. That is the same under AND/OR/NOT at the root of a filter, and wrong under any
     * other parent, e.g. {@code (d > '2025-01-01') IS NULL} is TRUE on a NULL row.
     */
    @Test
    public void testNullOfFoldedComparisonKeepsMinValueDatePartition()
            throws AnalysisException, InvocationTargetException, IllegalAccessException {
        Column column = new Column("d", Type.DATEV2, false, null, true, null, "");
        SlotReference nullableSlot = new SlotReference("d", DateV2Type.INSTANCE, true);
        SlotReference notNullSlot = new SlotReference("d", DateV2Type.INSTANCE, false);
        DateV2Literal later = new DateV2Literal("2025-01-01");
        SmallIntLiteral year2024 = new SmallIntLiteral((short) 2024);
        PartitionKey lowerKey = PartitionKey.createPartitionKey(
                ImmutableList.of(new PartitionValue("0000-01-01")), ImmutableList.of(column));
        // a one-day and a one-month NULL partition of AUTO RANGE PARTITION, and a hand-written first partition
        for (String upper : new String[] {"0000-01-02", "0000-02-01", "2020-01-01"}) {
            PartitionKey upperKey = PartitionKey.createPartitionKey(
                    ImmutableList.of(new PartitionValue(upper)), ImmutableList.of(column));
            RangePartitionItem item = new RangePartitionItem(Range.closedOpen(lowerKey, upperKey));

            GreaterThan greater = new GreaterThan(nullableSlot, later);
            Assertions.assertFalse(isPrunedOut(new IsNull(greater), nullableSlot, item), upper);
            Assertions.assertFalse(isPrunedOut(
                    new Coalesce(greater, BooleanLiteral.TRUE), nullableSlot, item), upper);
            Assertions.assertFalse(isPrunedOut(
                    new IsNull(new EqualTo(new Year(nullableSlot), year2024)), nullableSlot, item), upper);
            Assertions.assertFalse(isPrunedOut(
                    new IsNull(new InPredicate(nullableSlot, ImmutableList.of(later))), nullableSlot, item), upper);
            Assertions.assertFalse(isPrunedOut(new IsNull(new Not(greater)), nullableSlot, item), upper);
            Assertions.assertFalse(isPrunedOut(new IsNull(new And(greater,
                    new LessThan(nullableSlot, new DateV2Literal("2026-01-01")))), nullableSlot, item), upper);

            // under AND/OR/NOT at the root NULL filters a row like FALSE does: these still prune
            Assertions.assertTrue(isPrunedOut(greater, nullableSlot, item), upper);
            Assertions.assertTrue(isPrunedOut(
                    new And(greater, new Not(new IsNull(nullableSlot))), nullableSlot, item), upper);
            Assertions.assertTrue(isPrunedOut(
                    new EqualTo(new Year(nullableSlot), year2024), nullableSlot, item), upper);
            // only the predicate that reads NULL is left unevaluated: the rest of the filter still prunes,
            // and NOT does not treat the unevaluated operand as TRUE
            Assertions.assertTrue(isPrunedOut(new And(new IsNull(greater),
                    new EqualTo(nullableSlot, new DateV2Literal("2024-06-01"))), nullableSlot, item), upper);
            Assertions.assertFalse(isPrunedOut(new Not(new And(new IsNull(greater),
                    new LessThan(nullableSlot, new DateV2Literal("2026-01-01")))), nullableSlot, item), upper);
            // a NOT NULL column has no NULL row
            Assertions.assertTrue(isPrunedOut(
                    new IsNull(new GreaterThan(notNullSlot, later)), notNullSlot, item), upper);
        }

        // a partition that does not start at MIN_VALUE holds no NULL row
        PartitionKey lower2020 = PartitionKey.createPartitionKey(
                ImmutableList.of(new PartitionValue("2020-01-01")), ImmutableList.of(column));
        PartitionKey upper2021 = PartitionKey.createPartitionKey(
                ImmutableList.of(new PartitionValue("2021-01-01")), ImmutableList.of(column));
        Assertions.assertTrue(isPrunedOut(new IsNull(new GreaterThan(nullableSlot, later)), nullableSlot,
                new RangePartitionItem(Range.closedOpen(lower2020, upper2021))));

        // [(10, '2020-01-01'), (20, '2020-01-01')) holds (20, NULL): NULL sorts below every value of d
        List<Column> columns = ImmutableList.of(new Column("a", PrimitiveType.INT), column);
        PartitionKey lowerTuple = PartitionKey.createPartitionKey(ImmutableList.of(
                new PartitionValue("10"), new PartitionValue("2020-01-01")), columns);
        PartitionKey upperTuple = PartitionKey.createPartitionKey(ImmutableList.of(
                new PartitionValue("20"), new PartitionValue("2020-01-01")), columns);
        OneRangePartitionEvaluator<String> evaluator = new OneRangePartitionEvaluator<>("p1",
                ImmutableList.of(slotA, nullableSlot),
                new RangePartitionItem(Range.closedOpen(lowerTuple, upperTuple)), cascadesContext, 10);
        Expression suffixIsNull = new And(new EqualTo(slotA, Literal.of(20)),
                new IsNull(new GreaterThan(nullableSlot, later)));
        Assertions.assertFalse(
                ((Pair<Boolean, Boolean>) canBePrunedOutMethod.invoke(null, suffixIsNull, evaluator)).first);
    }

    private boolean isPrunedOut(Expression predicate, Slot slot, RangePartitionItem item)
            throws InvocationTargetException, IllegalAccessException {
        OneRangePartitionEvaluator<String> evaluator = new OneRangePartitionEvaluator<>(
                "p1", ImmutableList.of(slot), item, cascadesContext, 10);
        Pair<Boolean, Boolean> result =
                (Pair<Boolean, Boolean>) canBePrunedOutMethod.invoke(null, predicate, evaluator);
        return result.first;
    }

    /**
     * Invalid expander/evaluator states fail in fe_debug but conservatively keep the partition in production.
     */
    @Test
    public void testInvalidConstInputUsesFeDebugPolicy() throws Exception {
        List<Column> columns = ImmutableList.of(
                new Column("a", PrimitiveType.INT),
                new Column("b", PrimitiveType.INT));
        List<Slot> slots = ImmutableList.of(slotA, slotB);
        RangePartitionItem partitionItem = createRangePartitionItem(
                columns, new int[] {1, 10}, new int[] {1, 20});
        Expression predicate = new EqualTo(slotA, Literal.of(2));
        boolean oldFeDebug = connectContext.getSessionVariable().feDebug;
        try {
            connectContext.getSessionVariable().feDebug = false;
            OneRangePartitionEvaluator<String> productionEvaluator =
                    createEvaluatorWithNonLiteralConstInput(partitionItem, slots);
            Pair<Boolean, Boolean> productionResult = (Pair<Boolean, Boolean>) canBePrunedOutMethod.invoke(
                    null, predicate, productionEvaluator);
            Assertions.assertFalse(productionResult.first);

            connectContext.getSessionVariable().feDebug = true;
            OneRangePartitionEvaluator<String> debugEvaluator =
                    createEvaluatorWithNonLiteralConstInput(partitionItem, slots);
            InvocationTargetException exception = Assertions.assertThrows(InvocationTargetException.class,
                    () -> canBePrunedOutMethod.invoke(null, predicate, debugEvaluator));
            Assertions.assertInstanceOf(
                    org.apache.doris.nereids.exceptions.AnalysisException.class, exception.getCause());
        } finally {
            connectContext.getSessionVariable().feDebug = oldFeDebug;
        }
    }

    private OneRangePartitionEvaluator<String> createEvaluatorWithNonLiteralConstInput(
            RangePartitionItem partitionItem, List<Slot> slots) throws ReflectiveOperationException {
        OneRangePartitionEvaluator<String> evaluator = new OneRangePartitionEvaluator<>(
                "p1", slots, partitionItem, cascadesContext, 200);
        Field inputsField = OneRangePartitionEvaluator.class.getDeclaredField("inputs");
        inputsField.setAccessible(true);
        inputsField.set(evaluator, ImmutableList.of(ImmutableList.of(slotA, slotB)));
        return evaluator;
    }

    /**
     * Evaluate an equality predicate for one tuple and assert whether the partition is pruned.
     *
     * @param partitionItem composite RANGE partition under test
     * @param slots partition slots in tuple order
     * @param expandThreshold threshold selecting expanded or unexpanded evaluator inputs
     * @param expectedPruned expected result from {@code PartitionPruner.canBePrunedOut}
     * @param values tuple values used to build one equality per partition slot
     */
    private void assertRangeTuplePruned(RangePartitionItem partitionItem, List<Slot> slots,
            int expandThreshold, boolean expectedPruned, int... values)
            throws InvocationTargetException, IllegalAccessException {
        ImmutableList.Builder<Expression> equalities = ImmutableList.builderWithExpectedSize(values.length);
        for (int i = 0; i < values.length; i++) {
            equalities.add(new EqualTo(slots.get(i), Literal.of(values[i])));
        }
        Expression predicate = ExpressionUtils.and(equalities.build());
        OneRangePartitionEvaluator<String> evaluator = new OneRangePartitionEvaluator<>(
                "p1", slots, partitionItem, cascadesContext, expandThreshold);
        Pair<Boolean, Boolean> result =
                (Pair<Boolean, Boolean>) canBePrunedOutMethod.invoke(null, predicate, evaluator);
        Assertions.assertEquals(expectedPruned, result.first,
                "tuple=" + Arrays.toString(values) + ", expandThreshold=" + expandThreshold);
    }

    /**
     * Construct a closed-open composite RANGE partition from integer tuple endpoints.
     *
     * @param columns partition columns in key order
     * @param lowerValues inclusive lower endpoint values
     * @param upperValues exclusive upper endpoint values
     * @return partition item representing {@code [lowerValues, upperValues)}
     * @throws AnalysisException if an endpoint cannot be converted to a typed partition key
     */
    private RangePartitionItem createRangePartitionItem(
            List<Column> columns, int[] lowerValues, int[] upperValues) throws AnalysisException {
        ImmutableList.Builder<PartitionValue> lower = ImmutableList.builderWithExpectedSize(lowerValues.length);
        ImmutableList.Builder<PartitionValue> upper = ImmutableList.builderWithExpectedSize(upperValues.length);
        for (int value : lowerValues) {
            lower.add(new PartitionValue(Integer.toString(value)));
        }
        for (int value : upperValues) {
            upper.add(new PartitionValue(Integer.toString(value)));
        }
        PartitionKey lowerKey = PartitionKey.createPartitionKey(lower.build(), columns);
        PartitionKey upperKey = PartitionKey.createPartitionKey(upper.build(), columns);
        return new RangePartitionItem(Range.closedOpen(lowerKey, upperKey));
    }

    private ListPartitionItem createListPartitionItem(String... values) throws AnalysisException {
        ImmutableList.Builder<PartitionKey> partitionKeys = ImmutableList.builder();
        for (String value : values) {
            PartitionValue partitionValue = new PartitionValue(value);
            partitionKeys.add(PartitionKey.createPartitionKey(
                    ImmutableList.of(partitionValue), ImmutableList.of(partitionColumn)));
        }
        return new ListPartitionItem(partitionKeys.build());
    }
}
