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

package org.apache.doris.connector.lance;

import org.apache.doris.connector.lance.LanceZoneMapPruner.ColumnZoneMapStatistics;
import org.apache.doris.connector.lance.LanceZoneMapPruner.EvaluationContext;
import org.apache.doris.connector.lance.LanceZoneMapPruner.ZoneMapStatistics;
import org.apache.doris.connector.spi.ConnectorType;
import org.apache.doris.connector.spi.pushdown.ConnectorAnd;
import org.apache.doris.connector.spi.pushdown.ConnectorColumnRef;
import org.apache.doris.connector.spi.pushdown.ConnectorComparison;
import org.apache.doris.connector.spi.pushdown.ConnectorExpression;
import org.apache.doris.connector.spi.pushdown.ConnectorIn;
import org.apache.doris.connector.spi.pushdown.ConnectorIsNull;
import org.apache.doris.connector.spi.pushdown.ConnectorLike;
import org.apache.doris.connector.spi.pushdown.ConnectorLiteral;
import org.apache.doris.connector.spi.pushdown.ConnectorOr;

import org.apache.arrow.vector.types.DateUnit;
import org.apache.arrow.vector.types.FloatingPointPrecision;
import org.apache.arrow.vector.types.TimeUnit;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.lance.index.IndexType;
import org.lance.index.scalar.ZoneStats;

import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.AbstractList;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;

/** Predicate results and a row-level oracle for each supported ZoneMap comparison domain. */
class LanceZoneMapPrunerTest {
    private static final ArrowType.Int INTEGER = new ArrowType.Int(64, true);
    private static final ArrowType.FloatingPoint FLOAT = new ArrowType.FloatingPoint(FloatingPointPrecision.SINGLE);
    private static final ArrowType.FloatingPoint DOUBLE = new ArrowType.FloatingPoint(FloatingPointPrecision.DOUBLE);
    private static final ConnectorColumnRef COLUMN = new ConnectorColumnRef("value", ConnectorType.of("STRING"));
    private static final List<ConnectorComparison.Operator> OPERATORS = Arrays.asList(
            ConnectorComparison.Operator.EQ, ConnectorComparison.Operator.EQ_FOR_NULL,
            ConnectorComparison.Operator.LT, ConnectorComparison.Operator.LE,
            ConnectorComparison.Operator.GT, ConnectorComparison.Operator.GE);

    @Test
    void notEqualDoesNotSelectZoneMapColumns() {
        Assertions.assertTrue(selectColumns(Collections.singletonList(Field.notNullable("value", INTEGER)), 1,
                comparison(ConnectorComparison.Operator.NE, ConnectorLiteral.ofLong(7))).isEmpty());
    }

    @Test
    void overCapOrLeavesBudgetForIndependentAnd() {
        List<Field> fields = new ArrayList<>();
        List<ConnectorExpression> arms = new ArrayList<>();
        for (int i = 0; i < 6; i++) {
            fields.add(Field.nullable("c" + i, INTEGER));
            if (i < 5) {
                arms.add(new ConnectorIsNull(column("c" + i), false));
            }
        }
        Assertions.assertEquals(Collections.singleton("c5"), selectColumns(fields, 6,
                new ConnectorAnd(Arrays.asList(new ConnectorOr(arms), new ConnectorIsNull(column("c5"), false)))));
    }

    @Test
    void wideOrSkipsStatisticsBeforeEvaluation() {
        List<ConnectorExpression> arms = new ArrayList<>();
        for (int i = 0; i < 512; i++) {
            arms.add(comparison(ConnectorComparison.Operator.EQ, ConnectorLiteral.ofLong(i)));
        }
        Assertions.assertTrue(selectColumns(Collections.singletonList(Field.nullable("value", INTEGER)), 1,
                new ConnectorOr(arms)).isEmpty());
    }

    @Test
    void evaluationBudgetRetainsUnprovenFragmentsAndResetsForEachPass() {
        Map<Long, List<ZoneStats>> zones = new HashMap<>();
        List<LanceFragmentInfo> fragments = new ArrayList<>();
        for (long id = 1; id <= 3; id++) {
            zones.put(id, Collections.singletonList(new ZoneStats((int) id, 0, 10, 0L, 0L, 0)));
            fragments.add(new LanceFragmentInfo(id, 10, 10));
        }
        ZoneMapStatistics statistics = new ZoneMapStatistics(Collections.singletonMap("value",
                new ColumnZoneMapStatistics("value_zonemap", INTEGER, zones)));
        List<ConnectorExpression> predicates = Collections.singletonList(
                comparison(ConnectorComparison.Operator.EQ, ConnectorLiteral.ofLong(7)));
        Assertions.assertTrue(statistics.pruneFragments(fragments, predicates, 0).prunedFragmentIds.isEmpty());
        Assertions.assertTrue(statistics.pruneFragments(fragments, predicates, 2).prunedFragmentIds.isEmpty());
        Assertions.assertEquals(Collections.singleton(1L),
                statistics.pruneFragments(fragments, predicates, 3).prunedFragmentIds);
        Assertions.assertEquals(Collections.singleton(1L),
                statistics.pruneFragments(fragments, predicates, 3).prunedFragmentIds);
        ConnectorExpression or = new ConnectorOr(Arrays.asList(predicates.get(0),
                comparison(ConnectorComparison.Operator.EQ, ConnectorLiteral.ofLong(8))));
        Assertions.assertTrue(statistics.pruneFragments(fragments, Collections.singletonList(or), 4)
                .prunedFragmentIds.isEmpty(), "A failed OR arm cannot prove that the unfinished arm is false");
        Assertions.assertEquals(new HashSet<>(Arrays.asList(1L, 2L, 3L)),
                statistics.pruneFragments(fragments, predicates, 9).prunedFragmentIds);
    }

    @Test
    void evaluationBudgetChargesEveryInOptionAndZoneVisit() {
        ZoneMapStatistics statistics = new ZoneMapStatistics(Collections.singletonMap("value",
                new ColumnZoneMapStatistics("value_zonemap", INTEGER,
                        Collections.singletonMap(1L, Collections.singletonList(zone(0L, 0L, 0))))));
        ConnectorExpression predicate = new ConnectorIn(COLUMN, Arrays.asList(ConnectorLiteral.ofLong(1),
                ConnectorLiteral.ofLong(2), ConnectorLiteral.ofLong(3)), false);
        List<LanceFragmentInfo> fragments = Collections.singletonList(new LanceFragmentInfo(1, 10, 10));
        Assertions.assertTrue(statistics.pruneFragments(fragments, Collections.singletonList(predicate), 4)
                .prunedFragmentIds.isEmpty());
        Assertions.assertEquals(Collections.singleton(1L),
                statistics.pruneFragments(fragments, Collections.singletonList(predicate), 5).prunedFragmentIds);

        int[] visits = {0};
        List<ZoneStats> manyZones = new AbstractList<ZoneStats>() {
            @Override
            public ZoneStats get(int index) {
                visits[0]++;
                return zone(0L, 0L, 0);
            }

            @Override
            public int size() {
                return 100_000;
            }
        };
        ZoneMapStatistics many = new ZoneMapStatistics(Collections.singletonMap("value",
                new ColumnZoneMapStatistics("value_zonemap", INTEGER, Collections.singletonMap(1L, manyZones))));
        Assertions.assertTrue(many.pruneFragments(fragments, Collections.singletonList(
                comparison(ConnectorComparison.Operator.EQ, ConnectorLiteral.ofLong(7))), 10)
                .prunedFragmentIds.isEmpty());
        Assertions.assertEquals(5, visits[0]);
    }

    @Test
    void emptyStatisticsDoNotVisitFragments() {
        List<LanceFragmentInfo> fragments = new AbstractList<LanceFragmentInfo>() {
            @Override
            public LanceFragmentInfo get(int index) {
                throw new AssertionError("No statistics means no fragment evaluation");
            }

            @Override
            public int size() {
                return 1;
            }
        };
        Assertions.assertSame(LanceZoneMapPruner.FragmentPruningResult.EMPTY,
                ZoneMapStatistics.EMPTY.pruneFragments(fragments,
                        Collections.singletonList(comparison(ConnectorComparison.Operator.EQ,
                                ConnectorLiteral.ofLong(1)))));
    }

    @Test
    void columnSelectionUsesTheSameTypeSupportAsEvaluation() {
        List<ArrowType> supported = Arrays.asList(INTEGER, new ArrowType.Int(32, false), ArrowType.Bool.INSTANCE,
                ArrowType.Utf8.INSTANCE, ArrowType.LargeUtf8.INSTANCE, new ArrowType.Date(DateUnit.DAY),
                timestamp(TimeUnit.SECOND), timestamp(TimeUnit.MILLISECOND), timestamp(TimeUnit.MICROSECOND),
                FLOAT, DOUBLE);
        List<ArrowType> unsupported = Arrays.asList(new ArrowType.Int(64, false),
                new ArrowType.Date(DateUnit.MILLISECOND), timestamp(TimeUnit.NANOSECOND),
                new ArrowType.Timestamp(TimeUnit.MICROSECOND, "UTC"),
                new ArrowType.FloatingPoint(FloatingPointPrecision.HALF), new ArrowType.Decimal(20, 2, 128),
                ArrowType.Binary.INSTANCE, ArrowType.List.INSTANCE);
        for (ArrowType type : supported) {
            Assertions.assertEquals(Collections.singleton("value"), selectColumn(type), type.toString());
        }
        for (ArrowType type : unsupported) {
            Assertions.assertTrue(selectColumn(type).isEmpty(), type.toString());
        }
    }

    @Test
    void orRequiresAnIndexedColumnInEveryArm() {
        List<Field> fields = Arrays.asList(Field.nullable("value", INTEGER), Field.nullable("other", INTEGER));
        ConnectorExpression predicate = new ConnectorOr(Arrays.asList(
                new ConnectorIsNull(COLUMN, false), new ConnectorIsNull(column("other"), false)));
        Assertions.assertTrue(selectColumns(fields, 1, predicate).isEmpty());
    }

    @Test
    void orRequiresSupportedTypesInEveryArm() {
        List<Field> fields = Arrays.asList(Field.nullable("value", INTEGER),
                Field.nullable("other", new ArrowType.Int(64, false)));
        ConnectorExpression predicate = new ConnectorOr(Arrays.asList(
                new ConnectorIsNull(COLUMN, false), new ConnectorIsNull(column("other"), false)));
        Assertions.assertTrue(selectColumns(fields, 2, predicate).isEmpty());
    }

    @Test
    void orExceedingTheColumnBudgetDoesNotReadUselessStatistics() {
        List<Field> fields = new ArrayList<>();
        List<ConnectorExpression> arms = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            fields.add(Field.nullable("c" + i, INTEGER));
            arms.add(new ConnectorIsNull(column("c" + i), false));
        }
        Assertions.assertTrue(selectColumns(fields, 5, new ConnectorOr(arms)).isEmpty());
    }

    @Test
    void unprunableOrDoesNotConsumeIndependentAndColumnBudget() {
        List<Field> fields = new ArrayList<>();
        List<ConnectorExpression> arms = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            fields.add(Field.nullable("c" + i, INTEGER));
            if (i < 4) {
                arms.add(new ConnectorIsNull(column("c" + i), false));
            }
        }
        fields.add(Field.nullable("text", ArrowType.Utf8.INSTANCE));
        arms.add(new ConnectorLike(ConnectorLike.Operator.LIKE, column("text"), ConnectorLiteral.ofString("%x%")));
        ConnectorExpression predicate = new ConnectorAnd(Arrays.asList(new ConnectorOr(arms),
                new ConnectorIsNull(column("c4"), false)));
        Assertions.assertEquals(Collections.singleton("c4"), selectColumns(fields, 5, predicate));
    }

    private static ConnectorColumnRef column(String name) {
        return new ConnectorColumnRef(name, ConnectorType.of("BIGINT"));
    }

    private static Set<String> selectColumns(List<Field> fields, int indexedColumns, ConnectorExpression predicate) {
        Map<String, Integer> ids = new HashMap<>();
        List<LanceIndexSegmentInfo> indexes = new ArrayList<>();
        for (int i = 0; i < fields.size(); i++) {
            ids.put(fields.get(i).getName(), i);
            if (i < indexedColumns) {
                indexes.add(new LanceIndexSegmentInfo(new UUID(0, i + 1), fields.get(i).getName() + "_zonemap",
                        Collections.singletonList(i), Collections.singletonList(1L), IndexType.ZONEMAP));
            }
        }
        LanceTableMetadata metadata = new LanceTableMetadata(
                new LanceTableAccess("file:///unused.lance", Collections.emptyMap(), false), 1, new Schema(fields),
                Collections.singletonList(new LanceFragmentInfo(1, 10, 10)), Collections.emptyList());
        return LanceZoneMapPruner.selectPruningColumns(metadata, new LanceIndexMetadata(ids, indexes),
                Collections.singletonList(predicate));
    }

    @Test
    void integerRangesKeepExactLargeIntegerComparisons() {
        ZoneStats zone = zone(Long.MAX_VALUE - 1, Long.MAX_VALUE, 0);
        Assertions.assertTrue(mayMatch(INTEGER, zone, ConnectorComparison.Operator.EQ,
                ConnectorLiteral.ofLong(Long.MAX_VALUE)));
        ConnectorLiteral beyondLong = new ConnectorLiteral(ConnectorType.of("LARGEINT"), "9223372036854775808");
        Assertions.assertFalse(mayMatch(INTEGER, zone, ConnectorComparison.Operator.EQ, beyondLong));
        Assertions.assertFalse(mayMatch(INTEGER, zone, ConnectorComparison.Operator.GE, beyondLong));
        Assertions.assertTrue(mayMatch(INTEGER, zone, ConnectorComparison.Operator.LT, beyondLong));
        Assertions.assertTrue(mayMatch(INTEGER, zone, ConnectorComparison.Operator.EQ,
                ConnectorLiteral.ofString("9223372036854775808")));
    }

    @Test
    void booleanBoundsExcludeMissingValues() {
        ZoneStats onlyFalse = zone(false, false, 0);
        Assertions.assertFalse(mayMatch(ArrowType.Bool.INSTANCE, onlyFalse, ConnectorComparison.Operator.EQ,
                ConnectorLiteral.ofBoolean(true)));
        Assertions.assertTrue(mayMatch(ArrowType.Bool.INSTANCE, onlyFalse, ConnectorComparison.Operator.EQ,
                ConnectorLiteral.ofBoolean(false)));
        assertNoFalseNegatives(ArrowType.Bool.INSTANCE, zone(false, true, 0), Arrays.asList(false, true),
                Arrays.asList(ConnectorLiteral.ofBoolean(false), ConnectorLiteral.ofBoolean(true)));
    }

    @Test
    void stringComparisonUsesUtf8OrderIncludingSupplementaryCharacters() {
        String bmp = Character.toString(0xE000);
        String supplementary = new String(Character.toChars(0x10000));
        // Java UTF-16 order is reversed here; applying it to UTF-8 bounds would prune a real match.
        Assertions.assertTrue(bmp.compareTo(supplementary) > 0);
        ZoneStats zone = zone(bmp, supplementary, 0);
        Assertions.assertTrue(mayMatch(ArrowType.Utf8.INSTANCE, zone, ConnectorComparison.Operator.EQ,
                ConnectorLiteral.ofString(supplementary)));
        Assertions.assertTrue(mayMatch(ArrowType.LargeUtf8.INSTANCE, zone, ConnectorComparison.Operator.EQ,
                ConnectorLiteral.ofString(bmp)));
        Assertions.assertFalse(mayMatch(ArrowType.Utf8.INSTANCE, zone("apple", "orange", 0),
                ConnectorComparison.Operator.EQ, ConnectorLiteral.ofString("zebra")));
        assertNoFalseNegatives(ArrowType.Utf8.INSTANCE, zone("", supplementary, 0),
                Arrays.asList("", "a", "apple", "apples", "中文", bmp, supplementary),
                Arrays.asList("", "a", "apple", "apples", "中文", bmp, supplementary).stream()
                        .map(ConnectorLiteral::ofString).collect(Collectors.toList()));
    }

    @Test
    void reuseUtf8LiteralsAcrossZonesAndInOptionsOnlyWithinOnePass() {
        LanceZoneMapPredicateEvaluator evaluator = evaluator(ArrowType.Utf8.INSTANCE);
        ConnectorLiteral first = ConnectorLiteral.ofString("mango");
        ConnectorLiteral second = new ConnectorLiteral(ConnectorType.of("VARCHAR"), "peach");
        ConnectorExpression equal = new ConnectorComparison(ConnectorComparison.Operator.EQ, COLUMN, first);
        ConnectorExpression in = new ConnectorIn(COLUMN, Arrays.asList(first, second), false);
        EvaluationContext context = new EvaluationContext(10);
        Assertions.assertFalse(evaluator.zoneMayMatch(equal, zone("a", "b", 0), context));
        byte[] encoded = context.utf8Literals.get(first.getValue());
        Assertions.assertNotNull(encoded);
        Assertions.assertTrue(evaluator.zoneMayMatch(in, zone("p", "q", 0), context));
        Assertions.assertEquals(2, context.utf8Literals.size());
        Assertions.assertSame(encoded, context.utf8Literals.get(first.getValue()));

        EvaluationContext next = new EvaluationContext(10);
        Assertions.assertTrue(evaluator.zoneMayMatch(equal, zone("m", "n", 0), next));
        Assertions.assertNotSame(encoded, next.utf8Literals.get(first.getValue()));
    }

    @Test
    void utf8InReadsEachLongBoundOnlyOnceEvenWhenOnlyTheLastOptionMatches() {
        List<ConnectorExpression> options = new ArrayList<>();
        for (int i = 0; i < 63; i++) {
            options.add(ConnectorLiteral.ofString("m" + i));
        }
        String low = "a".repeat(16 * 1024);
        options.add(ConnectorLiteral.ofString(low));
        int[] reads = new int[2];
        ZoneStats zone = new ZoneStats(0, 0, 10, low, "b".repeat(16 * 1024), 0) {
            @Override
            public Comparable<?> getMin() {
                reads[0]++;
                return super.getMin();
            }

            @Override
            public Comparable<?> getMax() {
                reads[1]++;
                return super.getMax();
            }
        };
        Assertions.assertTrue(evaluator(ArrowType.Utf8.INSTANCE)
                .zoneMayMatch(new ConnectorIn(COLUMN, options, false), zone));
        Assertions.assertArrayEquals(new int[] {1, 1}, reads);
    }

    @Test
    void largeIntegerTextIsNotAStringConstant() {
        ConnectorLiteral integerText = new ConnectorLiteral(ConnectorType.of("LARGEINT"), "1000");
        Assertions.assertTrue(mayMatch(ArrowType.Utf8.INSTANCE, zone("a", "z", 0),
                ConnectorComparison.Operator.EQ, integerText));
        ConnectorLiteral paddedChar = new ConnectorLiteral(ConnectorType.of("CHAR"), "a ");
        Assertions.assertTrue(mayMatch(ArrowType.Utf8.INSTANCE, zone("a", "a", 0),
                ConnectorComparison.Operator.EQ, paddedChar));
    }

    @Test
    void datesCompareEpochDaysAcrossTheEpochAndLeapDays() {
        List<LocalDate> dates = Arrays.asList(LocalDate.of(1969, 12, 31), LocalDate.of(1970, 1, 1),
                LocalDate.of(2000, 2, 29));
        ZoneStats zone = zone(dates.get(0).toEpochDay(), dates.get(2).toEpochDay(), 0);
        assertNoFalseNegatives(new ArrowType.Date(DateUnit.DAY), zone, dates,
                Arrays.asList(ConnectorLiteral.ofDate(dates.get(0)), ConnectorLiteral.ofDate(dates.get(1)),
                        ConnectorLiteral.ofDate(dates.get(2)), ConnectorLiteral.ofDate(LocalDate.of(2000, 3, 1))));
        Assertions.assertFalse(mayMatch(new ArrowType.Date(DateUnit.DAY), zone, ConnectorComparison.Operator.GE,
                ConnectorLiteral.ofDate(LocalDate.of(2000, 3, 1))));
        Assertions.assertTrue(mayMatch(new ArrowType.Date(DateUnit.DAY), zone, ConnectorComparison.Operator.EQ,
                ConnectorLiteral.ofDatetime(LocalDateTime.of(2100, 1, 1, 0, 0))));
    }

    @Test
    void timestampUnitsPreservePreEpochAndFractionalBounds() {
        LocalDateTime epoch = LocalDateTime.of(1970, 1, 1, 0, 0);
        for (TimeUnit unit : Arrays.asList(TimeUnit.SECOND, TimeUnit.MILLISECOND, TimeUnit.MICROSECOND)) {
            long ticksPerSecond = unit == TimeUnit.SECOND ? 1 : unit == TimeUnit.MILLISECOND ? 1000 : 1_000_000;
            long nanosPerTick = 1_000_000_000L / ticksPerSecond;
            LocalDateTime before = epoch.minusNanos(nanosPerTick);
            LocalDateTime after = epoch.plusNanos(nanosPerTick);
            ZoneStats zone = zone(-1L, 1L, 0);
            assertNoFalseNegatives(timestamp(unit), zone, Arrays.asList(before, epoch, after),
                    Arrays.asList(ConnectorLiteral.ofDatetime(before), ConnectorLiteral.ofDatetime(epoch),
                            ConnectorLiteral.ofDatetime(after),
                            ConnectorLiteral.ofDatetime(after.plusNanos(nanosPerTick))));
            Assertions.assertFalse(mayMatch(timestamp(unit), zone, ConnectorComparison.Operator.GT,
                    ConnectorLiteral.ofDatetime(after)));
            Assertions.assertTrue(mayMatch(timestamp(unit), zone, ConnectorComparison.Operator.GE,
                    ConnectorLiteral.ofDatetime(after)));
            // Comparing against a fractional constant must never truncate it onto a matching boundary.
            Assertions.assertFalse(mayMatch(timestamp(unit), zone(0L, 0L, 0), ConnectorComparison.Operator.EQ,
                    ConnectorLiteral.ofDatetime(epoch.plusNanos(1000))));
        }
    }

    @Test
    void timestampNormalizationCannotOverflowLongArithmetic() {
        LocalDateTime year9999 = LocalDateTime.of(9999, 12, 31, 23, 59, 59, 999999000);
        long micros = year9999.toEpochSecond(ZoneOffset.UTC) * 1_000_000 + 999999;
        ZoneStats zone = zone(micros, micros, 0);
        Assertions.assertTrue(mayMatch(timestamp(TimeUnit.MICROSECOND), zone, ConnectorComparison.Operator.EQ,
                ConnectorLiteral.ofDatetime(year9999)));
        Assertions.assertFalse(mayMatch(timestamp(TimeUnit.MICROSECOND), zone, ConnectorComparison.Operator.LT,
                ConnectorLiteral.ofDatetime(year9999)));
    }

    @Test
    void floatingPointBoundsRespectZeroAndFp32LiteralRounding() {
        for (ArrowType type : Arrays.asList(FLOAT, DOUBLE)) {
            Assertions.assertTrue(mayMatch(type, zone(-0.0, -0.0, 0), ConnectorComparison.Operator.EQ,
                    ConnectorLiteral.ofDouble(0.0)));
            Assertions.assertTrue(mayMatch(type, zone(0.0, 0.0, 0), ConnectorComparison.Operator.EQ,
                    ConnectorLiteral.ofDouble(-0.0)));
            Assertions.assertFalse(mayMatch(type, zone(-0.0, 0.0, 0), ConnectorComparison.Operator.GT,
                    ConnectorLiteral.ofDouble(0.0)));
        }
        double rounded = (double) 0.1f;
        Assertions.assertTrue(mayMatch(FLOAT, zone(rounded, rounded, 0), ConnectorComparison.Operator.EQ,
                ConnectorLiteral.ofDouble(0.1)));
        Assertions.assertFalse(mayMatch(DOUBLE, zone(rounded, rounded, 0), ConnectorComparison.Operator.EQ,
                ConnectorLiteral.ofDouble(0.1)));
        Assertions.assertFalse(mayMatch(DOUBLE, zone(-1.0, 1.0, 0), ConnectorComparison.Operator.GT,
                ConnectorLiteral.ofDouble(1.0)));
    }

    @Test
    void nanAndMissingBoundsAlwaysRemainCandidates() {
        for (ZoneStats zone : Arrays.asList(zone(-1.0, Double.NaN, 0), zone(Double.NaN, Double.NaN, 0),
                zone(null, null, 0), zone(null, 1.0, 0))) {
            for (ConnectorComparison.Operator operator : OPERATORS) {
                Assertions.assertTrue(mayMatch(DOUBLE, zone, operator, ConnectorLiteral.ofDouble(100)));
            }
        }
        for (double literal : new double[] {Double.NaN, Double.NEGATIVE_INFINITY, Double.POSITIVE_INFINITY}) {
            Assertions.assertTrue(mayMatch(DOUBLE, zone(1.0, 2.0, 0), ConnectorComparison.Operator.EQ,
                    ConnectorLiteral.ofDouble(literal)));
        }
        Assertions.assertTrue(mayMatch(FLOAT, zone(1.0, 2.0, 0), ConnectorComparison.Operator.EQ,
                ConnectorLiteral.ofDouble(Double.MAX_VALUE)));
    }

    @Test
    void infiniteBoundsRemainUsableForFiniteConstants() {
        ZoneStats zone = zone(Double.NEGATIVE_INFINITY, Double.POSITIVE_INFINITY, 0);
        assertNoFalseNegatives(DOUBLE, zone,
                Arrays.asList(Double.NEGATIVE_INFINITY, -1.0, -0.0, 0.0, 1.0, Double.POSITIVE_INFINITY),
                Arrays.asList(ConnectorLiteral.ofDouble(-1), ConnectorLiteral.ofDouble(0),
                        ConnectorLiteral.ofDouble(1)));
        Assertions.assertFalse(mayMatch(DOUBLE, zone(Double.NEGATIVE_INFINITY, -1.0, 0),
                ConnectorComparison.Operator.GT, ConnectorLiteral.ofDouble(0)));
    }

    @Test
    void nullAndInPredicatesShareTheTypeSpecificComparison() {
        LanceZoneMapPredicateEvaluator evaluator = evaluator(ArrowType.Utf8.INSTANCE);
        ZoneStats noNulls = zone("a", "c", 0);
        Assertions.assertFalse(evaluator.zoneMayMatch(new ConnectorIsNull(COLUMN, false), noNulls));
        Assertions.assertTrue(evaluator.zoneMayMatch(new ConnectorIsNull(COLUMN, true), noNulls));
        ZoneStats allNulls = zone(null, null, 10);
        Assertions.assertTrue(evaluator.zoneMayMatch(new ConnectorIsNull(COLUMN, false), allNulls));
        Assertions.assertFalse(evaluator.zoneMayMatch(new ConnectorIsNull(COLUMN, true), allNulls));
        Assertions.assertFalse(mayMatch(ArrowType.Utf8.INSTANCE, allNulls, ConnectorComparison.Operator.EQ,
                ConnectorLiteral.ofString("a")));
        Assertions.assertTrue(mayMatch(ArrowType.Utf8.INSTANCE, allNulls, ConnectorComparison.Operator.EQ_FOR_NULL,
                ConnectorLiteral.ofNull(ConnectorType.of("STRING"))));
        Assertions.assertFalse(evaluator.zoneMayMatch(new ConnectorIn(COLUMN, Arrays.asList(
                ConnectorLiteral.ofString("x"), ConnectorLiteral.ofString("z")), false), noNulls));
        Assertions.assertTrue(evaluator.zoneMayMatch(new ConnectorIn(COLUMN, Arrays.asList(
                ConnectorLiteral.ofString("b"), ConnectorLiteral.ofString("z")), false), noNulls));
        Assertions.assertTrue(evaluator.zoneMayMatch(new ConnectorIn(COLUMN,
                Collections.singletonList(ConnectorLiteral.ofString("x")), true), noNulls));
    }

    @Test
    void inWith64ValuesStillPrunesAndKeepsTheLastMatchingValue() {
        ZoneMapStatistics statistics = integerStatistics();
        List<LanceFragmentInfo> fragments = Arrays.asList(new LanceFragmentInfo(1, 10, 10),
                new LanceFragmentInfo(2, 10, 10));
        Assertions.assertEquals(Collections.singleton(1L), statistics.pruneFragments(fragments,
                Collections.singletonList(inWithValues(64))).prunedFragmentIds);
    }

    @Test
    void inWith65ValuesRetainsFragmentsEvenWhenStatisticsAreAvailable() {
        LanceZoneMapPruner.FragmentPruningResult result = integerStatistics().pruneFragments(
                Collections.singletonList(new LanceFragmentInfo(1, 10, 10)),
                Collections.singletonList(inWithValues(65)));
        Assertions.assertTrue(result.prunedFragmentIds.isEmpty());
        Assertions.assertTrue(result.evaluatedIndexNames.isEmpty());
    }

    @Test
    void oversizedInKeepsAndOrSemanticsWithUsefulPredicateOnTheSameColumn() {
        ZoneMapStatistics statistics = integerStatistics();
        List<LanceFragmentInfo> fragments = Collections.singletonList(new LanceFragmentInfo(1, 10, 10));
        ConnectorExpression missingValue = comparison(ConnectorComparison.Operator.EQ, ConnectorLiteral.ofLong(1));
        ConnectorIn oversized = inWithValues(65);
        Assertions.assertEquals(Collections.singleton(1L), statistics.pruneFragments(fragments,
                Collections.singletonList(new ConnectorAnd(Arrays.asList(oversized, missingValue)))).prunedFragmentIds);
        Assertions.assertTrue(statistics.pruneFragments(fragments,
                Collections.singletonList(new ConnectorOr(Arrays.asList(oversized, missingValue))))
                .prunedFragmentIds.isEmpty());
    }

    private static ConnectorIn inWithValues(int count) {
        List<ConnectorExpression> values = new ArrayList<>();
        for (int value = 1; value <= count; value++) {
            values.add(ConnectorLiteral.ofLong(value));
        }
        return new ConnectorIn(COLUMN, values, false);
    }

    private static ZoneMapStatistics integerStatistics() {
        Map<Long, List<ZoneStats>> zonesByFragmentId = new HashMap<>();
        zonesByFragmentId.put(1L, Collections.singletonList(zone(100L, 110L, 0)));
        zonesByFragmentId.put(2L, Collections.singletonList(zone(64L, 64L, 0)));
        return new ZoneMapStatistics(Collections.singletonMap("value",
                new ColumnZoneMapStatistics("value_zonemap", INTEGER, zonesByFragmentId)));
    }

    @Test
    void typedStatisticsPruneOnlyFullyCoveredFragments() {
        Map<String, ColumnZoneMapStatistics> columns = new HashMap<>();
        columns.put("value", new ColumnZoneMapStatistics("name_zonemap", ArrowType.Utf8.INSTANCE,
                Collections.singletonMap(1L, Arrays.asList(zone("a", "c", 0), zone("x", "z", 0)))));
        columns.put("day", new ColumnZoneMapStatistics("day_zonemap", new ArrowType.Date(DateUnit.DAY),
                Collections.singletonMap(1L, Collections.singletonList(zone(0L, 1L, 0)))));
        ZoneMapStatistics statistics = new ZoneMapStatistics(columns);
        List<LanceFragmentInfo> fragments = Arrays.asList(new LanceFragmentInfo(1, 20, 20),
                new LanceFragmentInfo(2, 20, 20));
        ConnectorExpression absentText = comparison(ConnectorComparison.Operator.EQ, ConnectorLiteral.ofString("m"));
        ConnectorExpression matchingDay = new ConnectorComparison(ConnectorComparison.Operator.EQ,
                new ConnectorColumnRef("day", ConnectorType.of("DATEV2")),
                ConnectorLiteral.ofDate(LocalDate.of(1970, 1, 1)));
        Assertions.assertEquals(Collections.singleton(1L), statistics.pruneFragments(fragments,
                Collections.singletonList(new ConnectorAnd(Arrays.asList(absentText, matchingDay)))).prunedFragmentIds);
        Assertions.assertTrue(statistics.pruneFragments(fragments,
                Collections.singletonList(new ConnectorOr(Arrays.asList(absentText, matchingDay))))
                .prunedFragmentIds.isEmpty());
    }

    /** Row-level comparisons use each value's native order, independently of zone min/max evaluation. */
    private static <T extends Comparable<? super T>> void assertNoFalseNegatives(ArrowType type, ZoneStats zone,
            List<T> rows, List<ConnectorLiteral> literals) {
        for (ConnectorComparison.Operator operator : OPERATORS) {
            for (ConnectorLiteral literal : literals) {
                boolean actualMatch = rows.stream().anyMatch(row -> rowMatches(row, literal, operator));
                if (actualMatch) {
                    Assertions.assertTrue(mayMatch(type, zone, operator, literal),
                            () -> type + " " + operator + " " + literal);
                }
            }
        }
    }

    @SuppressWarnings("unchecked")
    private static <T extends Comparable<? super T>> boolean rowMatches(T row, ConnectorLiteral literal,
            ConnectorComparison.Operator operator) {
        int comparison;
        if (row instanceof String) {
            // Unicode scalar-value order agrees with UTF-8 bytes for valid strings, unlike UTF-16 order.
            comparison = Arrays.compare(((String) row).codePoints().toArray(),
                    ((String) literal.getValue()).codePoints().toArray());
        } else if (row instanceof Double && ((Double) row).doubleValue() == (Double) literal.getValue()) {
            comparison = 0;
        } else {
            comparison = row.compareTo((T) literal.getValue());
        }
        switch (operator) {
            case EQ:
            case EQ_FOR_NULL:
                return comparison == 0;
            case LT:
                return comparison < 0;
            case LE:
                return comparison <= 0;
            case GT:
                return comparison > 0;
            case GE:
                return comparison >= 0;
            default:
                throw new AssertionError(operator);
        }
    }

    private static boolean mayMatch(ArrowType type, ZoneStats zone, ConnectorComparison.Operator operator,
            ConnectorLiteral literal) {
        return evaluator(type).zoneMayMatch(comparison(operator, literal), zone);
    }

    private static ConnectorExpression comparison(ConnectorComparison.Operator operator, ConnectorLiteral literal) {
        return new ConnectorComparison(operator, COLUMN, literal);
    }

    private static LanceZoneMapPredicateEvaluator evaluator(ArrowType type) {
        return new LanceZoneMapPredicateEvaluator(LanceZoneMapValueComparator.forArrowType(type).orElseThrow(
                () -> new AssertionError("Unsupported test type " + type)));
    }

    private static ZoneStats zone(Comparable<?> min, Comparable<?> max, long nullCount) {
        return new ZoneStats(1, 0, 10, min, max, nullCount);
    }

    private static ArrowType.Timestamp timestamp(TimeUnit unit) {
        return new ArrowType.Timestamp(unit, null);
    }

    private static Set<String> selectColumn(ArrowType type) {
        Schema schema = new Schema(Collections.singletonList(Field.nullable("value", type)));
        LanceTableMetadata metadata = new LanceTableMetadata(
                new LanceTableAccess("file:///unused.lance", Collections.emptyMap(), false), 1, schema,
                Collections.singletonList(new LanceFragmentInfo(1, 10, 10)), Collections.emptyList());
        LanceIndexMetadata indexes = new LanceIndexMetadata(Collections.singletonMap("value", 7),
                Collections.singletonList(new LanceIndexSegmentInfo(new UUID(0, 1), "value_zonemap",
                        Collections.singletonList(7), Collections.singletonList(1L), IndexType.ZONEMAP)));
        return LanceZoneMapPruner.selectPruningColumns(metadata, indexes,
                Collections.singletonList(new ConnectorIsNull(COLUMN, false)));
    }
}
