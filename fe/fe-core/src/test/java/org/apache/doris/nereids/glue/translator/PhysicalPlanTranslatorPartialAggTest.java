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

package org.apache.doris.nereids.glue.translator;

import org.apache.doris.catalog.Column;
import org.apache.doris.connector.spi.mvcc.ConnectorMvccSnapshot;
import org.apache.doris.datasource.plugin.PluginDrivenExternalTable;
import org.apache.doris.nereids.stats.FilterEstimation;
import org.apache.doris.nereids.stats.StatsCalculator;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.EqualTo;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.GreaterThan;
import org.apache.doris.nereids.trees.expressions.LessThanEqual;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.StatementScopeIdGenerator;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Least;
import org.apache.doris.nereids.trees.expressions.literal.DateV2Literal;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLiteral;
import org.apache.doris.nereids.trees.expressions.literal.Literal;
import org.apache.doris.nereids.trees.expressions.literal.StringLiteral;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.physical.PhysicalFileScan;
import org.apache.doris.nereids.trees.plans.physical.PhysicalFilter;
import org.apache.doris.nereids.trees.plans.physical.PhysicalProject;
import org.apache.doris.nereids.types.DataType;
import org.apache.doris.nereids.types.DateV2Type;
import org.apache.doris.nereids.types.IntegerType;
import org.apache.doris.nereids.types.StringType;
import org.apache.doris.statistics.model.ColumnStatistic;
import org.apache.doris.statistics.model.ColumnStatisticBuilder;
import org.apache.doris.statistics.model.Statistics;
import org.apache.doris.statistics.model.StatisticsBuilder;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.BitSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

class PhysicalPlanTranslatorPartialAggTest {
    private static final String VERSION = "table:1:0";
    private static final SlotReference GROUP = sourceSlot("group_key", StringType.INSTANCE);
    private static final int SCAN_ROWS = 10_000_000;

    @Test
    void testBlockGroupingNdvUsesAllSourceColumnsAndNullGroups() {
        SlotReference left = sourceSlot("left", StringType.INSTANCE);
        SlotReference right = sourceSlot("right", StringType.INSTANCE);
        SlotReference nullable = sourceSlot("nullable", StringType.INSTANCE);
        Statistics stats = new StatisticsBuilder().setRowCount(SCAN_ROWS)
                .putColumnStatistics(left, new ColumnStatisticBuilder(SCAN_ROWS).setNdv(3).setNumNulls(0).build())
                .putColumnStatistics(right, new ColumnStatisticBuilder(SCAN_ROWS).setNdv(2).setNumNulls(0).build())
                .putColumnStatistics(nullable, new ColumnStatisticBuilder(SCAN_ROWS).setNdv(1).setNumNulls(8).build())
                .build();
        Assertions.assertEquals(3, PhysicalPlanTranslator.partialAggGroupNdv(stats, List.of(left)));
        Assertions.assertEquals(6, PhysicalPlanTranslator.partialAggGroupNdv(stats, List.of(left, right)));
        Assertions.assertEquals(12, PhysicalPlanTranslator.partialAggGroupNdv(stats, List.of(left, right, nullable)));
        Assertions.assertEquals(-1, PhysicalPlanTranslator.partialAggGroupNdv(stats, List.of(left, GROUP)));
    }

    @Test
    void testDefaultStringRangeEstimateIsRejected() {
        SlotReference status = sourceSlot("status", StringType.INSTANCE);
        Statistics stats = scanStats(status, new StringLiteral("a"), new StringLiteral("z"), 4);
        PhysicalFilter<?> filter = filter(new GreaterThan(new StringLiteral("m"), status), stats);
        Assertions.assertEquals(SCAN_ROWS * FilterEstimation.DEFAULT_INEQUALITY_COEFFICIENT,
                filter.getStats().getRowCount());
        Assertions.assertEquals(-1, rows(filter));
    }

    @Test
    void testQ1DateRangeUsesFilteredRows() {
        SlotReference shipDate = sourceSlot("l_shipdate", DateV2Type.INSTANCE);
        Statistics stats = scanStats(shipDate, new DateV2Literal("1998-09-01"), new DateV2Literal("1998-09-11"), 11);
        PhysicalFilter<?> filter = filter(new LessThanEqual(shipDate, new DateV2Literal("1998-09-09")), stats);
        Assertions.assertEquals(8_000_000, rows(filter), 0.01);
    }

    @Test
    void testStringEqualityUsesNdv() {
        SlotReference status = sourceSlot("status", StringType.INSTANCE);
        Statistics stats = scanStats(status, new StringLiteral("a"), new StringLiteral("z"), 4);
        PhysicalFilter<?> filter = filter(new EqualTo(status, new StringLiteral("m")), stats);
        Assertions.assertEquals(2_500_000, rows(filter), 0.01);
    }

    @Test
    void testLargeScanNarrowRangeDoesNotUseCostingFloor() {
        int rows = 1_400_000_000;
        SlotReference id = sourceSlot("id", IntegerType.INSTANCE);
        ColumnStatistic column = new ColumnStatisticBuilder(rows).setNdv(rows)
                .setMinValue(0).setMaxValue(rows).setNumNulls(0).build(VERSION);
        Statistics stats = new StatisticsBuilder().setRowCount(rows).putColumnStatistics(id, column).build();
        PhysicalFilter<?> narrow = filter(new LessThanEqual(id, new IntegerLiteral(4096)), stats);
        Assertions.assertEquals(2_240_000, narrow.getStats().getRowCount(), 0.01);
        Assertions.assertEquals(4096, rows(narrow), 0.01);
        Assertions.assertEquals(2_240_000, narrow.getStats().getRowCount(), 0.01);

        for (int cutoff : List.of(2_097_151, 2_097_152)) {
            PhysicalFilter<?> boundary = filter(new LessThanEqual(id, new IntegerLiteral(cutoff)), stats);
            Assertions.assertEquals(cutoff, rows(boundary), 0.01);
        }
    }

    @Test
    void testCompoundRangesUseHotValuesAndNullsAcrossProject() {
        int rows = 1_400_000_000;
        SlotReference id = sourceSlot("id", IntegerType.INSTANCE);
        ColumnStatistic column = new ColumnStatisticBuilder(rows).setNdv(rows / 2)
                .setMinValue(0).setMaxValue(rows).setNumNulls(rows / 4)
                .setHotValues(Map.of(new IntegerLiteral(rows), 0.5f)).build(VERSION);
        Statistics stats = new StatisticsBuilder().setRowCount(rows).putColumnStatistics(id, column).build();
        PhysicalFilter<?> lower = filter(new LessThanEqual(id, new IntegerLiteral(4096)), stats);
        // Half the rows have the out-of-range hot value and a quarter of the rows are null.
        Assertions.assertEquals(1536, rows(lower), 0.01);
        Alias renamed = new Alias(id, "inner_id");
        PhysicalProject<?> project = new PhysicalProject<>(List.of(renamed, GROUP), null, lower);
        project.setStatistics(new StatsCalculator(null).computeProject(project, lower.getStats()));
        PhysicalFilter<?> upper = filter(Set.of(new GreaterThan(renamed.toSlot(), new IntegerLiteral(2048)),
                new LessThanEqual(renamed.toSlot(), new IntegerLiteral(3072))), project);
        Assertions.assertEquals(384, rows(upper), 0.01);
    }

    @Test
    void testUnknownFilterColumnIsRejected() {
        SlotReference id = sourceSlot("id", IntegerType.INSTANCE);
        Statistics stats = new StatisticsBuilder().setRowCount(SCAN_ROWS)
                .putColumnStatistics(id, ColumnStatistic.UNKNOWN).build();
        PhysicalFilter<?> filter = filter(new LessThanEqual(id, new IntegerLiteral(4096)), stats);
        Assertions.assertEquals(-1, rows(filter));
    }

    @Test
    void computedFilterSlotCannotBorrowTheVersionOfOneOperand() {
        SlotReference fresh = sourceSlot("fresh", IntegerType.INSTANCE);
        SlotReference stale = sourceSlot("stale", IntegerType.INSTANCE);
        Statistics stats = new StatisticsBuilder(scanStats(fresh, new IntegerLiteral(0), new IntegerLiteral(1), 2))
                .putColumnStatistics(stale, new ColumnStatisticBuilder(SCAN_ROWS).setNdv(2)
                        .setMinValue(0).setMaxValue(1).build("table:old:0")).build();
        PhysicalFileScan scan = scan(stats, SCAN_ROWS);
        Alias least = new Alias(new Least(fresh, stale), "smallest");
        PhysicalProject<?> project = new PhysicalProject<>(List.of(least, GROUP), null, scan);
        project.setStatistics(new StatsCalculator(null).computeProject(project, scan.getStats()));
        ColumnStatistic estimate = project.getStats().findColumnStatistics(least.toSlot());
        Assertions.assertEquals(VERSION, estimate.original.analyzedSnapshot);
        PhysicalFilter<?> filter = filter(Set.of(new LessThanEqual(least.toSlot(), new IntegerLiteral(1))), project);
        Assertions.assertEquals(-1, rows(filter));
    }

    private static SlotReference sourceSlot(String name, DataType type) {
        return SlotReference.fromColumn(StatementScopeIdGenerator.newExprId(), null,
                new Column(name, type.toCatalogDataType()), List.of());
    }

    private static Statistics scanStats(SlotReference slot, Literal min, Literal max, int ndv) {
        ColumnStatistic column = new ColumnStatisticBuilder(SCAN_ROWS)
                .setNdv(ndv).setNumNulls(0)
                .setMinExpr(min.toLegacyLiteral()).setMinValue(min.getDouble())
                .setMaxExpr(max.toLegacyLiteral()).setMaxValue(max.getDouble()).build(VERSION);
        return new StatisticsBuilder().setRowCount(SCAN_ROWS).putColumnStatistics(slot, column).build();
    }

    @Test
    void testAdmissionRequiresScanPopulationOfPinnedSnapshot() {
        Statistics stale = new StatisticsBuilder().setRowCount(SCAN_ROWS).build();
        PhysicalFileScan scan = scan(stale, 4096);
        Assertions.assertEquals(-1, rows(scan));
        Assertions.assertEquals(-1, rows(scan(stale, -1)));
        Assertions.assertEquals(SCAN_ROWS, rows(scan(stale, SCAN_ROWS)));
    }

    private static double rows(Plan input) {
        return PhysicalPlanTranslator.partialAggInputRows(input, List.of(GROUP));
    }

    @Test
    void equalRowCountCannotIdentifyGroupingOrFilterStatistics() {
        SlotReference other = sourceSlot("other", IntegerType.INSTANCE);
        for (String stale : new String[] {null, "other-table:1:0", "table:2:0", "table:1:1"}) {
            ColumnStatistic old = new ColumnStatisticBuilder(SCAN_ROWS).setNdv(2)
                    .setMinValue(0).setMaxValue(1).build(stale);
            Statistics stats = new StatisticsBuilder().setRowCount(SCAN_ROWS).putColumnStatistics(other, old).build();
            PhysicalFileScan scan = scan(stats, SCAN_ROWS);
            Assertions.assertEquals(SCAN_ROWS, rows(scan));
            Assertions.assertEquals(-1, PhysicalPlanTranslator.partialAggInputRows(scan, List.of(GROUP, other)));
            Assertions.assertEquals(-1, rows(filter(Set.of(new LessThanEqual(other, new IntegerLiteral(1))), scan)));
        }
    }

    private static PhysicalFileScan scan(Statistics scanStats, long pinnedRows) {
        PhysicalFileScan scan = Mockito.mock(PhysicalFileScan.class);
        PluginDrivenExternalTable table = Mockito.mock(PluginDrivenExternalTable.class);
        Mockito.when(table.getBlockAggregationSnapshot()).thenReturn(
                Optional.of(ConnectorMvccSnapshot.builder().rowCount(pinnedRows).statisticsVersion(VERSION).build()));
        Mockito.when(scan.getTable()).thenReturn(table);
        ColumnStatistic grouping = new ColumnStatisticBuilder(scanStats.getRowCount()).setNdv(2).build(VERSION);
        Mockito.when(scan.getStats()).thenReturn(new StatisticsBuilder(scanStats)
                .putColumnStatistics(GROUP, grouping).build());
        Mockito.when(scan.getAllChildrenTypes()).thenReturn(new BitSet());
        return scan;
    }

    private static PhysicalFilter<?> filter(Expression predicate, Statistics scanStats) {
        return filter(Set.of(predicate), scan(scanStats, (long) scanStats.getRowCount()));
    }

    private static PhysicalFilter<?> filter(Set<Expression> predicates, Plan child) {
        PhysicalFilter<?> filter = new PhysicalFilter<>(predicates, null, child);
        filter.setStatistics(new FilterEstimation().estimate(filter.getPredicate(), child.getStats()));
        return filter;
    }
}
