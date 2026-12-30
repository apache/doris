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
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.DatabaseIf;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.KeysType;
import org.apache.doris.catalog.MaterializedIndexMeta;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.OlapTableWrapper;
import org.apache.doris.catalog.Partition;
import org.apache.doris.catalog.PrimitiveType;
import org.apache.doris.common.Pair;
import org.apache.doris.datasource.CatalogIf;
import org.apache.doris.nereids.CascadesContext;
import org.apache.doris.nereids.hint.DistributeHint;
import org.apache.doris.nereids.jobs.cascades.OptimizeGroupJob;
import org.apache.doris.nereids.memo.Group;
import org.apache.doris.nereids.memo.GroupExpression;
import org.apache.doris.nereids.properties.DataTrait;
import org.apache.doris.nereids.properties.LogicalProperties;
import org.apache.doris.nereids.rules.exploration.join.JoinReorderContext;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.Cast;
import org.apache.doris.nereids.trees.expressions.EqualTo;
import org.apache.doris.nereids.trees.expressions.ExprId;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.LessThan;
import org.apache.doris.nereids.trees.expressions.MarkJoinSlotReference;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.NullSafeEqual;
import org.apache.doris.nereids.trees.expressions.Or;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.StatementScopeIdGenerator;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLiteral;
import org.apache.doris.nereids.trees.plans.DistributeType;
import org.apache.doris.nereids.trees.plans.GroupPlan;
import org.apache.doris.nereids.trees.plans.JoinType;
import org.apache.doris.nereids.trees.plans.LimitPhase;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.algebra.OlapScan;
import org.apache.doris.nereids.trees.plans.algebra.SetOperation.Qualifier;
import org.apache.doris.nereids.trees.plans.logical.LogicalAggregate;
import org.apache.doris.nereids.trees.plans.logical.LogicalCatalogRelation;
import org.apache.doris.nereids.trees.plans.logical.LogicalExcept;
import org.apache.doris.nereids.trees.plans.logical.LogicalFilter;
import org.apache.doris.nereids.trees.plans.logical.LogicalJoin;
import org.apache.doris.nereids.trees.plans.logical.LogicalLimit;
import org.apache.doris.nereids.trees.plans.logical.LogicalOlapScan;
import org.apache.doris.nereids.trees.plans.logical.LogicalProject;
import org.apache.doris.nereids.trees.plans.logical.LogicalTopN;
import org.apache.doris.nereids.trees.plans.logical.LogicalUnion;
import org.apache.doris.nereids.types.IntegerType;
import org.apache.doris.nereids.types.TinyIntType;
import org.apache.doris.nereids.util.LogicalPlanBuilder;
import org.apache.doris.nereids.util.MemoTestUtils;
import org.apache.doris.nereids.util.PlanConstructor;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.SessionVariable;
import org.apache.doris.statistics.analysis.AnalysisManager;
import org.apache.doris.statistics.analysis.TableStatsMeta;
import org.apache.doris.statistics.cache.StatisticsCache;
import org.apache.doris.statistics.model.ColumnStatistic;
import org.apache.doris.statistics.model.ColumnStatisticBuilder;
import org.apache.doris.statistics.model.PartitionColumnStatistic;
import org.apache.doris.statistics.model.PartitionColumnStatisticBuilder;
import org.apache.doris.statistics.model.Statistics;
import org.apache.doris.statistics.util.Hll128;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Lists;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

public class StatsCalculatorTest {
    private final LogicalOlapScan scan1 = PlanConstructor.newLogicalOlapScan(0, "t1", 0);
    private final LogicalOlapScan scan2 = PlanConstructor.newLogicalOlapScan(0, "t1", 0);
    private final LogicalOlapScan scan3 = PlanConstructor.newLogicalOlapScan(0, "t1", 0);

    private Group newFakeGroup() {
        GroupExpression groupExpression = new GroupExpression(scan1);
        Group group = new Group(null, groupExpression,
                new LogicalProperties(Collections::emptyList, () -> DataTrait.EMPTY_TRAIT));
        group.getLogicalExpressions().remove(0);
        return group;
    }

    @Test
    public void testFilter() {
        List<String> qualifier = Lists.newArrayList();
        qualifier.add("test");
        qualifier.add("t");
        SlotReference slot1 = new SlotReference("c1", IntegerType.INSTANCE, true, qualifier);
        SlotReference slot2 = new SlotReference("c2", IntegerType.INSTANCE, true, qualifier);

        ColumnStatisticBuilder columnStat1 = new ColumnStatisticBuilder();
        columnStat1.setNdv(10);
        columnStat1.setMinValue(0);
        columnStat1.setMaxValue(1000);
        columnStat1.setNumNulls(10);
        ColumnStatisticBuilder columnStat2 = new ColumnStatisticBuilder();
        columnStat2.setNdv(20);
        columnStat2.setMinValue(0);
        columnStat2.setMaxValue(1000);
        columnStat2.setNumNulls(10);

        Map<Expression, ColumnStatistic> slotColumnStatsMap = new HashMap<>();
        slotColumnStatsMap.put(slot1, columnStat1.build());
        slotColumnStatsMap.put(slot2, columnStat2.build());
        Statistics childStats = new Statistics(10000, slotColumnStatsMap);

        EqualTo eq1 = new EqualTo(slot1, new IntegerLiteral(1));
        EqualTo eq2 = new EqualTo(slot2, new IntegerLiteral(2));

        ImmutableSet and = ImmutableSet.of(eq1, eq2);
        ImmutableSet or = ImmutableSet.of(new Or(eq1, eq2));

        Group childGroup = newFakeGroup();
        GroupPlan groupPlan = new GroupPlan(childGroup);
        childGroup.setStatistics(childStats);

        LogicalFilter<GroupPlan> logicalFilter = new LogicalFilter<>(and, groupPlan);
        GroupExpression groupExpression = new GroupExpression(logicalFilter, ImmutableList.of(childGroup));
        Group ownerGroup = new Group(null, groupExpression, null);
        StatsCalculator.estimate(groupExpression, null);
        Assertions.assertEquals(49.90005, ownerGroup.getStatistics().getRowCount(), 0.001);

        LogicalFilter<GroupPlan> logicalFilterOr = new LogicalFilter<>(or, groupPlan);
        GroupExpression groupExpressionOr = new GroupExpression(logicalFilterOr, ImmutableList.of(childGroup));
        Group ownerGroupOr = new Group(null, groupExpressionOr, null);
        StatsCalculator.estimate(groupExpressionOr, null);
        Assertions.assertEquals(1448.555,
                ownerGroupOr.getStatistics().getRowCount(), 0.1);
    }

    // a, b are in (0,100)
    // a=200 and b=300 => output: 0 rows
    @Test
    public void testFilterOutofRange() {
        List<String> qualifier = ImmutableList.of("test", "t");
        SlotReference slot1 = new SlotReference("c1", IntegerType.INSTANCE, true, qualifier);
        SlotReference slot2 = new SlotReference("c2", IntegerType.INSTANCE, true, qualifier);

        ColumnStatisticBuilder columnStat1 = new ColumnStatisticBuilder();
        columnStat1.setNdv(10);
        columnStat1.setMinValue(0);
        columnStat1.setMaxValue(100);
        columnStat1.setNumNulls(10);
        ColumnStatisticBuilder columnStat2 = new ColumnStatisticBuilder();
        columnStat2.setNdv(20);
        columnStat2.setMinValue(0);
        columnStat2.setMaxValue(100);
        columnStat2.setNumNulls(10);

        Map<Expression, ColumnStatistic> slotColumnStatsMap = new HashMap<>();
        slotColumnStatsMap.put(slot1, columnStat1.build());
        slotColumnStatsMap.put(slot2, columnStat2.build());
        Statistics childStats = new Statistics(10000, slotColumnStatsMap);

        EqualTo eq1 = new EqualTo(slot1, new IntegerLiteral(200));
        EqualTo eq2 = new EqualTo(slot2, new IntegerLiteral(300));

        ImmutableSet and = ImmutableSet.of(eq1, eq2);
        ImmutableSet or = ImmutableSet.of(new Or(eq1, eq2));

        Group childGroup = newFakeGroup();
        GroupPlan groupPlan = new GroupPlan(childGroup);
        childGroup.setStatistics(childStats);

        LogicalFilter<GroupPlan> logicalFilter = new LogicalFilter<>(and, groupPlan);
        GroupExpression groupExpression = new GroupExpression(logicalFilter, ImmutableList.of(childGroup));
        Group ownerGroup = new Group(null, groupExpression, null);
        groupExpression.setOwnerGroup(ownerGroup);
        StatsCalculator.estimate(groupExpression, null);
        Assertions.assertEquals(0, ownerGroup.getStatistics().getRowCount(), 0.001);

        LogicalFilter<GroupPlan> logicalFilterOr = new LogicalFilter<>(or, groupPlan);
        GroupExpression groupExpressionOr = new GroupExpression(logicalFilterOr, ImmutableList.of(childGroup));
        Group ownerGroupOr = new Group(null, groupExpressionOr, null);
        groupExpressionOr.setOwnerGroup(ownerGroupOr);
        StatsCalculator.estimate(groupExpressionOr, null);
        Assertions.assertEquals(0, ownerGroupOr.getStatistics().getRowCount(), 0.001);
    }

    @Test
    public void testOlapScan() {
        long tableId1 = 0;
        OlapTable table1 = PlanConstructor.newOlapTable(tableId1, "t1", 0);
        List<String> qualifier = ImmutableList.of("test", "t");
        SlotReference slot1 = new SlotReference(new ExprId(0), "c1", IntegerType.INSTANCE, true, qualifier,
                table1, new Column("c1", PrimitiveType.INT),
                table1, new Column("c1", PrimitiveType.INT));

        LogicalOlapScan logicalOlapScan1 = (LogicalOlapScan) new LogicalOlapScan(
                StatementScopeIdGenerator.newRelationId(), table1,
                Collections.emptyList()).withGroupExprLogicalPropChildren(Optional.empty(),
                Optional.of(new LogicalProperties(() -> ImmutableList.of(slot1), () -> DataTrait.EMPTY_TRAIT)), ImmutableList.of());

        GroupExpression groupExpression = new GroupExpression(logicalOlapScan1, ImmutableList.of());
        Group ownerGroup = new Group(null, groupExpression, null);
        StatsCalculator.estimate(groupExpression, null);
        Statistics stats = ownerGroup.getStatistics();
        Assertions.assertEquals(1, stats.columnStatistics().size());
        Assertions.assertNotNull(stats.columnStatistics().get(slot1));
    }

    @Test
    public void testComputeOlapScanScalesNumNullsForSelectedPartitions() {
        // table level statistics: the whole table has 12 rows and 3 nulls, the selected partition has 4 rows
        try (MockPartitionPrunedScan fixture = mockPartitionPrunedScan(false, newTableStatistic(1), null)) {
            Statistics statistics = fixture.computeOlapScan();
            ColumnStatistic result = statistics.findColumnStatistics(fixture.slot);

            Assertions.assertEquals(4, statistics.getRowCount(), 0.001);
            Assertions.assertNotNull(result);
            Assertions.assertEquals(1, result.ndv, 0.001);
            Assertions.assertEquals(2, result.minValue, 0.001);
            Assertions.assertEquals(2, result.maxValue, 0.001);
            Assertions.assertEquals(4, result.count, 0.001);
            Assertions.assertEquals(1, result.numNulls, 0.001);
            Assertions.assertEquals("2", result.minExpr.getStringValue());
            Assertions.assertEquals("2", result.maxExpr.getStringValue());
        }
    }

    @Test
    public void testComputeOlapScanDoesNotScaleNumNullsOfPartitionStatistics() {
        // partition level statistics of the selected partition: 4 rows and 1 of them is null
        PartitionColumnStatistic partitionStatistic = new PartitionColumnStatisticBuilder(4)
                .setNdv(newHll128(2))
                .setNumNulls(1)
                .setMinValue(2)
                .setMaxValue(2)
                .setMinExpr(new IntLiteral(2))
                .setMaxExpr(new IntLiteral(2))
                .build();
        try (MockPartitionPrunedScan fixture = mockPartitionPrunedScan(true,
                newTableStatistic(2), partitionStatistic)) {
            Statistics statistics = fixture.computeOlapScan();
            ColumnStatistic result = statistics.findColumnStatistics(fixture.slot);

            Assertions.assertEquals(4, statistics.getRowCount(), 0.001);
            Assertions.assertNotNull(result);
            // ndv comes from the partition level statistics, the table level ones have ndv=2
            Assertions.assertEquals(1, result.ndv, 0.001);
            Assertions.assertEquals(4, result.count, 0.001);
            // numNulls of the partition level statistics already covers the selected partition only,
            // it must not be scaled by selectedPartitionsRowCount / tableRowCount (1 * 4 / 12) again
            Assertions.assertEquals(1, result.numNulls, 0.001);
        }
    }

    @Test
    public void testComputeOlapScanFallsBackToTableStatisticsWhenPartitionStatisticIsUnknown() {
        try (MockPartitionPrunedScan fixture = mockPartitionPrunedScan(true,
                newTableStatistic(2), PartitionColumnStatistic.UNKNOWN)) {
            Statistics statistics = fixture.computeOlapScan();
            ColumnStatistic result = statistics.findColumnStatistics(fixture.slot);

            Assertions.assertEquals(4, statistics.getRowCount(), 0.001);
            Assertions.assertNotNull(result);
            // ndv comes from the table level statistics, i.e. it fell back to them
            Assertions.assertEquals(2, result.ndv, 0.001);
            Assertions.assertEquals(4, result.count, 0.001);
            // the table level statistic covers the whole table, so numNulls is scaled: 3 * 4 / 12
            Assertions.assertEquals(1, result.numNulls, 0.001);
        }
    }

    @Test
    public void testExplicitScanRowsDoNotInvalidateWholeIndexNdv() {
        ColumnStatistic tableStatistic = new ColumnStatisticBuilder(100_000).setNdv(50_000).build();
        try (MockPartitionPrunedScan fixture = mockPartitionPrunedScan(false, tableStatistic, null, true, false)) {
            CascadesContext context = Mockito.mock(CascadesContext.class);
            Mockito.when(context.getConnectContext()).thenReturn(ConnectContext.get());
            Assertions.assertEquals(4, fixture.computeOlapScan().getRowCount());
            Assertions.assertTrue(StatsCalculator.disableJoinReorderIfStatsInvalid(
                    ImmutableList.of(fixture.scan), context).isEmpty());
            Assertions.assertFalse(context.getConnectContext().getSessionVariable().isDisableJoinReorder());
        }
    }

    @Test
    public void testExplicitScanRowsKeepInjectedColumnStatistics() {
        PartitionColumnStatistic partitionStatistic = new PartitionColumnStatisticBuilder(4)
                .setNdv(newHll128(2)).build();
        try (MockPartitionPrunedScan fixture = mockPartitionPrunedScan(
                true, newTableStatistic(2), partitionStatistic, true, true)) {
            Statistics statistics = fixture.computeOlapScan();
            Assertions.assertEquals(4, statistics.getRowCount());
            Assertions.assertEquals(2, statistics.findColumnStatistics(fixture.slot).ndv);
        }
    }

    private static ColumnStatistic newTableStatistic(double ndv) {
        return new ColumnStatisticBuilder(12)
                .setNdv(ndv)
                .setMinValue(2)
                .setMaxValue(2)
                .setMinExpr(new IntLiteral(2))
                .setMaxExpr(new IntLiteral(2))
                .setNumNulls(3)
                .build();
    }

    private static Hll128 newHll128(long value) {
        Hll128 hll128 = new Hll128();
        hll128.update(value);
        return hll128;
    }

    /**
     * Mock an OLAP scan over a table with 3 partitions and 12 rows, whose partition pruning selects
     * exactly one partition with 4 rows.
     *
     * @param enablePartitionStatics value of the session variable enable_partition_analyze
     * @param tableStatistic statistics of the whole table
     * @param partitionStatistic statistics of the selected partition, null if not stubbed
     */
    private static MockPartitionPrunedScan mockPartitionPrunedScan(boolean enablePartitionStatics,
            ColumnStatistic tableStatistic, PartitionColumnStatistic partitionStatistic) {
        return mockPartitionPrunedScan(enablePartitionStatics, tableStatistic, partitionStatistic, false, false);
    }

    private static MockPartitionPrunedScan mockPartitionPrunedScan(boolean enablePartitionStatics,
            ColumnStatistic tableStatistic, PartitionColumnStatistic partitionStatistic,
            boolean explicitScanEstimate, boolean userInjected) {
        ConnectContext previousContext = ConnectContext.get();
        ConnectContext connectContext = new ConnectContext();
        connectContext.setThreadLocalInfo();
        connectContext.getSessionVariable().enablePartitionAnalyze = enablePartitionStatics;

        Env env = Mockito.mock(Env.class);
        AnalysisManager analysisManager = Mockito.mock(AnalysisManager.class);
        StatisticsCache statisticsCache = Mockito.mock(StatisticsCache.class);
        StatisticsCache.OlapTableStatistics olapTableStatistics
                = Mockito.mock(StatisticsCache.OlapTableStatistics.class);
        OlapTable table = explicitScanEstimate ? Mockito.mock(OlapTableWrapper.class) : Mockito.mock(OlapTable.class);
        LogicalOlapScan scan = Mockito.mock(LogicalOlapScan.class);
        Partition selectedPartition = Mockito.mock(Partition.class);

        long selectedPartitionId = 1L;
        long baseIndexId = 10L;
        Column column = new Column("val", PrimitiveType.INT);
        SlotReference slot = new SlotReference(new ExprId(1), "val", IntegerType.INSTANCE, true,
                ImmutableList.of("test", "tbl"), table, column, table, column);

        Mockito.when(env.getAnalysisManager()).thenReturn(analysisManager);
        Mockito.when(env.getStatisticsCache()).thenReturn(statisticsCache);
        Mockito.when(statisticsCache.getOlapTableStats(scan)).thenReturn(olapTableStatistics);
        Mockito.when(olapTableStatistics.getColumnStatistics("val", connectContext)).thenReturn(tableStatistic);
        if (partitionStatistic != null) {
            Mockito.when(olapTableStatistics.getPartitionColumnStatistics("p1", "val", connectContext))
                    .thenReturn(partitionStatistic);
        }
        Mockito.when(scan.getTable()).thenReturn(table);
        Mockito.when(scan.getSelectedIndexId()).thenReturn(baseIndexId);
        Mockito.when(scan.getSelectedPartitionIds()).thenReturn(ImmutableList.of(selectedPartitionId));
        Mockito.when(scan.getOutput()).thenReturn(ImmutableList.of(slot));
        Mockito.when(scan.getVirtualColumns()).thenReturn(ImmutableList.of());
        Mockito.when(table.getBaseIndexId()).thenReturn(baseIndexId);
        Mockito.when(table.getRowCountForIndex(baseIndexId, true)).thenReturn(12L);
        Mockito.when(table.getRowCountForPartitionIndex(selectedPartitionId, baseIndexId, true)).thenReturn(4L);
        if (explicitScanEstimate) {
            Mockito.when(((OlapTableWrapper) table).hasRowCountEstimates(baseIndexId)).thenReturn(true);
        }
        if (userInjected) {
            TableStatsMeta tableStats = Mockito.mock(TableStatsMeta.class);
            tableStats.userInjected = true;
            Mockito.when(analysisManager.findTableStatsStatus(table.getId())).thenReturn(tableStats);
        }
        Mockito.when(table.getPartitionNum()).thenReturn(3);
        Mockito.when(table.getPartition(selectedPartitionId)).thenReturn(selectedPartition);
        Mockito.when(table.getQualifiedDbName()).thenReturn("test");
        Mockito.when(selectedPartition.getName()).thenReturn("p1");

        MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class);
        mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
        return new MockPartitionPrunedScan(previousContext, scan, slot, mockedEnv);
    }

    /**
     * Mocks of {@link #mockPartitionPrunedScan}, they have to be closed after computing the statistics.
     */
    private static final class MockPartitionPrunedScan implements AutoCloseable {
        private final ConnectContext previousContext;
        private final LogicalOlapScan scan;
        private final SlotReference slot;
        private final MockedStatic<Env> mockedEnv;

        private MockPartitionPrunedScan(ConnectContext previousContext, LogicalOlapScan scan, SlotReference slot,
                MockedStatic<Env> mockedEnv) {
            this.previousContext = previousContext;
            this.scan = scan;
            this.slot = slot;
            this.mockedEnv = mockedEnv;
        }

        private Statistics computeOlapScan() {
            return new StatsCalculator((CascadesContext) null).computeOlapScan(scan);
        }

        @Override
        public void close() {
            mockedEnv.close();
            ConnectContext.remove();
            if (previousContext != null) {
                previousContext.setThreadLocalInfo();
            }
        }
    }

    @Test
    public void testDeltaRowCountIsReportedForNonRowPreservingIndex() {
        long tableId = 100L;
        long rollupIndexId = 200L;
        OlapTable table = Mockito.mock(OlapTable.class);
        DatabaseIf db = Mockito.mock(DatabaseIf.class);
        CatalogIf catalog = Mockito.mock(CatalogIf.class);
        Mockito.doReturn(db).when(table).getDatabase();
        Mockito.doReturn(catalog).when(db).getCatalog();
        Mockito.doReturn(tableId).when(table).getId();
        Mockito.doReturn(Collections.<Long>emptyList()).when(table).getIndexIdList();
        // The scanned index aggregates the rows of the base index, it does not keep one row per base row.
        MaterializedIndexMeta rollupMeta = Mockito.mock(MaterializedIndexMeta.class);
        Mockito.doReturn(KeysType.AGG_KEYS).when(rollupMeta).getKeysType();
        Mockito.doReturn(rollupMeta).when(table).getIndexMetaByIndexId(rollupIndexId);

        // The record a load creates: nothing has been collected yet, every loaded row is a delta row.
        TableStatsMeta tableStats = new TableStatsMeta(table);
        tableStats.updatedRows.set(100);

        AnalysisManager analysisManager = Mockito.mock(AnalysisManager.class);
        Mockito.doReturn(tableStats).when(analysisManager).findTableStatsStatus(tableId);
        Env env = Mockito.mock(Env.class);
        Mockito.doReturn(analysisManager).when(env).getAnalysisManager();

        OlapScan scan = Mockito.mock(OlapScan.class);
        Mockito.doReturn(table).when(scan).getTable();
        Mockito.doReturn(rollupIndexId).when(scan).getSelectedIndexId();

        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class)) {
            mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
            // These rows are not the row count of an index which does not keep one row per base row, they must
            // not be added to it (TableStatsMeta#getRowCountWithDeltaRows gates that). They are still the
            // population FilterEstimation retries a zero estimate with, for every index: stale column
            // statistics are not index specific.
            Assertions.assertEquals(100L,
                    new StatsCalculator((CascadesContext) null).computeDeltaRowCount(scan));
        }
    }

    @Test
    public void testLimit() {
        List<String> qualifier = ImmutableList.of("test", "t");
        SlotReference slot1 = new SlotReference(new ExprId(0), "c1", IntegerType.INSTANCE, true, qualifier,
                null, new Column("c1", PrimitiveType.INT),
                null, new Column("c1", PrimitiveType.INT));
        ColumnStatisticBuilder columnStat1 = new ColumnStatisticBuilder();
        columnStat1.setNdv(10);
        columnStat1.setNumNulls(5);
        Map<Expression, ColumnStatistic> slotColumnStatsMap = new HashMap<>();
        slotColumnStatsMap.put(slot1, columnStat1.build());
        Statistics childStats = new Statistics(20, slotColumnStatsMap);

        Group childGroup = newFakeGroup();
        GroupPlan groupPlan = new GroupPlan(childGroup);
        childGroup.setStatistics(childStats);

        LogicalLimit<? extends Plan> logicalLimit = new LogicalLimit<>(1, 2,
                LimitPhase.GLOBAL, new LogicalLimit<>(1, 2, LimitPhase.LOCAL, groupPlan));
        GroupExpression groupExpression = new GroupExpression(logicalLimit, ImmutableList.of(childGroup));
        Group ownerGroup = new Group(null, groupExpression, null);
        StatsCalculator.estimate(groupExpression, null);
        Statistics limitStats = ownerGroup.getStatistics();
        Assertions.assertEquals(1, limitStats.getRowCount());
        ColumnStatistic slot1Stats = limitStats.columnStatistics().get(slot1);
        Assertions.assertEquals(1, slot1Stats.ndv, 0.1);
        Assertions.assertEquals(1, slot1Stats.numNulls, 0.1);
    }

    @Test
    public void testTopN() {
        List<String> qualifier = ImmutableList.of("test", "t");
        SlotReference slot1 = new SlotReference("c1", IntegerType.INSTANCE, true, qualifier);
        ColumnStatisticBuilder columnStat1 = new ColumnStatisticBuilder();
        columnStat1.setNdv(10);
        columnStat1.setNumNulls(5);
        Map<Expression, ColumnStatistic> slotColumnStatsMap = new HashMap<>();
        slotColumnStatsMap.put(slot1, columnStat1.build());
        Statistics childStats = new Statistics(20, slotColumnStatsMap);

        Group childGroup = newFakeGroup();
        GroupPlan groupPlan = new GroupPlan(childGroup);
        childGroup.setStatistics(childStats);

        LogicalTopN<GroupPlan> logicalTopN = new LogicalTopN<>(Collections.emptyList(), 1, 2, groupPlan);
        GroupExpression groupExpression = new GroupExpression(logicalTopN, ImmutableList.of(childGroup));
        Group ownerGroup = new Group(null, groupExpression, null);
        StatsCalculator.estimate(groupExpression, null);
        Statistics topNStats = ownerGroup.getStatistics();
        Assertions.assertEquals(1, topNStats.getRowCount());
        ColumnStatistic slot1Stats = topNStats.columnStatistics().get(slot1);
        Assertions.assertEquals(1, slot1Stats.ndv, 0.1);
        Assertions.assertEquals(1, slot1Stats.numNulls, 0.1);
    }

    @Test
    public void testHashJoinSkew() {
        double rowCount = 100;
        Pair<Expression, ArrayList<SlotReference>> pair = StatsTestUtil.instance.createExpr("ia = ib");
        Expression joinCondition = pair.first;
        SlotReference ia = pair.second.get(0);
        ColumnStatistic iaStats = StatsTestUtil.instance.createColumnStatistic("ia", 10,
                rowCount, "1", "10", 0, new String[]{"1", "2"});

        SlotReference ib = pair.second.get(1);
        ColumnStatistic ibStats = StatsTestUtil.instance.createColumnStatistic("ib", 10,
                rowCount, "1", "10", 0, new String[]{"2", "3", "4"});

        SlotReference ic = new SlotReference("ic", IntegerType.INSTANCE);
        ColumnStatistic icStats = StatsTestUtil.instance.createColumnStatistic("ic", 10,
                rowCount, "1", "10", 0, new String[]{"6", "7", "8", "9", "10"});

        LogicalJoin join = new LogicalJoin(JoinType.INNER_JOIN, Lists.newArrayList(joinCondition),
                new DummyPlan(), new DummyPlan(),
                JoinReorderContext.EMPTY);

        StatsCalculator calculator = new StatsCalculator(null);

        Statistics leftStats = new Statistics(rowCount, ImmutableMap.of(ia, iaStats, ic, icStats));
        Statistics rightStats = new Statistics(rowCount, ImmutableMap.of(ib, ibStats));
        Statistics outputStats = calculator.computeJoin(join, leftStats, rightStats);

        ColumnStatistic icStatsOut = outputStats.findColumnStatistics(ic);
        Assertions.assertEquals(5, icStatsOut.getHotValues().size());

        ColumnStatistic iaStatsOut = outputStats.findColumnStatistics(ia);
        Assertions.assertEquals(1, iaStatsOut.getHotValues().size());

        ColumnStatistic ibStatsOut = outputStats.findColumnStatistics(ib);
        Assertions.assertEquals(1, ibStatsOut.getHotValues().size());
    }

    @Test
    public void testHashJoinPkFkSkew() {
        double leftRowCount = 100;
        double rightRowCount = 10;
        Pair<Expression, ArrayList<SlotReference>> pair = StatsTestUtil.instance.createExpr("ia = ib");
        Expression joinCondition = pair.first;
        SlotReference ia = pair.second.get(0);
        ColumnStatistic iaStats = StatsTestUtil.instance.createColumnStatistic("ia", 10,
                leftRowCount, "1", "10", 0, new String[]{"1", "2"});

        SlotReference ib = pair.second.get(1);
        ColumnStatistic ibStats = StatsTestUtil.instance.createColumnStatistic("ib", 10,
                rightRowCount, "1", "10", 0, new String[]{"2", "3", "4"});

        LogicalJoin join = new LogicalJoin(JoinType.INNER_JOIN, Lists.newArrayList(joinCondition),
                new DummyPlan(), new DummyPlan(),
                JoinReorderContext.EMPTY);

        StatsCalculator calculator = new StatsCalculator(null);

        Statistics leftStats = new Statistics(leftRowCount, ImmutableMap.of(ia, iaStats));
        Statistics rightStats = new Statistics(rightRowCount, ImmutableMap.of(ib, ibStats));
        Statistics outputStats = calculator.computeJoin(join, leftStats, rightStats);

        ColumnStatistic iaStatsOut = outputStats.findColumnStatistics(ia);
        Assertions.assertEquals(1, iaStatsOut.getHotValues().size());

        ColumnStatistic ibStatsOut = outputStats.findColumnStatistics(ib);
        Assertions.assertEquals(1, ibStatsOut.getHotValues().size());
    }

    @Test
    public void testLeftOuterJoinSkew() {
        double rowCount = 100;
        Pair<Expression, ArrayList<SlotReference>> pair = StatsTestUtil.instance.createExpr("ia = ib");
        Expression joinCondition = pair.first;
        SlotReference ia = pair.second.get(0);
        ColumnStatistic iaStats = StatsTestUtil.instance.createColumnStatistic("ia", 10,
                rowCount, "1", "10", 0, new String[]{"1", "2"});

        SlotReference ib = pair.second.get(1);
        ColumnStatistic ibStats = StatsTestUtil.instance.createColumnStatistic("ib", 10,
                rowCount, "1", "10", 0, new String[]{"2", "3", "4"});

        SlotReference ic = new SlotReference("ic", IntegerType.INSTANCE);
        ColumnStatistic icStats = StatsTestUtil.instance.createColumnStatistic("ic", 10,
                rowCount, "1", "10", 0, new String[]{"4", "5", "6", "7"});

        LogicalJoin join = new LogicalJoin(JoinType.LEFT_OUTER_JOIN, Lists.newArrayList(joinCondition),
                new DummyPlan(), new DummyPlan(),
                JoinReorderContext.EMPTY);

        StatsCalculator calculator = new StatsCalculator(null);

        Statistics leftStats = new Statistics(rowCount, ImmutableMap.of(ia, iaStats, ic, icStats));
        Statistics rightStats = new Statistics(rowCount, ImmutableMap.of(ib, ibStats));
        Statistics outputStats = calculator.computeJoin(join, leftStats, rightStats);

        ColumnStatistic icStatsOut = outputStats.findColumnStatistics(ic);
        Assertions.assertEquals(4, icStatsOut.getHotValues().size());

        // left outer join,
        // ia.hotValues:  "2", "3", "4" -> "2", "3", "4"
        // ib.hotValues: "4", "5" -> "4"
        ColumnStatistic iaStatsOut = outputStats.findColumnStatistics(ia);
        Assertions.assertEquals(2, iaStatsOut.getHotValues().size());

        ColumnStatistic ibStatsOut = outputStats.findColumnStatistics(ib);
        Assertions.assertEquals(1, ibStatsOut.getHotValues().size());
    }

    @Test
    public void testRightOuterJoinSkew() {
        double rowCount = 100;
        Pair<Expression, ArrayList<SlotReference>> pair = StatsTestUtil.instance.createExpr("ia = ib");
        Expression joinCondition = pair.first;
        SlotReference ia = pair.second.get(0);
        ColumnStatistic iaStats = StatsTestUtil.instance.createColumnStatistic("ia", 10,
                rowCount, "1", "10", 0, new String[]{"1", "2"});

        SlotReference ib = pair.second.get(1);
        ColumnStatistic ibStats = StatsTestUtil.instance.createColumnStatistic("ib", 10,
                rowCount, "1", "10", 0, new String[]{"2", "3", "4"});

        SlotReference ic = new SlotReference("ic", IntegerType.INSTANCE);
        ColumnStatistic icStats = StatsTestUtil.instance.createColumnStatistic("ic", 10,
                rowCount, "1", "10", 0, new String[]{"4", "5", "6", "7"});

        LogicalJoin join = new LogicalJoin(JoinType.RIGHT_OUTER_JOIN, Lists.newArrayList(joinCondition),
                new DummyPlan(), new DummyPlan(),
                JoinReorderContext.EMPTY);

        StatsCalculator calculator = new StatsCalculator(null);

        Statistics leftStats = new Statistics(rowCount, ImmutableMap.of(ia, iaStats, ic, icStats));
        Statistics rightStats = new Statistics(rowCount, ImmutableMap.of(ib, ibStats));
        Statistics outputStats = calculator.computeJoin(join, leftStats, rightStats);

        ColumnStatistic icStatsOut = outputStats.findColumnStatistics(ic);
        Assertions.assertEquals(4, icStatsOut.getHotValues().size());

        // right outer join,
        // ia.hotValues:  "1", "2" -> "2"
        // ib.hotValues: "2", "3", "4" -> "2", "3", "4"
        ColumnStatistic iaStatsOut = outputStats.findColumnStatistics(ia);
        Assertions.assertEquals(1, iaStatsOut.getHotValues().size());

        ColumnStatistic ibStatsOut = outputStats.findColumnStatistics(ib);
        Assertions.assertEquals(3, ibStatsOut.getHotValues().size());
    }

    @Test
    public void testLeftSemiJoinSkew() {
        double rowCount = 100;
        Pair<Expression, ArrayList<SlotReference>> pair = StatsTestUtil.instance.createExpr("ia = ib");
        Expression joinCondition = pair.first;
        SlotReference ia = pair.second.get(0);
        ColumnStatistic iaStats = StatsTestUtil.instance.createColumnStatistic("ia", 10,
                rowCount, "1", "10", 0, new String[]{"0", "1", "2"});

        SlotReference ib = pair.second.get(1);
        ColumnStatistic ibStats = StatsTestUtil.instance.createColumnStatistic("ib", 10,
                rowCount, "1", "10", 0, new String[]{"2", "3", "4"});

        SlotReference ic = new SlotReference("ic", IntegerType.INSTANCE);
        ColumnStatistic icStats = StatsTestUtil.instance.createColumnStatistic("ic", 10,
                rowCount, "1", "10", 0, new String[]{"4", "5", "6", "7"});

        LogicalJoin join = new LogicalJoin(JoinType.LEFT_SEMI_JOIN, Lists.newArrayList(joinCondition),
                new DummyPlan(), new DummyPlan(),
                JoinReorderContext.EMPTY);

        StatsCalculator calculator = new StatsCalculator(null);

        Statistics leftStats = new Statistics(rowCount, ImmutableMap.of(ia, iaStats, ic, icStats));
        Statistics rightStats = new Statistics(rowCount, ImmutableMap.of(ib, ibStats));
        Statistics outputStats = calculator.computeJoin(join, leftStats, rightStats);

        ColumnStatistic icStatsOut = outputStats.findColumnStatistics(ic);
        Assertions.assertEquals(4, icStatsOut.getHotValues().size());

        // left semi join,
        // ia.hotValues:  "0", "1", "2" -> "0", "1", "2"
        // ib.hotValues: "2", "3", "4"
        ColumnStatistic iaStatsOut = outputStats.findColumnStatistics(ia);
        Assertions.assertEquals(3, iaStatsOut.getHotValues().size());
    }

    @Test
    public void testSemiJoinNdvUsesMatchingInput() {
        SlotReference leftKey = new SlotReference("leftKey", IntegerType.INSTANCE);
        SlotReference rightKey = new SlotReference("rightKey", IntegerType.INSTANCE);
        ColumnStatistic wideKey = new ColumnStatisticBuilder(10_000).setNdv(1_000).build();
        ColumnStatistic narrowKey = new ColumnStatisticBuilder(10_000).setNdv(300).build();

        for (JoinType joinType : ImmutableList.of(JoinType.LEFT_SEMI_JOIN, JoinType.RIGHT_SEMI_JOIN)) {
            boolean keepLeft = joinType.isLeftSemiJoin();
            Statistics left = new Statistics(10_000, ImmutableMap.of(leftKey, keepLeft ? wideKey : narrowKey));
            Statistics right = new Statistics(10_000, ImmutableMap.of(rightKey, keepLeft ? narrowKey : wideKey));
            SlotReference retainedKey = keepLeft ? leftKey : rightKey;
            for (EqualTo equal : ImmutableList.of(new EqualTo(leftKey, rightKey), new EqualTo(rightKey, leftKey))) {
                LogicalJoin<Plan, Plan> join = new LogicalJoin<>(joinType, ImmutableList.of(equal),
                        new DummyPlan(), new DummyPlan(), JoinReorderContext.EMPTY);
                Statistics output = JoinEstimation.estimate(left, right, join);
                Assertions.assertEquals(ImmutableSet.of(retainedKey), output.columnStatistics().keySet());
                Assertions.assertEquals(300, output.findColumnStatistics(retainedKey).ndv);
            }
        }

        Statistics left = new Statistics(10_000, ImmutableMap.of(leftKey, wideKey));
        SlotReference rightValue = new SlotReference("rightValue", IntegerType.INSTANCE);
        Statistics unknownRight = new Statistics(10_000, ImmutableMap.of(
                rightKey, ColumnStatistic.UNKNOWN, rightValue, narrowKey));
        LogicalJoin<Plan, Plan> join = new LogicalJoin<>(JoinType.LEFT_SEMI_JOIN,
                ImmutableList.of(new EqualTo(leftKey, rightKey)),
                new DummyPlan(), new DummyPlan(), JoinReorderContext.EMPTY);
        Statistics output = JoinEstimation.estimate(left, unknownRight, join);
        Assertions.assertEquals(ImmutableSet.of(leftKey), output.columnStatistics().keySet());
        Assertions.assertEquals(1_000, output.findColumnStatistics(leftKey).ndv);
    }

    @Test
    public void testSemiOrAntiJoinValidatesOnlyRetainedColumns() {
        SlotReference retainedKey = new SlotReference("retainedKey", IntegerType.INSTANCE);
        SlotReference matchingKey = new SlotReference("matchingKey", IntegerType.INSTANCE);
        SlotReference payload = new SlotReference("payload", IntegerType.INSTANCE);
        ColumnStatistic retained = new ColumnStatisticBuilder(100).setNdv(40).setNumNulls(40).build();
        ColumnStatistic original = new ColumnStatisticBuilder(1_000).setNdv(20).build();
        ColumnStatistic matching = new ColumnStatisticBuilder(original).setNdv(10).build();
        ColumnStatistic discarded = Mockito.spy(new ColumnStatisticBuilder(1_000).setNdv(500).build());
        Statistics retainedStats = new Statistics(100, ImmutableMap.of(retainedKey, retained));
        Statistics matchingStats = new Statistics(500, ImmutableMap.of(matchingKey, matching, payload, discarded));
        for (JoinType type : ImmutableList.of(JoinType.LEFT_SEMI_JOIN, JoinType.RIGHT_SEMI_JOIN,
                JoinType.LEFT_ANTI_JOIN, JoinType.RIGHT_ANTI_JOIN, JoinType.NULL_AWARE_LEFT_ANTI_JOIN)) {
            boolean keepLeft = type.isLeftSemiOrAntiJoin();
            LogicalJoin<Plan, Plan> join = new LogicalJoin<>(type,
                    ImmutableList.of(new EqualTo(matchingKey, retainedKey)),
                    new DummyPlan(), new DummyPlan(), JoinReorderContext.EMPTY);
            Statistics output = JoinEstimation.estimate(keepLeft ? retainedStats : matchingStats,
                    keepLeft ? matchingStats : retainedStats, join);

            Assertions.assertEquals(50, output.getRowCount());
            Assertions.assertEquals(ImmutableSet.of(retainedKey), output.columnStatistics().keySet());
            ColumnStatistic key = output.findColumnStatistics(retainedKey);
            Assertions.assertEquals(type.isSemiJoin() ? 10 : 40, key.ndv);
            // Validation caps nulls at 50 - 40 before applying the semi join bound of 10.
            Assertions.assertEquals(10, key.numNulls);
        }
        Mockito.verifyNoInteractions(discarded);
    }

    @Test
    public void testSemiJoinFallbackPrunesBeforeValidation() {
        SlotReference a = new SlotReference("a", IntegerType.INSTANCE);
        SlotReference b = new SlotReference("b", IntegerType.INSTANCE);
        ColumnStatistic discarded = Mockito.spy(new ColumnStatisticBuilder(1_000).setNdv(500).build());
        Statistics left = new Statistics(10, ImmutableMap.of(a, new ColumnStatisticBuilder(10).setNdv(5).build()));
        Statistics right = new Statistics(1_000, ImmutableMap.of(b, discarded));
        LogicalJoin<Plan, Plan> join = new LogicalJoin<>(JoinType.LEFT_SEMI_JOIN, ImmutableList.of(),
                new DummyPlan(), new DummyPlan(), JoinReorderContext.EMPTY);

        Statistics output = JoinEstimation.estimate(left, right, join);
        Assertions.assertEquals(10, output.getRowCount());
        Assertions.assertEquals(ImmutableSet.of(a), output.columnStatistics().keySet());
        Mockito.verifyNoInteractions(discarded);
    }

    @Test
    public void testSemiJoinFallbackAppliesResidualSelectivity() {
        SlotReference a = new SlotReference("a", IntegerType.INSTANCE);
        SlotReference b = new SlotReference("b", IntegerType.INSTANCE);
        Statistics left = new Statistics(10, ImmutableMap.of(a,
                new ColumnStatisticBuilder(10).setNdv(5).setMinValue(10).setMaxValue(14).build()));
        Statistics right = new Statistics(10, ImmutableMap.of(b,
                new ColumnStatisticBuilder(10).setNdv(5).setMinValue(0).setMaxValue(4).build()));
        LogicalJoin<Plan, Plan> join = new LogicalJoin<>(JoinType.LEFT_SEMI_JOIN,
                ImmutableList.of(), ImmutableList.of(new LessThan(a, b)),
                new DummyPlan(), new DummyPlan(), JoinReorderContext.EMPTY);

        Statistics output = JoinEstimation.estimate(left, right, join);
        // No pair can satisfy a < b. The inner join estimate has a one-row floor.
        Assertions.assertEquals(1, output.getRowCount());
        Assertions.assertEquals(ImmutableSet.of(a), output.columnStatistics().keySet());
    }

    @Test
    public void testProjectReliabilityUsesInputSlot() {
        SlotReference input = new SlotReference("a", IntegerType.INSTANCE);
        Group child = newFakeGroup();
        child.setStatistics(new Statistics(100, ImmutableMap.of(input, ColumnStatistic.UNKNOWN)));
        Alias output = new Alias(input, "b");
        LogicalProject<GroupPlan> project = new LogicalProject<>(ImmutableList.of(output), new GroupPlan(child));
        GroupExpression expression = new GroupExpression(project, ImmutableList.of(child));
        Group owner = new Group(null, expression, null);
        StatsCalculator.estimate(expression, null);

        Assertions.assertEquals(ImmutableSet.of(output.toSlot()), owner.getStatistics().columnStatistics().keySet());
        Assertions.assertFalse(owner.isStatsReliable());
    }

    @Test
    public void testExceptReliabilityUsesAllInputs() {
        ColumnStatistic known = new ColumnStatisticBuilder(100).setNdv(10).build();
        checkExceptReliability(known, ColumnStatistic.UNKNOWN);
        checkExceptReliability(ColumnStatistic.UNKNOWN, known);
    }

    private void checkExceptReliability(ColumnStatistic firstColumn, ColumnStatistic lastColumn) {
        SlotReference a = new SlotReference("a", IntegerType.INSTANCE);
        SlotReference b = new SlotReference("b", IntegerType.INSTANCE);
        SlotReference c = new SlotReference("c", IntegerType.INSTANCE);
        ColumnStatistic known = new ColumnStatisticBuilder(100).setNdv(10).build();
        Group first = newFakeGroup();
        Group second = newFakeGroup();
        Group third = newFakeGroup();
        Statistics lastStats = Mockito.spy(new Statistics(100, ImmutableMap.of(c, lastColumn)));
        first.setStatistics(new Statistics(100, ImmutableMap.of(a, firstColumn)));
        second.setStatistics(new Statistics(100, ImmutableMap.of(b, known)));
        third.setStatistics(lastStats);
        LogicalExcept except = new LogicalExcept(Qualifier.DISTINCT, ImmutableList.of(a),
                ImmutableList.of(ImmutableList.of(a), ImmutableList.of(b), ImmutableList.of(c)),
                ImmutableList.of(new GroupPlan(first), new GroupPlan(second), new GroupPlan(third)));
        GroupExpression expression = new GroupExpression(except, ImmutableList.of(first, second, third));
        Group owner = new Group(null, expression, null);
        StatsCalculator.estimate(expression, null);

        Assertions.assertFalse(owner.isStatsReliable());
        if (firstColumn.isUnKnown) {
            Mockito.verifyNoInteractions(lastStats);
        }
    }

    @Test
    public void testUnionReliabilityUsesRegularInputs() {
        ColumnStatistic known = new ColumnStatisticBuilder(100).setNdv(10).build();
        List<List<NamedExpression>> constants = ImmutableList.of(
                ImmutableList.of(new Alias(new IntegerLiteral(1), "k")));
        Assertions.assertAll(
                () -> checkUnionReliability(known, ImmutableList.of(), true),
                () -> checkUnionReliability(ColumnStatistic.UNKNOWN, ImmutableList.of(), false),
                () -> checkUnionReliability(known, constants, true),
                () -> checkUnionReliability(ColumnStatistic.UNKNOWN, constants, false));
    }

    private void checkUnionReliability(ColumnStatistic rightStats, List<List<NamedExpression>> constants,
            boolean expectedReliable) {
        SlotReference a = new SlotReference("a", IntegerType.INSTANCE);
        SlotReference b = new SlotReference("b", IntegerType.INSTANCE);
        Group left = newFakeGroup();
        Group right = newFakeGroup();
        left.setStatistics(new Statistics(100, ImmutableMap.of(a,
                new ColumnStatisticBuilder(100).setNdv(10).build())));
        right.setStatistics(new Statistics(100, ImmutableMap.of(b, rightStats)));
        LogicalUnion union = new LogicalUnion(Qualifier.ALL, ImmutableList.of(a),
                ImmutableList.of(ImmutableList.of(a), ImmutableList.of(b)), constants, false,
                ImmutableList.of(new GroupPlan(left), new GroupPlan(right)));
        GroupExpression expression = new GroupExpression(union, ImmutableList.of(left, right));
        Group owner = new Group(null, expression, null);
        StatsCalculator.estimate(expression, null);

        Assertions.assertEquals(200 + constants.size(), owner.getStatistics().getRowCount());
        Assertions.assertEquals(expectedReliable, owner.isStatsReliable());
    }

    @Test
    public void testSemiJoinCommutesWithUnknownResidual() {
        LogicalOlapScan left = PlanConstructor.newLogicalOlapScan(1, "l", 0);
        LogicalOlapScan right = PlanConstructor.newLogicalOlapScan(2, "r", 0);
        EqualTo key = new EqualTo(left.getOutput().get(0), right.getOutput().get(0));
        LessThan residual = new LessThan(left.getOutput().get(1), right.getOutput().get(1));
        LogicalJoin<Plan, Plan> join = new LogicalJoin<>(JoinType.LEFT_SEMI_JOIN,
                ImmutableList.of(key), ImmutableList.of(residual), left, right, JoinReorderContext.EMPTY);
        ConnectContext previousContext = ConnectContext.get();
        try {
            CascadesContext context = MemoTestUtils.createCascadesContext(join);
            Group root = context.getMemo().getRoot();
            GroupExpression expression = root.getLogicalExpression();
            // Model two join clusters. LEFT_ZIG_ZAG cannot commute them even when the left input is smaller.
            expression.child(0).setStatistics(new Statistics(10_000, 2, ImmutableMap.of(
                    key.left(), new ColumnStatisticBuilder(10_000).setNdv(100).build(),
                    residual.left(), ColumnStatistic.UNKNOWN)));
            expression.child(1).setStatistics(new Statistics(10_000_000, 2, ImmutableMap.of(
                    key.right(), new ColumnStatisticBuilder(10_000_000).setNdv(100).build(),
                    residual.right(), ColumnStatistic.UNKNOWN)));
            StatsCalculator.estimate(expression, context);
            context.pushJob(new OptimizeGroupJob(root, context.getCurrentJobContext()));
            context.getJobScheduler().executeJobPool(context);

            Assertions.assertTrue(root.getLogicalExpressions().stream().anyMatch(candidate ->
                    ((LogicalJoin<?, ?>) candidate.getPlan()).getJoinType().isRightSemiJoin()
                            && candidate.child(1) == expression.child(0)));
        } finally {
            ConnectContext.remove();
            if (previousContext != null) {
                previousContext.setThreadLocalInfo();
            }
        }
    }

    @Test
    public void testJoinReliabilityIgnoresNonEqualityPredicates() {
        SlotReference a = new SlotReference("a", IntegerType.INSTANCE);
        SlotReference b = new SlotReference("b", IntegerType.INSTANCE);
        Group left = newFakeGroup();
        Group right = newFakeGroup();
        left.setStatistics(new Statistics(100, ImmutableMap.of(a, ColumnStatistic.UNKNOWN)));
        right.setStatistics(new Statistics(100, ImmutableMap.of(b, ColumnStatistic.UNKNOWN)));
        LogicalJoin<GroupPlan, GroupPlan> join = new LogicalJoin<>(JoinType.INNER_JOIN,
                ImmutableList.of(), ImmutableList.of(new LessThan(a, b)),
                new GroupPlan(left), new GroupPlan(right), JoinReorderContext.EMPTY);
        GroupExpression expression = new GroupExpression(join, ImmutableList.of(left, right));
        Group owner = new Group(null, expression, null);
        StatsCalculator.estimate(expression, null);

        Assertions.assertTrue(owner.isStatsReliable());

        LogicalJoin<Plan, Plan> withEquality = join.withJoinConjuncts(
                ImmutableList.of(new NullSafeEqual(a, b)), join.getOtherJoinConjuncts(), JoinReorderContext.EMPTY);
        GroupExpression withKey = new GroupExpression(withEquality, ImmutableList.of(left, right));
        Group keyedOwner = new Group(null, withKey, null);
        StatsCalculator.estimate(withKey, null);
        Assertions.assertFalse(keyedOwner.isStatsReliable());
    }

    @Test
    public void testJoinReliabilityChecksEachEquality() {
        SlotReference leftA = new SlotReference("a", IntegerType.INSTANCE);
        SlotReference leftB = new SlotReference("b", IntegerType.INSTANCE);
        SlotReference rightA = new SlotReference("a", IntegerType.INSTANCE);
        SlotReference rightB = new SlotReference("b", IntegerType.INSTANCE);
        ColumnStatistic known = new ColumnStatisticBuilder(100).setNdv(10).build();
        Group left = newFakeGroup();
        Group right = newFakeGroup();
        left.setStatistics(new Statistics(100, ImmutableMap.of(leftA, known, leftB, ColumnStatistic.UNKNOWN)));
        right.setStatistics(new Statistics(100, ImmutableMap.of(rightA, known, rightB, ColumnStatistic.UNKNOWN)));
        LogicalJoin<GroupPlan, GroupPlan> join = new LogicalJoin<>(JoinType.LEFT_SEMI_JOIN,
                ImmutableList.of(new EqualTo(leftA, rightA), new EqualTo(leftB, rightB)),
                new GroupPlan(left), new GroupPlan(right), JoinReorderContext.EMPTY);
        GroupExpression expression = new GroupExpression(join, ImmutableList.of(left, right));
        Group owner = new Group(null, expression, null);
        StatsCalculator.estimate(expression, null);

        Assertions.assertFalse(owner.isStatsReliable());
    }

    @Test
    public void testSemiOrAntiJoinReliabilityUsesBothInputs() {
        ColumnStatistic known = new ColumnStatisticBuilder(10_000).setNdv(100).build();
        for (JoinType type : ImmutableList.of(JoinType.LEFT_SEMI_JOIN, JoinType.RIGHT_SEMI_JOIN,
                JoinType.LEFT_ANTI_JOIN, JoinType.RIGHT_ANTI_JOIN, JoinType.NULL_AWARE_LEFT_ANTI_JOIN)) {
            checkJoinReliability(type, ColumnStatistic.UNKNOWN, ColumnStatistic.UNKNOWN, false);
            checkJoinReliability(type, known, ColumnStatistic.UNKNOWN, true);
            checkJoinReliability(type, ColumnStatistic.UNKNOWN, known, true);
        }
    }

    private void checkJoinReliability(JoinType type, ColumnStatistic leftStats, ColumnStatistic rightStats,
            boolean expectedReliable) {
        SlotReference leftKey = new SlotReference("leftKey", IntegerType.INSTANCE);
        SlotReference rightKey = new SlotReference("rightKey", IntegerType.INSTANCE);
        Group left = newFakeGroup();
        Group right = newFakeGroup();
        left.setStatistics(new Statistics(10_000, ImmutableMap.of(leftKey, leftStats)));
        right.setStatistics(new Statistics(10_000, ImmutableMap.of(rightKey, rightStats)));
        LogicalJoin<GroupPlan, GroupPlan> join = new LogicalJoin<>(type,
                ImmutableList.of(new EqualTo(rightKey, leftKey)),
                new GroupPlan(left), new GroupPlan(right), JoinReorderContext.EMPTY);
        GroupExpression expression = new GroupExpression(join, ImmutableList.of(left, right));
        Group owner = new Group(null, expression, null);
        StatsCalculator.estimate(expression, null);

        Assertions.assertEquals(expectedReliable, owner.isStatsReliable(), type.name());
        SlotReference retainedKey = type.isLeftSemiOrAntiJoin() ? leftKey : rightKey;
        Assertions.assertEquals(ImmutableSet.of(retainedKey), owner.getStatistics().columnStatistics().keySet());
    }

    @Test
    public void testSemiJoinUsesTightestNdvBound() {
        SlotReference a = new SlotReference("a", IntegerType.INSTANCE);
        SlotReference b = new SlotReference("b", IntegerType.INSTANCE);
        SlotReference c = new SlotReference("c", IntegerType.INSTANCE);
        Statistics left = new Statistics(10_000, ImmutableMap.of(a,
                new ColumnStatisticBuilder(10_000).setNdv(1_000).build()));
        Statistics right = new Statistics(10_000, ImmutableMap.of(
                b, new ColumnStatisticBuilder(10_000).setNdv(100).build(),
                c, new ColumnStatisticBuilder(10_000).setNdv(300).build()));
        ImmutableList<Expression> equalities = ImmutableList.of(new EqualTo(a, b), new EqualTo(c, a));
        for (List<Expression> predicates : ImmutableList.of(equalities, equalities.reverse())) {
            LogicalJoin<Plan, Plan> join = new LogicalJoin<>(JoinType.LEFT_SEMI_JOIN, predicates,
                    new DummyPlan(), new DummyPlan(), JoinReorderContext.EMPTY);
            Statistics output = JoinEstimation.estimate(left, right, join);
            Assertions.assertEquals(ImmutableSet.of(a), output.columnStatistics().keySet());
            Assertions.assertEquals(100, output.findColumnStatistics(a).ndv);
        }
    }

    @Test
    public void testSemiJoinDoesNotBoundKeyThroughLossyCast() {
        SlotReference a = new SlotReference("a", IntegerType.INSTANCE);
        SlotReference b = new SlotReference("b", TinyIntType.INSTANCE);
        SlotReference c = new SlotReference("c", IntegerType.INSTANCE);
        SlotReference d = new SlotReference("d", IntegerType.INSTANCE);
        ColumnStatistic wide = new ColumnStatisticBuilder(10_000).setNdv(1_000).build();
        Statistics left = new Statistics(10_000, ImmutableMap.of(a, wide, c, wide));
        Statistics right = new Statistics(10_000, ImmutableMap.of(
                b, new ColumnStatisticBuilder(10_000).setNdv(10).build(),
                d, new ColumnStatisticBuilder(10_000).setNdv(100).build()));
        // The bare equality keeps the estimate on the direct semi join path.
        LogicalJoin<Plan, Plan> join = new LogicalJoin<>(JoinType.LEFT_SEMI_JOIN,
                ImmutableList.of(new EqualTo(new Cast(a, TinyIntType.INSTANCE), b), new EqualTo(c, d)),
                new DummyPlan(), new DummyPlan(), JoinReorderContext.EMPTY);
        Statistics output = JoinEstimation.estimate(left, right, join);
        Assertions.assertEquals(ImmutableSet.of(a, c), output.columnStatistics().keySet());
        Assertions.assertEquals(1_000, output.findColumnStatistics(a).ndv);
        Assertions.assertEquals(100, output.findColumnStatistics(c).ndv);
    }

    @Test
    public void testAntiJoinNdvIsNotBoundedByMatchingInput() {
        SlotReference leftKey = new SlotReference("leftKey", IntegerType.INSTANCE);
        SlotReference rightKey = new SlotReference("rightKey", IntegerType.INSTANCE);
        ColumnStatistic wideKey = new ColumnStatisticBuilder(10_000).setNdv(1_000).build();
        ColumnStatistic singleValueKey = new ColumnStatisticBuilder(10_000).setNdv(1).build();

        for (JoinType type : ImmutableList.of(JoinType.LEFT_ANTI_JOIN, JoinType.RIGHT_ANTI_JOIN,
                JoinType.NULL_AWARE_LEFT_ANTI_JOIN)) {
            boolean keepLeft = type.isLeftSemiOrAntiJoin();
            Statistics left = new Statistics(10_000, ImmutableMap.of(leftKey, keepLeft ? wideKey : singleValueKey));
            Statistics right = new Statistics(10_000, ImmutableMap.of(rightKey, keepLeft ? singleValueKey : wideKey));
            LogicalJoin<Plan, Plan> join = new LogicalJoin<>(type, ImmutableList.of(new EqualTo(rightKey, leftKey)),
                    new DummyPlan(), new DummyPlan(), JoinReorderContext.EMPTY);
            Statistics output = JoinEstimation.estimate(left, right, join);
            Assertions.assertEquals(ImmutableSet.of(keepLeft ? leftKey : rightKey), output.columnStatistics().keySet());
            Assertions.assertEquals(1_000, output.findColumnStatistics(keepLeft ? leftKey : rightKey).ndv);
        }
    }

    @Test
    public void testMarkJoinDoesNotFilterRetainedKeyNdv() {
        SlotReference leftKey = new SlotReference("leftKey", IntegerType.INSTANCE);
        SlotReference rightKey = new SlotReference("rightKey", IntegerType.INSTANCE);
        Statistics left = new Statistics(10_000, ImmutableMap.of(leftKey,
                new ColumnStatisticBuilder(10_000).setNdv(1_000).build()));
        Statistics right = new Statistics(10_000, ImmutableMap.of(rightKey,
                new ColumnStatisticBuilder(10_000).setNdv(1).build()));
        LogicalJoin<Plan, Plan> join = new LogicalJoin<>(JoinType.LEFT_SEMI_JOIN,
                ImmutableList.of(new EqualTo(leftKey, rightKey)), ImmutableList.of(), ImmutableList.of(),
                new DistributeHint(DistributeType.NONE), Optional.of(new MarkJoinSlotReference("mark")),
                new DummyPlan(), new DummyPlan(), JoinReorderContext.EMPTY);
        Statistics output = JoinEstimation.estimate(left, right, join);
        Assertions.assertEquals(left.getRowCount(), output.getRowCount());
        Assertions.assertEquals(ImmutableSet.of(leftKey), output.columnStatistics().keySet());
        Assertions.assertEquals(1_000, output.findColumnStatistics(leftKey).ndv);
    }

    @Test
    public void testAggSkew() {
        double rowCount = 100;
        Pair<Expression, ArrayList<SlotReference>> pair = StatsTestUtil.instance.createExpr("ia");
        SlotReference ia = pair.second.get(0);
        LogicalAggregate agg = new LogicalAggregate(
                ImmutableList.of(ia),
                ImmutableList.of(ia),
                new DummyPlan()
        );

        ColumnStatistic iaStats = StatsTestUtil.instance.createColumnStatistic("ia", 10,
                rowCount, "1", "10", 0, new String[]{"0", "1", "2"});

        Statistics inputStats = new Statistics(rowCount, ImmutableMap.of(ia, iaStats));
        StatsCalculator calculator = new StatsCalculator(null);
        Statistics outputStats = calculator.computeAggregate(agg, inputStats);
        ColumnStatistic iaStatsOut = outputStats.findColumnStatistics(ia);
        Assertions.assertNull(iaStatsOut.getHotValues());
    }

    @Test
    public void testExceptSkew() {
        double rowCount = 100;
        Pair<Expression, ArrayList<SlotReference>> pair1 = StatsTestUtil.instance.createExpr("ia");
        SlotReference ia = pair1.second.get(0);
        SlotReference ib = StatsTestUtil.instance.createExpr("ia").second.get(0);
        LogicalExcept exceptAll = new LogicalExcept(
                Qualifier.ALL,
                ImmutableList.of(ia),
                ImmutableList.of(
                        ImmutableList.of(ia),
                        ImmutableList.of(ib)
                ),
                ImmutableList.of(new DummyPlan(), new DummyPlan())
        );
        ColumnStatistic iaStats = StatsTestUtil.instance.createColumnStatistic("ia", 10,
                rowCount, "1", "10", 0, new String[]{"0", "1", "2"});
        Statistics child0Stats = new Statistics(rowCount, ImmutableMap.of(ia, iaStats));
        StatsCalculator calculator = new StatsCalculator(null);
        Statistics outputStats = calculator.computeExcept(exceptAll, child0Stats);
        ColumnStatistic iaStatsOut = outputStats.findColumnStatistics(ia);
        Assertions.assertEquals(3, iaStatsOut.getHotValues().size());
    }

    @Test
    public void testUnionSkew() {
        double rowCount = 100;
        Pair<Expression, ArrayList<SlotReference>> pair1 = StatsTestUtil.instance.createExpr("ia");
        SlotReference ia = pair1.second.get(0);
        SlotReference ib = StatsTestUtil.instance.createExpr("ia").second.get(0);
        LogicalUnion unionAll = new LogicalUnion(
                Qualifier.ALL,
                ImmutableList.of(ia),
                ImmutableList.of(
                        ImmutableList.of(ia),
                        ImmutableList.of(ib)
                ),
                ImmutableList.of(),
                true,
                ImmutableList.of(new DummyPlan(), new DummyPlan())
        );
        ColumnStatistic iaStats = StatsTestUtil.instance.createColumnStatistic("ia", 30,
                rowCount, "1", "10", 0, ImmutableMap.of("0", 0.40f, "1", 0.50f));
        ColumnStatistic ibStats = StatsTestUtil.instance.createColumnStatistic("ia", 30,
                rowCount, "1", "10", 0, ImmutableMap.of("1", 0.40f, "2", 0.40f));
        Statistics child0Stats = new Statistics(rowCount, ImmutableMap.of(ia, iaStats));
        Statistics child1Stats = new Statistics(rowCount, ImmutableMap.of(ib, ibStats));

        StatsCalculator calculator = new StatsCalculator(null);
        Statistics outputStats = calculator.computeUnion(unionAll, ImmutableList.of(child0Stats, child1Stats));
        ColumnStatistic iaStatsOut = outputStats.findColumnStatistics(ia);
        Assertions.assertEquals(3, iaStatsOut.getHotValues().size());
        Assertions.assertTrue(containsHotValue(iaStatsOut, "1"));
    }

    private boolean containsHotValue(ColumnStatistic columnStatistic, String value) {
        if (columnStatistic.getHotValues() == null) {
            return false;
        }
        return columnStatistic.getHotValues().keySet().stream()
                .anyMatch(literal -> literal.getStringValue().equals(value));
    }

    @Test
    public void testLimitSkew() {
        LogicalLimit limit = new LogicalLimit(10, 10, LimitPhase.GLOBAL, new DummyPlan());
        double rowCount = 100;
        Pair<Expression, ArrayList<SlotReference>> pair1 = StatsTestUtil.instance.createExpr("ia");
        SlotReference ia = pair1.second.get(0);
        ColumnStatistic iaStats = StatsTestUtil.instance.createColumnStatistic("ia", 10,
                rowCount, "1", "10", 0, ImmutableMap.of("0", 0.40f, "1", 0.50f));

        Statistics childStats = new Statistics(rowCount, ImmutableMap.of(ia, iaStats));
        StatsCalculator calculator = new StatsCalculator(null);
        Statistics outputStats = calculator.computeLimit(limit, childStats);
        Assertions.assertNull(outputStats.findColumnStatistics(ia).getHotValues());
    }

    @Test
    public void testDisableJoinReorderIfStatsInvalid() throws Exception {
        // Spy on the actual OlapTable instances to make getRowCountForIndex return -1.
        // JMockit's MockUp globally mocked ALL instances, but Mockito mockConstruction
        // only intercepts NEW instances. Since scan1/scan2/scan3 already contain
        // pre-existing OlapTable instances, we spy on their tables and replace via reflection.
        Field tableField = LogicalCatalogRelation.class.getDeclaredField("table");
        tableField.setAccessible(true);
        for (LogicalOlapScan scan : new LogicalOlapScan[]{scan1, scan2, scan3}) {
            OlapTable spyTable = Mockito.spy(scan.getTable());
            Mockito.doReturn(-1L).when(spyTable)
                    .getRowCountForIndex(Mockito.anyLong(), Mockito.anyBoolean());
            tableField.set(scan, spyTable);
        }

        LogicalJoin<?, ?> join = (LogicalJoin<?, ?>) new LogicalPlanBuilder(scan1)
                .join(scan2, JoinType.LEFT_OUTER_JOIN, Pair.of(0, 0))
                .join(scan3, JoinType.LEFT_OUTER_JOIN, Pair.of(0, 0))
                .build();

        CascadesContext cascadesContext = MemoTestUtils.createCascadesContext(join);
        cascadesContext.getConnectContext().getSessionVariable()
                .setVarOnce(SessionVariable.DISABLE_JOIN_REORDER, "false");
        StatsCalculator.disableJoinReorderIfStatsInvalid(ImmutableList.of(scan1, scan2, scan3), cascadesContext);
        // because table row count is -1, so disable join reorder
        Assertions.assertTrue(cascadesContext.getConnectContext().getSessionVariable().isDisableJoinReorder());
    }

    @Test
    public void testOlapScanWithPlanWithUnknownColumnStats() {
        boolean prevFlag = false;
        if (ConnectContext.get() != null) {
            prevFlag = ConnectContext.get().getState().isPlanWithUnKnownColumnStats();
            ConnectContext.get().getState().setPlanWithUnKnownColumnStats(true);
        }
        try {
            long tableId1 = 100;
            OlapTable table1 = PlanConstructor.newOlapTable(tableId1, "t_unknown", 0);
            List<String> qualifier = ImmutableList.of("test", "t");
            SlotReference slot1 = new SlotReference(new ExprId(0), "c1", IntegerType.INSTANCE, true, qualifier,
                    table1, new Column("c1", PrimitiveType.INT),
                    table1, new Column("c1", PrimitiveType.INT));

            LogicalOlapScan logicalOlapScan1 = (LogicalOlapScan) new LogicalOlapScan(
                    StatementScopeIdGenerator.newRelationId(), table1,
                    Collections.emptyList()).withGroupExprLogicalPropChildren(Optional.empty(),
                    Optional.of(new LogicalProperties(() -> ImmutableList.of(slot1), () -> DataTrait.EMPTY_TRAIT)), ImmutableList.of());

            GroupExpression groupExpression = new GroupExpression(logicalOlapScan1, ImmutableList.of());
            Group ownerGroup = new Group(null, groupExpression, null);
            StatsCalculator.estimate(groupExpression, null);
            Statistics stats = ownerGroup.getStatistics();
            Assertions.assertEquals(1, stats.columnStatistics().size());
            ColumnStatistic colStat = stats.columnStatistics().get(slot1);
            Assertions.assertTrue(colStat.isUnKnown);
        } finally {
            if (ConnectContext.get() != null) {
                ConnectContext.get().getState().setPlanWithUnKnownColumnStats(prevFlag);
            }
        }
    }

}
