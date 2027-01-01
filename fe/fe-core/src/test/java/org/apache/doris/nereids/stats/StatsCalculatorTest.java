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
import org.apache.doris.analysis.SlotRef;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.DatabaseIf;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.KeysType;
import org.apache.doris.catalog.ListPartitionItem;
import org.apache.doris.catalog.MaterializedIndexMeta;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.OlapTableWrapper;
import org.apache.doris.catalog.Partition;
import org.apache.doris.catalog.PartitionKey;
import org.apache.doris.catalog.PartitionType;
import org.apache.doris.catalog.PrimitiveType;
import org.apache.doris.common.Pair;
import org.apache.doris.datasource.CatalogIf;
import org.apache.doris.nereids.CascadesContext;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.memo.Group;
import org.apache.doris.nereids.memo.GroupExpression;
import org.apache.doris.nereids.properties.DataTrait;
import org.apache.doris.nereids.properties.LogicalProperties;
import org.apache.doris.nereids.properties.PhysicalProperties;
import org.apache.doris.nereids.rules.exploration.join.JoinReorderContext;
import org.apache.doris.nereids.rules.rewrite.SkewJoin;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.CaseWhen;
import org.apache.doris.nereids.trees.expressions.EqualTo;
import org.apache.doris.nereids.trees.expressions.ExprId;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.GreaterThan;
import org.apache.doris.nereids.trees.expressions.InPredicate;
import org.apache.doris.nereids.trees.expressions.IsNull;
import org.apache.doris.nereids.trees.expressions.Or;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.StatementScopeIdGenerator;
import org.apache.doris.nereids.trees.expressions.WhenClause;
import org.apache.doris.nereids.trees.expressions.functions.scalar.DaysAdd;
import org.apache.doris.nereids.trees.expressions.functions.scalar.If;
import org.apache.doris.nereids.trees.expressions.functions.scalar.WeekOfYear;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Year;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLiteral;
import org.apache.doris.nereids.trees.expressions.literal.NullLiteral;
import org.apache.doris.nereids.trees.plans.GroupPlan;
import org.apache.doris.nereids.trees.plans.JoinType;
import org.apache.doris.nereids.trees.plans.LimitPhase;
import org.apache.doris.nereids.trees.plans.PartitionPrunablePredicate;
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
import org.apache.doris.nereids.types.DateV2Type;
import org.apache.doris.nereids.types.IntegerType;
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
import org.apache.doris.statistics.model.StatisticsBuilder;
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
    public void nullableProjectionPreservesUnknownNullCount() {
        SlotReference date = new SlotReference("d", DateV2Type.INSTANCE, true);
        ColumnStatistic input = new ColumnStatisticBuilder(100).setNdv(54).setNullCountUnknown().build();
        Statistics source = new Statistics(100, Map.of(date, input));
        Alias weekOfYear = new Alias(new WeekOfYear(date), "w");
        LogicalProject<?> project = new LogicalProject<>(List.of(weekOfYear), scan1);
        StatsCalculator calculator = new StatsCalculator(null);
        Statistics projected = calculator.computeProject(project, source);
        Expression week = weekOfYear.toSlot();
        LogicalTopN<?> topN = new LogicalTopN<>(Collections.emptyList(), 100, 0, project);
        Statistics limited = calculator.computeTopN(topN, projected);
        Assertions.assertEquals(0.5, new FilterEstimation().estimate(new IsNull(week), limited).getRowCount());
        Assertions.assertTrue(limited.findColumnStatistics(week).nullCountUnknown);
        Assertions.assertTrue(ExpressionEstimation.estimate(new Year(date), source).nullCountUnknown);
        Assertions.assertTrue(ExpressionEstimation.estimate(
                new EqualTo(new IntegerLiteral(1), week), projected).nullCountUnknown);

        IsNull condition = new IsNull(week);
        IntegerLiteral one = new IntegerLiteral(1);
        Assertions.assertTrue(ExpressionEstimation.estimate(new If(condition, one, week), projected).nullCountUnknown);
        CaseWhen conditional = new CaseWhen(List.of(new WhenClause(condition, week)), one);
        Assertions.assertTrue(ExpressionEstimation.estimate(conditional, projected).nullCountUnknown);
        ColumnStatistic zero = new ColumnStatisticBuilder(input).setNumNulls(0).build();
        Statistics mixed = new Statistics(100, Map.of(date, zero, week, input));
        Assertions.assertTrue(ExpressionEstimation.estimate(new DaysAdd(date, week), mixed).nullCountUnknown);
        Assertions.assertFalse(ExpressionEstimation.estimate(new WeekOfYear(date),
                new Statistics(100, Map.of(date, zero))).nullCountUnknown);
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
    public void testProvenPartitionFilterUsesSelectedRows() throws Exception {
        try (MockPartitionPrunedScan fixture = mockPartitionPrunedScan(false, newTableStatistic(2), null)) {
            EqualTo predicate = new EqualTo(fixture.slot, new IntegerLiteral(2));
            LogicalFilter<Plan> filter = new LogicalFilter<>(ImmutableSet.of(predicate), fixture.scan);
            StatsCalculator calculator = new StatsCalculator(null);
            Assertions.assertEquals(1.5, calculator.computeFilter(filter, fixture.computeOlapScan()).getRowCount());

            Assertions.assertTrue(fixture.scan.getLogicalProperties().getTrait().getProvenConjuncts().isEmpty());
            fixture.selectListValues(2);
            fixture.prove(predicate);
            filter = new LogicalFilter<>(ImmutableSet.of(predicate), fixture.scan);
            Statistics selected = fixture.computeOlapScan();
            Assertions.assertEquals(4, calculator.computeFilter(filter, selected).getRowCount());
            Assertions.assertEquals(4, calculator.computeFilter(filter,
                    selected.withRowCountAndEnforceValid(4)).getRowCount());
            Assertions.assertEquals(1, selected.findColumnStatistics(fixture.slot).ndv);
            Assertions.assertEquals(0, selected.findColumnStatistics(fixture.slot).numNulls);
        }
    }

    @Test
    public void testProvenPartitionFilterUsesCopiedSlot() throws Exception {
        try (MockPartitionPrunedScan fixture = mockPartitionPrunedScan(false, newTableStatistic(2), null)) {
            fixture.selectListValues(2);
            SlotReference snapshot = fixture.slot.withExprId(new ExprId(2));
            PartitionPrunablePredicate proof = new PartitionPrunablePredicate(
                    ImmutableSet.copyOf(fixture.scan.getSelectedPartitionIds()), ImmutableList.of(snapshot),
                    ImmutableSet.of(new EqualTo(snapshot, new IntegerLiteral(2))));
            fixture.scan = fixture.scan.withPartitionPrunablePredicates(Optional.of(proof));

            EqualTo predicate = new EqualTo(fixture.slot, new IntegerLiteral(2));
            LogicalFilter<Plan> filter = new LogicalFilter<>(ImmutableSet.of(predicate), fixture.scan);
            Statistics selected = fixture.computeOlapScan();
            Assertions.assertEquals(4, new StatsCalculator(null).computeFilter(filter, selected).getRowCount());
            Assertions.assertEquals(1, selected.findColumnStatistics(fixture.slot).ndv);
            Assertions.assertEquals(0, selected.findColumnStatistics(fixture.slot).numNulls);
        }
    }

    @Test
    public void testProvenPartitionFilterUsesCopiedSlotOnMvIndex() {
        try (MockPartitionPrunedScan fixture = mockPartitionPrunedScan(false, ColumnStatistic.UNKNOWN, null)) {
            ConnectContext context = ConnectContext.get();
            context.setStatementContext(new StatementContext(null, null));
            IntegerLiteral value = new IntegerLiteral(2);
            fixture.prove(new EqualTo(fixture.slot, value));

            // Only the MV column's defining SlotRef links its new name and ExprId to the partition key.
            OlapTable table = fixture.scan.getTable();
            long mvIndexId = 20L;
            Column mvColumn = new Column("mv_val", PrimitiveType.INT);
            mvColumn.setDefineExpr(new SlotRef(null, fixture.slot.getName()));
            SlotReference mvSlot = SlotReference.fromColumn(
                    new ExprId(2), table, mvColumn, fixture.slot.getQualifier());
            fixture.scan = fixture.scan.withMaterializedIndexSelected(mvIndexId)
                    .withCachedOutput(ImmutableList.of(mvSlot));
            Mockito.when(table.getRowCountForIndex(mvIndexId, true)).thenReturn(9L);
            Mockito.when(table.getRowCountForPartitionIndex(1L, mvIndexId, true)).thenReturn(3L);
            StatisticsCache.OlapTableStatistics mvStats = Env.getCurrentEnv().getStatisticsCache()
                    .getOlapTableStats(fixture.scan);
            Mockito.when(mvStats.getColumnStatistics(mvSlot.getName(), context)).thenReturn(ColumnStatistic.UNKNOWN);

            LogicalFilter<Plan> filter = new LogicalFilter<>(ImmutableSet.of(new EqualTo(mvSlot, value)), fixture.scan);
            Statistics selected = fixture.computeOlapScan();
            Assertions.assertEquals(3, selected.getRowCount());
            Assertions.assertEquals(3, new StatsCalculator(null).computeFilter(filter, selected).getRowCount());
        }
    }

    @Test
    public void testProvenPartitionFilterUsesAllPartitionRows() {
        // Cached null counts can discount the IN predicate even though every partition satisfies it.
        try (MockPartitionPrunedScan fixture = mockPartitionPrunedScan(false, newTableStatistic(2), null)) {
            List<Long> allPartitions = ImmutableList.of(1L, 2L, 3L);
            fixture.scan = fixture.scan.withSelectedPartitionIds(allPartitions);
            InPredicate predicate = new InPredicate(fixture.slot,
                    ImmutableList.of(new IntegerLiteral(1), new IntegerLiteral(2)));
            fixture.prove(predicate);
            LogicalFilter<Plan> filter = new LogicalFilter<>(ImmutableSet.of(predicate), fixture.scan);
            Statistics scanStatistics = fixture.computeOlapScan();
            Assertions.assertEquals(12, scanStatistics.getRowCount());
            Assertions.assertEquals(12, new StatsCalculator(null).computeFilter(filter, scanStatistics).getRowCount());
        }
    }

    @Test
    public void testProvenPartitionFilterThroughAlias() {
        try (MockPartitionPrunedScan fixture = mockPartitionPrunedScan(false, ColumnStatistic.UNKNOWN, null)) {
            IntegerLiteral value = new IntegerLiteral(2);
            fixture.prove(new EqualTo(fixture.slot, value));
            Alias alias = new Alias(fixture.slot, "partition_key");
            LogicalProject<Plan> project = new LogicalProject<>(ImmutableList.of(fixture.slot, alias),
                    fixture.scan);
            LogicalFilter<Plan> filter = new LogicalFilter<>(
                    ImmutableSet.of(new EqualTo(alias.toSlot(), value)), project);
            StatsCalculator calculator = new StatsCalculator(null);
            Statistics projected = calculator.computeProject(project, fixture.computeOlapScan());
            Assertions.assertEquals(4, calculator.computeFilter(filter, projected).getRowCount());
        }
    }

    @Test
    public void testPartitionProofScope() {
        try (MockPartitionPrunedScan fixture = mockPartitionPrunedScan(false, ColumnStatistic.UNKNOWN, null)) {
            EqualTo predicate = new EqualTo(fixture.slot, new IntegerLiteral(2));
            fixture.prove(predicate);
            LogicalFilter<Plan> filter = new LogicalFilter<>(ImmutableSet.of(predicate), fixture.scan);
            LogicalLimit<Plan> limit = new LogicalLimit<>(3, 0, LimitPhase.ORIGIN, filter);
            LogicalProject<Plan> project = new LogicalProject<>(ImmutableList.of(fixture.slot), limit);
            Assertions.assertEquals(ImmutableSet.of(predicate),
                    project.getLogicalProperties().getTrait().getProvenConjuncts());

            Alias computed = new Alias(new EqualTo(fixture.slot, new IntegerLiteral(1)), "other");
            LogicalProject<Plan> computedProject = new LogicalProject<>(ImmutableList.of(computed), project);
            Assertions.assertTrue(computedProject.getLogicalProperties().getTrait().getProvenConjuncts().isEmpty());

            LogicalOlapScan expanded = fixture.scan.withSelectedPartitionIds(ImmutableList.of(1L, 2L));
            Assertions.assertTrue(expanded.getLogicalProperties().getTrait().getProvenConjuncts().isEmpty());
        }
    }

    @Test
    public void testPartitionProofRequiresMatchingPopulation() {
        for (boolean wrapper : new boolean[] {false, true}) {
            try (MockPartitionPrunedScan fixture = mockPartitionPrunedScan(
                    false, ColumnStatistic.UNKNOWN, null, wrapper, true)) {
                TableStatsMeta meta = Env.getCurrentEnv().getAnalysisManager()
                        .findTableStatsStatus(fixture.scan.getTable().getId());
                Mockito.when(meta.getRowCount(10L)).thenReturn(12L);
                EqualTo predicate = new EqualTo(fixture.slot, new IntegerLiteral(2));
                fixture.prove(predicate);
                LogicalFilter<Plan> filter = new LogicalFilter<>(ImmutableSet.of(predicate), fixture.scan);
                Statistics scanStats = fixture.computeOlapScan();
                Assertions.assertEquals(wrapper ? 4 : 12, scanStats.getRowCount());
                Assertions.assertEquals(wrapper ? 4 : 6,
                        new StatsCalculator(null).computeFilter(filter, scanStats).getRowCount());
            }
        }
    }

    @Test
    public void testListPartitionKeyDomain() throws Exception {
        ColumnStatistic cached = new ColumnStatisticBuilder(300).setNdv(100).setNumNulls(30)
                .setMinValue(1).setMinExpr(new IntLiteral(1)).setMaxValue(100).setMaxExpr(new IntLiteral(100))
                .build();
        try (MockPartitionPrunedScan fixture = mockPartitionPrunedScan(false, cached, null)) {
            OlapTable table = fixture.scan.getTable();
            Mockito.when(table.getRowCountForIndex(10L, true)).thenReturn(300L);
            Mockito.when(table.getRowCountForPartitionIndex(1L, 10L, true)).thenReturn(100L);
            fixture.selectListValues((Integer) null);
            fixture.prove(new IsNull(fixture.slot));
            Statistics nulls = fixture.computeOlapScan();
            Assertions.assertEquals(0, nulls.findColumnStatistics(fixture.slot).ndv);
            Assertions.assertEquals(100, nulls.findColumnStatistics(fixture.slot).numNulls);
            Assertions.assertEquals(1, StatsCalculator.estimateGroupByRowCount(ImmutableList.of(fixture.slot), nulls));

            fixture.selectListValues(1, 91, 92, 93, 94, 95, 96, 97, 98, 99, 100);
            fixture.prove(new Or(new EqualTo(fixture.slot, new IntegerLiteral(1)),
                    new GreaterThan(fixture.slot, new IntegerLiteral(90))));
            Statistics disjoint = fixture.computeOlapScan();
            Assertions.assertEquals(0, disjoint.findColumnStatistics(fixture.slot).numNulls);
            Assertions.assertEquals(11,
                    StatsCalculator.estimateGroupByRowCount(ImmutableList.of(fixture.slot), disjoint));
            Assertions.assertEquals(100, disjoint.getRowCount());
        }
    }

    @Test
    public void testListPartitionNdvIsAnUpperBound() throws Exception {
        try (MockPartitionPrunedScan fixture = mockPartitionPrunedScan(false, newTableStatistic(2), null)) {
            fixture.selectListValues(1, 2, 3, null);
            ColumnStatistic mixed = fixture.computeOlapScan().findColumnStatistics(fixture.slot);
            Assertions.assertEquals(2, mixed.ndv);
            Assertions.assertEquals(1, mixed.numNulls);
            fixture.selectListValues(1).setDefaultPartition(true);
            ColumnStatistic unbounded = fixture.computeOlapScan().findColumnStatistics(fixture.slot);
            Assertions.assertEquals(2, unbounded.ndv);
            Assertions.assertEquals(1, unbounded.numNulls);
        }
    }

    @Test
    public void testListPartitionDistinctValuesPerColumn() throws Exception {
        try (MockPartitionPrunedScan fixture = mockPartitionPrunedScan(false, newTableStatistic(2), null)) {
            ListPartitionItem item = fixture.selectListValues(2, 2);
            item.getItems().get(0).pushColumn(new IntLiteral(1), PrimitiveType.INT);
            item.getItems().get(1).pushColumn(new IntLiteral(2), PrimitiveType.INT);
            Mockito.when(fixture.scan.getTable().getPartitionColumns()).thenReturn(
                    ImmutableList.of(fixture.slot.getOriginalColumn().get(), new Column("k", PrimitiveType.INT)));
            ColumnStatistic key = fixture.computeOlapScan().findColumnStatistics(fixture.slot);
            Assertions.assertEquals(1, key.ndv);
            Assertions.assertEquals(0, key.numNulls);
        }
    }

    @Test
    public void testAllPartitionInKeepsSkewJoin() {
        IntegerLiteral hot = new IntegerLiteral(1);
        ColumnStatistic cached = new ColumnStatisticBuilder(12).setNdv(2)
                .setHotValues(ImmutableMap.of(hot, 0.98f)).build();
        try (MockPartitionPrunedScan fixture = mockPartitionPrunedScan(false, cached, null)) {
            ConnectContext context = ConnectContext.get();
            context.setStatementContext(new StatementContext(null, null));
            context.getStatementContext().setConnectContext(context);
            context.getSessionVariable().skewRewriteJoinSaltExplodeFactor = 8;
            fixture.scan = fixture.scan.withSelectedPartitionIds(fixture.scan.getTable().getPartitionIds());
            InPredicate in = new InPredicate(fixture.slot, ImmutableList.of(hot, new IntegerLiteral(2)));
            fixture.prove(in);
            LogicalFilter<Plan> filter = new LogicalFilter<>(ImmutableSet.of(in), fixture.scan);
            Statistics result = new StatsCalculator(null).computeFilter(filter, fixture.computeOlapScan());
            Assertions.assertEquals(cached.getHotValues(), result.findColumnStatistics(fixture.slot).getHotValues());
            filter.setStatistics(result);
            scan2.setStatistics(new StatisticsBuilder().setRowCount(1e10).build());
            LogicalJoin<Plan, Plan> join = new LogicalJoin<>(JoinType.LEFT_OUTER_JOIN,
                    ImmutableList.of(new EqualTo(fixture.slot, scan2.getOutput().get(0))),
                    filter, scan2, JoinReorderContext.EMPTY);
            CascadesContext cascadesContext = CascadesContext.initContext(
                    context.getStatementContext(), join, PhysicalProperties.ANY);
            Plan salted = new SkewJoin().build().transform(join, cascadesContext).get(0);
            Assertions.assertEquals(2, ((LogicalJoin<?, ?>) salted).getHashJoinConjuncts().size());
        }
    }

    @Test
    public void testProvenFilterRetriesOnlyStaleZero() {
        try (MockPartitionPrunedScan fixture = mockPartitionPrunedScan(false, newTableStatistic(2), null)) {
            OlapTable table = fixture.scan.getTable();
            TableStatsMeta meta = Mockito.mock(TableStatsMeta.class);
            Mockito.when(Env.getCurrentEnv().getAnalysisManager().findTableStatsStatus(table.getId())).thenReturn(meta);
            Mockito.when(table.getRowCountForPartitionIndex(1L, 10L, true)).thenReturn(0L);
            EqualTo key = new EqualTo(fixture.slot, new IntegerLiteral(2));
            fixture.prove(key);
            LogicalFilter<Plan> filter = new LogicalFilter<>(ImmutableSet.of(key), fixture.scan);
            StatsCalculator calculator = new StatsCalculator(null);
            Assertions.assertEquals(0, calculator.computeFilter(filter, fixture.computeOlapScan()).getRowCount());
            Mockito.when(meta.getBaseIndexDeltaRowCount(table)).thenReturn(100L);
            Statistics result = calculator.computeFilter(filter, fixture.computeOlapScan());
            Assertions.assertEquals(50, result.getRowCount());
            Assertions.assertEquals(0, result.getDeltaRowCount());
        }
    }

    @Test
    public void testProvenInRetainsKeyStatistics() throws Exception {
        ColumnStatistic cached = new ColumnStatisticBuilder(30000).setNdv(100).setNumNulls(300)
                .setHotValues(ImmutableMap.of(new IntegerLiteral(42), 0.4f))
                .setMinValue(1).setMinExpr(new IntLiteral(1)).setMaxValue(100).setMaxExpr(new IntLiteral(100))
                .build();
        try (MockPartitionPrunedScan fixture = mockPartitionPrunedScan(false, cached, null)) {
            fixture.selectListValues(1, 3);
            OlapTable table = fixture.scan.getTable();
            Mockito.when(table.getRowCountForIndex(10L, true)).thenReturn(30000L);
            Mockito.when(table.getRowCountForPartitionIndex(1L, 10L, true)).thenReturn(10000L);
            InPredicate predicate = new InPredicate(fixture.slot, ImmutableList.of(new IntegerLiteral(1),
                    new IntegerLiteral(3), new IntegerLiteral(3), new NullLiteral(IntegerType.INSTANCE)));
            fixture.prove(predicate);
            LogicalFilter<Plan> filter = new LogicalFilter<>(ImmutableSet.of(predicate), fixture.scan);
            Statistics result = new StatsCalculator(null).computeFilter(filter, fixture.computeOlapScan());
            ColumnStatistic key = result.findColumnStatistics(fixture.slot);
            Assertions.assertEquals(10000, result.getRowCount());
            Assertions.assertEquals(2, key.ndv);
            Assertions.assertEquals(0, key.numNulls);
            Assertions.assertEquals(1, key.minValue);
            Assertions.assertEquals(3, key.maxValue);
            Assertions.assertNull(key.getHotValues());
            Assertions.assertEquals(2, StatsCalculator.estimateGroupByRowCount(ImmutableList.of(fixture.slot), result));
            Assertions.assertEquals(100, cached.ndv);
        }
    }

    @Test
    public void testProvenInWithStaleBounds() throws Exception {
        // The cached range [2, 2] contains neither option.
        try (MockPartitionPrunedScan fixture = mockPartitionPrunedScan(false, newTableStatistic(2), null)) {
            fixture.selectListValues(1, 3);
            fixture.prove(new InPredicate(fixture.slot,
                    ImmutableList.of(new IntegerLiteral(1), new IntegerLiteral(3))));
            ColumnStatistic key = fixture.computeOlapScan().findColumnStatistics(fixture.slot);
            Assertions.assertEquals(2, key.ndv);
            Assertions.assertEquals(1, key.minValue);
            Assertions.assertEquals(3, key.maxValue);
            Assertions.assertEquals(0, key.numNulls);
        }
    }

    @Test
    public void testSingleResidualComparisonDiscardsStaleBounds() throws Exception {
        try (MockPartitionPrunedScan fixture = mockPartitionPrunedScan(false, newTableStatistic(2), null)) {
            fixture.selectListValues(2);
            TableStatsMeta meta = Mockito.mock(TableStatsMeta.class);
            OlapTable table = fixture.scan.getTable();
            Mockito.when(Env.getCurrentEnv().getAnalysisManager().findTableStatsStatus(table.getId())).thenReturn(meta);
            Mockito.when(meta.getBaseIndexDeltaRowCount(table)).thenReturn(100L);
            EqualTo proven = new EqualTo(fixture.slot, new IntegerLiteral(2));
            fixture.prove(proven);
            Statistics input = fixture.computeOlapScan();
            SlotReference payload = new SlotReference("payload", IntegerType.INSTANCE);
            input.addColumnStats(payload, new ColumnStatisticBuilder(4).setNdv(4)
                    .setMinValue(1).setMinExpr(new IntLiteral(1)).setMaxValue(10).setMaxExpr(new IntLiteral(10))
                    .build());
            LogicalFilter<Plan> filter = new LogicalFilter<>(ImmutableSet.of(proven,
                    new GreaterThan(payload, new IntegerLiteral(10))), fixture.scan);
            Statistics result = new StatsCalculator(null).computeFilter(filter, input);
            Assertions.assertEquals(50, result.getRowCount());
            Assertions.assertTrue(result.findColumnStatistics(payload).isUnKnown);
            Assertions.assertEquals(1, result.findColumnStatistics(fixture.slot).ndv);
            Assertions.assertEquals(0, result.getDeltaRowCount());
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
        Partition selectedPartition = Mockito.mock(Partition.class);

        long selectedPartitionId = 1L;
        long baseIndexId = 10L;
        Column column = new Column("val", PrimitiveType.INT);
        SlotReference slot = new SlotReference(new ExprId(1), "val", IntegerType.INSTANCE, true,
                ImmutableList.of("test", "tbl"), table, column, table, column);

        Mockito.when(env.getAnalysisManager()).thenReturn(analysisManager);
        Mockito.when(env.getStatisticsCache()).thenReturn(statisticsCache);
        Mockito.when(olapTableStatistics.getColumnStatistics("val", connectContext)).thenReturn(tableStatistic);
        if (partitionStatistic != null) {
            Mockito.when(olapTableStatistics.getPartitionColumnStatistics("p1", "val", connectContext))
                    .thenReturn(partitionStatistic);
        }
        Mockito.when(table.getBaseIndexId()).thenReturn(baseIndexId);
        Mockito.when(table.getKeysType()).thenReturn(KeysType.DUP_KEYS);
        Mockito.when(table.getPartitionIds()).thenReturn(ImmutableList.of(1L, 2L, 3L));
        Mockito.when(table.getPartition(Mockito.anyLong())).thenReturn(selectedPartition);
        LogicalOlapScan scan = new LogicalOlapScan(StatementScopeIdGenerator.newRelationId(), table)
                .withCachedOutput(ImmutableList.of(slot))
                .withSelectedPartitionIds(ImmutableList.of(selectedPartitionId));
        Mockito.when(table.getRowCountForIndex(baseIndexId, true)).thenReturn(12L);
        Mockito.when(table.getRowCountForPartitionIndex(selectedPartitionId, baseIndexId, true)).thenReturn(4L);
        if (explicitScanEstimate) {
            OlapTable origin = Mockito.mock(OlapTable.class);
            Mockito.when(((OlapTableWrapper) table).getOriginTable()).thenReturn(origin);
            Mockito.when(((OlapTableWrapper) table).hasRowCountEstimates(baseIndexId)).thenReturn(true);
            Mockito.when(statisticsCache.getOlapTableStats(origin, baseIndexId)).thenReturn(olapTableStatistics);
        } else {
            Mockito.when(statisticsCache.getOlapTableStats(Mockito.any(OlapScan.class)))
                    .thenReturn(olapTableStatistics);
        }
        if (userInjected) {
            TableStatsMeta tableStats = Mockito.mock(TableStatsMeta.class);
            tableStats.userInjected = true;
            Mockito.when(analysisManager.findTableStatsStatus(table.getId())).thenReturn(tableStats);
        }
        Mockito.when(table.getPartitionNum()).thenReturn(3);
        Mockito.when(table.getQualifiedDbName()).thenReturn("test");
        Mockito.when(table.getName()).thenReturn("tbl");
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
        private LogicalOlapScan scan;
        private final SlotReference slot;
        private final MockedStatic<Env> mockedEnv;

        private MockPartitionPrunedScan(ConnectContext previousContext, LogicalOlapScan scan, SlotReference slot,
                MockedStatic<Env> mockedEnv) {
            this.previousContext = previousContext;
            this.scan = scan;
            this.slot = slot;
            this.mockedEnv = mockedEnv;
        }

        private ListPartitionItem selectListValues(Integer... values) throws Exception {
            OlapTable table = scan.getTable();
            List<PartitionKey> keys = new ArrayList<>();
            for (Integer value : values) {
                PartitionKey key = new PartitionKey();
                key.pushColumn(value == null ? new org.apache.doris.analysis.NullLiteral()
                        : new IntLiteral(value), PrimitiveType.INT);
                keys.add(key);
            }
            ListPartitionItem item = new ListPartitionItem(keys);
            Mockito.when(table.getPartitionType()).thenReturn(PartitionType.LIST);
            Mockito.when(table.getPartitionColumns()).thenReturn(ImmutableList.of(slot.getOriginalColumn().get()));
            Mockito.when(table.getPartitionItemOrAnalysisException("p1")).thenReturn(item);
            return item;
        }

        private void prove(Expression predicate) {
            PartitionPrunablePredicate proof = new PartitionPrunablePredicate(
                    ImmutableSet.copyOf(scan.getSelectedPartitionIds()), ImmutableList.of(slot),
                    ImmutableSet.of(predicate));
            scan = scan.withPartitionPrunablePredicates(Optional.of(proof));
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
