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

package org.apache.doris.datasource.mvcc;

import org.apache.doris.analysis.PartitionValue;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.PartitionItem;
import org.apache.doris.catalog.PartitionKey;
import org.apache.doris.catalog.PartitionType;
import org.apache.doris.catalog.RangePartitionItem;
import org.apache.doris.catalog.Type;
import org.apache.doris.common.FeConstants;
import org.apache.doris.common.IdGenerator;
import org.apache.doris.connector.spi.mvcc.ConnectorMvccSnapshot;
import org.apache.doris.datasource.ExternalCatalog;
import org.apache.doris.datasource.ExternalDatabase;
import org.apache.doris.nereids.CascadesContext;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.cost.CostCalculator;
import org.apache.doris.nereids.cost.CostWeight;
import org.apache.doris.nereids.memo.Group;
import org.apache.doris.nereids.memo.GroupExpression;
import org.apache.doris.nereids.memo.GroupId;
import org.apache.doris.nereids.properties.DistributionSpec;
import org.apache.doris.nereids.properties.DistributionSpecGather;
import org.apache.doris.nereids.properties.DistributionSpecReplicated;
import org.apache.doris.nereids.properties.PhysicalProperties;
import org.apache.doris.nereids.rules.rewrite.PruneFileScanPartition;
import org.apache.doris.nereids.stats.StatsCalculator;
import org.apache.doris.nereids.trees.expressions.EqualTo;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.GreaterThanEqual;
import org.apache.doris.nereids.trees.expressions.LessThan;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.StatementScopeIdGenerator;
import org.apache.doris.nereids.trees.expressions.functions.scalar.DayOfWeek;
import org.apache.doris.nereids.trees.expressions.literal.DateV2Literal;
import org.apache.doris.nereids.trees.expressions.literal.TinyIntLiteral;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.algebra.Filter;
import org.apache.doris.nereids.trees.plans.logical.LogicalFileScan;
import org.apache.doris.nereids.trees.plans.logical.LogicalFileScan.SelectedPartitions;
import org.apache.doris.nereids.trees.plans.logical.LogicalFilter;
import org.apache.doris.nereids.trees.plans.physical.PhysicalDistribute;
import org.apache.doris.nereids.types.DateV2Type;
import org.apache.doris.nereids.util.MemoTestUtils;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.statistics.model.Statistics;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Range;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;

class PluginDrivenFileScanStatsTest {
    private final Column column = new Column("dt", Type.DATEV2);
    private final SlotReference slot = new SlotReference("dt", DateV2Type.INSTANCE);
    private final IdGenerator<GroupId> groupIds = GroupId.createGenerator();
    private final DateV2Literal secondDay = new DateV2Literal(2024, 1, 2);
    private final DateV2Literal thirdDay = new DateV2Literal(2024, 1, 3);
    private ConnectContext connectContext;
    private StatementContext statementContext;
    private PluginDrivenMvccExternalTable table;
    private Map<String, PartitionItem> partitions;
    private boolean enableInternalSchemaDb;

    @BeforeEach
    void setUp() throws Exception {
        enableInternalSchemaDb = FeConstants.enableInternalSchemaDb;
        FeConstants.enableInternalSchemaDb = false;
        connectContext = MemoTestUtils.createConnectContext();
        connectContext.getSessionVariable().setBeNumberForTest(1);
        statementContext = MemoTestUtils.createStatementContext(connectContext, "select dt from events");
        table = Mockito.mock(PluginDrivenMvccExternalTable.class);
        ExternalDatabase<?> database = Mockito.mock(ExternalDatabase.class);
        ExternalCatalog catalog = Mockito.mock(ExternalCatalog.class);
        Mockito.when(table.getName()).thenReturn("events");
        Mockito.doReturn(database).when(table).getDatabase();
        Mockito.when(database.getFullName()).thenReturn("db");
        Mockito.when(database.getCatalog()).thenReturn(catalog);
        Mockito.when(catalog.getName()).thenReturn("test_connector");
        Mockito.when(table.getRowCount()).thenReturn(50507L);
        Mockito.when(table.supportInternalPartitionPruned()).thenReturn(true);
        Mockito.when(table.supportInternalPartitionPruned(Mockito.any())).thenReturn(true);
        Mockito.when(table.getPartitionColumns(Mockito.any())).thenReturn(ImmutableList.of(column));
        partitions = ImmutableMap.of("p1", partition("2024-01-01", "2024-01-02"),
                "p2", partition("2024-01-02", "2024-01-03"), "p3", partition("2024-01-03", "2024-01-04"));
        Mockito.when(table.initSelectedPartitions(Mockito.any()))
                .thenReturn(new SelectedPartitions(3, partitions, false));
        setRowCounts(ImmutableMap.of("p1", 500L, "p2", 7L, "p3", 50000L));
    }

    @AfterEach
    void tearDown() {
        FeConstants.enableInternalSchemaDb = enableInternalSchemaDb;
        ConnectContext.remove();
    }

    @Test
    void testMtmvCompensationReprunesAnAlreadyPrunedScan() {
        Expression original = new LessThan(slot, thirdDay);
        LogicalFileScan alreadyPruned = prune(new LogicalFilter<>(ImmutableSet.of(original), scan())).child();
        Assertions.assertEquals(ImmutableSet.of("p1", "p2"),
                alreadyPruned.getSelectedPartitions().selectedPartitions.keySet());

        LogicalFilter<LogicalFileScan> compensation = prune(new LogicalFilter<>(
                ImmutableSet.of(original, new GreaterThanEqual(slot, secondDay)),
                alreadyPruned.withPartitionPruned(false)));
        Assertions.assertEquals(ImmutableSet.of("p2"),
                compensation.child().getSelectedPartitions().selectedPartitions.keySet());
        Group scan = estimateGroup(compensation.child());
        Assertions.assertTrue(new StatsCalculator(null).computeFilter(compensation, scan.getStatistics())
                .getRowCount() > 7);
        Group result = estimateGroup(compensation, scan);
        Assertions.assertEquals(7, result.getStatistics().getRowCount());
        assertExchangeRows(result, 7);
    }

    @Test
    void testNestedFiltersUseAllLiveConjuncts() {
        LogicalFilter<LogicalFileScan> inner = prune(new LogicalFilter<>(
                ImmutableSet.of(new LessThan(slot, thirdDay)), scan()));
        LogicalFilter<LogicalFilter<LogicalFileScan>> outer = new LogicalFilter<>(
                ImmutableSet.of(new GreaterThanEqual(slot, secondDay)), inner);
        Group innerGroup = estimateGroup(inner, estimateGroup(inner.child()));
        Assertions.assertEquals(507, innerGroup.getStatistics().getRowCount());
        Assertions.assertEquals(7, estimateGroup(outer, innerGroup).getStatistics().getRowCount());
    }

    @Test
    void testRewrittenFilterUsesCurrentPredicatesInsteadOfSelectedNames() {
        LogicalFilter<LogicalFileScan> oldFilter = prune(new LogicalFilter<>(
                ImmutableSet.of(new EqualTo(slot, new DateV2Literal(2024, 1, 1))), scan()));
        Assertions.assertEquals(ImmutableSet.of("p1"),
                oldFilter.child().getSelectedPartitions().selectedPartitions.keySet());
        LogicalFilter<LogicalFileScan> rewritten = new LogicalFilter<>(
                ImmutableSet.of(new EqualTo(secondDay, slot)), oldFilter.child());
        Assertions.assertEquals(7, estimateGroup(rewritten, estimateGroup(oldFilter.child()))
                .getStatistics().getRowCount());
    }

    @Test
    void testResidualFilterBoundsExchangeWhileTheScanKeepsItsInputEstimate() {
        Mockito.when(table.getRowCount()).thenReturn(2001L);
        setRowCounts(ImmutableMap.of("p1", 1L, "p2", 1000L, "p3", 1000L));
        LogicalFilter<LogicalFileScan> filter = prune(new LogicalFilter<>(
                ImmutableSet.of(new EqualTo(new DayOfWeek(slot), new TinyIntLiteral((byte) 2))), scan()));
        Assertions.assertEquals(ImmutableSet.of("p1"),
                filter.child().getSelectedPartitions().selectedPartitions.keySet());
        Group scanGroup = estimateGroup(filter.child());
        Assertions.assertEquals(2001, scanGroup.getStatistics().getRowCount());
        assertExchangeRows(scanGroup, 2001);
        Group filterGroup = estimateGroup(filter, scanGroup);
        Assertions.assertEquals(1, filterGroup.getStatistics().getRowCount());
        assertExchangeRows(filterGroup, 1);
    }

    @Test
    void testUnknownPartitionRowsAndDeferredMetadataKeepTheExistingEstimate() {
        setRowCounts(ImmutableMap.of("p1", 500L, "p3", 50000L));
        LogicalFilter<LogicalFileScan> filter = prune(new LogicalFilter<>(
                ImmutableSet.of(new EqualTo(slot, secondDay)), scan()));
        Group scanGroup = estimateGroup(filter.child());
        double legacyRows = new StatsCalculator(context(filter)).computeFilter(filter, scanGroup.getStatistics())
                .getRowCount();
        Assertions.assertTrue(legacyRows > 7);
        Assertions.assertEquals(legacyRows, estimateGroup(filter, scanGroup).getStatistics().getRowCount());

        statementContext.setSnapshot(new MvccTableInfo(table), new PluginDrivenMvccSnapshot(
                ConnectorMvccSnapshot.builder().snapshotId(101).build(), null, () -> {
                    throw new AssertionError("Statistics must not materialize the deferred partition view");
                }));
        Assertions.assertEquals(legacyRows, estimateGroup(filter, scanGroup).getStatistics().getRowCount());
    }

    @Test
    void testRecordedFilterEstimateTakesPrecedence() {
        LogicalFilter<LogicalFileScan> filter = prune(new LogicalFilter<>(
                ImmutableSet.of(new EqualTo(slot, secondDay)), scan()));
        Group scanGroup = estimateGroup(filter.child());
        LogicalFilter<?> memoFilter = new LogicalFilter<>(filter.getConjuncts(), scanGroup.getGroupPlan());
        GroupExpression expression = new GroupExpression(memoFilter, List.of(scanGroup));
        Group group = new Group(groupIds.getNextId(), expression, filter.getLogicalProperties());
        new StatsCalculator(expression, false, Map.of(), context(filter)) {
            @Override
            public Statistics computeFilter(Filter filter, Statistics inputStats) {
                return inputStats.withRowCountAndHboFlag(50);
            }
        }.estimate();
        Assertions.assertEquals(50, group.getStatistics().getRowCount());
    }

    @Test
    void testPruneToZeroRequiresRangeCounts() {
        LogicalFilter<LogicalFileScan> filter = prune(new LogicalFilter<>(
                ImmutableSet.of(new EqualTo(slot, new DateV2Literal(2024, 2, 1))), scan()));
        Assertions.assertTrue(filter.child().getSelectedPartitions().selectedPartitions.isEmpty());
        Group scanGroup = estimateGroup(filter.child());
        Assertions.assertEquals(0, estimateGroup(filter, scanGroup).getStatistics().getRowCount());

        setRowCounts(ImmutableMap.of());
        double legacyRows = new StatsCalculator(null).computeFilter(filter, scanGroup.getStatistics()).getRowCount();
        Assertions.assertTrue(legacyRows > 0);
        Assertions.assertEquals(legacyRows, estimateGroup(filter, scanGroup).getStatistics().getRowCount());
    }

    private void setRowCounts(Map<String, Long> rows) {
        PluginDrivenPartitionView view = new PluginDrivenPartitionView(
                partitions, ImmutableMap.of(), rows, List.of("dt"), true);
        Mockito.when(table.getSortedPartitionRanges(Mockito.any())).thenReturn(view.getSortedRanges());
        statementContext.setSnapshot(new MvccTableInfo(table), new PluginDrivenMvccSnapshot(
                ConnectorMvccSnapshot.builder().snapshotId(101).build(), view, null, PartitionType.RANGE,
                true, 0, 0));
    }

    private PartitionItem partition(String start, String end) throws Exception {
        PartitionKey lower = PartitionKey.createPartitionKey(List.of(new PartitionValue(start)), List.of(column));
        PartitionKey upper = PartitionKey.createPartitionKey(List.of(new PartitionValue(end)), List.of(column));
        return new RangePartitionItem(Range.closedOpen(lower, upper));
    }

    private LogicalFileScan scan() {
        return new LogicalFileScan(StatementScopeIdGenerator.newRelationId(), table,
                ImmutableList.of("db"), ImmutableList.of(), Optional.empty(), Optional.empty(), Optional.empty(),
                Optional.of(ImmutableList.of(slot))).withSelectedPartitions(new SelectedPartitions(3, partitions, false));
    }

    @SuppressWarnings("unchecked")
    private LogicalFilter<LogicalFileScan> prune(LogicalFilter<LogicalFileScan> filter) {
        return (LogicalFilter<LogicalFileScan>) new PruneFileScanPartition().build()
                .transform(filter, context(filter)).get(0);
    }

    private CascadesContext context(Plan plan) {
        return CascadesContext.initContext(statementContext, plan, PhysicalProperties.ANY);
    }

    private Group estimateGroup(Plan plan, Group... children) {
        List<Group> childGroups = List.of(children);
        Plan memoPlan = plan.withChildren(childGroups.stream().map(Group::getGroupPlan).collect(Collectors.toList()));
        GroupExpression expression = new GroupExpression(memoPlan, childGroups);
        Group group = new Group(groupIds.getNextId(), expression, plan.getLogicalProperties());
        StatsCalculator.estimate(expression, context(plan));
        return group;
    }

    private void assertExchangeRows(Group input, double rows) {
        double sizeFactor = input.getStatistics().dataSizeFactor(input.getGroupPlan().getOutput());
        Assertions.assertEquals(rows * sizeFactor / 3,
                exchangeCost(input, DistributionSpecGather.INSTANCE), 0.000001);
        Assertions.assertEquals(rows * sizeFactor,
                exchangeCost(input, DistributionSpecReplicated.INSTANCE), 0.000001);
    }

    private double exchangeCost(Group input, DistributionSpec spec) {
        GroupExpression exchange = new GroupExpression(new PhysicalDistribute<>(spec, input.getGroupPlan()),
                ImmutableList.of(input));
        return CostCalculator.calculateCost(connectContext, exchange, ImmutableList.of(PhysicalProperties.ANY),
                CostWeight.get(connectContext.getSessionVariable())).getNetworkCost();
    }
}
