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

package org.apache.doris.mtmv.ivm;

import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.MTMV;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Partition;
import org.apache.doris.common.Config;
import org.apache.doris.common.util.PropertyAnalyzer;
import org.apache.doris.mtmv.BaseTableInfo;
import org.apache.doris.nereids.analyzer.UnboundTableSink;
import org.apache.doris.nereids.jobs.JobContext;
import org.apache.doris.nereids.rules.analysis.CheckAfterRewrite;
import org.apache.doris.nereids.rules.exploration.join.JoinReorderContext;
import org.apache.doris.nereids.trees.expressions.Add;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.Cast;
import org.apache.doris.nereids.trees.expressions.EqualTo;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.functions.agg.Avg;
import org.apache.doris.nereids.trees.expressions.functions.agg.Count;
import org.apache.doris.nereids.trees.expressions.functions.agg.Sum;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Substring;
import org.apache.doris.nereids.trees.expressions.literal.BigIntLiteral;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLiteral;
import org.apache.doris.nereids.trees.expressions.literal.Literal;
import org.apache.doris.nereids.trees.expressions.literal.TinyIntLiteral;
import org.apache.doris.nereids.trees.plans.JoinType;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.commands.insert.InsertIntoTableCommand;
import org.apache.doris.nereids.trees.plans.logical.LogicalAggregate;
import org.apache.doris.nereids.trees.plans.logical.LogicalEmptyRelation;
import org.apache.doris.nereids.trees.plans.logical.LogicalFilter;
import org.apache.doris.nereids.trees.plans.logical.LogicalJoin;
import org.apache.doris.nereids.trees.plans.logical.LogicalOlapScan;
import org.apache.doris.nereids.trees.plans.logical.LogicalProject;
import org.apache.doris.nereids.trees.plans.logical.LogicalResultSink;
import org.apache.doris.nereids.trees.plans.logical.LogicalUnion;
import org.apache.doris.nereids.types.BigIntType;
import org.apache.doris.nereids.types.LargeIntType;
import org.apache.doris.nereids.types.StringType;
import org.apache.doris.nereids.types.VarcharType;
import org.apache.doris.qe.ConnectContext;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Sets;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.stream.Collectors;

class IvmDeltaRewriterTest extends IvmDeltaTestBase {

    private static MTMV mockMtmv() {
        MTMV mtmv = Mockito.mock(MTMV.class);
        Mockito.when(mtmv.getId()).thenReturn(0L);
        Mockito.when(mtmv.getQualifiedDbName()).thenReturn("test_db");
        Mockito.when(mtmv.getName()).thenReturn("test_mv");
        Mockito.when(mtmv.getExcludedTriggerTables()).thenReturn(Sets.newHashSet());
        Mockito.when(mtmv.getInsertedColumnNames()).thenReturn(ImmutableList.of("id", "name"));
        return mtmv;
    }

    private InsertIntoTableCommand buildIncrementalInsertCommand(Plan sinkChild, MTMV mtmv,
            ConnectContext connectContext, IvmRewriteResult rewriteResult) {
        ensureStatementContext(connectContext);
        Plan rewritten = new IvmDeltaRewriter().generateIncrRefreshPlan(
                sinkChild, rewriteResult, IvmRewriteContext.incremental(mtmv), connectContext);
        Assertions.assertNotNull(rewritten);
        return new IvmIncrRefreshManager().buildInsertCommand(
                (org.apache.doris.nereids.trees.plans.logical.LogicalPlan) rewritten, mtmv);
    }

    private PlanBundle normalizePlan(Plan plan) {
        ConnectContext connectContext = newConnectContext();
        JobContext jobContext = newJobContextForRoot(plan, connectContext);
        Plan normalizedPlan = new IvmNormalizeUniqKeysMTMV().normalize(plan, jobContext);
        IvmRewriteResult rewriteResult = jobContext.getCascadesContext().getIvmRewriteResult().get();
        return new PlanBundle(connectContext, normalizedPlan, rewriteResult);
    }

    private Plan generateMergedDelta(Plan plan, boolean includeExhaustedStreams) {
        return generateMergedDelta(plan, includeExhaustedStreams, null);
    }

    private Plan generateMergedDelta(Plan plan, boolean includeExhaustedStreams, String excludedTriggerTables) {
        ConnectContext connectContext = newConnectContext();
        JobContext jobContext = newJobContextForRoot(plan, connectContext);
        Plan normalizedPlan = new IvmNormalizeUniqKeysMTMV().normalize(plan, jobContext);
        IvmRewriteResult rewriteResult = jobContext.getCascadesContext().getIvmRewriteResult().get();
        MTMV mtmv = buildMtmvFromPlan(normalizedPlan.getOutput());
        if (excludedTriggerTables != null) {
            mtmv.setMvProperties(ImmutableMap.of(
                    PropertyAnalyzer.PROPERTIES_EXCLUDED_TRIGGER_TABLES, excludedTriggerTables));
        }
        // includeExhaustedStreams is an EXPLAIN REFRESH ... ALL option; exercising it through
        // the explain-kind context keeps the factory surface aligned with the semantics.
        IvmRewriteContext context = includeExhaustedStreams
                ? IvmRewriteContext.incrementalExplain(mtmv, true)
                : IvmRewriteContext.incremental(mtmv);
        return new IvmDeltaRewriter().generateIncrRefreshPlan(normalizedPlan, rewriteResult, context,
                connectContext);
    }

    private LogicalJoin<LogicalOlapScan, LogicalOlapScan> crossJoin(
            LogicalOlapScan left, LogicalOlapScan right) {
        return new LogicalJoin<>(JoinType.CROSS_JOIN, left, right,
                new JoinReorderContext());
    }

    private Plan generateMergedDeltaWithScope(Plan plan, Map<BaseTableInfo, Set<Long>> scopePartitionIds) {
        ConnectContext connectContext = newConnectContext();
        JobContext jobContext = newJobContextForRoot(plan, connectContext);
        Plan normalizedPlan = new IvmNormalizeUniqKeysMTMV().normalize(plan, jobContext);
        IvmRewriteResult rewriteResult = jobContext.getCascadesContext().getIvmRewriteResult().get();
        MTMV mtmv = buildMtmvFromPlan(normalizedPlan.getOutput());
        return new IvmDeltaRewriter().generateIncrRefreshPlan(normalizedPlan, rewriteResult,
                IvmRewriteContext.incremental(mtmv, scopePartitionIds), connectContext);
    }

    /** The partition selection of every olap scan in the plan, in plan order. */
    private List<List<Long>> collectedPartitionSelections(Plan plan) {
        List<List<Long>> selections = new ArrayList<>();
        for (LogicalOlapScan scan : collectScans(plan)) {
            selections.add(new ArrayList<>(scan.getSelectedPartitionIds()));
        }
        return selections;
    }

    private List<LogicalOlapScan> collectScans(Plan plan) {
        return plan.collectToList(n -> n instanceof LogicalOlapScan);
    }

    // ==================== Delta rewrite tests ====================

    @Test
    void testScanOnlyProducesInsertBundle() {
        LogicalOlapScan scan = buildScan();
        PlanBundle bundle = normalizePlan(buildScanPlan(scan).child());
        MTMV mtmv = buildMtmvFromPlan(bundle.normalizedPlan.getOutput());
        InsertIntoTableCommand command = buildIncrementalInsertCommand(
                bundle.normalizedPlan, mtmv, bundle.connectContext, bundle.rewriteResult);
        Assertions.assertNotNull(command);
    }

    @Test
    void testProjectScanProducesInsertBundle() {
        LogicalOlapScan scan = buildScan();
        PlanBundle bundle = normalizePlan(buildProjectScanPlan(scan).child());
        MTMV mtmv = buildMtmvFromPlan(bundle.normalizedPlan.getOutput());
        InsertIntoTableCommand command = buildIncrementalInsertCommand(
                bundle.normalizedPlan, mtmv, bundle.connectContext, bundle.rewriteResult);
        Assertions.assertNotNull(command);
    }

    @Test
    void testGroupedAggProducesDeleteSignSinkAndJoinPlan() {
        LogicalOlapScan scan = buildScan();
        PlanBundle bundle = normalizeAggPlan(buildGroupedAgg(scan));
        MTMV mtmv = buildMtmvFromPlan(bundle.normalizedPlan.getOutput());

        InsertIntoTableCommand command = buildIncrementalInsertCommand(
                bundle.normalizedPlan, mtmv, bundle.connectContext, bundle.rewriteResult);
        UnboundTableSink<?> sink = getSink(command);

        Assertions.assertEquals(mtmv.getInsertedColumnNames(), sink.getColNames());
        Assertions.assertInstanceOf(LogicalProject.class, sink.child());
        LogicalProject<?> finalProject = (LogicalProject<?>) sink.child();
        Assertions.assertInstanceOf(LogicalProject.class, finalProject.child());
        LogicalProject<?> normalizedTopProject = (LogicalProject<?>) finalProject.child();
        Assertions.assertInstanceOf(LogicalProject.class, normalizedTopProject.child());
        LogicalProject<?> applyProject = (LogicalProject<?>) normalizedTopProject.child();
        Assertions.assertInstanceOf(LogicalFilter.class, applyProject.child());
        Assertions.assertInstanceOf(LogicalJoin.class, ((LogicalFilter<?>) applyProject.child()).child());
    }

    @Test
    void testContextRejectsNulls() {
        MTMV mtmv = mockMtmv();
        Assertions.assertThrows(NullPointerException.class,
                () -> new IvmIncrRefreshContext(null, new ConnectContext(), null, false));
        Assertions.assertThrows(NullPointerException.class,
                () -> new IvmIncrRefreshContext(mtmv, null, null, false));
        Assertions.assertTrue(new IvmIncrRefreshContext(mtmv, new ConnectContext(), new IvmRewriteResult(), true)
                .isIncludeExhaustedStreams());
    }

    @Test
    void testDeltaRewriterPropagatesAggApplyPlanThroughTopProject() {
        LogicalOlapScan scan = buildScan();
        PlanBundle bundle = normalizeAggPlan(buildGroupedAgg(scan));
        MTMV mtmv = buildMtmvFromPlan(bundle.normalizedPlan.getOutput());

        InsertIntoTableCommand command = buildIncrementalInsertCommand(
                bundle.normalizedPlan, mtmv, bundle.connectContext, bundle.rewriteResult);
        UnboundTableSink<?> sink = getSink(command);
        LogicalProject<?> finalProject = (LogicalProject<?>) sink.child();
        Assertions.assertInstanceOf(LogicalProject.class, finalProject.child());
        LogicalProject<?> normalizedTopProject = (LogicalProject<?>) finalProject.child();
        Assertions.assertInstanceOf(LogicalProject.class, normalizedTopProject.child());
        LogicalProject<?> applyProject = (LogicalProject<?>) normalizedTopProject.child();
        Assertions.assertTrue(applyProject.child() instanceof LogicalFilter
                || applyProject.child() instanceof LogicalJoin);
    }

    @Test
    void testAggJoinWithTwoDeltaBranchesKeepsAggInputsBound() {
        ConnectContext connectContext = newConnectContext();
        LogicalOlapScan leftScan = buildScanForTable(201, "agg_join_left_tbl");
        LogicalOlapScan rightScan = buildScanForTable(202, "agg_join_right_tbl");
        LogicalProject<LogicalOlapScan> leftProject = new LogicalProject<>(
                ImmutableList.of(
                        new Alias(leftScan.getOutput().get(0), "left_id")),
                leftScan);
        LogicalProject<LogicalOlapScan> rightProject = new LogicalProject<>(
                ImmutableList.of(
                        new Alias(rightScan.getOutput().get(0), "right_id")),
                rightScan);
        LogicalJoin<LogicalProject<LogicalOlapScan>, LogicalProject<LogicalOlapScan>> join = new LogicalJoin<>(
                JoinType.INNER_JOIN,
                ImmutableList.of(new EqualTo(leftProject.getOutput().get(0), rightProject.getOutput().get(0))),
                leftProject, rightProject, JoinReorderContext.EMPTY);
        Slot groupKey = join.getOutput().get(0);
        LogicalAggregate<LogicalJoin<LogicalProject<LogicalOlapScan>, LogicalProject<LogicalOlapScan>>> agg =
                new LogicalAggregate<>(
                ImmutableList.of(groupKey),
                ImmutableList.of(groupKey, new Alias(new Count(), "cnt"),
                        new Alias(new Sum(new Add(join.getOutput().get(0), join.getOutput().get(1))),
                                "total")),
                true, Optional.empty(), join);
        PlanBundle bundle = normalizeAggPlan(agg, connectContext);
        MTMV mtmv = buildMtmvFromPlan(bundle.normalizedPlan.getOutput());
        mtmv.setId(201_001L);
        registerTestStream(leftScan.getTable(), mtmv.getId());
        registerTestStream(rightScan.getTable(), mtmv.getId());
        bumpBaseTableTso(leftScan.getTable(), 20);
        setStreamOffset(leftScan.getTable(), getRegisteredStream(leftScan.getTable(), mtmv.getId()), 10);
        bumpBaseTableTso(rightScan.getTable(), 20);
        setStreamOffset(rightScan.getTable(), getRegisteredStream(rightScan.getTable(), mtmv.getId()), 10);

        Plan rewritten = new IvmDeltaRewriter().generateIncrRefreshPlan(
                bundle.normalizedPlan, bundle.rewriteResult,
                IvmRewriteContext.incremental(mtmv), bundle.connectContext);

        new CheckAfterRewrite().checkTreeAllSlotReferenceFromChildren(rewritten);
    }

    @Test
    void testDeltaRewriterBuildsSinkProjectForNonAggPlan() {
        LogicalOlapScan scan = buildScan();
        PlanBundle bundle = normalizePlan(buildScanPlan(scan).child());
        MTMV mtmv = buildMtmvFromPlan(bundle.normalizedPlan.getOutput());
        InsertIntoTableCommand command = buildIncrementalInsertCommand(
                bundle.normalizedPlan, mtmv, bundle.connectContext, bundle.rewriteResult);
        UnboundTableSink<?> sink = getSink(command);
        Plan child = sink.child();
        Assertions.assertEquals(ImmutableList.of(Column.IVM_ROW_ID_COL, "id", "name"), sink.getColNames());
        Assertions.assertInstanceOf(LogicalProject.class, child);
        Assertions.assertFalse(child instanceof LogicalJoin);
    }

    @Test
    void testGenerateIncrementalRefreshPlanBuildsDeleteSignProjectWhenDeltaAvailable() {
        LogicalOlapScan scan = buildScanForTable(1, "a");
        PlanBundle bundle = normalizePlan(buildScanPlan(scan).child());
        MTMV mtmv = buildMtmvFromPlan(bundle.normalizedPlan.getOutput());
        Plan rewritten = new IvmDeltaRewriter().generateIncrRefreshPlan(
                bundle.normalizedPlan, bundle.rewriteResult, IvmRewriteContext.incremental(mtmv),
                bundle.connectContext);

        Assertions.assertInstanceOf(LogicalProject.class, rewritten);
        LogicalProject<?> finalProject = (LogicalProject<?>) rewritten;
        Assertions.assertEquals(5, finalProject.getOutput().size());
        Assertions.assertEquals(Column.IVM_ROW_ID_COL, finalProject.getOutput().get(0).getName());
        Assertions.assertEquals("id", finalProject.getOutput().get(1).getName());
        Assertions.assertEquals("name", finalProject.getOutput().get(2).getName());
        Assertions.assertEquals(Column.SEQUENCE_COL, finalProject.getOutput().get(3).getName());
        Assertions.assertEquals(Column.DELETE_SIGN, finalProject.getOutput().get(4).getName());
        Assertions.assertNotNull(finalProject.child());
    }

    @Test
    void testSingleScanPendingDeltaUsesIncrementalStream() {
        LogicalOlapScan scan = buildScanForTable(101, "single_pending");
        bumpBaseTableTso(scan.getTable(), 20);
        setStreamOffset(scan.getTable(), getRegisteredStream(scan.getTable(), 1L), 10);

        Plan rewritten = generateMergedDelta(scan, false);

        List<LogicalOlapScan> scans = collectScans(rewritten);
        Assertions.assertEquals(1, scans.size());
        Assertions.assertTrue(IvmDeltaRewriteHelper.INSTANCE.isIncrementalDeltaScan(scans.get(0)));
    }

    @Test
    void testSingleScanUpToDateProducesEmptyRelation() {
        LogicalOlapScan scan = buildScanForTable(102, "single_up_to_date");
        bumpBaseTableTso(scan.getTable(), 20);
        advanceStreamToBaseTable(scan.getTable(), getRegisteredStream(scan.getTable(), 1L));

        Assertions.assertInstanceOf(LogicalEmptyRelation.class, generateMergedDelta(scan, false));
    }

    @Test
    void testIncludeUpToDateScanUsesIncrementalStream() {
        LogicalOlapScan scan = buildScanForTable(103, "single_include_up_to_date");
        bumpBaseTableTso(scan.getTable(), 20);
        advanceStreamToBaseTable(scan.getTable(), getRegisteredStream(scan.getTable(), 1L));

        Plan rewritten = generateMergedDelta(scan, true);

        Assertions.assertTrue(IvmDeltaRewriteHelper.INSTANCE.isIncrementalDeltaScan(collectScans(rewritten).get(0)));
    }

    @Test
    void testIncrementalScopeRestrictsDeltaToScopePartitions() {
        LogicalOlapScan scan = buildScanForTableWithTwoPartitions(120, "scope_subset");
        OlapTable table = scan.getTable();
        bumpBaseTableTso(table, 20);
        setStreamOffset(table, getRegisteredStream(table, 1L), 10);
        long keptPartitionId = table.getPartition("p2").getId();

        Plan rewritten = generateMergedDeltaWithScope(scan,
                ImmutableMap.of(new BaseTableInfo(table), Sets.newHashSet(keptPartitionId)));

        List<LogicalOlapScan> scans = collectScans(rewritten);
        Assertions.assertFalse(scans.isEmpty());
        for (LogicalOlapScan rewrittenScan : scans) {
            Assertions.assertEquals(ImmutableList.of(keptPartitionId),
                    rewrittenScan.getSelectedPartitionIds());
        }
    }

    @Test
    void testIncrementalScopeCoveringAllPartitionsLeavesScanUnchanged() {
        LogicalOlapScan scan = buildScanForTableWithTwoPartitions(121, "scope_all");
        OlapTable table = scan.getTable();
        bumpBaseTableTso(table, 20);
        setStreamOffset(table, getRegisteredStream(table, 1L), 10);

        Plan withoutScope = generateMergedDelta(scan, false);
        Plan withScope = generateMergedDeltaWithScope(scan, ImmutableMap.of(new BaseTableInfo(table),
                table.getPartitions().stream().map(Partition::getId).collect(Collectors.toSet())));

        Assertions.assertEquals(collectedPartitionSelections(withoutScope),
                collectedPartitionSelections(withScope));
    }

    @Test
    void testIncrementalScopeWithoutPartitionsProducesEmptyRelation() {
        LogicalOlapScan scan = buildScanForTableWithTwoPartitions(122, "scope_empty");
        OlapTable table = scan.getTable();
        bumpBaseTableTso(table, 20);
        setStreamOffset(table, getRegisteredStream(table, 1L), 10);

        Plan rewritten = generateMergedDeltaWithScope(scan,
                ImmutableMap.of(new BaseTableInfo(table), Sets.newHashSet()));

        Assertions.assertInstanceOf(LogicalEmptyRelation.class, rewritten);
    }

    @Test
    void testRecursiveJoinDeltaMergesBothScanDeltas() {
        LogicalOlapScan left = buildScanForTable(301, "recursive_left");
        LogicalOlapScan right = buildScanForTable(302, "recursive_right");
        LogicalJoin<LogicalOlapScan, LogicalOlapScan> join = crossJoin(left, right);
        bumpBaseTableTso(left.getTable(), 20);
        setStreamOffset(left.getTable(), getRegisteredStream(left.getTable(), 1L), 10);
        bumpBaseTableTso(right.getTable(), 20);
        setStreamOffset(right.getTable(), getRegisteredStream(right.getTable(), 1L), 10);

        Plan rewritten = generateMergedDelta(join, false);

        Assertions.assertEquals(2, rewritten.collectToList(node -> node instanceof LogicalOlapScan
                && IvmDeltaRewriteHelper.INSTANCE.isIncrementalDeltaScan((LogicalOlapScan) node)).size());
        Assertions.assertEquals(1, rewritten.collectToList(node -> node instanceof LogicalUnion).size());
    }

    @Test
    void testTwoTableJoinWithOnePendingDeltaHasOneContribution() {
        LogicalOlapScan left = buildScanForTable(104, "join_left_pending");
        LogicalOlapScan right = buildScanForTable(105, "join_right_up_to_date");
        bumpBaseTableTso(left.getTable(), 20);
        setStreamOffset(left.getTable(), getRegisteredStream(left.getTable(), 1L), 10);
        bumpBaseTableTso(right.getTable(), 20);
        advanceStreamToBaseTable(right.getTable(), getRegisteredStream(right.getTable(), 1L));

        Plan rewritten = generateMergedDelta(crossJoin(left, right), false);

        Assertions.assertEquals(1, rewritten.collectToList(node -> node instanceof LogicalOlapScan
                && IvmDeltaRewriteHelper.INSTANCE.isIncrementalDeltaScan((LogicalOlapScan) node)).size());
        Assertions.assertTrue(rewritten.collectToList(node -> node instanceof LogicalUnion).isEmpty());
    }

    @Test
    void testTwoTableJoinWithNoPendingDeltaProducesEmptyRelation() {
        LogicalOlapScan left = buildScanForTable(106, "join_left_up_to_date");
        LogicalOlapScan right = buildScanForTable(107, "join_right_no_pending");
        bumpBaseTableTso(left.getTable(), 20);
        advanceStreamToBaseTable(left.getTable(), getRegisteredStream(left.getTable(), 1L));
        bumpBaseTableTso(right.getTable(), 20);
        advanceStreamToBaseTable(right.getTable(), getRegisteredStream(right.getTable(), 1L));

        Assertions.assertInstanceOf(LogicalEmptyRelation.class, generateMergedDelta(crossJoin(left, right), false));
    }

    @Test
    void testSelfJoinProducesOneContributionPerScanOccurrence() {
        LogicalOlapScan left = buildScanForTable(108, "self_join");
        LogicalOlapScan right = buildScanForTable(108, "self_join");
        bumpBaseTableTso(left.getTable(), 20);
        setStreamOffset(left.getTable(), getRegisteredStream(left.getTable(), 1L), 10);

        Plan rewritten = generateMergedDelta(crossJoin(left, right), false);

        Assertions.assertEquals(2, rewritten.collectToList(node -> node instanceof LogicalOlapScan
                && IvmDeltaRewriteHelper.INSTANCE.isIncrementalDeltaScan((LogicalOlapScan) node)).size());
        Assertions.assertEquals(1, rewritten.collectToList(node -> node instanceof LogicalUnion).size());
    }

    @Test
    void testThreeTableJoinWithAllPendingDeltas() {
        LogicalOlapScan first = buildScanForTable(109, "three_first");
        LogicalOlapScan second = buildScanForTable(110, "three_second");
        LogicalOlapScan third = buildScanForTable(111, "three_third");
        for (LogicalOlapScan scan : ImmutableList.of(first, second, third)) {
            bumpBaseTableTso(scan.getTable(), 20);
            setStreamOffset(scan.getTable(), getRegisteredStream(scan.getTable(), 1L), 10);
        }
        Plan plan = new LogicalJoin<>(JoinType.CROSS_JOIN, crossJoin(first, second), third,
                JoinReorderContext.EMPTY);

        Plan rewritten = generateMergedDelta(plan, false);

        Assertions.assertEquals(3, rewritten.collectToList(node -> node instanceof LogicalOlapScan
                && IvmDeltaRewriteHelper.INSTANCE.isIncrementalDeltaScan((LogicalOlapScan) node)).size());
    }

    @Test
    void testBalancedFourTableJoinSharesOppositeSnapshotSubtree() {
        LogicalOlapScan first = buildScanForTable(115, "balanced_first");
        LogicalOlapScan second = buildScanForTable(116, "balanced_second");
        LogicalOlapScan third = buildScanForTable(117, "balanced_third");
        LogicalOlapScan fourth = buildScanForTable(118, "balanced_fourth");
        for (LogicalOlapScan scan : ImmutableList.of(first, second, third, fourth)) {
            bumpBaseTableTso(scan.getTable(), 20);
            setStreamOffset(scan.getTable(), getRegisteredStream(scan.getTable(), 1L), 10);
        }
        Plan plan = new LogicalJoin<>(JoinType.CROSS_JOIN, crossJoin(first, second), crossJoin(third, fourth),
                JoinReorderContext.EMPTY);

        Plan rewritten = generateMergedDelta(plan, false);

        Assertions.assertEquals(4, rewritten.collectToList(node -> node instanceof LogicalOlapScan
                && IvmDeltaRewriteHelper.INSTANCE.isIncrementalDeltaScan((LogicalOlapScan) node)).size());
        // Two top-level contributions each contain one delta subtree, one opposite snapshot subtree, and the
        // top-level join. Rebuilding all four delta plans would create 12 joins instead of 8.
        Assertions.assertEquals(8, rewritten.collectToList(node -> node instanceof LogicalJoin).size());
    }

    @Test
    void testThreeTableJoinSkipsUpToDateMiddleScan() {
        LogicalOlapScan first = buildScanForTable(112, "three_pending_first");
        LogicalOlapScan second = buildScanForTable(113, "three_up_to_date_middle");
        LogicalOlapScan third = buildScanForTable(114, "three_pending_third");
        bumpBaseTableTso(first.getTable(), 20);
        setStreamOffset(first.getTable(), getRegisteredStream(first.getTable(), 1L), 10);
        bumpBaseTableTso(second.getTable(), 20);
        advanceStreamToBaseTable(second.getTable(), getRegisteredStream(second.getTable(), 1L));
        bumpBaseTableTso(third.getTable(), 20);
        setStreamOffset(third.getTable(), getRegisteredStream(third.getTable(), 1L), 10);
        Plan plan = new LogicalJoin<>(JoinType.CROSS_JOIN, crossJoin(first, second), third,
                JoinReorderContext.EMPTY);

        Plan rewritten = generateMergedDelta(plan, false);

        Assertions.assertEquals(2, rewritten.collectToList(node -> node instanceof LogicalOlapScan
                && IvmDeltaRewriteHelper.INSTANCE.isIncrementalDeltaScan((LogicalOlapScan) node)).size());
    }

    @Test
    void testExcludedTriggerTableDoesNotContributeDelta() {
        LogicalOlapScan left = buildScanForTable(115, "excluded_left");
        LogicalOlapScan right = buildScanForTable(116, "excluded_right");
        for (LogicalOlapScan scan : ImmutableList.of(left, right)) {
            bumpBaseTableTso(scan.getTable(), 20);
            setStreamOffset(scan.getTable(), getRegisteredStream(scan.getTable(), 1L), 10);
        }

        Plan rewritten = generateMergedDelta(crossJoin(left, right), false, "excluded_right");

        Assertions.assertEquals(1, rewritten.collectToList(node -> node instanceof LogicalOlapScan
                && IvmDeltaRewriteHelper.INSTANCE.isIncrementalDeltaScan((LogicalOlapScan) node)).size());
    }

    @Test
    void testAllExcludedTriggerTablesProduceEmptyRelation() {
        LogicalOlapScan scan = buildScanForTable(117, "all_excluded");
        bumpBaseTableTso(scan.getTable(), 20);
        setStreamOffset(scan.getTable(), getRegisteredStream(scan.getTable(), 1L), 10);

        Assertions.assertInstanceOf(LogicalEmptyRelation.class,
                generateMergedDelta(scan, false, "all_excluded"));
    }

    @Test
    void testUnnamedDuplicateExpressionsMappedThroughAdapterProject() {
        LogicalOlapScan scan = buildScanForTable(118, "unnamed_dup_expr");
        bumpBaseTableTso(scan.getTable(), 20);
        setStreamOffset(scan.getTable(), getRegisteredStream(scan.getTable(), 1L), 10);
        Slot id = scan.getOutput().get(0);
        Slot name = scan.getOutput().get(1);
        // Two unnamed expressions sharing the same generated expression name "(id + 1)".
        Alias expr1 = new Alias(new Add(id, new IntegerLiteral(1)), "(id + 1)", true);
        Alias expr2 = new Alias(new Add(id, new IntegerLiteral(2)), "(id + 1)", true);
        LogicalProject<LogicalOlapScan> queryProject = new LogicalProject<>(
                ImmutableList.of(id, name, expr1, expr2), scan);

        ConnectContext connectContext = newConnectContext();
        JobContext jobContext = newJobContextForRoot(queryProject, connectContext);
        Plan normalized = new IvmNormalizeUniqKeysMTMV().normalize(queryProject, jobContext);
        IvmRewriteResult rewriteResult = jobContext.getCascadesContext().getIvmRewriteResult().get();

        // Simulate BindSink's adapterProject renaming the unnamed outputs to __add_2 and __add_3.
        Slot rowIdSlot = IvmUtil.findRowIdSlot(normalized.getOutput(), "normalized");
        Slot idSlot = normalized.getOutput().get(1);
        Slot nameSlot = normalized.getOutput().get(2);
        Slot expr1Slot = normalized.getOutput().get(3);
        Slot expr2Slot = normalized.getOutput().get(4);
        LogicalProject<Plan> adapterProject = new LogicalProject<>(ImmutableList.of(
                new Alias(rowIdSlot, Column.IVM_ROW_ID_COL),
                new Alias(idSlot, "id"),
                new Alias(nameSlot, "name"),
                new Alias(expr1Slot, "__add_2"),
                new Alias(expr2Slot, "__add_3"),
                new Alias(new BigIntLiteral(0), Column.SEQUENCE_COL),
                new Alias(new TinyIntLiteral((byte) 0), Column.DELETE_SIGN)),
                normalized);

        MTMV mtmv = buildMtmvFromPlan(ImmutableList.of(
                rowIdSlot, idSlot, nameSlot,
                expr1Slot.withName("__add_2"), expr2Slot.withName("__add_3")));
        Plan rewritten = new IvmDeltaRewriter().generateIncrRefreshPlan(
                adapterProject, rewriteResult, IvmRewriteContext.incremental(mtmv), connectContext);

        List<String> outputNames = rewritten.getOutput().stream()
                .map(Slot::getName)
                .collect(Collectors.toList());
        Assertions.assertTrue(outputNames.contains("__add_2"));
        Assertions.assertTrue(outputNames.contains("__add_3"));
        LogicalProject<?> finalProject = (LogicalProject<?>) rewritten.child(0);
        Map<String, NamedExpression> finalByName = finalProject.getProjects().stream()
                .collect(Collectors.toMap(NamedExpression::getName, expr -> expr));
        Slot src1 = (Slot) ((Alias) finalByName.get("__add_2")).child();
        Slot src2 = (Slot) ((Alias) finalByName.get("__add_3")).child();
        Assertions.assertEquals(expr1Slot.getExprId(), src1.getExprId(),
                "__add_2 must bind to the first unnamed expression slot");
        Assertions.assertEquals(expr2Slot.getExprId(), src2.getExprId(),
                "__add_3 must bind to the second unnamed expression slot");
        Assertions.assertNotEquals(src1.getExprId(), src2.getExprId(),
                "duplicate unnamed expressions must map to distinct delta slots");
    }

    @Test
    void testUnnamedColumnWithCastInAdapterProjectPreservesCast() {
        LogicalOlapScan scan = buildScanForTable(119, "unnamed_cast_expr");
        bumpBaseTableTso(scan.getTable(), 20);
        setStreamOffset(scan.getTable(), getRegisteredStream(scan.getTable(), 1L), 10);
        Slot id = scan.getOutput().get(0);
        Alias expr = new Alias(new Add(id, new IntegerLiteral(1)), "(id + 1)", true);
        LogicalProject<LogicalOlapScan> queryProject = new LogicalProject<>(ImmutableList.of(id, expr), scan);

        ConnectContext connectContext = newConnectContext();
        JobContext jobContext = newJobContextForRoot(queryProject, connectContext);
        Plan normalized = new IvmNormalizeUniqKeysMTMV().normalize(queryProject, jobContext);
        IvmRewriteResult rewriteResult = jobContext.getCascadesContext().getIvmRewriteResult().get();

        Slot rowIdSlot = IvmUtil.findRowIdSlot(normalized.getOutput(), "normalized");
        Slot idSlot = normalized.getOutput().get(1);
        Slot exprSlot = normalized.getOutput().get(2);
        LogicalProject<Plan> adapterProject = new LogicalProject<>(ImmutableList.of(
                new Alias(rowIdSlot, Column.IVM_ROW_ID_COL),
                new Alias(idSlot, "id"),
                new Alias(new Cast(exprSlot, BigIntType.INSTANCE), "__add_1"),
                new Alias(new BigIntLiteral(0), Column.SEQUENCE_COL),
                new Alias(new TinyIntLiteral((byte) 0), Column.DELETE_SIGN)),
                normalized);

        MTMV mtmv = buildMtmvFromPlan(ImmutableList.of(
                rowIdSlot, idSlot, exprSlot.withName("__add_1")));
        Plan rewritten = new IvmDeltaRewriter().generateIncrRefreshPlan(
                adapterProject, rewriteResult, IvmRewriteContext.incremental(mtmv), connectContext);

        LogicalProject<?> finalProject = (LogicalProject<?>) rewritten.child(0);
        Alias addAlias = finalProject.getProjects().stream()
                .filter(p -> "__add_1".equals(p.getName()))
                .map(Alias.class::cast)
                .findFirst()
                .orElseThrow(AssertionError::new);
        Assertions.assertInstanceOf(Cast.class, addAlias.child());
    }

    @Test
    void testDryRunExternalColumnMappingForUnnamedColumn() {
        LogicalOlapScan scan = buildScanForTable(120, "unnamed_dry_run");
        bumpBaseTableTso(scan.getTable(), 20);
        setStreamOffset(scan.getTable(), getRegisteredStream(scan.getTable(), 1L), 10);
        Slot id = scan.getOutput().get(0);
        Alias expr = new Alias(new Add(id, new IntegerLiteral(1)), "(id + 1)", true);
        LogicalProject<LogicalOlapScan> queryProject = new LogicalProject<>(ImmutableList.of(id, expr), scan);

        ConnectContext connectContext = newConnectContext();
        JobContext jobContext = newJobContextForRoot(queryProject, connectContext);
        Plan normalized = new IvmNormalizeUniqKeysMTMV().normalize(queryProject, jobContext);
        IvmRewriteResult rewriteResult = jobContext.getCascadesContext().getIvmRewriteResult().get();

        Slot rowIdSlot = IvmUtil.findRowIdSlot(normalized.getOutput(), "normalized");
        Slot idSlot = normalized.getOutput().get(1);
        Slot exprSlot = normalized.getOutput().get(2);
        MTMV mtmv = buildMtmvFromPlan(ImmutableList.of(
                rowIdSlot, idSlot, exprSlot.withName("__add_1")));
        Map<String, Expression> externalMapping = ImmutableMap.of(
                Column.IVM_ROW_ID_COL, rowIdSlot,
                "id", idSlot,
                "__add_1", exprSlot);

        Plan rewritten = new IvmDeltaRewriter().generateIncrRefreshPlan(
                normalized, rewriteResult, IvmRewriteContext.incrementalDryRun(mtmv, Optional.empty()),
                connectContext, externalMapping);

        List<String> outputNames = rewritten.getOutput().stream()
                .map(Slot::getName)
                .collect(Collectors.toList());
        Assertions.assertEquals(
                ImmutableList.of(Column.IVM_ROW_ID_COL, "id", "__add_1",
                        Column.SEQUENCE_COL, Column.DELETE_SIGN),
                outputNames);
    }

    @Test
    void testUnnamedSharedSumAndAvgAggregatesMappedThroughAdapterProject() {
        LogicalOlapScan scan = buildScanForTable(121, "unnamed_sum_avg");
        bumpBaseTableTso(scan.getTable(), 20);
        setStreamOffset(scan.getTable(), getRegisteredStream(scan.getTable(), 1L), 10);
        Slot id = scan.getOutput().get(0);
        Slot name = scan.getOutput().get(1);
        Alias sumAlias = new Alias(new Sum(id), "sum(id)", true);
        Alias avgAlias = new Alias(new Avg(id), "avg(id)", true);
        LogicalAggregate<LogicalOlapScan> agg = new LogicalAggregate<>(
                ImmutableList.of(name), ImmutableList.of(name, sumAlias, avgAlias), scan);

        // First normalize to discover the physical MV schema (with generated visible names __sum_1, __avg_2).
        ConnectContext createCtx = newConnectContext();
        JobContext createJobCtx = newJobContextForRoot(agg, createCtx);
        Plan createNormalized = new IvmNormalizeUniqKeysMTMV().normalize(agg, createJobCtx);
        List<Slot> mvSlots = createNormalized.getOutput().stream()
                .map(s -> "sum(id)".equals(s.getName()) ? s.withName("__sum_1")
                        : "avg(id)".equals(s.getName()) ? s.withName("__avg_2") : s)
                .collect(Collectors.toList());
        MTMV mtmv = buildMtmvFromPlan(mvSlots);

        // Build BindSink-style adapterProject over the raw aggregate, then normalize as incremental refresh.
        LogicalProject<Plan> rawAdapter = new LogicalProject<>(ImmutableList.of(
                new Alias(new BigIntLiteral(0), Column.IVM_ROW_ID_COL),
                new Alias(name, "name"),
                new Alias(sumAlias.toSlot(), "__sum_1"),
                new Alias(avgAlias.toSlot(), "__avg_2"),
                new Alias(new BigIntLiteral(0), Column.IVM_AGG_COUNT_COL),
                new Alias(new BigIntLiteral(0), "__DORIS_IVM_AGG_0_COUNT_COL__"),
                new Alias(new BigIntLiteral(0), Column.SEQUENCE_COL),
                new Alias(new TinyIntLiteral((byte) 0), Column.DELETE_SIGN)),
                agg);
        ConnectContext refreshCtx = newConnectContext();
        refreshCtx.getStatementContext().setIvmRewriteContext(Optional.of(IvmRewriteContext.incremental(mtmv)));
        JobContext refreshJobCtx = newJobContextForRoot(rawAdapter, refreshCtx);
        Plan normalizedWithAdapter = new IvmNormalizeUniqKeysMTMV().normalize(rawAdapter, refreshJobCtx);
        IvmRewriteResult rewriteResult = refreshJobCtx.getCascadesContext().getIvmRewriteResult().get();

        Plan rewritten = new IvmDeltaRewriter().generateIncrRefreshPlan(
                normalizedWithAdapter, rewriteResult, IvmRewriteContext.incremental(mtmv), refreshCtx);

        List<String> outputNames = rewritten.getOutput().stream()
                .map(Slot::getName)
                .collect(Collectors.toList());
        Assertions.assertTrue(outputNames.contains("__sum_1"));
        Assertions.assertTrue(outputNames.contains("__avg_2"));
    }

    @Test
    void testExternalColumnMappingMatchesColumnNamesCaseInsensitively() {
        LogicalOlapScan scan = buildScanForTable(122, "case_insensitive_mapping");
        bumpBaseTableTso(scan.getTable(), 20);
        setStreamOffset(scan.getTable(), getRegisteredStream(scan.getTable(), 1L), 10);
        Slot id = scan.getOutput().get(0);
        Alias addExpr = new Alias(new Add(id, new IntegerLiteral(1)), "(id + 1)", true);
        LogicalProject<LogicalOlapScan> queryProject = new LogicalProject<>(
                ImmutableList.of(id, addExpr), scan);

        ConnectContext connectContext = newConnectContext();
        JobContext jobContext = newJobContextForRoot(queryProject, connectContext);
        Plan normalized = new IvmNormalizeUniqKeysMTMV().normalize(queryProject, jobContext);
        IvmRewriteResult rewriteResult = jobContext.getCascadesContext().getIvmRewriteResult().get();

        // Physical MV column names differ in case from the mapping keys ("ID" vs "id", "__ADD_1" vs "__add_1").
        List<Slot> normOutputs = normalized.getOutput();
        List<Slot> mvSlots = ImmutableList.of(
                normOutputs.get(0),
                normOutputs.get(1).withName("ID"),
                normOutputs.get(2).withName("__ADD_1"));
        MTMV mtmv = buildMtmvFromPlan(mvSlots);

        Map<String, Expression> externalMapping = new java.util.TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        externalMapping.put(Column.IVM_ROW_ID_COL, normOutputs.get(0));
        externalMapping.put("id", normOutputs.get(1));
        externalMapping.put("__add_1", normOutputs.get(2));

        Plan rewritten = new IvmDeltaRewriter().generateIncrRefreshPlan(
                normalized, rewriteResult, IvmRewriteContext.incrementalDryRun(mtmv, Optional.empty()),
                connectContext, externalMapping);

        List<String> outputNames = rewritten.getOutput().stream()
                .map(Slot::getName)
                .collect(Collectors.toList());
        Assertions.assertEquals(
                ImmutableList.of(Column.IVM_ROW_ID_COL, "ID", "__ADD_1",
                        Column.SEQUENCE_COL, Column.DELETE_SIGN),
                outputNames);
    }

    @Test
    void testAggregatesWithCollidingRawLabelsStaySeparate() {
        LogicalOlapScan scan = buildScanForTable(123, "colliding_agg_labels");
        bumpBaseTableTso(scan.getTable(), 20);
        setStreamOffset(scan.getTable(), getRegisteredStream(scan.getTable(), 1L), 10);
        Slot name = scan.getOutput().get(1);
        Alias unnamedSum1 = new Alias(new Sum(new IntegerLiteral(1)), "sum(1)", true);
        Alias aliasedSum2 = new Alias(new Sum(new IntegerLiteral(2)), "sum(1)", false);
        LogicalAggregate<LogicalOlapScan> agg = new LogicalAggregate<>(
                ImmutableList.of(name), ImmutableList.of(name, unnamedSum1, aliasedSum2), scan);

        ConnectContext createCtx = newConnectContext();
        JobContext createJobCtx = newJobContextForRoot(agg, createCtx);
        Plan createNormalized = new IvmNormalizeUniqKeysMTMV().normalize(agg, createJobCtx);
        IvmRewriteResult createResult = createJobCtx.getCascadesContext().getIvmRewriteResult().get();
        Assertions.assertEquals(2, createResult.getAggMeta().getAggTargets().size());
        Assertions.assertNotEquals(
                createResult.getAggMeta().getAggTargets().get(0).getVisibleSlot().getExprId(),
                createResult.getAggMeta().getAggTargets().get(1).getVisibleSlot().getExprId());

        List<Slot> mvSlots = new ArrayList<>();
        for (Slot s : createNormalized.getOutput()) {
            if (s.getExprId().equals(unnamedSum1.getExprId())) {
                mvSlots.add(s.withName("__sum_1"));
            } else {
                mvSlots.add(s);
            }
        }
        MTMV mtmv = buildMtmvFromPlan(mvSlots);

        LogicalProject<Plan> rawAdapter = new LogicalProject<>(ImmutableList.of(
                new Alias(new BigIntLiteral(0), Column.IVM_ROW_ID_COL),
                new Alias(name, "name"),
                new Alias(unnamedSum1.toSlot(), "__sum_1"),
                new Alias(aliasedSum2.toSlot(), "sum(1)"),
                new Alias(new BigIntLiteral(0), Column.IVM_AGG_COUNT_COL),
                new Alias(new BigIntLiteral(0), "__DORIS_IVM_AGG_0_COUNT_COL__"),
                new Alias(new BigIntLiteral(0), "__DORIS_IVM_AGG_1_COUNT_COL__"),
                new Alias(new BigIntLiteral(0), Column.SEQUENCE_COL),
                new Alias(new TinyIntLiteral((byte) 0), Column.DELETE_SIGN)),
                agg);
        ConnectContext refreshCtx = newConnectContext();
        refreshCtx.getStatementContext().setIvmRewriteContext(Optional.of(IvmRewriteContext.incremental(mtmv)));
        JobContext refreshJobCtx = newJobContextForRoot(rawAdapter, refreshCtx);
        Plan normalizedWithAdapter = new IvmNormalizeUniqKeysMTMV().normalize(rawAdapter, refreshJobCtx);
        IvmRewriteResult rewriteResult = refreshJobCtx.getCascadesContext().getIvmRewriteResult().get();

        Plan rewritten = new IvmDeltaRewriter().generateIncrRefreshPlan(
                normalizedWithAdapter, rewriteResult, IvmRewriteContext.incremental(mtmv), refreshCtx);

        // Locate the finalProject below the reattached adapterProject and verify __sum_1 and sum(1) bind to
        // distinct ExprIds (the two separate aggregate outputs, not the same overwritten expression).
        LogicalProject<?> finalProject = (LogicalProject<?>) rewritten.child(0);
        NamedExpression sum1Out = finalProject.getProjects().stream()
                .filter(p -> "__sum_1".equals(p.getName()))
                .findFirst()
                .orElseThrow();
        NamedExpression sum2Out = finalProject.getProjects().stream()
                .filter(p -> "sum(1)".equals(p.getName()))
                .findFirst()
                .orElseThrow();
        Assertions.assertNotEquals(sum1Out.getInputSlots(), sum2Out.getInputSlots());
    }

    @Test
    void testDryRunAlignsLongUnnamedLabelBeforeNameValidation() {
        LogicalOlapScan scan = buildScanForTable(124, "long_unnamed_label");
        Slot id = scan.getOutput().get(0);
        Slot name = scan.getOutput().get(1);
        String longLabel = "concat(name, '" + "a".repeat(270) + "')";
        Alias longExpr = new Alias(name, longLabel, true);
        LogicalProject<LogicalOlapScan> queryProject = new LogicalProject<>(
                ImmutableList.of(id, longExpr), scan);
        LogicalResultSink<Plan> resultSink = new LogicalResultSink<>(
                ImmutableList.copyOf(queryProject.getOutput()), queryProject);

        MTMV mtmv = buildMtmvFromPlan(ImmutableList.of(
                id, name.withName("__concat_1")));

        ConnectContext dryRunCtx = newConnectContext();
        dryRunCtx.getStatementContext().setIvmRewriteContext(
                Optional.of(IvmRewriteContext.incrementalDryRun(mtmv, Optional.empty())));
        JobContext dryRunJobCtx = newJobContextForRoot(resultSink, dryRunCtx);
        Plan normalized = new IvmNormalizeUniqKeysMTMV().normalize(resultSink, dryRunJobCtx);

        List<String> outputNames = normalized.getOutput().stream()
                .map(Slot::getName)
                .collect(Collectors.toList());
        Assertions.assertTrue(outputNames.contains("__concat_1"));
    }

    @Test
    void testDryRunAppliesStringTruncationToMatchTargetColumn() {
        LogicalOlapScan scan = buildScanForTable(125, "trunc_string_dry_run");
        bumpBaseTableTso(scan.getTable(), 20);
        setStreamOffset(scan.getTable(), getRegisteredStream(scan.getTable(), 1L), 10);
        Slot id = scan.getOutput().get(0);
        Slot name = scan.getOutput().get(1);
        Alias castToString = new Alias(new Cast(name, StringType.INSTANCE), "cast(name as string)", true);
        LogicalProject<LogicalOlapScan> queryProject = new LogicalProject<>(
                ImmutableList.of(id, castToString), scan);

        ConnectContext connectContext = newConnectContext();
        JobContext jobContext = newJobContextForRoot(queryProject, connectContext);
        Plan normalized = new IvmNormalizeUniqKeysMTMV().normalize(queryProject, jobContext);
        IvmRewriteResult rewriteResult = jobContext.getCascadesContext().getIvmRewriteResult().get();

        List<Slot> normOutputs = normalized.getOutput();
        Slot truncatedTarget = new SlotReference(
                normOutputs.get(2).getExprId(), "__cast_1", VarcharType.createVarcharType(10), true, ImmutableList.of());
        MTMV mtmv = buildMtmvFromPlan(ImmutableList.of(
                normOutputs.get(0), normOutputs.get(1), truncatedTarget));

        Map<String, Expression> externalMapping = new java.util.TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        externalMapping.put(Column.IVM_ROW_ID_COL, normOutputs.get(0));
        externalMapping.put("id", normOutputs.get(1));
        externalMapping.put("__cast_1", normOutputs.get(2));

        Plan rewritten = new IvmDeltaRewriter().generateIncrRefreshPlan(
                normalized, rewriteResult, IvmRewriteContext.incrementalDryRun(mtmv, Optional.empty()),
                connectContext, externalMapping);

        LogicalProject<?> finalProject = (LogicalProject<?>) rewritten;
        NamedExpression castOut = finalProject.getProjects().stream()
                .filter(p -> "__cast_1".equals(p.getName()))
                .findFirst()
                .orElseThrow();
        Assertions.assertInstanceOf(Alias.class, castOut);
        Assertions.assertInstanceOf(Substring.class, ((Alias) castOut).child());
        Substring substring = (Substring) ((Alias) castOut).child();
        Assertions.assertEquals(Optional.of(Literal.of(10)), substring.getLength());
    }

    @Test
    void testEmptyDryRunDeltaKeepsPhysicalResultSchema() {
        LogicalOlapScan scan = buildScanForTable(126, "empty_dry_run_schema");
        bumpBaseTableTso(scan.getTable(), 20);
        // Stream offset already equals table TSO -> delta is empty.
        setStreamOffset(scan.getTable(), getRegisteredStream(scan.getTable(), 1L), 20);
        Slot id = scan.getOutput().get(0);
        Alias addExpr = new Alias(new Add(id, new IntegerLiteral(1)), "(id + 1)", true);
        LogicalProject<LogicalOlapScan> queryProject = new LogicalProject<>(
                ImmutableList.of(id, addExpr), scan);

        ConnectContext connectContext = newConnectContext();
        JobContext jobContext = newJobContextForRoot(queryProject, connectContext);
        Plan normalized = new IvmNormalizeUniqKeysMTMV().normalize(queryProject, jobContext);
        IvmRewriteResult rewriteResult = jobContext.getCascadesContext().getIvmRewriteResult().get();

        List<Slot> normOutputs = normalized.getOutput();
        MTMV mtmv = buildMtmvFromPlan(ImmutableList.of(
                normOutputs.get(0), normOutputs.get(1), normOutputs.get(2).withName("__add_1")));

        Plan rewritten = new IvmDeltaRewriter().generateIncrRefreshPlan(
                normalized, rewriteResult, IvmRewriteContext.incrementalDryRun(mtmv, Optional.empty()),
                connectContext, ImmutableMap.of());

        Assertions.assertInstanceOf(LogicalEmptyRelation.class, rewritten);
        List<String> outputNames = rewritten.getOutput().stream()
                .map(Slot::getName)
                .collect(Collectors.toList());
        Assertions.assertEquals(
                ImmutableList.of(Column.IVM_ROW_ID_COL, "id", "__add_1",
                        Column.SEQUENCE_COL, Column.DELETE_SIGN),
                outputNames);
    }

    @Test
    void testSharedSumAndAvgWithCollidingCountLabelPreservesSumOwner() {
        LogicalOlapScan scan = buildScanForTable(127, "shared_sum_avg_collide");
        bumpBaseTableTso(scan.getTable(), 20);
        setStreamOffset(scan.getTable(), getRegisteredStream(scan.getTable(), 1L), 10);
        Slot name = scan.getOutput().get(1);
        Alias sumAlias = new Alias(new Sum(new IntegerLiteral(2)), "sum(2)", true);
        // Case-only difference from raw "sum(2)" exercises case-insensitive collision handling.
        Alias countAlias = new Alias(new Count(), "SUM(2)", false);
        Alias avgAlias = new Alias(new Avg(new IntegerLiteral(2)), "avg(2)", true);
        LogicalAggregate<LogicalOlapScan> agg = new LogicalAggregate<>(
                ImmutableList.of(name), ImmutableList.of(name, sumAlias, countAlias, avgAlias), scan);

        ConnectContext createCtx = newConnectContext();
        JobContext createJobCtx = newJobContextForRoot(agg, createCtx);
        Plan createNormalized = new IvmNormalizeUniqKeysMTMV().normalize(agg, createJobCtx);
        IvmRewriteResult createResult = createJobCtx.getCascadesContext().getIvmRewriteResult().get();
        Assertions.assertEquals(3, createResult.getAggMeta().getAggTargets().size());
        // AVG(2) must borrow SUM(2)'s ExprId, not COUNT(*) AS 'SUM(2)'s ExprId.
        Slot avgSumState = createResult.getAggMeta().getAggTargets().get(2)
                .getHiddenStateSlot(org.apache.doris.mtmv.ivm.agg.IvmAggStateKey.SUM);
        Assertions.assertEquals(sumAlias.getExprId(), avgSumState.getExprId());
        Assertions.assertNotEquals(countAlias.getExprId(), avgSumState.getExprId());

        List<Slot> mvSlots = new ArrayList<>();
        for (Slot s : createNormalized.getOutput()) {
            if (s.getExprId().equals(sumAlias.getExprId())) {
                mvSlots.add(s.withName("__sum_1"));
            } else if (s.getExprId().equals(avgAlias.getExprId())) {
                mvSlots.add(s.withName("__avg_3"));
            } else {
                mvSlots.add(s);
            }
        }
        MTMV mtmv = buildMtmvFromPlan(mvSlots);

        LogicalProject<Plan> rawAdapter = new LogicalProject<>(ImmutableList.of(
                new Alias(new BigIntLiteral(0), Column.IVM_ROW_ID_COL),
                new Alias(name, "name"),
                new Alias(sumAlias.toSlot(), "__sum_1"),
                new Alias(countAlias.toSlot(), "SUM(2)"),
                new Alias(avgAlias.toSlot(), "__avg_3"),
                new Alias(new BigIntLiteral(0), Column.IVM_AGG_COUNT_COL),
                new Alias(new BigIntLiteral(0), "__DORIS_IVM_AGG_0_COUNT_COL__"),
                new Alias(new BigIntLiteral(0), Column.SEQUENCE_COL),
                new Alias(new TinyIntLiteral((byte) 0), Column.DELETE_SIGN)),
                agg);
        ConnectContext refreshCtx = newConnectContext();
        refreshCtx.getStatementContext().setIvmRewriteContext(Optional.of(IvmRewriteContext.incremental(mtmv)));
        JobContext refreshJobCtx = newJobContextForRoot(rawAdapter, refreshCtx);
        Plan normalizedWithAdapter = new IvmNormalizeUniqKeysMTMV().normalize(rawAdapter, refreshJobCtx);
        IvmRewriteResult refreshResult = refreshJobCtx.getCascadesContext().getIvmRewriteResult().get();

        Plan rewritten = new IvmDeltaRewriter().generateIncrRefreshPlan(
                normalizedWithAdapter, refreshResult, IvmRewriteContext.incremental(mtmv), refreshCtx);
        LogicalProject<?> finalProject = (LogicalProject<?>) rewritten.child(0);
        NamedExpression sumOut = finalProject.getProjects().stream()
                .filter(p -> "__sum_1".equals(p.getName()))
                .findFirst()
                .orElseThrow();
        NamedExpression countOut = finalProject.getProjects().stream()
                .filter(p -> "SUM(2)".equals(p.getName()))
                .findFirst()
                .orElseThrow();
        NamedExpression avgOut = finalProject.getProjects().stream()
                .filter(p -> "__avg_3".equals(p.getName()))
                .findFirst()
                .orElseThrow();
        Assertions.assertNotEquals(sumOut.getInputSlots(), countOut.getInputSlots());
        Assertions.assertNotEquals(avgOut.getInputSlots(), countOut.getInputSlots());
    }

    @Test
    void testOneArmUnionDryRunKeepsNormalizedUnionOriginMetadata() {
        LogicalOlapScan leftScan = buildScanForTable(129, "union_origin_l");
        LogicalOlapScan rightScan = buildScanForTable(130, "union_origin_r");
        bumpBaseTableTso(leftScan.getTable(), 20);
        setStreamOffset(leftScan.getTable(), getRegisteredStream(leftScan.getTable(), 1L), 10);
        bumpBaseTableTso(rightScan.getTable(), 20);
        // Right arm is exhausted so only arm 0 contributes a delta.
        setStreamOffset(rightScan.getTable(), getRegisteredStream(rightScan.getTable(), 1L), 20);

        LogicalProject<LogicalOlapScan> leftArm = new LogicalProject<>(ImmutableList.of(
                new Alias(leftScan.getOutput().get(0), "key_id")), leftScan);
        LogicalProject<LogicalOlapScan> rightArm = new LogicalProject<>(ImmutableList.of(
                new Alias(rightScan.getOutput().get(0), "key_id")), rightScan);
        LogicalUnion union = IvmDeltaRewriteHelper.INSTANCE.buildUnionAll(ImmutableList.of(leftArm, rightArm));

        ConnectContext connectContext = newConnectContext();
        JobContext jobContext = newJobContextForRoot(union, connectContext);
        Plan normalized = new IvmNormalizeUniqKeysMTMV().normalize(union, jobContext);
        IvmRewriteResult rewriteResult = jobContext.getCascadesContext().getIvmRewriteResult().get();
        MTMV mtmv = buildMtmvFromPlan(normalized.getOutput());

        Map<String, Expression> externalMapping = new java.util.TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        for (Slot slot : normalized.getOutput()) {
            externalMapping.put(slot.getName(), slot);
        }

        Plan populatedDryRun = new IvmDeltaRewriter().generateIncrRefreshPlan(
                normalized, rewriteResult, IvmRewriteContext.incrementalDryRun(mtmv, Optional.empty()),
                connectContext, externalMapping);
        SlotReference populatedKeyId = (SlotReference) populatedDryRun.getOutput().stream()
                .filter(s -> "key_id".equals(s.getName()))
                .findFirst()
                .orElseThrow();
        Assertions.assertFalse(populatedKeyId.getOneLevelColumn().isPresent());
        Assertions.assertFalse(populatedKeyId.getOneLevelTable().isPresent());

        // Exhaust left arm as well and verify the empty dry run carries the same empty origin metadata.
        setStreamOffset(leftScan.getTable(), getRegisteredStream(leftScan.getTable(), 1L), 20);
        Plan emptyDryRun = new IvmDeltaRewriter().generateIncrRefreshPlan(
                normalized, rewriteResult, IvmRewriteContext.incrementalDryRun(mtmv, Optional.empty()),
                connectContext, externalMapping);
        SlotReference emptyKeyId = (SlotReference) emptyDryRun.getOutput().stream()
                .filter(s -> "key_id".equals(s.getName()))
                .findFirst()
                .orElseThrow();
        Assertions.assertEquals(populatedKeyId.getOneLevelColumn(), emptyKeyId.getOneLevelColumn());
        Assertions.assertEquals(populatedKeyId.getOneLevelTable(), emptyKeyId.getOneLevelTable());
    }

    @Test
    void testUnnamedAggregateStateTrackedThroughWideningSinkCast() {
        LogicalOlapScan scan = buildScanForTable(128, "widening_sink_cast");
        Slot id = scan.getOutput().get(0);
        Slot name = scan.getOutput().get(1);
        Alias sumAlias = new Alias(new Sum(id), "sum(id)", true);
        LogicalAggregate<LogicalOlapScan> agg = new LogicalAggregate<>(
                ImmutableList.of(name), ImmutableList.of(name, sumAlias), scan);

        ConnectContext createCtx = newConnectContext();
        JobContext createJobCtx = newJobContextForRoot(agg, createCtx);
        Plan createNormalized = new IvmNormalizeUniqKeysMTMV().normalize(agg, createJobCtx);
        List<Slot> mvSlots = createNormalized.getOutput().stream()
                .map(s -> s.getExprId().equals(sumAlias.getExprId())
                        ? new SlotReference(s.getExprId(), "__sum_1", LargeIntType.INSTANCE, true, ImmutableList.of())
                        : s)
                .collect(Collectors.toList());
        MTMV mtmv = buildMtmvFromPlan(mvSlots);

        LogicalProject<Plan> rawAdapter = new LogicalProject<>(ImmutableList.of(
                new Alias(new BigIntLiteral(0), Column.IVM_ROW_ID_COL),
                new Alias(name, "name"),
                new Alias(new Cast(sumAlias.toSlot(), LargeIntType.INSTANCE), "__sum_1"),
                new Alias(new BigIntLiteral(0), Column.IVM_AGG_COUNT_COL),
                new Alias(new BigIntLiteral(0), "__DORIS_IVM_AGG_0_COUNT_COL__"),
                new Alias(new BigIntLiteral(0), Column.SEQUENCE_COL),
                new Alias(new TinyIntLiteral((byte) 0), Column.DELETE_SIGN)),
                agg);
        ConnectContext refreshCtx = newConnectContext();
        refreshCtx.getStatementContext().setIvmRewriteContext(Optional.of(IvmRewriteContext.incremental(mtmv)));
        JobContext refreshJobCtx = newJobContextForRoot(rawAdapter, refreshCtx);
        new IvmNormalizeUniqKeysMTMV().normalize(rawAdapter, refreshJobCtx);
        IvmRewriteResult refreshResult = refreshJobCtx.getCascadesContext().getIvmRewriteResult().get();
        Assertions.assertEquals("__sum_1",
                refreshResult.getAggMeta().getAggTargets().get(0).getValueStateColumnName());
    }

    @Test
    void testCloudDeltaRewriteConsumesPreAllocatedSequencePrefixWithoutLockTimeRpc() {
        LogicalOlapScan scan = buildScanForTable(129, "cloud_prefix_test");
        LogicalResultSink<LogicalProject<LogicalOlapScan>> sink = buildScanPlan(scan);
        ConnectContext connectContext = newConnectContext();
        JobContext jobContext = newJobContextForRoot(sink, connectContext);
        Plan normalized = new IvmNormalizeUniqKeysMTMV().normalize(sink, jobContext);
        Plan sinkChild = normalized.child(0);
        IvmRewriteResult rewriteResult = publishNormalizeResult(jobContext, sinkChild);
        MTMV mtmv = Mockito.spy(buildMtmvFromPlan(sinkChild.getOutput()));
        Mockito.doThrow(new AssertionError("IvmDeltaRewriter must not call getNextSequencePrefix under planner locks"))
                .when(mtmv).getNextSequencePrefix();

        try (MockedStatic<Config> mockedConfig = Mockito.mockStatic(Config.class, Mockito.CALLS_REAL_METHODS)) {
            mockedConfig.when(Config::isCloudMode).thenReturn(true);
            mockedConfig.when(Config::isNotCloudMode).thenReturn(false);

            // Missing pre-allocated prefix in cloud mode must fail loudly rather than calling MetaService under locks.
            Assertions.assertThrows(IllegalStateException.class, () -> new IvmDeltaRewriter().generateIncrRefreshPlan(
                    sinkChild, rewriteResult, IvmRewriteContext.incremental(mtmv), connectContext));

            // Pre-allocated prefix is consumed directly without invoking mtmv.getNextSequencePrefix(),
            // and reaches IvmSequenceCalculator to encode the MoW sequence column ((99L << 11) | sign).
            IvmRewriteContext preAllocated = IvmRewriteContext.incremental(
                    mtmv, Collections.emptyMap(), OptionalLong.of(99L));
            Plan deltaPlan = new IvmDeltaRewriter().generateIncrRefreshPlan(
                    sinkChild, rewriteResult, preAllocated, connectContext);
            Assertions.assertNotNull(deltaPlan);
            Mockito.verify(mtmv, Mockito.never()).getNextSequencePrefix();
            long expectedDeleteSeq = 99L << 11;
            long expectedInsertSeq = (99L << 11) | 1L;
            List<Long> encodedSeqLiterals = new ArrayList<>();
            deltaPlan.foreach(node -> {
                if (node instanceof LogicalProject) {
                    for (NamedExpression expr : ((LogicalProject<?>) node).getProjects()) {
                        if (Column.SEQUENCE_COL.equals(expr.getName())) {
                            expr.foreach(e -> {
                                if (e instanceof BigIntLiteral) {
                                    encodedSeqLiterals.add(((BigIntLiteral) e).getValue());
                                }
                            });
                        }
                    }
                }
            });
            Assertions.assertTrue(encodedSeqLiterals.contains(expectedDeleteSeq)
                            || encodedSeqLiterals.contains(expectedInsertSeq),
                    "expected sequence literals encoding prefix 99L (" + expectedDeleteSeq + "/" + expectedInsertSeq
                            + "), got: " + encodedSeqLiterals);
        }
    }

}
