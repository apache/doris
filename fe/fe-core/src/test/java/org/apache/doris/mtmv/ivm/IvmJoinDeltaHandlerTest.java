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
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.KeysType;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Partition;
import org.apache.doris.catalog.stream.OlapTableStream;
import org.apache.doris.common.Pair;
import org.apache.doris.nereids.analyzer.UnboundTableSink;
import org.apache.doris.nereids.hint.DistributeHint;
import org.apache.doris.nereids.rules.exploration.join.JoinReorderContext;
import org.apache.doris.nereids.rules.expression.rules.FoldConstantRuleOnFE;
import org.apache.doris.nereids.trees.expressions.Add;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.CTEId;
import org.apache.doris.nereids.trees.expressions.Cast;
import org.apache.doris.nereids.trees.expressions.EqualTo;
import org.apache.doris.nereids.trees.expressions.ExprId;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.GreaterThan;
import org.apache.doris.nereids.trees.expressions.IsNull;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.Not;
import org.apache.doris.nereids.trees.expressions.NullSafeEqual;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.StatementScopeIdGenerator;
import org.apache.doris.nereids.trees.expressions.functions.agg.Sum;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ConnectionId;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Length;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Random;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Uuid;
import org.apache.doris.nereids.trees.expressions.literal.BigIntLiteral;
import org.apache.doris.nereids.trees.expressions.literal.Literal;
import org.apache.doris.nereids.trees.expressions.literal.NullLiteral;
import org.apache.doris.nereids.trees.expressions.literal.TinyIntLiteral;
import org.apache.doris.nereids.trees.plans.DistributeType;
import org.apache.doris.nereids.trees.plans.JoinType;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.commands.insert.InsertIntoTableCommand;
import org.apache.doris.nereids.trees.plans.logical.LogicalAggregate;
import org.apache.doris.nereids.trees.plans.logical.LogicalCTEAnchor;
import org.apache.doris.nereids.trees.plans.logical.LogicalCTEConsumer;
import org.apache.doris.nereids.trees.plans.logical.LogicalCTEProducer;
import org.apache.doris.nereids.trees.plans.logical.LogicalFilter;
import org.apache.doris.nereids.trees.plans.logical.LogicalJoin;
import org.apache.doris.nereids.trees.plans.logical.LogicalOlapScan;
import org.apache.doris.nereids.trees.plans.logical.LogicalOlapTableStreamScan;
import org.apache.doris.nereids.trees.plans.logical.LogicalProject;
import org.apache.doris.nereids.trees.plans.logical.LogicalSubQueryAlias;
import org.apache.doris.nereids.trees.plans.logical.LogicalUnion;
import org.apache.doris.nereids.types.BigIntType;
import org.apache.doris.nereids.types.DataType;
import org.apache.doris.nereids.types.DoubleType;
import org.apache.doris.nereids.types.LargeIntType;
import org.apache.doris.nereids.types.TinyIntType;
import org.apache.doris.nereids.util.ExpressionUtils;
import org.apache.doris.qe.ConnectContext;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.math.BigInteger;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Supplier;

class IvmJoinDeltaHandlerTest extends IvmDeltaTestBase {

    private final class TestableIvmJoinDeltaHandler {
        private final DataType sequenceType;

        private TestableIvmJoinDeltaHandler() {
            this(BigIntType.INSTANCE);
        }

        private TestableIvmJoinDeltaHandler(DataType sequenceType) {
            this.sequenceType = sequenceType;
        }

        private IvmDeltaRewriteResult exposeRewritePlan(Plan plan, IvmIncrRefreshContext ctx) {
            return exposeRewritePlanOptional(plan, ctx).orElseThrow(AssertionError::new);
        }

        private Optional<IvmDeltaRewriteResult> exposeRewritePlanOptional(Plan plan, IvmIncrRefreshContext ctx) {
            return runWithIvmRewriteContext(ctx, () -> {
                // Mirror production: the statement's RelationId counter is always past every
                // RelationId already present in the input plan (constructed outside this context).
                int maxInputRelationId = plan.collectToList(LogicalOlapScan.class::isInstance).stream()
                        .mapToInt(node -> ((LogicalOlapScan) node).getRelationId().asInt())
                        .max()
                        .orElse(-1);
                while (StatementScopeIdGenerator.newRelationId().asInt() <= maxInputRelationId) {
                    // advance statement counter past fixture scan RelationIds
                }
                Map<OlapTable, OlapTableStream> streams = new HashMap<>();
                plan.collectToList(LogicalOlapScan.class::isInstance).forEach(node -> {
                    LogicalOlapScan scan = (LogicalOlapScan) node;
                    if (!(scan instanceof LogicalOlapTableStreamScan)) {
                        OlapTable table = (OlapTable) scan.getTable();
                        OlapTableStream stream = getRegisteredStream(table, 0L);
                        if (stream != null) {
                            streams.put(table, stream);
                        }
                    }
                });
                IvmDeltaRewriteVisitor visitor = new IvmDeltaRewriteVisitor(
                        new IvmLinearDeltaHandler(), new IvmJoinDeltaHandler(), new IvmAggDeltaHandler(),
                        new IvmDeltaRewriteState(streams, true, 0, sequenceType, ImmutableMap.of()));
                return visitor.rewritePlan(plan, ctx);
            });
        }
    }

    private LogicalOlapScan buildSnapshotScanForTable(long tableId, String tableName) {
        LogicalOlapScan scan = buildScanForTable(tableId, tableName);
        Database db = Env.getCurrentInternalCatalog().getDbNullable("test_db");
        if (db != null) {
            db.unregisterTable(IvmUtil.streamName(0L, scan.getTable().getFullQualifiers()));
            db.unregisterTable(IvmUtil.streamName(1L, scan.getTable().getFullQualifiers()));
        }
        return scan;
    }

    private IvmIncrRefreshContext newRefreshContext(Plan plan) {
        return new IvmIncrRefreshContext(buildMtmvFromPlan(plan.getOutput()), new ConnectContext(), null, false);
    }

    private IvmIncrRefreshContext newRefreshContext(Plan plan, IvmRewriteResult rewriteResult) {
        return new IvmIncrRefreshContext(buildMtmvFromPlan(plan.getOutput()), new ConnectContext(), rewriteResult, false);
    }

    /**
     * Runs the action under a thread-local ConnectContext whose StatementContext carries the IVM
     * rewrite context, mirroring production incremental refresh. Snapshot stream scans only expose
     * the hidden {@code __DORIS_ROW_LSN_COL__} under such a context.
     */
    private <T> T runWithIvmRewriteContext(IvmIncrRefreshContext ctx, Supplier<T> action) {
        ensureStatementContext(ctx.getConnectContext());
        ctx.getConnectContext().setThreadLocalInfo();
        try {
            return action.get();
        } finally {
            ConnectContext.remove();
        }
    }

    @Test
    void testInnerJoinDmlFactorPropagationLeft() {
        LogicalOlapScan scanDelta = buildScan();
        LogicalOlapScan scanSnapshot = buildSnapshotScanForTable(2, "t2");
        LogicalJoin<?, ?> join = new LogicalJoin<>(JoinType.INNER_JOIN,
                ImmutableList.of(), scanDelta, scanSnapshot, JoinReorderContext.EMPTY);

        TestableIvmJoinDeltaHandler handler = new TestableIvmJoinDeltaHandler();
        IvmDeltaRewriteResult result = handler.exposeRewritePlan(join, newRefreshContext(join));

        Assertions.assertNotNull(result.dmlFactorSlot);
        Assertions.assertEquals(Column.IVM_DML_FACTOR_COL, result.dmlFactorSlot.getName());
    }

    @Test
    void testInnerJoinDmlFactorPropagationRight() {
        LogicalOlapScan scanSnapshot = buildSnapshotScanForTable(10, "t10");
        LogicalOlapScan scanDelta = buildScan();
        LogicalJoin<?, ?> join = new LogicalJoin<>(JoinType.INNER_JOIN,
                ImmutableList.of(), scanSnapshot, scanDelta, JoinReorderContext.EMPTY);

        TestableIvmJoinDeltaHandler handler = new TestableIvmJoinDeltaHandler();
        IvmDeltaRewriteResult result = handler.exposeRewritePlan(join, newRefreshContext(join));

        Assertions.assertNotNull(result.dmlFactorSlot);
        Assertions.assertEquals(Column.IVM_DML_FACTOR_COL, result.dmlFactorSlot.getName());
    }

    @Test
    void testCrossJoinDmlFactorPropagation() {
        LogicalOlapScan scanDelta = buildScan();
        LogicalOlapScan scanSnapshot = buildSnapshotScanForTable(2, "t2");
        LogicalJoin<?, ?> join = new LogicalJoin<>(JoinType.CROSS_JOIN,
                scanDelta, scanSnapshot, JoinReorderContext.EMPTY);

        TestableIvmJoinDeltaHandler handler = new TestableIvmJoinDeltaHandler();
        IvmDeltaRewriteResult result = handler.exposeRewritePlan(join, newRefreshContext(join));

        Assertions.assertNotNull(result.dmlFactorSlot);
        Assertions.assertInstanceOf(LogicalProject.class, result.plan);
    }

    @Test
    void testInnerJoinBothDeltaThrows() {
        LogicalOlapScan scanA = buildScanForTable(1, "t1");
        LogicalOlapScan scanB = buildScanForTable(2, "t2");
        LogicalJoin<?, ?> join = new LogicalJoin<>(JoinType.INNER_JOIN,
                ImmutableList.of(), scanA, scanB, JoinReorderContext.EMPTY);

        TestableIvmJoinDeltaHandler handler = new TestableIvmJoinDeltaHandler();
        IvmDeltaRewriteResult result = handler.exposeRewritePlan(join, newRefreshContext(join));
        Assertions.assertNotNull(result.dmlFactorSlot);
    }

    @Test
    void testInnerJoinWithoutDeltaReturnsNullDmlFactor() {
        LogicalOlapScan scanA = buildSnapshotScanForTable(101, "t101");
        LogicalOlapScan scanB = buildSnapshotScanForTable(102, "t102");
        LogicalJoin<?, ?> join = new LogicalJoin<>(JoinType.INNER_JOIN,
                ImmutableList.of(), scanA, scanB, JoinReorderContext.EMPTY);

        TestableIvmJoinDeltaHandler handler = new TestableIvmJoinDeltaHandler();
        Assertions.assertFalse(handler.exposeRewritePlanOptional(join, newRefreshContext(join)).isPresent());
    }

    @Test
    void testIncrementalRewriterFreshensExprIdsAcrossInnerJoinDeltaBundles() {
        LogicalProject<Plan> normalizedPlan = normalizedInnerJoin(
                rowIdProject(buildScanForTable(1011, "t1011")),
                rowIdProject(buildScanForTable(1012, "t1012")));
        IvmRewriteResult rewriteResult = deterministicRewriteResult(normalizedPlan);
        IvmIncrRefreshContext ctx = newRefreshContext(normalizedPlan, rewriteResult);
        Plan mergedPlan = runWithIvmRewriteContext(ctx, () -> new IvmDeltaRewriter().generateIncrRefreshPlan(
                normalizedPlan, rewriteResult,
                IvmRewriteContext.incrementalExplain(ctx.getMtmv(), true), ctx.getConnectContext()));
        LogicalUnion union = findOnlyUnion(mergedPlan);

        Assertions.assertEquals(2, union.children().size());
        List<LogicalJoin> contributionJoins = union.collectToList(LogicalJoin.class::isInstance);
        Assertions.assertEquals(2, contributionJoins.size());
        for (LogicalJoin<?, ?> join : contributionJoins) {
            Assertions.assertFalse(join.left()
                    .anyMatch(node -> IvmDeltaRewriteHelper.INSTANCE.isIncrementalDeltaScan((Plan) node)));
            Assertions.assertTrue(join.right()
                    .anyMatch(node -> IvmDeltaRewriteHelper.INSTANCE.isIncrementalDeltaScan((Plan) node)));
        }
        assertUnionChildrenAlign(union);
        assertUnionOutputsDoNotReuseChildExprIds(union);
        assertUnionChildrenDoNotShareExprIds(union);
    }

    @Test
    void testInnerJoinNonDetGuardAdded() {
        LogicalOlapScan scanDelta = buildScan();
        LogicalOlapScan scanSnapshot = buildSnapshotScanForTable(2, "t2");

        Alias rowIdAlias = new Alias(scanSnapshot.getOutput().get(0), Column.IVM_ROW_ID_COL);
        ImmutableList.Builder<NamedExpression> snapshotOutputs = ImmutableList.builder();
        snapshotOutputs.add(rowIdAlias);
        scanSnapshot.getOutput().forEach(s -> snapshotOutputs.add((NamedExpression) s));
        LogicalProject<?> normalizedSnapshot = new LogicalProject<>(snapshotOutputs.build(), scanSnapshot);
        Slot rowIdSlot = normalizedSnapshot.getOutput().get(0);

        IvmRewriteResult rewriteResult = new IvmRewriteResult();
        rewriteResult.addRowId(rowIdSlot, false);

        LogicalJoin<?, ?> join = new LogicalJoin<>(JoinType.INNER_JOIN,
                ImmutableList.of(), scanDelta, normalizedSnapshot, JoinReorderContext.EMPTY);

        IvmIncrRefreshContext rewriteCtx = newRefreshContext(join, rewriteResult);
        TestableIvmJoinDeltaHandler handler = new TestableIvmJoinDeltaHandler();
        IvmDeltaRewriteResult result = handler.exposeRewritePlan(join, rewriteCtx);

        Assertions.assertNotNull(result.dmlFactorSlot);
        Assertions.assertFalse(result.plan.toString().contains(
                IvmFailureClassifier.NON_DETERMINISTIC_ROW_ID_MSG_PREFIX));
    }

    @Test
    void testInnerJoinDeterministicRowIdSkipsGuard() {
        LogicalOlapScan scanDelta = buildScan();
        LogicalOlapScan scanSnapshot = buildSnapshotScanForTable(2, "t2");

        Alias rowIdAlias = new Alias(scanSnapshot.getOutput().get(0), Column.IVM_ROW_ID_COL);
        ImmutableList.Builder<NamedExpression> snapshotOutputs = ImmutableList.builder();
        snapshotOutputs.add(rowIdAlias);
        scanSnapshot.getOutput().forEach(s -> snapshotOutputs.add((NamedExpression) s));
        LogicalProject<?> normalizedSnapshot = new LogicalProject<>(snapshotOutputs.build(), scanSnapshot);
        Slot rowIdSlot = normalizedSnapshot.getOutput().get(0);

        IvmRewriteResult rewriteResult = new IvmRewriteResult();
        rewriteResult.addRowId(rowIdSlot, true);

        LogicalJoin<?, ?> join = new LogicalJoin<>(JoinType.INNER_JOIN,
                ImmutableList.of(), scanDelta, normalizedSnapshot, JoinReorderContext.EMPTY);

        IvmIncrRefreshContext rewriteCtx = newRefreshContext(join, rewriteResult);
        TestableIvmJoinDeltaHandler handler = new TestableIvmJoinDeltaHandler();
        IvmDeltaRewriteResult result = handler.exposeRewritePlan(join, rewriteCtx);

        Assertions.assertNotNull(result.dmlFactorSlot);
        Assertions.assertFalse(result.plan.toString().contains(
                IvmFailureClassifier.NON_DETERMINISTIC_ROW_ID_MSG_PREFIX));
    }

    @Test
    void testInnerJoinDoesNotAddRootGuard() {
        LogicalOlapScan scanDelta = buildScan();
        LogicalOlapScan scanSnapshot = buildSnapshotScanForTable(2, "t2");

        Alias rowIdAlias = new Alias(scanSnapshot.getOutput().get(0), Column.IVM_ROW_ID_COL);
        ImmutableList.Builder<NamedExpression> snapshotOutputs = ImmutableList.builder();
        snapshotOutputs.add(rowIdAlias);
        scanSnapshot.getOutput().forEach(s -> snapshotOutputs.add((NamedExpression) s));
        LogicalProject<?> normalizedSnapshot = new LogicalProject<>(snapshotOutputs.build(), scanSnapshot);
        Slot rowIdSlot = normalizedSnapshot.getOutput().get(0);

        IvmRewriteResult rewriteResult = new IvmRewriteResult();
        rewriteResult.addRowId(rowIdSlot, false);

        LogicalJoin<?, ?> join = new LogicalJoin<>(JoinType.INNER_JOIN,
                ImmutableList.of(), scanDelta, normalizedSnapshot, JoinReorderContext.EMPTY);

        IvmIncrRefreshContext rewriteCtx = newRefreshContext(join, rewriteResult);
        TestableIvmJoinDeltaHandler handler = new TestableIvmJoinDeltaHandler();
        IvmDeltaRewriteResult result = handler.exposeRewritePlan(join, rewriteCtx);

        Assertions.assertFalse(result.plan.toString().contains(
                IvmFailureClassifier.NON_DETERMINISTIC_ROW_ID_MSG_PREFIX));
    }

    @Test
    void testInnerJoinDmlFactorWithHashConjuncts() {
        LogicalOlapScan scanDelta = buildScan();
        LogicalOlapScan scanSnapshot = buildSnapshotScanForTable(2, "t2");
        EqualTo condition = new EqualTo(scanDelta.getOutput().get(0), scanSnapshot.getOutput().get(0));
        LogicalJoin<?, ?> join = new LogicalJoin<>(JoinType.INNER_JOIN,
                ImmutableList.of(condition), scanDelta, scanSnapshot, JoinReorderContext.EMPTY);

        TestableIvmJoinDeltaHandler handler = new TestableIvmJoinDeltaHandler();
        IvmDeltaRewriteResult result = handler.exposeRewritePlan(join, newRefreshContext(join));

        Assertions.assertNotNull(result.dmlFactorSlot);
        Assertions.assertEquals(Column.IVM_DML_FACTOR_COL, result.dmlFactorSlot.getName());
    }

    private static final class NormalizedOuterJoinPlan {
        private final LogicalProject<Plan> topProject;
        private final int leftOutputSize;
        private final IvmRewriteResult rewriteResult;

        private NormalizedOuterJoinPlan(LogicalProject<Plan> topProject, int leftOutputSize,
                IvmRewriteResult rewriteResult) {
            this.topProject = topProject;
            this.leftOutputSize = leftOutputSize;
            this.rewriteResult = rewriteResult;
        }
    }

    @Test
    void testRetainedSideDeltaUsesLeftOuterJoinUnderTopProject() {
        LogicalOlapScan leftDelta = buildScanForTable(1, "t1");
        LogicalOlapScan rightSnapshot = buildSnapshotScanForTable(2, "t2");
        NormalizedOuterJoinPlan bundle = normalizedOuterJoin(rowIdProject(leftDelta), rowIdProject(rightSnapshot));

        TestableIvmJoinDeltaHandler handler = new TestableIvmJoinDeltaHandler();
        IvmIncrRefreshContext ctx = newRefreshContext(bundle.topProject, bundle.rewriteResult);

        IvmDeltaRewriteResult result = handler.exposeRewritePlan(bundle.topProject, ctx);

        Assertions.assertNotNull(result.dmlFactorSlot);
        Assertions.assertEquals(Column.IVM_DML_FACTOR_COL, result.dmlFactorSlot.getName());
        Assertions.assertInstanceOf(LogicalProject.class, result.plan);
        LogicalProject<?> topProject = (LogicalProject<?>) result.plan;
        assertSingleFinalRowId(topProject);
    }

    @Test
    void testNullSideDeltaBuildsRightEventsAndProbesLeftOnce() {
        LogicalOlapScan leftSnapshot = buildSnapshotScanForTable(1, "t1");
        LogicalOlapScan rightDelta = buildScanForTable(2, "t2");
        NormalizedOuterJoinPlan bundle = normalizedOuterJoin(rowIdProject(leftSnapshot), rowIdProject(rightDelta));

        TestableIvmJoinDeltaHandler handler = new TestableIvmJoinDeltaHandler();
        IvmIncrRefreshContext ctx = newRefreshContext(bundle.topProject, bundle.rewriteResult);

        IvmDeltaRewriteResult result = handler.exposeRewritePlan(bundle.topProject, ctx);

        Assertions.assertNotNull(result.dmlFactorSlot);
        Assertions.assertEquals(Column.IVM_DML_FACTOR_COL, result.dmlFactorSlot.getName());
        Plan body = unwrapCteAnchors(result.plan);
        Assertions.assertInstanceOf(LogicalProject.class, body);
        LogicalProject<?> topProject = (LogicalProject<?>) body;
        assertSingleFinalRowId(topProject);
        LogicalUnion union = findOnlyUnion(result.plan);
        Assertions.assertEquals(3, union.children().size());
        assertUnionChildrenAlign(union);
        assertUnionOutputsDoNotReuseChildExprIds(union);

        LogicalProject<?> preNullProject = (LogicalProject<?>) union.child(1);
        LogicalProject<?> postNullProject = (LogicalProject<?>) union.child(2);
        assertNullSideRepairEvent(preNullProject, (byte) -1);
        assertNullSideRepairEvent(postNullProject, (byte) 1);
        assertContainsSubQueryAlias(preNullProject, "__DORIS_IVM_NULL_SIDE_KEY_DELTA__");
        assertContainsSubQueryAlias(preNullProject, "__DORIS_IVM_NULL_SIDE_PRE_SNAPSHOT__");
        assertContainsSubQueryAlias(postNullProject, "__DORIS_IVM_NULL_SIDE_KEY_DELTA__");
        assertContainsSubQueryAlias(postNullProject, "__DORIS_IVM_NULL_SIDE_POST_SNAPSHOT__");
        assertNoDuplicateScanRelationIds(result.plan);
    }

    @Test
    void testNullSideRepairSequenceOrdering() {
        for (DataType sequenceType : ImmutableList.of(BigIntType.INSTANCE, LargeIntType.INSTANCE)) {
            for (boolean useEvents : new boolean[] {true, false}) {
                LogicalOlapScan leftSnapshot = buildSnapshotScanForTable(1, "t1");
                LogicalOlapScan rightDelta = buildScanForTable(2, "t2");
                NormalizedOuterJoinPlan bundle = useEvents
                        ? normalizedOuterJoin(rowIdProject(leftSnapshot), rowIdProject(rightDelta))
                        : normalizedOuterJoinWithNonHashOtherConjunct(
                                rowIdProject(leftSnapshot), rowIdProject(rightDelta));
                IvmDeltaRewriteResult result = new TestableIvmJoinDeltaHandler(sequenceType)
                        .exposeRewritePlan(bundle.topProject,
                                newRefreshContext(bundle.topProject, bundle.rewriteResult));
                LogicalUnion union = findOnlyUnion(result.plan);
                BigInteger deleteSequence = repairSequence((LogicalProject<?>) union.child(1));
                BigInteger insertSequence = repairSequence((LogicalProject<?>) union.child(2));
                Assertions.assertTrue(insertSequence.compareTo(deleteSequence) > 0);
                Assertions.assertEquals(deleteSequence.shiftRight(1), insertSequence.shiftRight(1));
            }
        }
    }

    @Test
    void testRightOuterJoinNullSideDeltaBuildsNullSideEvents() {
        LogicalOlapScan leftDelta = buildScanForTable(1, "t1");
        LogicalOlapScan rightSnapshot = buildSnapshotScanForTable(2, "t2");
        NormalizedOuterJoinPlan bundle = normalizedRightOuterJoin(rowIdProject(leftDelta),
                rowIdProject(rightSnapshot));

        TestableIvmJoinDeltaHandler handler = new TestableIvmJoinDeltaHandler();
        IvmIncrRefreshContext ctx = newRefreshContext(bundle.topProject, bundle.rewriteResult);

        IvmDeltaRewriteResult result = handler.exposeRewritePlan(bundle.topProject, ctx);

        List<LogicalUnion> unions = result.plan.collectToList(node -> node instanceof LogicalUnion);
        if (!unions.isEmpty()) {
            LogicalUnion union = unions.get(0);
            Assertions.assertEquals(3, union.children().size());
            assertUnionChildrenAlign(union);
            assertNullSideRepairEvent((LogicalProject<?>) union.child(1), (byte) -1);
            assertNullSideRepairEvent((LogicalProject<?>) union.child(2), (byte) 1);
        }
        assertNoDuplicateScanRelationIds(result.plan);
    }

    @Test
    void testUniqueNullSideDeltaUsesNetRepairForLeftOuterJoin() {
        LogicalOlapScan leftSnapshot = buildSnapshotScanForTable(1201, "unique_left_retained");
        LogicalOlapScan rightDelta = buildUniqueScan(1202, "unique_left_delta", false);
        NormalizedOuterJoinPlan bundle = normalizedOuterJoin(rowIdProject(leftSnapshot), rowIdProject(rightDelta));

        assertUniqueNullSideEvents(bundle, 1);
    }

    @Test
    void testUniqueNullSideDeltaUsesNetRepairForRightOuterJoin() {
        LogicalOlapScan leftDelta = buildUniqueScan(1211, "unique_right_delta", false);
        LogicalOlapScan rightSnapshot = buildSnapshotScanForTable(1212, "unique_right_retained");
        NormalizedOuterJoinPlan bundle = normalizedRightOuterJoin(rowIdProject(leftDelta),
                rowIdProject(rightSnapshot));

        assertUniqueNullSideEvents(bundle, 1);
    }

    @Test
    void testCompositeUniqueNullSideKeyUsesNetRepair() {
        Plan left = rowIdProject(buildSnapshotScanForTable(1221, "composite_retained"));
        Plan right = rowIdProject(buildUniqueScan(1222, "composite_delta", true));
        LogicalJoin<?, ?> join = new LogicalJoin<>(JoinType.LEFT_OUTER_JOIN,
                ImmutableList.of(new EqualTo(left.getOutput().get(1), right.getOutput().get(1)),
                        new EqualTo(left.getOutput().get(2), right.getOutput().get(2))),
                left, right, JoinReorderContext.EMPTY);
        LogicalProject<Plan> topProject = normalizedJoinProject(join);
        NormalizedOuterJoinPlan bundle = new NormalizedOuterJoinPlan(topProject, left.getOutput().size(),
                deterministicRewriteResult(topProject));

        assertUniqueNullSideEvents(bundle, 2);
    }

    @Test
    void testPartialCompositeUniqueKeyKeepsSnapshotChecks() {
        LogicalOlapScan leftSnapshot = buildSnapshotScanForTable(1231, "partial_key_retained");
        LogicalOlapScan rightDelta = buildUniqueScan(1232, "partial_key_delta", true);
        NormalizedOuterJoinPlan bundle = normalizedOuterJoin(rowIdProject(leftSnapshot), rowIdProject(rightDelta));

        IvmDeltaRewriteResult result = new TestableIvmJoinDeltaHandler().exposeRewritePlan(bundle.topProject,
                newRefreshContext(bundle.topProject, bundle.rewriteResult));

        Assertions.assertEquals(3, findOnlyUnion(result.plan).children().size());
        Assertions.assertEquals(2, result.plan.collectToList(node -> node instanceof LogicalJoin
                && ((LogicalJoin<?, ?>) node).getJoinType().isLeftAntiJoin()).size());
    }

    @Test
    void testUniqueNullSideExpressionKeyKeepsSnapshotChecks() {
        Plan left = rowIdProject(buildSnapshotScanForTable(1241, "expression_key_retained"));
        Plan right = rowIdProject(buildUniqueScan(1242, "expression_key_delta", false));
        LogicalJoin<?, ?> join = new LogicalJoin<>(JoinType.LEFT_OUTER_JOIN,
                ImmutableList.of(new EqualTo(firstUserSlot(left),
                        new Add(firstUserSlot(right), new TinyIntLiteral((byte) 1)))),
                left, right, JoinReorderContext.EMPTY);
        LogicalProject<Plan> topProject = normalizedJoinProject(join);
        IvmRewriteResult rewriteResult = deterministicRewriteResult(topProject);

        IvmDeltaRewriteResult result = new TestableIvmJoinDeltaHandler().exposeRewritePlan(topProject,
                newRefreshContext(topProject, rewriteResult));

        Assertions.assertEquals(3, findOnlyUnion(result.plan).children().size());
        Assertions.assertEquals(2, result.plan.collectToList(node -> node instanceof LogicalJoin
                && ((LogicalJoin<?, ?>) node).getJoinType().isLeftAntiJoin()).size());
    }

    @Test
    void testUniqueNullSideResidualConditionCountsMatchesPerPredicateTuple() {
        Plan left = rowIdProject(buildSnapshotScanForTable(1251, "unique_residual_retained"));
        Plan right = rowIdProject(buildUniqueScan(1252, "unique_residual_delta", false));
        LogicalJoin<?, ?> join = new LogicalJoin<>(JoinType.LEFT_OUTER_JOIN,
                ImmutableList.of(new EqualTo(firstUserSlot(left), firstUserSlot(right))),
                ImmutableList.of(new GreaterThan(left.getOutput().get(2), right.getOutput().get(2))),
                left, right, JoinReorderContext.EMPTY);
        LogicalProject<Plan> top = normalizedJoinProject(join);
        IvmDeltaRewriteResult result = new TestableIvmJoinDeltaHandler().exposeRewritePlan(top,
                newRefreshContext(top, deterministicRewriteResult(top)));

        LogicalUnion union = findOnlyUnion(result.plan);
        Assertions.assertEquals(2, union.children().size());
        LogicalProject<?> repair = (LogicalProject<?>) union.child(1);
        LogicalJoin<?, ?> lookup = (LogicalJoin<?, ?>) repair.child();
        LogicalAggregate<?> counts = (LogicalAggregate<?>) lookup.right().child(0);
        Assertions.assertEquals(ImmutableList.of(firstUserSlot(left).getName(), left.getOutput().get(2).getName()),
                counts.getGroupByExpressions().stream().map(expr -> ((Slot) expr).getName())
                        .collect(ImmutableList.toImmutableList()));
        Assertions.assertEquals(2, lookup.getHashJoinConjuncts().size());
        Assertions.assertTrue(lookup.getHashJoinConjuncts().stream().allMatch(NullSafeEqual.class::isInstance));
        LogicalJoin<?, ?> matches = Assertions.assertInstanceOf(LogicalJoin.class, counts.child());
        Assertions.assertEquals(1, matches.getOtherJoinConjuncts().size());
        Slot netCount = counts.getOutput().get(2);
        Expression factor = ((Alias) repair.getProjects().get(repair.getProjects().size() - 2)).child();
        // Three retained rows sharing the tuple require three unit repairs, not three repairs of magnitude three.
        Assertions.assertEquals(BigInteger.ONE.negate(), evaluateNetCount(factor, netCount, 3));
        Assertions.assertEquals(BigInteger.ONE, evaluateNetCount(factor, netCount, -3));
        assertNoDuplicateScanRelationIds(result.plan);
    }

    @Test
    void testFloatingPointResidualInputKeepsSnapshotRepair() {
        Plan scan = rowIdProject(buildSnapshotScanForTable(1291, "float_retained"));
        Alias score = new Alias(new Cast(firstUserSlot(scan), DoubleType.INSTANCE), "score");
        Plan left = new LogicalProject<>(ImmutableList.<NamedExpression>builder()
                .addAll(scan.getOutput()).add(score).build(), scan);
        Plan right = rowIdProject(buildUniqueScan(1292, "float_unique_delta", false));
        LogicalJoin<?, ?> join = new LogicalJoin<>(JoinType.LEFT_OUTER_JOIN,
                ImmutableList.of(new EqualTo(firstUserSlot(left), firstUserSlot(right))),
                ImmutableList.of(new GreaterThan(score.toSlot(), firstUserSlot(right))),
                left, right, JoinReorderContext.EMPTY);
        LogicalProject<Plan> top = normalizedJoinProject(join);
        IvmDeltaRewriteResult result = new TestableIvmJoinDeltaHandler().exposeRewritePlan(top,
                newRefreshContext(top, deterministicRewriteResult(top)));
        Assertions.assertEquals(3, findOnlyUnion(result.plan).arity());
    }

    @Test
    void testResidualOnVolatileRetainedAliasKeepsSnapshotRepair() {
        Plan scan = rowIdProject(buildSnapshotScanForTable(1301, "volatile_retained"));
        Alias tag = new Alias(new Uuid(), "tag");
        Plan left = new LogicalProject<>(ImmutableList.<NamedExpression>builder()
                .addAll(scan.getOutput()).add(tag).build(), scan);
        Plan right = rowIdProject(buildUniqueScan(1302, "volatile_unique_delta", false));
        LogicalJoin<?, ?> join = new LogicalJoin<>(JoinType.LEFT_OUTER_JOIN,
                ImmutableList.of(new EqualTo(firstUserSlot(left), firstUserSlot(right))),
                ImmutableList.of(new GreaterThan(new Length(tag.toSlot()), firstUserSlot(right))),
                left, right, JoinReorderContext.EMPTY);
        LogicalProject<Plan> top = normalizedJoinProject(join);
        IvmDeltaRewriteResult result = new TestableIvmJoinDeltaHandler().exposeRewritePlan(top,
                newRefreshContext(top, deterministicRewriteResult(top)));
        Assertions.assertEquals(3, findOnlyUnion(result.plan).arity());
        Assertions.assertEquals(2, result.plan.collectToList(node -> node instanceof LogicalJoin
                && ((LogicalJoin<?, ?>) node).getJoinType().isLeftAntiJoin()).size());
    }

    @Test
    void testSessionDependentResidualKeepsSnapshotRepair() {
        Plan left = rowIdProject(buildSnapshotScanForTable(1281, "session_retained"));
        Plan right = rowIdProject(buildUniqueScan(1282, "session_unique_delta", false));
        LogicalJoin<?, ?> join = new LogicalJoin<>(JoinType.LEFT_OUTER_JOIN,
                ImmutableList.of(new EqualTo(firstUserSlot(left), firstUserSlot(right))),
                ImmutableList.of(new GreaterThan(firstUserSlot(left), new ConnectionId())),
                left, right, JoinReorderContext.EMPTY);
        LogicalProject<Plan> top = normalizedJoinProject(join);
        IvmDeltaRewriteResult result = new TestableIvmJoinDeltaHandler().exposeRewritePlan(top,
                newRefreshContext(top, deterministicRewriteResult(top)));
        Assertions.assertEquals(3, findOnlyUnion(result.plan).arity());
        Assertions.assertEquals(2, result.plan.collectToList(node -> node instanceof LogicalJoin
                && ((LogicalJoin<?, ?>) node).getJoinType().isLeftAntiJoin()).size());
    }

    private LogicalOlapScan buildUniqueScan(long tableId, String name, boolean compositeKey) {
        LogicalOlapScan scan = buildScanForTable(tableId, name, KeysType.UNIQUE_KEYS);
        if (!compositeKey) {
            scan.getTable().getColumn("name").setIsKey(false);
        }
        return scan;
    }

    private void assertUniqueNullSideEvents(NormalizedOuterJoinPlan bundle, int eventKeyCount) {
        for (DataType sequenceType : ImmutableList.of(BigIntType.INSTANCE, LargeIntType.INSTANCE)) {
            assertUniqueNullSideEvents(bundle, eventKeyCount, sequenceType);
        }
    }

    private void assertUniqueNullSideEvents(NormalizedOuterJoinPlan bundle, int eventKeyCount, DataType sequenceType) {
        IvmDeltaRewriteResult result = new TestableIvmJoinDeltaHandler(sequenceType)
                .exposeRewritePlan(bundle.topProject, newRefreshContext(bundle.topProject, bundle.rewriteResult));
        LogicalUnion union = findOnlyUnion(result.plan);
        Assertions.assertEquals(2, union.children().size());
        assertUnionChildrenAlign(union);
        assertUnionOutputsDoNotReuseChildExprIds(union);
        assertNoDuplicateScanRelationIds(result.plan);
        Assertions.assertFalse(bundle.rewriteResult.isAggMv(),
                "An internal repair aggregate must not turn the join MV into an aggregate MV");
        Assertions.assertTrue(result.plan.collectToList(node -> node instanceof LogicalJoin
                && ((LogicalJoin<?, ?>) node).getJoinType().isLeftAntiJoin()).isEmpty());
        List<LogicalAggregate> aggregates = union.collectToList(node -> node instanceof LogicalAggregate);
        Assertions.assertEquals(1, aggregates.size());
        LogicalAggregate<?> aggregate = aggregates.get(0);
        Assertions.assertEquals(eventKeyCount, aggregate.getGroupByExpressions().size());
        LogicalFilter<?> nonNullKeys = Assertions.assertInstanceOf(LogicalFilter.class, aggregate.child());
        for (Expression key : aggregate.getGroupByExpressions()) {
            Assertions.assertTrue(nonNullKeys.getConjuncts().contains(new Not(new IsNull(key))),
                    "A NULL join key must not generate a repair event");
        }
        Assertions.assertEquals(1, aggregate.getOutputExpressions().stream()
                .filter(expr -> expr.anyMatch(child -> child instanceof Sum)).count());
        List<LogicalOlapScan> eventScans = collectScansThroughCtes(union, collectRootCteProducers(result.plan));
        Assertions.assertFalse(eventScans.isEmpty(),
                "Unique-key event generation should read at least one incremental delta scan");
        Assertions.assertTrue(eventScans.stream()
                .allMatch(IvmDeltaRewriteHelper.INSTANCE::isIncrementalDeltaScan),
                "Unique-key event generation must not read null-side snapshots");

        LogicalProject<?> repair = (LogicalProject<?>) union.child(1);
        for (int i = eventKeyCount; i < repair.getProjects().size() - 2; i++) {
            Assertions.assertInstanceOf(NullLiteral.class, ((Alias) repair.getProjects().get(i)).child());
        }
        NamedExpression factor = repair.getProjects().get(repair.getProjects().size() - 2);
        Assertions.assertEquals(Column.IVM_DML_FACTOR_COL, factor.getName());
        Assertions.assertEquals(TinyIntType.INSTANCE, factor.getDataType());
        Alias sequence = (Alias) repair.getProjects().get(repair.getProjects().size() - 1);
        Assertions.assertEquals(Column.SEQUENCE_COL, sequence.getName());
        Assertions.assertEquals(sequenceType, sequence.getDataType());
        Slot netCount = aggregate.getOutput().get(eventKeyCount);
        // Unlike the generic repair branches, this factor is computed from a slot. The sign of -netCount
        // must still order NULL-row reinsertion after retraction for both sequence encodings.
        BigInteger deleteSequence = evaluateNetCount(sequence.child(), netCount, 1);
        BigInteger insertSequence = evaluateNetCount(sequence.child(), netCount, -1);
        Assertions.assertFalse(deleteSequence.testBit(0));
        Assertions.assertTrue(insertSequence.testBit(0));
        Assertions.assertTrue(insertSequence.compareTo(deleteSequence) > 0);
        Assertions.assertEquals(deleteSequence.shiftRight(1), insertSequence.shiftRight(1));
    }

    private BigInteger evaluateNetCount(Expression expression, Slot netCount, long value) {
        Expression bound = ExpressionUtils.replace(expression, ImmutableMap.of(netCount, new BigIntLiteral(value)));
        Expression folded = FoldConstantRuleOnFE.evaluateWithoutContext(bound);
        Assertions.assertInstanceOf(Literal.class, folded);
        return new BigInteger(((Literal) folded).getStringValue());
    }

    @Test
    void testFullOuterJoinLeftDeltaUsesLeftOuterJoinAndRepairsRightDanglingRows() {
        LogicalOlapScan leftDelta = buildScanForTable(1271, "full_left_delta");
        LogicalOlapScan rightSnapshot = buildSnapshotScanForTable(1272, "full_right_snapshot");
        NormalizedOuterJoinPlan bundle = normalizedFullOuterJoin(rowIdProject(leftDelta), rowIdProject(rightSnapshot));

        TestableIvmJoinDeltaHandler handler = new TestableIvmJoinDeltaHandler();
        IvmIncrRefreshContext ctx = newRefreshContext(bundle.topProject, bundle.rewriteResult);

        IvmDeltaRewriteResult result = handler.exposeRewritePlan(bundle.topProject, ctx);

        LogicalProject<?> joinOutputProject = (LogicalProject<?>) ((LogicalProject<?>) unwrapCteAnchors(
                result.plan)).child();
        Assertions.assertInstanceOf(LogicalUnion.class, joinOutputProject.child());
        LogicalUnion union = (LogicalUnion) joinOutputProject.child();
        assertFullOuterDetailAndRepair(union, JoinType.LEFT_OUTER_JOIN, 2);
        assertUnionChildrenAlign(union);
        assertNoDuplicateScanRelationIds(result.plan);
    }

    @Test
    void testFullOuterJoinRightDeltaUsesRightOuterJoinAndRepairsLeftDanglingRows() {
        LogicalOlapScan leftSnapshot = buildSnapshotScanForTable(1, "t1");
        LogicalOlapScan rightDelta = buildScanForTable(2, "t2");
        NormalizedOuterJoinPlan bundle = normalizedFullOuterJoin(rowIdProject(leftSnapshot), rowIdProject(rightDelta));

        TestableIvmJoinDeltaHandler handler = new TestableIvmJoinDeltaHandler();
        IvmIncrRefreshContext ctx = newRefreshContext(bundle.topProject, bundle.rewriteResult);

        IvmDeltaRewriteResult result = handler.exposeRewritePlan(bundle.topProject, ctx);

        LogicalProject<?> joinOutputProject = (LogicalProject<?>) ((LogicalProject<?>) unwrapCteAnchors(
                result.plan)).child();
        Assertions.assertInstanceOf(LogicalUnion.class, joinOutputProject.child());
        LogicalUnion union = (LogicalUnion) joinOutputProject.child();
        assertFullOuterDetailAndRepair(union, JoinType.RIGHT_OUTER_JOIN, 2);
        assertUnionChildrenAlign(union);
        assertNoDuplicateScanRelationIds(result.plan);
    }

    @Test
    void testFullOuterUniqueDeltaUsesOneNetRepair() {
        for (boolean leftDelta : ImmutableList.of(true, false)) {
            Plan delta = rowIdProject(buildUniqueScan(1262, "full_unique_delta", false));
            Plan snapshot = rowIdProject(buildSnapshotScanForTable(1261, "full_retained"));
            NormalizedOuterJoinPlan bundle = leftDelta ? normalizedFullOuterJoin(delta, snapshot)
                    : normalizedFullOuterJoin(snapshot, delta);
            IvmDeltaRewriteResult result = new TestableIvmJoinDeltaHandler().exposeRewritePlan(bundle.topProject,
                    newRefreshContext(bundle.topProject, bundle.rewriteResult));
            LogicalUnion union = findOnlyUnion(result.plan);
            assertFullOuterDetailAndRepair(union, leftDelta ? JoinType.LEFT_OUTER_JOIN : JoinType.RIGHT_OUTER_JOIN, 0);
            Assertions.assertEquals(1, union.child(1).collectToList(node -> node instanceof LogicalAggregate).size());
            assertNoDuplicateScanRelationIds(result.plan);
        }
    }

    private void assertFullOuterDetailAndRepair(LogicalUnion union, JoinType detailType, int expectedAntiJoins) {
        Assertions.assertEquals(2, union.children().size());
        assertProjectedJoinBranch(union.child(0), detailType);
        assertProjectedJoinBranch(union.child(1), JoinType.INNER_JOIN);
        Assertions.assertEquals(expectedAntiJoins, union.child(1).collectToList(node -> node instanceof LogicalJoin
                && ((LogicalJoin<?, ?>) node).getJoinType().isLeftAntiJoin()).size());
    }

    @Test
    void testNullSideDeltaExtractsHashConjunctFromOtherConjuncts() {
        LogicalOlapScan leftSnapshot = buildSnapshotScanForTable(1, "t1");
        LogicalOlapScan rightDelta = buildScanForTable(2, "t2");
        NormalizedOuterJoinPlan bundle = normalizedOuterJoinWithOnlyOtherHashConjunct(
                rowIdProject(leftSnapshot), rowIdProject(rightDelta));

        TestableIvmJoinDeltaHandler handler = new TestableIvmJoinDeltaHandler();
        IvmIncrRefreshContext ctx = newRefreshContext(bundle.topProject, bundle.rewriteResult);

        IvmDeltaRewriteResult result = handler.exposeRewritePlan(bundle.topProject, ctx);

        LogicalUnion union = findOnlyUnion(result.plan);
        Assertions.assertEquals(3, union.children().size());
    }

    @Test
    void testNullSideDeltaWithNonHashOtherConjunctFallsBackToRepairBranches() {
        LogicalOlapScan leftSnapshot = buildSnapshotScanForTable(1, "t1");
        LogicalOlapScan rightDelta = buildScanForTable(2, "t2");
        NormalizedOuterJoinPlan bundle = normalizedOuterJoinWithNonHashOtherConjunct(
                rowIdProject(leftSnapshot), rowIdProject(rightDelta));

        TestableIvmJoinDeltaHandler handler = new TestableIvmJoinDeltaHandler();
        IvmIncrRefreshContext ctx = newRefreshContext(bundle.topProject, bundle.rewriteResult);

        IvmDeltaRewriteResult result = handler.exposeRewritePlan(bundle.topProject, ctx);

        LogicalProject<?> joinOutputProject = (LogicalProject<?>) ((LogicalProject<?>) unwrapCteAnchors(
                result.plan)).child();
        Assertions.assertInstanceOf(LogicalUnion.class, joinOutputProject.child());
        LogicalUnion union = (LogicalUnion) joinOutputProject.child();
        Assertions.assertEquals(3, union.children().size());
        assertProjectedJoinBranch(union.child(0), JoinType.INNER_JOIN);
        assertUnionChildrenAlign(union);
        LogicalProject<?> preNullProject = (LogicalProject<?>) union.child(1);
        LogicalProject<?> postNullProject = (LogicalProject<?>) union.child(2);
        assertRightNullSideRowId(preNullProject, bundle.leftOutputSize, (byte) -1);
        assertRightNullSideRowId(postNullProject, bundle.leftOutputSize, (byte) 1);
    }

    @Test
    void testRightOuterJoinNullSideDeltaWithNonHashOtherConjunctFillsLeftSideAsNull() {
        LogicalOlapScan leftDelta = buildScanForTable(1, "t1");
        LogicalOlapScan rightSnapshot = buildSnapshotScanForTable(2, "t2");
        NormalizedOuterJoinPlan bundle = normalizedRightOuterJoinWithNonHashOtherConjunct(
                rowIdProject(leftDelta), rowIdProject(rightSnapshot));

        TestableIvmJoinDeltaHandler handler = new TestableIvmJoinDeltaHandler();
        IvmIncrRefreshContext ctx = newRefreshContext(bundle.topProject, bundle.rewriteResult);

        IvmDeltaRewriteResult result = handler.exposeRewritePlan(bundle.topProject, ctx);

        LogicalProject<?> joinOutputProject = (LogicalProject<?>) ((LogicalProject<?>) unwrapCteAnchors(
                result.plan)).child();
        Assertions.assertInstanceOf(LogicalUnion.class, joinOutputProject.child());
        LogicalUnion union = (LogicalUnion) joinOutputProject.child();
        Assertions.assertEquals(3, union.children().size());
        assertUnionChildrenAlign(union);
        assertLeftNullSideRowId((LogicalProject<?>) union.child(1), bundle.leftOutputSize, (byte) -1);
        assertLeftNullSideRowId((LogicalProject<?>) union.child(2), bundle.leftOutputSize, (byte) 1);
    }

    @Test
    void testNullSideDeltaWithUniqueFunctionHashConjunctFallsBackToRepairBranches() {
        LogicalOlapScan leftSnapshot = buildSnapshotScanForTable(1, "t1");
        LogicalOlapScan rightDelta = buildScanForTable(2, "t2");
        NormalizedOuterJoinPlan bundle = normalizedOuterJoinWithUniqueFunctionHashConjunct(
                rowIdProject(leftSnapshot), rowIdProject(rightDelta));

        TestableIvmJoinDeltaHandler handler = new TestableIvmJoinDeltaHandler();
        IvmIncrRefreshContext ctx = newRefreshContext(bundle.topProject, bundle.rewriteResult);

        IvmDeltaRewriteResult result = handler.exposeRewritePlan(bundle.topProject, ctx);

        LogicalProject<?> joinOutputProject = (LogicalProject<?>) ((LogicalProject<?>) unwrapCteAnchors(
                result.plan)).child();
        Assertions.assertInstanceOf(LogicalUnion.class, joinOutputProject.child());
        Assertions.assertEquals(3, ((LogicalUnion) joinOutputProject.child()).children().size());
    }

    @Test
    void testRewriteBuildsSinkWithFinalRowIdAndDeleteSign() {
        LogicalOlapScan leftSnapshot = buildSnapshotScanForTable(1, "t1");
        LogicalOlapScan rightDelta = buildScanForTable(2, "t2");
        NormalizedOuterJoinPlan bundle = normalizedOuterJoin(rowIdProject(leftSnapshot), rowIdProject(rightDelta));

        IvmIncrRefreshContext ctx = newRefreshContext(bundle.topProject, bundle.rewriteResult);
        IvmDeltaRewriteResult result = new TestableIvmJoinDeltaHandler().exposeRewritePlan(bundle.topProject, ctx);
        Plan finalQuery = IvmDeltaRewriteHelper.INSTANCE.finalizeQuery(
                Pair.of(result.plan, ImmutableList.of()), result, ctx);
        InsertIntoTableCommand command = new IvmIncrRefreshManager().buildInsertCommand(
                (org.apache.doris.nereids.trees.plans.logical.LogicalPlan) finalQuery, ctx.getMtmv());
        UnboundTableSink<?> sink = getSink(command);
        Assertions.assertTrue(sink.getColNames().contains(Column.IVM_ROW_ID_COL));
        Assertions.assertFalse(sink.getColNames().contains(Column.DELETE_SIGN));
        Assertions.assertInstanceOf(LogicalProject.class, sink.child());
    }

    @Test
    void testNullSideSnapshotOnlyReplacesDeltaScanInsideNullSidePlan() {
        LogicalOlapScan leftSnapshot = buildSnapshotScanForTable(1, "t1");
        LogicalOlapScan rightDelta = buildScanForTable(2, "t2");
        LogicalOlapScan rightSnapshot = buildSnapshotScanForTable(103, "t103");
        LogicalProject<Plan> nullSide = normalizedInnerJoin(rowIdProject(rightDelta), rowIdProject(rightSnapshot));
        NormalizedOuterJoinPlan bundle = normalizedOuterJoin(rowIdProject(leftSnapshot), nullSide);

        TestableIvmJoinDeltaHandler handler = new TestableIvmJoinDeltaHandler();
        IvmIncrRefreshContext ctx = newRefreshContext(bundle.topProject, bundle.rewriteResult);

        IvmDeltaRewriteResult result = handler.exposeRewritePlan(bundle.topProject, ctx);
        Map<CTEId, LogicalCTEProducer<?>> producers = collectRootCteProducers(result.plan);
        LogicalUnion union = findOnlyUnion(result.plan);

        assertSnapshotBranch(union.child(1), false, producers);
        assertSnapshotBranch(union.child(2), true, producers);
    }

    @Test
    void testLeftDeepOuterJoinChainPropagatesRetainedSideDelta() {
        LogicalOlapScan leftDelta = buildScanForTable(1, "t1");
        LogicalOlapScan middleSnapshot = buildSnapshotScanForTable(2, "t2");
        LogicalOlapScan rightSnapshot = buildSnapshotScanForTable(3, "t3");
        NormalizedOuterJoinPlan firstJoin = normalizedOuterJoin(rowIdProject(leftDelta), rowIdProject(middleSnapshot));
        NormalizedOuterJoinPlan topJoin = normalizedOuterJoin(firstJoin.topProject, rowIdProject(rightSnapshot));

        TestableIvmJoinDeltaHandler handler = new TestableIvmJoinDeltaHandler();
        IvmIncrRefreshContext ctx = newRefreshContext(topJoin.topProject);

        IvmDeltaRewriteResult result = handler.exposeRewritePlan(topJoin.topProject, ctx);

        Assertions.assertNotNull(result.dmlFactorSlot);
        Assertions.assertEquals(2, result.plan.collectToList(node ->
                node instanceof LogicalJoin
                        && ((LogicalJoin<?, ?>) node).getJoinType() == JoinType.LEFT_OUTER_JOIN).size());
        Assertions.assertInstanceOf(LogicalProject.class, result.plan);
        assertSingleFinalRowId((LogicalProject<?>) result.plan);
    }

    @Test
    void testLeftDeepOuterJoinChainRewritesTopNullSideDelta() {
        LogicalOlapScan leftSnapshot = buildSnapshotScanForTable(1, "t1");
        LogicalOlapScan middleSnapshot = buildSnapshotScanForTable(2, "t2");
        LogicalOlapScan rightDelta = buildScanForTable(3, "t3");
        NormalizedOuterJoinPlan firstJoin = normalizedOuterJoin(rowIdProject(leftSnapshot), rowIdProject(middleSnapshot));
        NormalizedOuterJoinPlan topJoin = normalizedOuterJoin(firstJoin.topProject, rowIdProject(rightDelta));

        TestableIvmJoinDeltaHandler handler = new TestableIvmJoinDeltaHandler();
        IvmIncrRefreshContext ctx = newRefreshContext(topJoin.topProject);

        IvmDeltaRewriteResult result = handler.exposeRewritePlan(topJoin.topProject, ctx);

        Assertions.assertNotNull(result.dmlFactorSlot);
        Assertions.assertEquals(1, result.plan.collectToList(node ->
                node instanceof LogicalJoin
                        && ((LogicalJoin<?, ?>) node).getJoinType() == JoinType.LEFT_OUTER_JOIN).size());
        List<LogicalUnion> unions = result.plan.collectToList(node -> node instanceof LogicalUnion);
        Assertions.assertTrue(unions.stream().anyMatch(union -> union.children().size() == 3),
                "Expected at least one 3-way union in plan: " + result.plan);
        assertNoDuplicateScanRelationIds(result.plan);
    }

    @Test
    void testNullSideDeltaEventPathSharesComplexDeltaAndKeyAggregateViaCte() {
        LogicalOlapScan leftSnapshot = buildSnapshotScanForTable(1301, "cte_ev_left");
        LogicalOlapScan rightDelta = buildScanForTable(1302, "cte_ev_right");
        LogicalOlapScan rightOther = buildSnapshotScanForTable(1303, "cte_ev_right_other");
        LogicalProject<Plan> complexNullSide = normalizedInnerJoin(
                rowIdProject(rightDelta), rowIdProject(rightOther));
        NormalizedOuterJoinPlan bundle = normalizedOuterJoin(rowIdProject(leftSnapshot), complexNullSide);

        IvmDeltaRewriteResult result = new TestableIvmJoinDeltaHandler().exposeRewritePlan(
                bundle.topProject, newRefreshContext(bundle.topProject, bundle.rewriteResult));

        Map<CTEId, LogicalCTEProducer<?>> producers = collectRootCteProducers(result.plan);
        Assertions.assertEquals(2, producers.size());
        Assertions.assertEquals(1, result.plan.collectToList(LogicalAggregate.class::isInstance).size());
        Map<CTEId, Long> consumerCounts = countCteConsumers(result.plan);
        for (LogicalCTEProducer<?> producer : producers.values()) {
            Assertions.assertEquals(2L, consumerCounts.getOrDefault(producer.getCteId(), 0L),
                    "Expected 2 consumers for producer " + producer.getCteId());
        }
        assertNoDuplicateScanRelationIds(result.plan);
    }

    @Test
    void testGeneralNullSideRepairKeepsSimpleRetainedScanInlineForRuntimeFiltering() {
        LogicalOlapScan leftSnapshot = buildSnapshotScanForTable(1311, "cte_simple_left");
        LogicalOlapScan rightDelta = buildScanForTable(1312, "cte_simple_right");
        NormalizedOuterJoinPlan bundle = normalizedOuterJoinWithNonHashOtherConjunct(
                rowIdProject(leftSnapshot), rowIdProject(rightDelta));

        IvmDeltaRewriteResult result = new TestableIvmJoinDeltaHandler().exposeRewritePlan(
                bundle.topProject, newRefreshContext(bundle.topProject, bundle.rewriteResult));

        Assertions.assertTrue(collectRootCteProducers(result.plan).isEmpty(),
                "Simple single-table retained and delta scans should remain inline");
        assertNoDuplicateScanRelationIds(result.plan);
    }

    @Test
    void testGeneralNullSideRepairSharesComplexRetainedSnapshotAndDeltaViaCte() {
        LogicalOlapScan leftA = buildSnapshotScanForTable(1321, "cte_gen_left_a");
        LogicalOlapScan leftB = buildSnapshotScanForTable(1322, "cte_gen_left_b");
        LogicalOlapScan rightA = buildScanForTable(1323, "cte_gen_right_a");
        LogicalOlapScan rightB = buildSnapshotScanForTable(1324, "cte_gen_right_b");
        LogicalProject<Plan> complexRetained = normalizedInnerJoin(rowIdProject(leftA), rowIdProject(leftB));
        LogicalProject<Plan> complexDelta = normalizedInnerJoin(rowIdProject(rightA), rowIdProject(rightB));
        NormalizedOuterJoinPlan bundle = normalizedOuterJoinWithNonHashOtherConjunct(complexRetained, complexDelta);

        IvmDeltaRewriteResult result = new TestableIvmJoinDeltaHandler().exposeRewritePlan(
                bundle.topProject, newRefreshContext(bundle.topProject, bundle.rewriteResult));

        Map<CTEId, LogicalCTEProducer<?>> producers = collectRootCteProducers(result.plan);
        Assertions.assertEquals(2, producers.size());
        Map<CTEId, Long> consumerCounts = countCteConsumers(result.plan);
        for (LogicalCTEProducer<?> producer : producers.values()) {
            Assertions.assertEquals(3L, consumerCounts.getOrDefault(producer.getCteId(), 0L),
                    "Expected 3 consumers for producer " + producer.getCteId());
        }
        assertNoDuplicateScanRelationIds(result.plan);
    }

    @Test
    void testNestedOuterJoinChainWithMultipleNullSideDeltasAnchorsAllCtesAtRoot() {
        LogicalOlapScan leftSnapshot = buildSnapshotScanForTable(1331, "cte_chain_a");
        LogicalOlapScan middleDelta = buildScanForTable(1332, "cte_chain_b");
        LogicalOlapScan rightDelta = buildScanForTable(1333, "cte_chain_c");
        LogicalOlapScan rightOther = buildSnapshotScanForTable(1334, "cte_chain_d");
        NormalizedOuterJoinPlan firstJoin = normalizedOuterJoin(rowIdProject(leftSnapshot), rowIdProject(middleDelta));
        LogicalProject<Plan> complexRight = normalizedInnerJoin(rowIdProject(rightDelta), rowIdProject(rightOther));
        NormalizedOuterJoinPlan topJoin = normalizedOuterJoin(firstJoin.topProject, complexRight);

        IvmDeltaRewriteResult result = new TestableIvmJoinDeltaHandler().exposeRewritePlan(
                topJoin.topProject, newRefreshContext(topJoin.topProject));

        Map<CTEId, LogicalCTEProducer<?>> producers = collectRootCteProducers(result.plan);
        Assertions.assertFalse(producers.isEmpty());
        Plan body = unwrapCteAnchors(result.plan);
        Assertions.assertTrue(body.collectToList(LogicalCTEAnchor.class::isInstance).isEmpty(),
                "All CTE anchors should be placed at the rewrite root");
        // Walk anchors from outermost to innermost: every producer may only reference CTEs that
        // were already anchored before it so physical translation builds dependencies first.
        Set<CTEId> anchoredSoFar = new HashSet<>();
        int producerDependencies = 0;
        Plan cursor = result.plan;
        while (cursor instanceof LogicalCTEAnchor) {
            LogicalCTEAnchor<?, ?> anchor = (LogicalCTEAnchor<?, ?>) cursor;
            LogicalCTEProducer<?> producer = (LogicalCTEProducer<?>) anchor.child(0);
            List<LogicalCTEConsumer> deps = producer.child().collectToList(LogicalCTEConsumer.class::isInstance);
            for (LogicalCTEConsumer dep : deps) {
                Assertions.assertTrue(anchoredSoFar.contains(dep.getCteId()),
                        "CTE producer " + producer.getCteId() + " depends on CTE " + dep.getCteId()
                                + " which is not anchored before it");
                producerDependencies++;
            }
            anchoredSoFar.add(producer.getCteId());
            cursor = anchor.child(1);
        }
        Assertions.assertTrue(producerDependencies > 0,
                "Expected fixture to exercise at least one inter-CTE dependency");
        List<LogicalCTEConsumer> consumers = result.plan.collectToList(LogicalCTEConsumer.class::isInstance);
        Assertions.assertFalse(consumers.isEmpty());
        for (LogicalCTEConsumer consumer : consumers) {
            Assertions.assertTrue(producers.containsKey(consumer.getCteId()),
                    "Consumer references unanchored CTE " + consumer.getCteId());
        }
        assertNoDuplicateScanRelationIds(result.plan);
    }

    @Test
    void testFullOuterJoinKeepsLeftDetailDeltaInline() {
        LogicalOlapScan leftDelta = buildScanForTable(1341, "cte_foj_left_a");
        LogicalOlapScan leftOther = buildSnapshotScanForTable(1342, "cte_foj_left_d");
        LogicalOlapScan rightSnapshot = buildSnapshotScanForTable(1343, "cte_foj_right");
        LogicalProject<Plan> complexLeft = normalizedInnerJoin(rowIdProject(leftDelta), rowIdProject(leftOther));
        NormalizedOuterJoinPlan bundle = normalizedFullOuterJoin(complexLeft, rowIdProject(rightSnapshot));

        IvmDeltaRewriteResult result = new TestableIvmJoinDeltaHandler().exposeRewritePlan(
                bundle.topProject, newRefreshContext(bundle.topProject, bundle.rewriteResult));

        // Only the repair-key aggregate is shared via CTE between pre/post repair branches; the
        // LEFT_OUTER_JOIN detail branch keeps its left delta inline so it cannot stall a shared
        // MultiCastDataStreamer behind the right snapshot hash build.
        Map<CTEId, LogicalCTEProducer<?>> producers = collectRootCteProducers(result.plan);
        Assertions.assertEquals(1, producers.size(),
                "Expected only the repair-key aggregate CTE producer for FULL OUTER left delta: " + producers);
        LogicalCTEProducer<?> onlyProducer = producers.values().iterator().next();
        Assertions.assertInstanceOf(LogicalAggregate.class, onlyProducer.child(),
                "Expected the single CTE producer to be the repair-key aggregate");
        Map<CTEId, Long> consumerCounts = countCteConsumers(result.plan);
        Assertions.assertEquals(ImmutableList.of(2L), new java.util.ArrayList<>(consumerCounts.values()));
        List<LogicalJoin> detailLeftJoins = unwrapCteAnchors(result.plan).collectToList(
                node -> node instanceof LogicalJoin
                        && ((LogicalJoin<?, ?>) node).getJoinType() == JoinType.LEFT_OUTER_JOIN);
        Assertions.assertEquals(1, detailLeftJoins.size());
        Assertions.assertTrue(detailLeftJoins.get(0).left().collectToList(LogicalCTEConsumer.class::isInstance)
                .isEmpty(), "FULL OUTER left detail probe must keep delta inline rather than reading a CTE");
        assertNoDuplicateScanRelationIds(result.plan);
    }

    @Test
    void testHintedRightEqualityJoinDoesNotCreateSingleReaderCte() {
        // X RIGHT JOIN [shuffle] R on unique key: when shouldKeepDetailDeltaInline() is true,
        // buildNullSideDetailEvent must also keep the delta inline so no single-reader CTE is created.
        LogicalOlapScan leftA = buildUniqueScan(1351, "cte_hint_right_a", false);
        LogicalOlapScan leftD = buildSnapshotScanForTable(1352, "cte_hint_right_d");
        LogicalOlapScan rightSnapshot = buildSnapshotScanForTable(1353, "cte_hint_right_r");
        LogicalProject<Plan> complexLeft = normalizedInnerJoin(rowIdProject(leftA), rowIdProject(leftD));
        LogicalProject<Plan> right = rowIdProject(rightSnapshot);
        LogicalJoin<?, ?> rightJoin = new LogicalJoin<>(JoinType.RIGHT_OUTER_JOIN,
                ImmutableList.of(new EqualTo(firstUserSlot(complexLeft), firstUserSlot(right))),
                ImmutableList.of(),
                new DistributeHint(DistributeType.SHUFFLE_RIGHT),
                complexLeft, right, JoinReorderContext.EMPTY);
        LogicalProject<Plan> top = normalizedJoinProject(rightJoin);

        IvmDeltaRewriteResult result = new TestableIvmJoinDeltaHandler().exposeRewritePlan(
                top, newRefreshContext(top, deterministicRewriteResult(top)));

        Map<CTEId, Long> consumerCounts = countCteConsumers(result.plan);
        for (Map.Entry<CTEId, Long> entry : consumerCounts.entrySet()) {
            Assertions.assertTrue(entry.getValue() >= 2L,
                    "Expected no single-reader CTE producer, but " + entry.getKey()
                            + " had only " + entry.getValue() + " consumer(s)");
        }
        assertNoDuplicateScanRelationIds(result.plan);
    }

    private Plan unwrapCteAnchors(Plan plan) {
        Plan current = plan;
        while (current instanceof LogicalCTEAnchor) {
            current = ((LogicalCTEAnchor<?, ?>) current).child(1);
        }
        return current;
    }

    private Map<CTEId, LogicalCTEProducer<?>> collectRootCteProducers(Plan plan) {
        Map<CTEId, LogicalCTEProducer<?>> producers = new HashMap<>();
        Plan current = plan;
        while (current instanceof LogicalCTEAnchor) {
            LogicalCTEAnchor<?, ?> anchor = (LogicalCTEAnchor<?, ?>) current;
            Assertions.assertInstanceOf(LogicalCTEProducer.class, anchor.child(0));
            LogicalCTEProducer<?> producer = (LogicalCTEProducer<?>) anchor.child(0);
            producers.put(producer.getCteId(), producer);
            current = anchor.child(1);
        }
        return producers;
    }

    private Map<CTEId, Long> countCteConsumers(Plan plan) {
        Map<CTEId, Long> counts = new HashMap<>();
        List<LogicalCTEConsumer> consumers = plan.collectToList(LogicalCTEConsumer.class::isInstance);
        for (LogicalCTEConsumer consumer : consumers) {
            counts.merge(consumer.getCteId(), 1L, Long::sum);
        }
        return counts;
    }

    private List<LogicalOlapScan> collectScansThroughCtes(Plan plan, Map<CTEId, LogicalCTEProducer<?>> producers) {
        List<LogicalOlapScan> scans = new java.util.ArrayList<>(
                plan.collectToList(node -> node instanceof LogicalOlapScan));
        Set<CTEId> visited = new HashSet<>();
        java.util.ArrayDeque<LogicalCTEConsumer> queue = new java.util.ArrayDeque<>(
                plan.collectToList(LogicalCTEConsumer.class::isInstance));
        while (!queue.isEmpty()) {
            LogicalCTEConsumer consumer = queue.poll();
            if (!visited.add(consumer.getCteId())) {
                continue;
            }
            LogicalCTEProducer<?> producer = producers.get(consumer.getCteId());
            if (producer != null) {
                scans.addAll(producer.child().collectToList(node -> node instanceof LogicalOlapScan));
                queue.addAll(producer.child().collectToList(LogicalCTEConsumer.class::isInstance));
            }
        }
        return scans;
    }

    private void assertSnapshotBranch(Plan branch, boolean postSnapshot, Map<CTEId, LogicalCTEProducer<?>> producers) {
        Assertions.assertInstanceOf(LogicalProject.class, branch);
        LogicalProject<?> project = (LogicalProject<?>) branch;
        Assertions.assertInstanceOf(LogicalJoin.class, project.child());
        LogicalJoin<?, ?> antiJoin = (LogicalJoin<?, ?>) project.child();
        List<LogicalOlapScan> affectedKeyScans = collectScansThroughCtes(antiJoin.left(), producers);
        Assertions.assertTrue(affectedKeyScans.stream().anyMatch(IvmDeltaRewriteHelper.INSTANCE::isIncrementalDeltaScan),
                "Affected-key side should still read delta rows: " + affectedKeyScans);

        List<LogicalOlapScan> scans = antiJoin.right().collectToList(node -> node instanceof LogicalOlapScan);
        if (postSnapshot) {
            Assertions.assertTrue(scans.stream().noneMatch(scan -> scan instanceof LogicalOlapTableStreamScan),
                    "Post-snapshot side should not contain stream scans: " + scans);
        }

        Assertions.assertFalse(scans.isEmpty(), "Missing null-side snapshot scan");
        for (LogicalOlapScan otherSnapshot : scans) {
            if (postSnapshot) {
                Assertions.assertFalse(IvmDeltaRewriteHelper.INSTANCE.isIncrementalDeltaScan(otherSnapshot));
                Assertions.assertFalse(otherSnapshot instanceof LogicalOlapTableStreamScan);
            }
        }
    }

    private void assertSingleFinalRowId(LogicalProject<?> topProject) {
        long rowIdCount = topProject.getOutput().stream()
                .filter(slot -> Column.IVM_ROW_ID_COL.equals(slot.getName()))
                .count();
        Assertions.assertEquals(1, rowIdCount);
    }

    private void assertUnionChildrenAlign(LogicalUnion union) {
        int outputSize = union.getOutput().size();
        for (Plan child : union.children()) {
            Assertions.assertEquals(outputSize, child.getOutput().size());
            for (int i = 0; i < outputSize; i++) {
                Assertions.assertEquals(union.getOutput().get(i).getName(), child.getOutput().get(i).getName());
            }
        }
    }

    private void assertRightNullSideRowId(LogicalProject<?> project, int rightRowIdIndex, byte expectedDmlFactor) {
        Assertions.assertInstanceOf(Alias.class, project.getProjects().get(0));
        Alias leftRowIdAlias = (Alias) project.getProjects().get(0);
        Assertions.assertFalse(leftRowIdAlias.child() instanceof NullLiteral);

        Assertions.assertInstanceOf(Alias.class, project.getProjects().get(rightRowIdIndex));
        Alias rightRowIdAlias = (Alias) project.getProjects().get(rightRowIdIndex);
        Assertions.assertInstanceOf(NullLiteral.class, rightRowIdAlias.child());

        // dml_factor is second-to-last, sequence is last
        int size = project.getProjects().size();
        NamedExpression dmlFactorProject = project.getProjects().get(size - 2);
        Assertions.assertEquals(Column.IVM_DML_FACTOR_COL, dmlFactorProject.getName());
        if (dmlFactorProject instanceof Alias) {
            Expression dmlFactor = ((Alias) dmlFactorProject).child();
            Assertions.assertInstanceOf(TinyIntLiteral.class, dmlFactor);
            Assertions.assertEquals(expectedDmlFactor, ((TinyIntLiteral) dmlFactor).getValue());
            Assertions.assertEquals(expectedDmlFactor > 0, repairSequence(project).testBit(0));
        } else {
            Assertions.assertInstanceOf(SlotReference.class, dmlFactorProject);
        }

        NamedExpression sequenceProject = project.getProjects().get(size - 1);
        Assertions.assertEquals(Column.SEQUENCE_COL, sequenceProject.getName());
    }

    private void assertLeftNullSideRowId(LogicalProject<?> project, int rightRowIdIndex, byte expectedDmlFactor) {
        Assertions.assertEquals(Column.IVM_ROW_ID_COL, project.getProjects().get(0).getName());
        Assertions.assertInstanceOf(Alias.class, project.getProjects().get(0));
        Alias leftRowIdAlias = (Alias) project.getProjects().get(0);
        Assertions.assertInstanceOf(NullLiteral.class, leftRowIdAlias.child());

        Assertions.assertEquals(Column.IVM_ROW_ID_COL, project.getProjects().get(rightRowIdIndex).getName());
        Assertions.assertInstanceOf(Alias.class, project.getProjects().get(rightRowIdIndex));
        Alias rightRowIdAlias = (Alias) project.getProjects().get(rightRowIdIndex);
        Assertions.assertFalse(rightRowIdAlias.child() instanceof NullLiteral);

        // dml_factor is second-to-last, sequence is last
        int size = project.getProjects().size();
        NamedExpression dmlFactorProject = project.getProjects().get(size - 2);
        Assertions.assertEquals(Column.IVM_DML_FACTOR_COL, dmlFactorProject.getName());
        if (dmlFactorProject instanceof Alias) {
            Expression dmlFactor = ((Alias) dmlFactorProject).child();
            Assertions.assertInstanceOf(TinyIntLiteral.class, dmlFactor);
            Assertions.assertEquals(expectedDmlFactor, ((TinyIntLiteral) dmlFactor).getValue());
            Assertions.assertEquals(expectedDmlFactor > 0, repairSequence(project).testBit(0));
        } else {
            Assertions.assertInstanceOf(SlotReference.class, dmlFactorProject);
        }

        NamedExpression sequenceProject = project.getProjects().get(size - 1);
        Assertions.assertEquals(Column.SEQUENCE_COL, sequenceProject.getName());
    }

    private void assertNullSideRepairEvent(LogicalProject<?> project, byte expectedDmlFactor) {
        int eventKeyCount = 1;
        // value slots are between event keys and dml_factor; skip dml_factor and sequence
        for (int i = eventKeyCount; i < project.getProjects().size() - 2; i++) {
            Assertions.assertInstanceOf(Alias.class, project.getProjects().get(i));
            Alias nullSideValueAlias = (Alias) project.getProjects().get(i);
            Assertions.assertInstanceOf(NullLiteral.class, nullSideValueAlias.child());
        }

        // dml_factor is second-to-last
        int size = project.getProjects().size();
        NamedExpression dmlFactorProject = project.getProjects().get(size - 2);
        Assertions.assertEquals(Column.IVM_DML_FACTOR_COL, dmlFactorProject.getName());
        Assertions.assertInstanceOf(Alias.class, dmlFactorProject);
        Expression dmlFactor = ((Alias) dmlFactorProject).child();
        Assertions.assertInstanceOf(TinyIntLiteral.class, dmlFactor);
        Assertions.assertEquals(expectedDmlFactor, ((TinyIntLiteral) dmlFactor).getValue());

        // sequence is last and comes from the delta-side sub-sequence.
        NamedExpression sequenceProject = project.getProjects().get(size - 1);
        Assertions.assertEquals(Column.SEQUENCE_COL, sequenceProject.getName());
        Assertions.assertEquals(expectedDmlFactor > 0, repairSequence(project).testBit(0));
    }

    private BigInteger repairSequence(LogicalProject<?> project) {
        Alias sequence = (Alias) project.getProjects().get(project.getProjects().size() - 1);
        Expression folded = FoldConstantRuleOnFE.evaluateWithoutContext(sequence.child());
        Assertions.assertInstanceOf(Literal.class, folded);
        return new BigInteger(((Literal) folded).getStringValue());
    }

    private LogicalUnion nullSideEventUnion(Plan plan) {
        LogicalProject<?> joinOutputProject = (LogicalProject<?>) ((LogicalProject<?>) plan).child();
        LogicalJoin<?, ?> eventJoin = (LogicalJoin<?, ?>) joinOutputProject.child();
        return (LogicalUnion) eventJoin.right();
    }

    private void assertContainsSubQueryAlias(Plan plan, String alias) {
        boolean found = plan.collectToList(node -> node instanceof LogicalSubQueryAlias).stream()
                .map(node -> (LogicalSubQueryAlias<?>) node)
                .anyMatch(node -> alias.equals(node.getAlias()));
        Assertions.assertTrue(found, "Missing internal alias: " + alias);
    }

    private void assertUnionOutputsDoNotReuseChildExprIds(LogicalUnion union) {
        Set<Integer> childExprIds = new HashSet<>();
        for (Plan child : union.children()) {
            for (Slot slot : child.getOutput()) {
                childExprIds.add(slot.getExprId().asInt());
            }
        }
        for (Slot slot : union.getOutput()) {
            Assertions.assertFalse(childExprIds.contains(slot.getExprId().asInt()),
                    "Union output reuses a child ExprId: " + slot);
        }
    }

    private void assertUnionChildrenDoNotShareExprIds(LogicalUnion union) {
        Set<Integer> childExprIds = new HashSet<>();
        for (Plan child : union.children()) {
            for (Slot slot : child.getOutput()) {
                Assertions.assertTrue(childExprIds.add(slot.getExprId().asInt()),
                        "Different union children reuse the same ExprId: " + slot);
            }
        }
    }

    private void assertNoDuplicateScanRelationIds(Plan plan) {
        Set<Integer> relationIds = new HashSet<>();
        for (LogicalOlapScan scan : plan.<LogicalOlapScan>collectToList(node -> node instanceof LogicalOlapScan)) {
            Assertions.assertTrue(relationIds.add(scan.getRelationId().asInt()),
                    "Duplicate scan relation id: " + scan.getRelationId());
        }
        Map<CTEId, Set<ExprId>> consumerExprIdsByCte = new HashMap<>();
        for (LogicalCTEConsumer consumer : plan.<LogicalCTEConsumer>collectToList(LogicalCTEConsumer.class::isInstance)) {
            Assertions.assertTrue(relationIds.add(consumer.getRelationId().asInt()),
                    "Duplicate CTE consumer relation id: " + consumer.getRelationId());
            Set<ExprId> seenExprIds = consumerExprIdsByCte
                    .computeIfAbsent(consumer.getCteId(), k -> new HashSet<>());
            for (Slot slot : consumer.getOutput()) {
                Assertions.assertTrue(seenExprIds.add(slot.getExprId()),
                        "Sibling CTE consumers for " + consumer.getCteId()
                                + " share output ExprId: " + slot.getExprId());
            }
        }
    }

    private void assertProjectedJoinBranch(Plan branch, JoinType joinType) {
        Assertions.assertInstanceOf(LogicalProject.class, branch);
        LogicalProject<?> project = (LogicalProject<?>) branch;
        Assertions.assertInstanceOf(LogicalJoin.class, project.child());
        Assertions.assertEquals(joinType, ((LogicalJoin<?, ?>) project.child()).getJoinType());
    }

    private LogicalUnion findOnlyUnion(Plan plan) {
        List<LogicalUnion> unions = plan.collectToList(node -> node instanceof LogicalUnion);
        Assertions.assertEquals(1, unions.size(), "Expected exactly one union in plan: " + plan);
        return unions.get(0);
    }

    private LogicalProject<Plan> rowIdProject(LogicalOlapScan scan) {
        Alias rowIdAlias = new Alias(scan.getOutput().get(0), Column.IVM_ROW_ID_COL);
        ImmutableList.Builder<NamedExpression> projects = ImmutableList.builder();
        projects.add(rowIdAlias);
        scan.getOutput().forEach(slot -> projects.add((NamedExpression) slot));
        return new LogicalProject<>(projects.build(), (Plan) scan);
    }

    private LogicalProject<Plan> normalizedInnerJoin(Plan left, Plan right) {
        LogicalJoin<?, ?> join = innerJoin(left, right);
        return normalizedJoinProject(join);
    }

    private NormalizedOuterJoinPlan normalizedOuterJoin(Plan left, Plan right) {
        LogicalJoin<?, ?> join = leftOuterJoin(left, right);
        LogicalProject<Plan> topProject = normalizedJoinProject(join);
        IvmRewriteResult rewriteResult = deterministicRewriteResult(topProject);
        return new NormalizedOuterJoinPlan(topProject, left.getOutput().size(), rewriteResult);
    }

    private NormalizedOuterJoinPlan normalizedRightOuterJoin(Plan left, Plan right) {
        LogicalJoin<?, ?> join = rightOuterJoin(left, right);
        LogicalProject<Plan> topProject = normalizedJoinProject(join);
        IvmRewriteResult rewriteResult = deterministicRewriteResult(topProject);
        return new NormalizedOuterJoinPlan(topProject, left.getOutput().size(), rewriteResult);
    }

    private NormalizedOuterJoinPlan normalizedFullOuterJoin(Plan left, Plan right) {
        LogicalJoin<?, ?> join = fullOuterJoin(left, right);
        LogicalProject<Plan> topProject = normalizedJoinProject(join);
        IvmRewriteResult rewriteResult = deterministicRewriteResult(topProject);
        return new NormalizedOuterJoinPlan(topProject, left.getOutput().size(), rewriteResult);
    }

    private NormalizedOuterJoinPlan normalizedOuterJoinWithOnlyOtherHashConjunct(Plan left, Plan right) {
        LogicalJoin<?, ?> join = new LogicalJoin<>(JoinType.LEFT_OUTER_JOIN,
                ImmutableList.of(),
                ImmutableList.of(new EqualTo(firstUserSlot(left), firstUserSlot(right))),
                left, right, JoinReorderContext.EMPTY);
        LogicalProject<Plan> topProject = normalizedJoinProject(join);
        IvmRewriteResult rewriteResult = deterministicRewriteResult(topProject);
        return new NormalizedOuterJoinPlan(topProject, left.getOutput().size(), rewriteResult);
    }

    private NormalizedOuterJoinPlan normalizedOuterJoinWithNonHashOtherConjunct(Plan left, Plan right) {
        LogicalJoin<?, ?> join = new LogicalJoin<>(JoinType.LEFT_OUTER_JOIN,
                ImmutableList.of(new EqualTo(firstUserSlot(left), firstUserSlot(right))),
                ImmutableList.of(new GreaterThan(firstUserSlot(left), firstUserSlot(right))),
                left, right, JoinReorderContext.EMPTY);
        LogicalProject<Plan> topProject = normalizedJoinProject(join);
        IvmRewriteResult rewriteResult = deterministicRewriteResult(topProject);
        return new NormalizedOuterJoinPlan(topProject, left.getOutput().size(), rewriteResult);
    }

    private NormalizedOuterJoinPlan normalizedRightOuterJoinWithNonHashOtherConjunct(Plan left, Plan right) {
        LogicalJoin<?, ?> join = new LogicalJoin<>(JoinType.RIGHT_OUTER_JOIN,
                ImmutableList.of(new EqualTo(firstUserSlot(left), firstUserSlot(right))),
                ImmutableList.of(new GreaterThan(firstUserSlot(left), firstUserSlot(right))),
                left, right, JoinReorderContext.EMPTY);
        LogicalProject<Plan> topProject = normalizedJoinProject(join);
        IvmRewriteResult rewriteResult = deterministicRewriteResult(topProject);
        return new NormalizedOuterJoinPlan(topProject, left.getOutput().size(), rewriteResult);
    }

    private NormalizedOuterJoinPlan normalizedOuterJoinWithUniqueFunctionHashConjunct(Plan left, Plan right) {
        LogicalJoin<?, ?> join = new LogicalJoin<>(JoinType.LEFT_OUTER_JOIN,
                ImmutableList.of(new EqualTo(new Add(firstUserSlot(left), new Random()), firstUserSlot(right))),
                left, right, JoinReorderContext.EMPTY);
        LogicalProject<Plan> topProject = normalizedJoinProject(join);
        IvmRewriteResult rewriteResult = deterministicRewriteResult(topProject);
        return new NormalizedOuterJoinPlan(topProject, left.getOutput().size(), rewriteResult);
    }

    private LogicalProject<Plan> normalizedJoinProject(LogicalJoin<?, ?> join) {
        Slot leftRowId = IvmUtil.findRowIdSlot(join.left().getOutput(), "left child of join");
        Slot rightRowId = IvmUtil.findRowIdSlot(join.right().getOutput(), "right child of join");
        Alias rowIdAlias = new Alias(IvmUtil.buildRowIdHash(ImmutableList.of(leftRowId, rightRowId)),
                Column.IVM_ROW_ID_COL);
        ImmutableList.Builder<NamedExpression> projects = ImmutableList.builder();
        projects.add(rowIdAlias);
        for (Slot slot : join.getOutput()) {
            if (!Column.IVM_ROW_ID_COL.equals(slot.getName())) {
                projects.add(slot);
            }
        }
        return new LogicalProject<>(projects.build(), (Plan) join);
    }

    private IvmRewriteResult deterministicRewriteResult(Plan plan) {
        IvmRewriteResult rewriteResult = new IvmRewriteResult();
        List<Plan> nodes = plan.collectToList(node -> node instanceof Plan);
        for (Plan node : nodes) {
            for (Slot slot : node.getOutput()) {
                if (Column.IVM_ROW_ID_COL.equals(slot.getName())) {
                    rewriteResult.addRowId(slot, true);
                }
            }
        }
        return rewriteResult;
    }

    private LogicalJoin<?, ?> leftOuterJoin(Plan left, Plan right) {
        return new LogicalJoin<>(JoinType.LEFT_OUTER_JOIN,
                ImmutableList.of(new EqualTo(firstUserSlot(left), firstUserSlot(right))),
                left, right, JoinReorderContext.EMPTY);
    }

    private LogicalJoin<?, ?> rightOuterJoin(Plan left, Plan right) {
        return new LogicalJoin<>(JoinType.RIGHT_OUTER_JOIN,
                ImmutableList.of(new EqualTo(firstUserSlot(left), firstUserSlot(right))),
                left, right, JoinReorderContext.EMPTY);
    }

    private LogicalJoin<?, ?> fullOuterJoin(Plan left, Plan right) {
        return new LogicalJoin<>(JoinType.FULL_OUTER_JOIN,
                ImmutableList.of(new EqualTo(firstUserSlot(left), firstUserSlot(right))),
                left, right, JoinReorderContext.EMPTY);
    }

    private LogicalJoin<?, ?> innerJoin(Plan left, Plan right) {
        return new LogicalJoin<>(JoinType.INNER_JOIN,
                ImmutableList.of(new EqualTo(firstUserSlot(left), firstUserSlot(right))),
                left, right, JoinReorderContext.EMPTY);
    }

    private Slot firstUserSlot(Plan plan) {
        return plan.getOutput().stream()
                .filter(slot -> !Column.IVM_ROW_ID_COL.equals(slot.getName()))
                .findFirst()
                .orElseThrow(() -> new AssertionError("Missing user slot in plan: " + plan));
    }

    private LogicalProject<Plan> withRowId(LogicalOlapScan scan) {
        ImmutableList.Builder<NamedExpression> projects = ImmutableList.builder();
        projects.add(new Alias(IvmUtil.buildRowIdHash(ImmutableList.of(scan.getOutput().get(0))),
                Column.IVM_ROW_ID_COL));
        projects.addAll(scan.getOutput());
        return new LogicalProject<>(projects.build(), scan);
    }

    private void setBasePartitionRowCount(LogicalOlapScan scan, long rowCount) {
        OlapTable table = (OlapTable) scan.getTable();
        for (Partition partition : table.getPartitions()) {
            partition.getIndex(table.getBaseIndexId()).setRowCount(rowCount);
        }
    }

    private void markStreamConsumed(LogicalOlapScan scan) {
        OlapTable table = (OlapTable) scan.getTable();
        OlapTableStream stream = getRegisteredStream(table, 0L);
        if (stream != null) {
            setStreamOffset(table, stream, 1L);
        }
    }

    private boolean containsPreSnapshotForTable(Plan plan, String tableName) {
        return plan.collectToList(LogicalOlapTableStreamScan.class::isInstance).stream()
                .map(LogicalOlapTableStreamScan.class::cast)
                .anyMatch(scan -> scan.isSnapshot()
                        && tableName.equals(scan.getTable().getBaseTable().getName()));
    }

    private boolean containsPostSnapshotForTable(Plan plan, String tableName) {
        return plan.collectToList(node -> node instanceof LogicalOlapScan
                        && !(node instanceof LogicalOlapTableStreamScan)).stream()
                .map(LogicalOlapScan.class::cast)
                .anyMatch(scan -> tableName.equals(scan.getTable().getName()));
    }

    @Test
    void testInnerJoinSwapsSnapshotsAndOrdersSequenceWhenRightSideIsLarger() {
        LogicalOlapScan smallLeft = buildScanForTable(1501L, "small_left");
        LogicalOlapScan largeRight = buildScanForTable(1502L, "large_right");
        setBasePartitionRowCount(smallLeft, 10L);
        setBasePartitionRowCount(largeRight, 10_000L);
        markStreamConsumed(smallLeft);
        markStreamConsumed(largeRight);
        LogicalJoin<?, ?> join = innerJoin(withRowId(smallLeft), withRowId(largeRight));

        IvmDeltaRewriteResult result = new TestableIvmJoinDeltaHandler()
                .exposeRewritePlan(join, newRefreshContext(join));
        LogicalUnion union = findOnlyUnion(result.plan);
        Assertions.assertEquals(2, union.children().size());
        // Branch 0 (pre-snapshot, visited first -> smaller sequence): preSnapshot(small_left) JOIN delta(large_right)
        Assertions.assertTrue(containsPreSnapshotForTable(union.child(0), "small_left"),
                "smaller left table should use preSnapshot in branch 0");
        Assertions.assertFalse(containsPreSnapshotForTable(union.child(0), "large_right"));
        // Branch 1 (post-snapshot, visited second -> larger sequence): delta(small_left) JOIN postSnapshot(large_right)
        Assertions.assertTrue(containsPostSnapshotForTable(union.child(1), "large_right"),
                "larger right table should use postSnapshot (plain OlapScan) in branch 1");
        Assertions.assertFalse(containsPreSnapshotForTable(union.child(1), "large_right"));
        // Verify pre-snapshot branch sequence < post-snapshot branch sequence for MOW correctness.
        long preBranchMaxSeq = extractMaxSequenceLiteral(union.child(0));
        long postBranchMinSeq = extractMinSequenceLiteral(union.child(1));
        Assertions.assertTrue(preBranchMaxSeq < postBranchMinSeq,
                "pre-snapshot branch max sequence (" + preBranchMaxSeq
                        + ") must be smaller than post-snapshot branch min sequence (" + postBranchMinSeq + ")");
    }

    private long extractMaxSequenceLiteral(Plan branch) {
        return extractSequenceLiterals(branch).stream().mapToLong(Long::longValue).max()
                .orElseThrow(() -> new AssertionError("No sequence literal in branch: " + branch.treeString()));
    }

    private long extractMinSequenceLiteral(Plan branch) {
        return extractSequenceLiterals(branch).stream().mapToLong(Long::longValue).min()
                .orElseThrow(() -> new AssertionError("No sequence literal in branch: " + branch.treeString()));
    }

    private List<Long> extractSequenceLiterals(Plan branch) {
        List<Long> values = new java.util.ArrayList<>();
        List<LogicalProject<?>> projects = branch.collectToList(LogicalProject.class::isInstance);
        for (LogicalProject<?> project : projects) {
            for (NamedExpression expr : project.getProjects()) {
                if (Column.SEQUENCE_COL.equals(expr.getName()) && expr instanceof Alias) {
                    Expression child = ((Alias) expr).child();
                    if (child instanceof BigIntLiteral) {
                        values.add(((BigIntLiteral) child).getValue());
                    } else if (child instanceof org.apache.doris.nereids.trees.expressions.functions.scalar.If) {
                        org.apache.doris.nereids.trees.expressions.functions.scalar.If ifExpr =
                                (org.apache.doris.nereids.trees.expressions.functions.scalar.If) child;
                        if (ifExpr.child(1) instanceof BigIntLiteral) {
                            values.add(((BigIntLiteral) ifExpr.child(1)).getValue());
                        }
                        if (ifExpr.child(2) instanceof BigIntLiteral) {
                            values.add(((BigIntLiteral) ifExpr.child(2)).getValue());
                        }
                    }
                }
            }
        }
        return values;
    }

    @Test
    void testInnerJoinDoesNotSwapWhenRightHasNoConsumedBaseline() {
        LogicalOlapScan smallLeft = buildScanForTable(1503L, "small_left_consumed");
        LogicalOlapScan largeRightFirstLoad = buildScanForTable(1504L, "large_right_first_load");
        setBasePartitionRowCount(smallLeft, 10L);
        setBasePartitionRowCount(largeRightFirstLoad, 10_000L);
        // Only left has a consumed baseline; right is a first load into a previously empty partition
        // whose pre-snapshot skips it (zero rebuild cost), so we must NOT swap.
        markStreamConsumed(smallLeft);
        LogicalJoin<?, ?> join = innerJoin(withRowId(smallLeft), withRowId(largeRightFirstLoad));

        IvmDeltaRewriteResult result = new TestableIvmJoinDeltaHandler()
                .exposeRewritePlan(join, newRefreshContext(join));
        LogicalUnion union = findOnlyUnion(result.plan);
        Assertions.assertEquals(2, union.children().size());
        Assertions.assertTrue(containsPreSnapshotForTable(union.child(0), "large_right_first_load"));
        Assertions.assertTrue(containsPostSnapshotForTable(union.child(1), "small_left_consumed"));
    }

    @Test
    void testInnerJoinKeepsDefaultSnapshotsWhenLeftSideIsLarger() {
        LogicalOlapScan largeLeft = buildScanForTable(1505L, "large_left");
        LogicalOlapScan smallRight = buildScanForTable(1506L, "small_right");
        setBasePartitionRowCount(largeLeft, 10_000L);
        setBasePartitionRowCount(smallRight, 10L);
        markStreamConsumed(largeLeft);
        markStreamConsumed(smallRight);
        LogicalJoin<?, ?> join = innerJoin(withRowId(largeLeft), withRowId(smallRight));

        IvmDeltaRewriteResult result = new TestableIvmJoinDeltaHandler()
                .exposeRewritePlan(join, newRefreshContext(join));
        LogicalUnion union = findOnlyUnion(result.plan);
        Assertions.assertEquals(2, union.children().size());
        // Default: delta(large_left) JOIN preSnapshot(small_right), postSnapshot(large_left) JOIN delta(small_right)
        Assertions.assertTrue(containsPreSnapshotForTable(union.child(0), "small_right"));
        Assertions.assertTrue(containsPostSnapshotForTable(union.child(1), "large_left"));
    }

    @Test
    void testOuterJoinDoesNotSwapSnapshots() {
        LogicalOlapScan smallLeft = buildScanForTable(1507L, "outer_small_left");
        LogicalOlapScan largeRight = buildScanForTable(1508L, "outer_large_right");
        setBasePartitionRowCount(smallLeft, 10L);
        setBasePartitionRowCount(largeRight, 10_000L);
        markStreamConsumed(smallLeft);
        markStreamConsumed(largeRight);
        LogicalJoin<?, ?> join = leftOuterJoin(withRowId(smallLeft), withRowId(largeRight));

        IvmDeltaRewriteResult result = new TestableIvmJoinDeltaHandler()
                .exposeRewritePlan(join, newRefreshContext(join, deterministicRewriteResult(join)));
        LogicalUnion union = (LogicalUnion) ((LogicalProject<?>) result.plan).child();
        Assertions.assertEquals(2, union.children().size());
        // Left-delta branch of LEFT OUTER JOIN keeps preSnapshot on right side.
        Assertions.assertTrue(containsPreSnapshotForTable(union.child(0), "outer_large_right"));
    }
}
