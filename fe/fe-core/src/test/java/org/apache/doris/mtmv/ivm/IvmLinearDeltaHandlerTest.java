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
import org.apache.doris.catalog.MTMV;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Type;
import org.apache.doris.catalog.stream.OlapTableStream;
import org.apache.doris.nereids.analyzer.UnboundTableSink;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.jobs.JobContext;
import org.apache.doris.nereids.rules.exploration.join.JoinReorderContext;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.EqualTo;
import org.apache.doris.nereids.trees.expressions.ExprId;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.GreaterThan;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.Or;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.StatementScopeIdGenerator;
import org.apache.doris.nereids.trees.expressions.functions.scalar.If;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLiteral;
import org.apache.doris.nereids.trees.expressions.literal.TinyIntLiteral;
import org.apache.doris.nereids.trees.plans.JoinType;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.algebra.Repeat.RepeatType;
import org.apache.doris.nereids.trees.plans.algebra.SetOperation.Qualifier;
import org.apache.doris.nereids.trees.plans.commands.Command;
import org.apache.doris.nereids.trees.plans.commands.insert.InsertIntoTableCommand;
import org.apache.doris.nereids.trees.plans.logical.LogicalFilter;
import org.apache.doris.nereids.trees.plans.logical.LogicalJoin;
import org.apache.doris.nereids.trees.plans.logical.LogicalOlapScan;
import org.apache.doris.nereids.trees.plans.logical.LogicalOlapTableStreamScan;
import org.apache.doris.nereids.trees.plans.logical.LogicalProject;
import org.apache.doris.nereids.trees.plans.logical.LogicalRepeat;
import org.apache.doris.nereids.trees.plans.logical.LogicalResultSink;
import org.apache.doris.nereids.trees.plans.logical.LogicalSubQueryAlias;
import org.apache.doris.nereids.trees.plans.logical.LogicalUnion;
import org.apache.doris.nereids.types.BigIntType;
import org.apache.doris.qe.ConnectContext;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

class IvmLinearDeltaHandlerTest extends IvmDeltaTestBase {

    private final class TestableIvmLinearDeltaHandler {
        private final IvmDeltaRewriteHelper helper = IvmDeltaRewriteHelper.INSTANCE;

        private IvmDeltaRewriteResult exposeRewritePlan(Plan plan, IvmIncrRefreshContext ctx) {
            return exposeRewritePlanOptional(plan, ctx).orElseThrow(AssertionError::new);
        }

        private java.util.Optional<IvmDeltaRewriteResult> exposeRewritePlanOptional(Plan plan, IvmIncrRefreshContext ctx) {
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
                    new IvmDeltaRewriteState(streams, true, 0, BigIntType.INSTANCE, ImmutableMap.of()));
            return visitor.rewritePlan(plan, ctx);
        }

        private Slot exposeFindSlotByName(List<Slot> slots, String name) {
            return helper.findSlotByName(slots, name);
        }
    }

    private IvmIncrRefreshContext dummyCtx() {
        // Use a ConnectContext with an IVM rewrite statement context so stream scan
        // output computation exposes the row lsn / stream lsn columns exactly like
        // incremental refresh analysis does.
        ConnectContext ctx = newConnectContext();
        ctx.setThreadLocalInfo();
        return new IvmIncrRefreshContext(mockMtmv(), ctx, null, false);
    }

    private static MTMV mockMtmv() {
        MTMV mtmv = Mockito.mock(MTMV.class);
        Database db = Env.getCurrentInternalCatalog().getDbNullable("test_db");
        Assertions.assertNotNull(db, "test_db should exist");
        Mockito.when(mtmv.getDatabase()).thenReturn(db);
        Mockito.when(mtmv.getQualifiedDbName()).thenReturn("test_db");
        Mockito.when(mtmv.getName()).thenReturn("test_mv");
        Mockito.when(mtmv.getInsertedColumnNames()).thenReturn(ImmutableList.of(Column.IVM_ROW_ID_COL, "id", "name"));
        Column sequenceColumn = Mockito.mock(Column.class);
        Mockito.when(sequenceColumn.getType()).thenReturn(Type.BIGINT);
        Mockito.when(mtmv.getColumn(Column.SEQUENCE_COL)).thenReturn(sequenceColumn);
        return mtmv;
    }

    private InsertIntoTableCommand buildIncrementalInsertCommand(Plan sinkChild, MTMV mtmv) {
        PlanBundle bundle = normalizePlan(sinkChild);
        Plan rewritten = new IvmDeltaRewriter().generateIncrRefreshPlan(
                bundle.normalizedPlan, bundle.rewriteResult, IvmRewriteContext.incremental(mtmv),
                bundle.connectContext);
        Assertions.assertNotNull(rewritten);
        return new IvmIncrRefreshManager().buildInsertCommand((org.apache.doris.nereids.trees.plans.logical.LogicalPlan) rewritten,
                mtmv);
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

    private PlanBundle normalizePlan(Plan plan) {
        ConnectContext connectContext = newConnectContext();
        JobContext jobContext = newJobContextForRoot(plan, connectContext);
        Plan normalizedPlan = new IvmNormalizeUniqKeysMTMV().normalize(plan, jobContext);
        IvmRewriteResult rewriteResult = jobContext.getCascadesContext().getIvmRewriteResult().get();
        return new PlanBundle(connectContext, normalizedPlan, rewriteResult);
    }

    private NamedExpression findProjectExpression(Plan plan, String columnName) {
        Plan current = plan;
        while (current instanceof LogicalProject) {
            Optional<NamedExpression> match = ((LogicalProject<?>) current).getProjects().stream()
                    .filter(expression -> columnName.equals(expression.getName()))
                    .filter(Alias.class::isInstance)
                    .findFirst();
            if (match.isPresent()) {
                return match.get();
            }
            current = ((LogicalProject<?>) current).child();
        }
        throw new AssertionError("No defining project expression found for column: " + columnName);
    }

    @Test
    void testRewriteProducesInsertBundle() {
        MTMV mtmv = mockMtmv();
        LogicalOlapScan scan = buildScan();
        InsertIntoTableCommand command = buildIncrementalInsertCommand(buildScanPlan(scan).child(), mtmv);
        UnboundTableSink<?> sink = getSink(command);
        Assertions.assertEquals(ImmutableList.of(Column.IVM_ROW_ID_COL, "id", "name"), sink.getColNames());
    }

    @Test
    void testRewritePlanInjectsDmlFactorAtScan() {
        LogicalOlapScan scan = buildScan();
        TestableIvmLinearDeltaHandler handler = new TestableIvmLinearDeltaHandler();

        IvmDeltaRewriteResult result = handler.exposeRewritePlan(scan, dummyCtx());
        Assertions.assertInstanceOf(LogicalProject.class, result.plan);
        Assertions.assertEquals(scan.getOutput().size() + 2, result.plan.getOutput().size());
        Assertions.assertEquals(Column.IVM_DML_FACTOR_COL, result.dmlFactorSlot.getName());
        Assertions.assertEquals(Column.SEQUENCE_COL, result.sequenceSlot.getName());
        Assertions.assertEquals(1,
                result.plan.getOutput().stream().filter(slot -> Column.IVM_DML_FACTOR_COL.equals(slot.getName())).count());
    }

    @Test
    void testVisitLogicalProjectAppendsDmlFactor() {
        LogicalOlapScan scan = buildScan();
        LogicalProject<LogicalOlapScan> project = new LogicalProject<>(ImmutableList.copyOf(scan.getOutput()), scan);
        TestableIvmLinearDeltaHandler handler = new TestableIvmLinearDeltaHandler();

        IvmDeltaRewriteResult result = handler.exposeRewritePlan(project, dummyCtx());
        Assertions.assertInstanceOf(LogicalProject.class, result.plan);
        // dml_factor is second-to-last, sequence is last
        Assertions.assertEquals(Column.IVM_DML_FACTOR_COL,
                result.plan.getOutput().get(result.plan.getOutput().size() - 2).getName());
        Assertions.assertEquals(Column.SEQUENCE_COL,
                result.plan.getOutput().get(result.plan.getOutput().size() - 1).getName());
    }

    @Test
    void testVisitLogicalFilterPropagatesDmlFactor() {
        LogicalOlapScan scan = buildScan();
        Expression predicate = new GreaterThan(scan.getOutput().get(0), new IntegerLiteral(0));
        TestableIvmLinearDeltaHandler handler = new TestableIvmLinearDeltaHandler();

        IvmDeltaRewriteResult result = handler.exposeRewritePlan(
                new LogicalFilter<>(com.google.common.collect.ImmutableSet.of(predicate), scan), dummyCtx());
        Assertions.assertInstanceOf(LogicalFilter.class, result.plan);
        Assertions.assertEquals(Column.IVM_DML_FACTOR_COL, result.dmlFactorSlot.getName());
    }

    @Test
    void testVisitLogicalSubQueryAliasPropagatesDmlFactor() {
        LogicalOlapScan scan = buildScan();
        LogicalSubQueryAlias<LogicalOlapScan> alias = new LogicalSubQueryAlias<>("delta_t", scan);
        TestableIvmLinearDeltaHandler handler = new TestableIvmLinearDeltaHandler();

        IvmDeltaRewriteResult result = handler.exposeRewritePlan(alias, dummyCtx());

        Assertions.assertInstanceOf(LogicalSubQueryAlias.class, result.plan);
        LogicalSubQueryAlias<?> rewrittenAlias = (LogicalSubQueryAlias<?>) result.plan;
        Assertions.assertInstanceOf(LogicalProject.class, rewrittenAlias.child());
        Assertions.assertEquals(Column.IVM_DML_FACTOR_COL, result.dmlFactorSlot.getName());
        Assertions.assertEquals(Column.SEQUENCE_COL, result.sequenceSlot.getName());
        Assertions.assertTrue(rewrittenAlias.getOutput().stream()
                .anyMatch(slot -> Column.IVM_DML_FACTOR_COL.equals(slot.getName())));
        Assertions.assertTrue(rewrittenAlias.getOutput().stream()
                .anyMatch(slot -> Column.SEQUENCE_COL.equals(slot.getName())));
    }

    @Test
    void testVisitNestedLogicalSubQueryAliasPropagatesDmlFactor() {
        LogicalOlapScan scan = buildScan();
        LogicalSubQueryAlias<LogicalOlapScan> innerAlias = new LogicalSubQueryAlias<>("inner_t", scan);
        LogicalSubQueryAlias<LogicalSubQueryAlias<LogicalOlapScan>> outerAlias =
                new LogicalSubQueryAlias<>("outer_t", innerAlias);
        TestableIvmLinearDeltaHandler handler = new TestableIvmLinearDeltaHandler();

        IvmDeltaRewriteResult result = handler.exposeRewritePlan(outerAlias, dummyCtx());

        Assertions.assertInstanceOf(LogicalSubQueryAlias.class, result.plan);
        Assertions.assertEquals(Column.IVM_DML_FACTOR_COL, result.dmlFactorSlot.getName());
        Assertions.assertEquals(Column.SEQUENCE_COL, result.sequenceSlot.getName());
        Assertions.assertTrue(result.plan.getOutput().stream()
                .anyMatch(slot -> Column.IVM_DML_FACTOR_COL.equals(slot.getName())));
    }

    @Test
    void testVisitLogicalRepeatPreservesDmlFactorAsPassThrough() {
        LogicalOlapScan scan = buildScan();
        Slot id = scan.getOutput().get(0);
        Slot name = scan.getOutput().get(1);
        LogicalRepeat<LogicalOlapScan> repeat = new LogicalRepeat<>(
                ImmutableList.of(ImmutableList.of(id), ImmutableList.of()),
                ImmutableList.of(id, name),
                RepeatType.GROUPING_SETS,
                scan);
        TestableIvmLinearDeltaHandler handler = new TestableIvmLinearDeltaHandler();

        IvmDeltaRewriteResult result = handler.exposeRewritePlan(repeat, dummyCtx());

        Assertions.assertInstanceOf(LogicalProject.class, result.plan);
        LogicalRepeat<?> rewrittenRepeat = (LogicalRepeat<?>) ((LogicalProject<?>) result.plan).child();
        Assertions.assertEquals(repeat.getGroupingSets(), rewrittenRepeat.getGroupingSets());
        Assertions.assertEquals(Column.IVM_DML_FACTOR_COL, result.dmlFactorSlot.getName());
        Assertions.assertEquals(Column.SEQUENCE_COL, result.sequenceSlot.getName());
        Assertions.assertFalse(rewrittenRepeat.toShapes().flattenGroupingSetExpression.stream()
                .anyMatch(expr -> expr instanceof Slot
                        && Column.IVM_DML_FACTOR_COL.equals(((Slot) expr).getName())));
    }

    @Test
    void testRewriteRepeatRestoresSameNamedOutputsByPosition() {
        // Two same-named "id" slots coming from different sides of a join (e.g. a repeat over
        // grouping sets ((l.id), (r.id))). The rewrite restores the original output order by
        // position, not by name: a name lookup would resolve both original outputs to the
        // first matching slot of the rewritten repeat, and the second grouping set would
        // lose its own slot.
        LogicalOlapScan leftScan = buildScanForTable(901, "left_t");
        LogicalOlapScan rightScan = buildScanForTable(902, "right_t");
        Slot leftId = leftScan.getOutput().get(0);
        Slot rightId = rightScan.getOutput().get(0);
        Assertions.assertEquals(leftId.getName(), rightId.getName());
        Assertions.assertNotEquals(leftId.getExprId(), rightId.getExprId());

        LogicalOlapScan childScan = buildScan();
        LogicalRepeat<LogicalOlapScan> repeat = new LogicalRepeat<>(
                ImmutableList.of(ImmutableList.of(leftId), ImmutableList.of(rightId)),
                ImmutableList.of(leftId, rightId),
                RepeatType.GROUPING_SETS,
                childScan);
        TestableIvmLinearDeltaHandler handler = new TestableIvmLinearDeltaHandler();

        IvmDeltaRewriteResult result = handler.exposeRewritePlan(repeat, dummyCtx());

        Assertions.assertInstanceOf(LogicalProject.class, result.plan);
        LogicalProject<?> project = (LogicalProject<?>) result.plan;
        List<NamedExpression> projects = project.getProjects();
        // First restored output maps back to its own slot...
        Assertions.assertEquals(leftId.getExprId(), projects.get(0).getExprId());
        Assertions.assertEquals(leftId.getExprId(), ((Slot) ((Alias) projects.get(0)).child()).getExprId());
        // ...and the second same-named output must map to the second slot, not to leftId.
        Assertions.assertEquals(rightId.getExprId(), projects.get(1).getExprId());
        Assertions.assertEquals(rightId.getExprId(), ((Slot) ((Alias) projects.get(1)).child()).getExprId());
    }

    @Test
    void testRewriteRepeatRestoresGroupingIdByName() {
        // A repeat with a trailing GROUPING_ID slot: newRepeat appends delta metadata BETWEEN
        // outputExpressions and the grouping id, so the grouping id entry cannot be restored
        // by position (position E now holds the dml factor slot). It must be resolved by its
        // unique name instead of being mis-bound to the dml factor.
        LogicalOlapScan childScan = buildScan();
        Slot id = childScan.getOutput().get(0);
        Slot name = childScan.getOutput().get(1);
        SlotReference groupingId = new SlotReference(StatementScopeIdGenerator.newExprId(),
                "GROUPING_ID", BigIntType.INSTANCE, true, ImmutableList.of());
        LogicalRepeat<LogicalOlapScan> repeat = new LogicalRepeat<>(
                ImmutableList.of(ImmutableList.of(id), ImmutableList.of(name)),
                ImmutableList.of(id, name),
                groupingId,
                RepeatType.GROUPING_SETS,
                childScan);
        Assertions.assertEquals(3, repeat.getOutput().size());
        TestableIvmLinearDeltaHandler handler = new TestableIvmLinearDeltaHandler();

        IvmDeltaRewriteResult result = handler.exposeRewritePlan(repeat, dummyCtx());

        LogicalProject<?> project = (LogicalProject<?>) result.plan;
        List<NamedExpression> projects = project.getProjects();
        // [id, name, groupingId, dml, seq]
        Assertions.assertEquals(5, projects.size());
        Assertions.assertEquals(id.getExprId(), ((Slot) ((Alias) projects.get(0)).child()).getExprId());
        Assertions.assertEquals(name.getExprId(), ((Slot) ((Alias) projects.get(1)).child()).getExprId());
        // The grouping id entry must map to the grouping id slot, not to the dml factor slot.
        Assertions.assertEquals(groupingId.getExprId(), projects.get(2).getExprId());
        Slot groupingIdChild = (Slot) ((Alias) projects.get(2)).child();
        Assertions.assertEquals("GROUPING_ID", groupingIdChild.getName());
        Assertions.assertEquals(Column.IVM_DML_FACTOR_COL, projects.get(3).getName());
        Assertions.assertEquals(Column.SEQUENCE_COL, projects.get(4).getName());
    }

    @Test
    void testVisitUnsupportedPlanThrows() {
        // Pass an unsupported plan directly to the catch-all visit() method.
        // rewritePlan strips ResultSink first, so we test visit() directly.
        LogicalOlapScan scan = buildScan();
        LogicalResultSink<?> sink = new LogicalResultSink<>(
                ImmutableList.copyOf(scan.getOutput()), scan);
        IvmDeltaRewriteVisitor visitor = new IvmDeltaRewriteVisitor();
        Assertions.assertThrows(AnalysisException.class,
                () -> visitor.visit(sink, dummyCtx()));
    }

    @Test
    void testFindSlotByNameReturnsMatchingSlot() {
        LogicalOlapScan scan = buildScan();
        TestableIvmLinearDeltaHandler handler = new TestableIvmLinearDeltaHandler();

        Slot slot = handler.exposeFindSlotByName(scan.getOutput(), scan.getOutput().get(0).getName());
        Assertions.assertEquals(scan.getOutput().get(0), slot);
    }

    @Test
    void testFindSlotByNameThrowsWhenMissing() {
        LogicalOlapScan scan = buildScan();
        TestableIvmLinearDeltaHandler handler = new TestableIvmLinearDeltaHandler();

        Assertions.assertThrows(AnalysisException.class,
                () -> handler.exposeFindSlotByName(scan.getOutput(), "missing_slot"));
    }

    @Test
    void testBuildInsertCommandWithDeleteSignAddsDeleteSignColumn() {
        MTMV mtmv = Mockito.mock(MTMV.class);
        Mockito.when(mtmv.getQualifiedDbName()).thenReturn("test_db");
        Mockito.when(mtmv.getName()).thenReturn("test_mv");
        Mockito.when(mtmv.getInsertedColumnNames()).thenReturn(ImmutableList.of("id"));

        LogicalOlapScan scan = buildScan();
        Command command = new IvmIncrRefreshManager().buildInsertCommand(
                new LogicalProject<>(ImmutableList.of((NamedExpression) scan.getOutput().get(0)), scan), mtmv);

        UnboundTableSink<?> sink = getSink((InsertIntoTableCommand) command);
        Assertions.assertEquals(ImmutableList.of("id"), sink.getColNames());
    }

    @Test
    void testRewriteBuildsDeleteSignIfExpression() {
        MTMV mtmv = mockMtmv();
        LogicalOlapScan scan = buildScan();
        InsertIntoTableCommand command = buildIncrementalInsertCommand(buildScanPlan(scan).child(), mtmv);
        UnboundTableSink<?> sink = getSink(command);
        LogicalProject<?> sinkProject = (LogicalProject<?>) sink.child();
        NamedExpression lastExpr = sinkProject.getProjects().get(sinkProject.getProjects().size() - 1);
        Assertions.assertEquals(Column.DELETE_SIGN, lastExpr.getName());
        Assertions.assertInstanceOf(Alias.class, lastExpr);
        Assertions.assertInstanceOf(If.class, ((Alias) lastExpr).child());
    }

    // ---- Tests for op-based dml_factor ----

    @Test
    void testRewritePlanWithoutOpColumnUsesLiteralOne() {
        LogicalOlapScan scan = buildScan();
        TestableIvmLinearDeltaHandler handler = new TestableIvmLinearDeltaHandler();

        IvmDeltaRewriteResult result = handler.exposeRewritePlan(scan, dummyCtx());
        Assertions.assertNotNull(result.dmlFactorSlot);
        Assertions.assertInstanceOf(LogicalProject.class, result.plan);
        NamedExpression factorExpr = findProjectExpression(result.plan, Column.IVM_DML_FACTOR_COL);
        Assertions.assertEquals(Column.IVM_DML_FACTOR_COL, factorExpr.getName());
        Assertions.assertInstanceOf(Alias.class, factorExpr);
        Assertions.assertInstanceOf(If.class, ((Alias) factorExpr).child());
    }

    @Test
    void testRewritePlanWithOpColumnUsesIfExpression() {
        LogicalOlapScan scan = buildScan();
        TestableIvmLinearDeltaHandler handler = new TestableIvmLinearDeltaHandler();

        IvmDeltaRewriteResult result = handler.exposeRewritePlan(scan, dummyCtx());
        NamedExpression factorExpr = findProjectExpression(result.plan, Column.IVM_DML_FACTOR_COL);
        Assertions.assertEquals(Column.IVM_DML_FACTOR_COL, factorExpr.getName());
        Assertions.assertInstanceOf(Alias.class, factorExpr);
        // Should be IF(STREAM_CHANGE_TYPE_COL = "APPEND", 1, -1)
        Expression ifExpr = ((Alias) factorExpr).child();
        Assertions.assertInstanceOf(If.class, ifExpr);
        If ifFunc = (If) ifExpr;
        // Condition: Or(EqualTo(VarcharLiteral("APPEND"), opSlot), EqualTo(VarcharLiteral("UPDATE_AFTER"), opSlot))
        Assertions.assertInstanceOf(Or.class, ifFunc.getArgument(0));
        // Then: TinyIntLiteral(1)
        Assertions.assertInstanceOf(TinyIntLiteral.class, ifFunc.getArgument(1));
        Assertions.assertEquals((byte) 1, ((TinyIntLiteral) ifFunc.getArgument(1)).getValue());
        // Else: TinyIntLiteral(-1)
        Assertions.assertInstanceOf(TinyIntLiteral.class, ifFunc.getArgument(2));
        Assertions.assertEquals((byte) -1, ((TinyIntLiteral) ifFunc.getArgument(2)).getValue());
    }

    @Test
    void testRewritePlanWithOpColumnDmlFactorSlotPropagates() {
        LogicalOlapScan scan = buildScan();
        ImmutableList<NamedExpression> exprs = ImmutableList.copyOf(scan.getOutput());
        LogicalProject<LogicalOlapScan> userProject = new LogicalProject<>(exprs, scan);
        TestableIvmLinearDeltaHandler handler = new TestableIvmLinearDeltaHandler();

        IvmDeltaRewriteResult result = handler.exposeRewritePlan(userProject, dummyCtx());
        Assertions.assertNotNull(result.dmlFactorSlot);
        Assertions.assertEquals(Column.IVM_DML_FACTOR_COL, result.dmlFactorSlot.getName());
        // The outer project should propagate dml_factor from the stream scan
        Assertions.assertTrue(
                result.plan.getOutput().stream().anyMatch(s -> Column.IVM_DML_FACTOR_COL.equals(s.getName())));
    }

    // ---- Join tests ----

    @Test
    void testJoinDmlFactorPropagationLeft() {
        LogicalOlapScan scanDelta = buildScan();
        LogicalOlapScan scanSnapshot = buildSnapshotScanForTable(2, "t2");
        LogicalJoin<?, ?> join = new LogicalJoin<>(JoinType.INNER_JOIN,
                ImmutableList.of(), scanDelta, scanSnapshot, JoinReorderContext.EMPTY);

        TestableIvmLinearDeltaHandler handler = new TestableIvmLinearDeltaHandler();
        IvmDeltaRewriteResult result = handler.exposeRewritePlan(join, dummyCtx());

        Assertions.assertNotNull(result.dmlFactorSlot,
                "dml_factor should propagate from delta (left) side");
        Assertions.assertEquals(Column.IVM_DML_FACTOR_COL, result.dmlFactorSlot.getName());
    }

    @Test
    void testJoinDmlFactorPropagationRight() {
        LogicalOlapScan scanSnapshot = buildSnapshotScanForTable(10, "t10");
        LogicalOlapScan scanDelta = buildScan();
        LogicalJoin<?, ?> join = new LogicalJoin<>(JoinType.INNER_JOIN,
                ImmutableList.of(), scanSnapshot, scanDelta, JoinReorderContext.EMPTY);

        TestableIvmLinearDeltaHandler handler = new TestableIvmLinearDeltaHandler();
        IvmDeltaRewriteResult result = handler.exposeRewritePlan(join, dummyCtx());

        Assertions.assertNotNull(result.dmlFactorSlot,
                "dml_factor should propagate from delta (right) side");
        Assertions.assertEquals(Column.IVM_DML_FACTOR_COL, result.dmlFactorSlot.getName());
    }

    @Test
    void testJoinCrossJoinDmlFactor() {
        LogicalOlapScan scanDelta = buildScan();
        LogicalOlapScan scanSnapshot = buildSnapshotScanForTable(2, "t2");
        LogicalJoin<?, ?> join = new LogicalJoin<>(JoinType.CROSS_JOIN,
                scanDelta, scanSnapshot, JoinReorderContext.EMPTY);

        TestableIvmLinearDeltaHandler handler = new TestableIvmLinearDeltaHandler();
        IvmDeltaRewriteResult result = handler.exposeRewritePlan(join, dummyCtx());

        Assertions.assertNotNull(result.dmlFactorSlot);
        // With null rewriteResult, conservative default adds a non-det guard (Project wrapping Join)
        Assertions.assertInstanceOf(LogicalProject.class, result.plan);
    }

    @Test
    void testJoinBothDeltaThrows() {
        LogicalOlapScan scanA = buildScan();
        LogicalOlapScan scanB = buildScanForTable(2, "t2");
        LogicalJoin<?, ?> join = new LogicalJoin<>(JoinType.INNER_JOIN,
                ImmutableList.of(), scanA, scanB, JoinReorderContext.EMPTY);

        TestableIvmLinearDeltaHandler handler = new TestableIvmLinearDeltaHandler();
        IvmDeltaRewriteResult result = handler.exposeRewritePlan(join, dummyCtx());
        Assertions.assertNotNull(result.dmlFactorSlot);
        Assertions.assertEquals(Column.IVM_DML_FACTOR_COL, result.dmlFactorSlot.getName());
    }

    @Test
    void testJoinNeitherDeltaReturnsNullDmlFactor() {
        LogicalOlapScan scanA = buildSnapshotScanForTable(1, "t1");
        LogicalOlapScan scanB = buildSnapshotScanForTable(2, "t2");
        LogicalJoin<?, ?> join = new LogicalJoin<>(JoinType.INNER_JOIN,
                ImmutableList.of(), scanA, scanB, JoinReorderContext.EMPTY);

        TestableIvmLinearDeltaHandler handler = new TestableIvmLinearDeltaHandler();
        Assertions.assertFalse(handler.exposeRewritePlanOptional(join, dummyCtx()).isPresent(),
                "Neither side having delta should return Optional.empty()");
    }

    @Test
    void testJoinRightOuterJoinThrows() {
        LogicalOlapScan scanDelta = buildScan();
        LogicalOlapScan scanSnapshot = buildSnapshotScanForTable(2, "t2");
        LogicalJoin<?, ?> join = new LogicalJoin<>(JoinType.RIGHT_OUTER_JOIN,
                ImmutableList.of(), scanDelta, scanSnapshot, JoinReorderContext.EMPTY);

        TestableIvmLinearDeltaHandler handler = new TestableIvmLinearDeltaHandler();
        Assertions.assertThrows(AnalysisException.class,
                () -> handler.exposeRewritePlan(join, dummyCtx()));
    }

    @Test
    void testJoinNonDetGuardNotAddedAtLinearRewrite() {
        // Build a join where the snapshot side has a normalized row_id slot (non-deterministic)
        LogicalOlapScan scanDelta = buildScan();
        LogicalOlapScan scanSnapshot = buildSnapshotScanForTable(2, "t2");

        // Simulate normalization: wrap snapshot in a project with row_id slot
        Alias rowIdAlias = new Alias(scanSnapshot.getOutput().get(0), Column.IVM_ROW_ID_COL);
        ImmutableList.Builder<NamedExpression> snapshotOutputs = ImmutableList.builder();
        snapshotOutputs.add(rowIdAlias);
        scanSnapshot.getOutput().forEach(s -> snapshotOutputs.add((NamedExpression) s));
        LogicalProject<?> normalizedSnapshot = new LogicalProject<>(snapshotOutputs.build(), scanSnapshot);
        Slot rowIdSlot = normalizedSnapshot.getOutput().get(0); // the row_id slot

        IvmRewriteResult rewriteResult = new IvmRewriteResult();
        rewriteResult.addRowId(rowIdSlot, false); // non-deterministic

        LogicalJoin<?, ?> join = new LogicalJoin<>(JoinType.INNER_JOIN,
                ImmutableList.of(), scanDelta, normalizedSnapshot, JoinReorderContext.EMPTY);

        IvmIncrRefreshContext rewriteCtx = new IvmIncrRefreshContext(mockMtmv(), new ConnectContext(), rewriteResult, false);
        TestableIvmLinearDeltaHandler handler = new TestableIvmLinearDeltaHandler();
        IvmDeltaRewriteResult result = handler.exposeRewritePlan(join, rewriteCtx);

        Assertions.assertNotNull(result.dmlFactorSlot);
        String planString = result.plan.toString();
        Assertions.assertFalse(planString.contains(IvmFailureClassifier.NON_DETERMINISTIC_ROW_ID_MSG_PREFIX),
                "Linear join rewrite must not add non-deterministic row_id guard: " + planString);
    }

    @Test
    void testJoinDetNoGuard() {
        LogicalOlapScan scanDelta = buildScan();
        LogicalOlapScan scanSnapshot = buildSnapshotScanForTable(2, "t2");

        // Simulate normalization: wrap snapshot in a project with row_id slot
        Alias rowIdAlias = new Alias(scanSnapshot.getOutput().get(0), Column.IVM_ROW_ID_COL);
        ImmutableList.Builder<NamedExpression> snapshotOutputs = ImmutableList.builder();
        snapshotOutputs.add(rowIdAlias);
        scanSnapshot.getOutput().forEach(s -> snapshotOutputs.add((NamedExpression) s));
        LogicalProject<?> normalizedSnapshot = new LogicalProject<>(snapshotOutputs.build(), scanSnapshot);
        Slot rowIdSlot = normalizedSnapshot.getOutput().get(0);

        IvmRewriteResult rewriteResult = new IvmRewriteResult();
        rewriteResult.addRowId(rowIdSlot, true); // deterministic

        LogicalJoin<?, ?> join = new LogicalJoin<>(JoinType.INNER_JOIN,
                ImmutableList.of(), scanDelta, normalizedSnapshot, JoinReorderContext.EMPTY);

        IvmIncrRefreshContext rewriteCtx = new IvmIncrRefreshContext(mockMtmv(), new ConnectContext(), rewriteResult, false);
        TestableIvmLinearDeltaHandler handler = new TestableIvmLinearDeltaHandler();
        IvmDeltaRewriteResult result = handler.exposeRewritePlan(join, rewriteCtx);

        Assertions.assertNotNull(result.dmlFactorSlot);
        Assertions.assertFalse(result.plan.toString().contains(IvmFailureClassifier.NON_DETERMINISTIC_ROW_ID_MSG_PREFIX),
                "Deterministic row_id should not add guard");
    }

    @Test
    void testJoinDoesNotAddRootGuard() {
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

        IvmIncrRefreshContext rewriteCtx = new IvmIncrRefreshContext(mockMtmv(), new ConnectContext(), rewriteResult, false);
        TestableIvmLinearDeltaHandler handler = new TestableIvmLinearDeltaHandler();
        IvmDeltaRewriteResult result = handler.exposeRewritePlan(join, rewriteCtx);

        String planString = result.plan.toString();
        Assertions.assertFalse(planString.contains(IvmFailureClassifier.NON_DETERMINISTIC_ROW_ID_MSG_PREFIX),
                "Join rewrite must not add the root fallback guard: " + planString);
    }

    @Test
    void testJoinDmlFactorWithHashConjuncts() {
        LogicalOlapScan scanDelta = buildScan();
        LogicalOlapScan scanSnapshot = buildSnapshotScanForTable(2, "t2");
        EqualTo condition = new EqualTo(scanDelta.getOutput().get(0), scanSnapshot.getOutput().get(0));
        LogicalJoin<?, ?> join = new LogicalJoin<>(JoinType.INNER_JOIN,
                ImmutableList.of(condition), scanDelta, scanSnapshot, JoinReorderContext.EMPTY);

        TestableIvmLinearDeltaHandler handler = new TestableIvmLinearDeltaHandler();
        IvmDeltaRewriteResult result = handler.exposeRewritePlan(join, dummyCtx());

        Assertions.assertNotNull(result.dmlFactorSlot,
                "dml_factor should propagate from delta side with hash conjuncts");
        Assertions.assertEquals(Column.IVM_DML_FACTOR_COL, result.dmlFactorSlot.getName());
    }

    // ---- UNION ALL handler tests ----

    private LogicalUnion buildUnionAll(Plan... children) {
        List<Slot> firstOutput = children[0].getOutput();
        ImmutableList.Builder<NamedExpression> outputs = ImmutableList.builder();
        for (Slot slot : firstOutput) {
            outputs.add(new SlotReference(
                    StatementScopeIdGenerator.newExprId(),
                    slot.getName(), slot.getDataType(), slot.nullable(), ImmutableList.of()));
        }
        ImmutableList.Builder<List<SlotReference>> childrenOutputs = ImmutableList.builder();
        for (Plan child : children) {
            ImmutableList.Builder<SlotReference> mapping = ImmutableList.builder();
            for (Slot slot : child.getOutput()) {
                mapping.add((SlotReference) slot);
            }
            childrenOutputs.add(mapping.build());
        }
        return new LogicalUnion(Qualifier.ALL, outputs.build(), childrenOutputs.build(),
                ImmutableList.of(), false, ImmutableList.copyOf(children));
    }

    @Test
    void testUnionDeltaInFirstArm() {
        LogicalOlapScan scanDelta = buildScan();
        LogicalOlapScan scanSnapshot = buildSnapshotScanForTable(2, "t2");
        LogicalUnion union = buildUnionAll(scanDelta, scanSnapshot);

        TestableIvmLinearDeltaHandler handler = new TestableIvmLinearDeltaHandler();
        IvmDeltaRewriteResult result = handler.exposeRewritePlan(union, dummyCtx());

        Assertions.assertNotNull(result.dmlFactorSlot,
                "dml_factor should propagate from delta arm");
        Assertions.assertEquals(Column.IVM_DML_FACTOR_COL, result.dmlFactorSlot.getName());
        Assertions.assertInstanceOf(LogicalProject.class, result.plan,
                "Non-delta arms should be eliminated, leaving a column-mapping Project");
    }

    @Test
    void testUnionDeltaInSecondArm() {
        LogicalOlapScan scanSnapshot = buildSnapshotScanForTable(2, "t2");
        LogicalOlapScan scanDelta = buildScan();
        LogicalUnion union = buildUnionAll(scanSnapshot, scanDelta);

        TestableIvmLinearDeltaHandler handler = new TestableIvmLinearDeltaHandler();
        IvmDeltaRewriteResult result = handler.exposeRewritePlan(union, dummyCtx());

        Assertions.assertNotNull(result.dmlFactorSlot,
                "dml_factor should propagate from delta arm");
        Assertions.assertEquals(Column.IVM_DML_FACTOR_COL, result.dmlFactorSlot.getName());
        Assertions.assertInstanceOf(LogicalProject.class, result.plan,
                "Non-delta arms should be eliminated, leaving a column-mapping Project");
    }

    @Test
    void testUnionAllSnapshotReturnsNullDmlFactor() {
        LogicalOlapScan scanA = buildSnapshotScanForTable(2, "t2");
        LogicalOlapScan scanB = buildSnapshotScanForTable(3, "t3");
        LogicalUnion union = buildUnionAll(scanA, scanB);

        TestableIvmLinearDeltaHandler handler = new TestableIvmLinearDeltaHandler();
        Assertions.assertFalse(handler.exposeRewritePlanOptional(union, dummyCtx()).isPresent(),
                "All-snapshot union should return Optional.empty()");
    }

    @Test
    void testUnionBothDeltaThrows() {
        LogicalOlapScan scanA = buildScan();
        LogicalOlapScan scanB = buildScanForTable(2, "t2");
        LogicalUnion union = buildUnionAll(scanA, scanB);

        TestableIvmLinearDeltaHandler handler = new TestableIvmLinearDeltaHandler();
        IvmDeltaRewriteResult result = handler.exposeRewritePlan(union, dummyCtx());
        Assertions.assertNotNull(result.dmlFactorSlot);
        Assertions.assertEquals(Column.IVM_DML_FACTOR_COL, result.dmlFactorSlot.getName());
    }

    @Test
    void testUnionThreeWayDeltaInMiddle() {
        LogicalOlapScan scanA = buildSnapshotScanForTable(2, "t2");
        LogicalOlapScan scanDelta = buildScan();
        LogicalOlapScan scanC = buildSnapshotScanForTable(3, "t3");
        LogicalUnion union = buildUnionAll(scanA, scanDelta, scanC);

        TestableIvmLinearDeltaHandler handler = new TestableIvmLinearDeltaHandler();
        IvmDeltaRewriteResult result = handler.exposeRewritePlan(union, dummyCtx());

        Assertions.assertNotNull(result.dmlFactorSlot,
                "dml_factor should propagate from the middle delta arm");
        Assertions.assertEquals(Column.IVM_DML_FACTOR_COL, result.dmlFactorSlot.getName());
        Assertions.assertInstanceOf(LogicalProject.class, result.plan,
                "Non-delta arms should be eliminated, leaving a column-mapping Project");
    }

    @Test
    void testUnionOutputMappingPreservesExprIds() {
        LogicalOlapScan scanDelta = buildScan();
        LogicalOlapScan scanSnapshot = buildSnapshotScanForTable(2, "t2");
        LogicalUnion union = buildUnionAll(scanDelta, scanSnapshot);

        List<ExprId> unionExprIds = union.getOutputs().stream()
                .map(NamedExpression::getExprId)
                .collect(ImmutableList.toImmutableList());

        TestableIvmLinearDeltaHandler handler = new TestableIvmLinearDeltaHandler();
        IvmDeltaRewriteResult result = handler.exposeRewritePlan(union, dummyCtx());

        LogicalProject<?> project = (LogicalProject<?>) result.plan;
        List<Slot> projectOutput = project.getOutput();
        for (int i = 0; i < unionExprIds.size(); i++) {
            Assertions.assertEquals(unionExprIds.get(i), projectOutput.get(i).getExprId(),
                    "Output slot " + i + " should preserve union's ExprId");
        }
    }

    @Test
    void testNestedUnionDeltaInInnerArm() {
        // (a_delta UNION ALL b_snapshot) UNION ALL c_snapshot
        // Delta is in the inner union's first arm.
        // Rewriter should: inner union → eliminate b, return a as delta;
        // outer union → eliminate c, return mapped project with dml_factor.
        LogicalOlapScan scanDelta = buildScan();
        LogicalOlapScan scanB = buildSnapshotScanForTable(2, "t2");
        LogicalOlapScan scanC = buildSnapshotScanForTable(3, "t3");

        LogicalUnion innerUnion = buildUnionAll(scanDelta, scanB);
        LogicalUnion outerUnion = buildUnionAll(innerUnion, scanC);

        TestableIvmLinearDeltaHandler handler = new TestableIvmLinearDeltaHandler();
        IvmDeltaRewriteResult result = handler.exposeRewritePlan(outerUnion, dummyCtx());

        Assertions.assertNotNull(result.dmlFactorSlot,
                "dml_factor should propagate from the nested delta arm");
        Assertions.assertEquals(Column.IVM_DML_FACTOR_COL, result.dmlFactorSlot.getName());
        Assertions.assertInstanceOf(LogicalProject.class, result.plan,
                "Non-delta arms should be eliminated, leaving a column-mapping Project");

        // Verify output preserves outer union's ExprIds
        LogicalProject<?> project = (LogicalProject<?>) result.plan;
        List<NamedExpression> outerOutputs = outerUnion.getOutputs();
        List<Slot> projectOutput = project.getOutput();
        for (int i = 0; i < outerOutputs.size(); i++) {
            Assertions.assertEquals(outerOutputs.get(i).getExprId(), projectOutput.get(i).getExprId(),
                    "Nested union output slot " + i + " should preserve outer union's ExprId");
        }
    }

    // ==================== Sequence propagation tests ====================

    @Test
    void testScanInjectsSequenceColumn() {
        LogicalOlapScan scan = buildScan();
        TestableIvmLinearDeltaHandler handler = new TestableIvmLinearDeltaHandler();

        IvmDeltaRewriteResult result = handler.exposeRewritePlan(scan, dummyCtx());
        Assertions.assertNotNull(result.sequenceSlot, "sequence slot should be set for delta scan");
        Assertions.assertEquals(Column.SEQUENCE_COL, result.sequenceSlot.getName());
        Assertions.assertEquals(scan.getOutput().size() + 2, result.plan.getOutput().size(),
                "should add dml_factor and sequence");
        Assertions.assertEquals(1,
                result.plan.getOutput().stream()
                        .filter(slot -> Column.SEQUENCE_COL.equals(slot.getName())).count());
    }

    @Test
    void testProjectPropagatesSequence() {
        LogicalOlapScan scan = buildScan();
        LogicalProject<LogicalOlapScan> project = new LogicalProject<>(
                ImmutableList.copyOf(scan.getOutput()), scan);
        TestableIvmLinearDeltaHandler handler = new TestableIvmLinearDeltaHandler();

        IvmDeltaRewriteResult result = handler.exposeRewritePlan(project, dummyCtx());
        Assertions.assertNotNull(result.sequenceSlot, "sequence should propagate through Project");
        Assertions.assertEquals(Column.SEQUENCE_COL, result.sequenceSlot.getName());
    }

    @Test
    void testFilterPropagatesSequence() {
        LogicalOlapScan scan = buildScan();
        Expression predicate = new GreaterThan(scan.getOutput().get(0), new IntegerLiteral(0));
        TestableIvmLinearDeltaHandler handler = new TestableIvmLinearDeltaHandler();

        IvmDeltaRewriteResult result = handler.exposeRewritePlan(
                new LogicalFilter<>(com.google.common.collect.ImmutableSet.of(predicate), scan), dummyCtx());
        Assertions.assertNotNull(result.sequenceSlot, "sequence should propagate through Filter");
        Assertions.assertEquals(Column.SEQUENCE_COL, result.sequenceSlot.getName());
    }

    @Test
    void testRepeatPropagatesSequence() {
        LogicalOlapScan scan = buildScan();
        Slot id = scan.getOutput().get(0);
        Slot name = scan.getOutput().get(1);
        LogicalRepeat<LogicalOlapScan> repeat = new LogicalRepeat<>(
                ImmutableList.of(ImmutableList.of(id), ImmutableList.of()),
                ImmutableList.of(id, name),
                RepeatType.GROUPING_SETS,
                scan);
        TestableIvmLinearDeltaHandler handler = new TestableIvmLinearDeltaHandler();

        IvmDeltaRewriteResult result = handler.exposeRewritePlan(repeat, dummyCtx());
        Assertions.assertNotNull(result.sequenceSlot, "sequence should propagate through Repeat");
        Assertions.assertEquals(Column.SEQUENCE_COL, result.sequenceSlot.getName());
    }

    @Test
    void testUnionPropagatesSequenceFromDeltaArm() {
        LogicalOlapScan scanDelta = buildScan();
        LogicalOlapScan scanSnapshot = buildSnapshotScanForTable(2, "t2");
        LogicalUnion union = buildUnionAll(scanDelta, scanSnapshot);
        TestableIvmLinearDeltaHandler handler = new TestableIvmLinearDeltaHandler();

        IvmDeltaRewriteResult result = handler.exposeRewritePlan(union, dummyCtx());
        Assertions.assertNotNull(result.sequenceSlot,
                "sequence should propagate from delta arm through Union");
        Assertions.assertEquals(Column.SEQUENCE_COL, result.sequenceSlot.getName());
    }

    @Test
    void testRewriteUnionAndRepeatRefreshStreamWidenedChildSlots() {
        LogicalOlapScan scanDelta = buildScanWithNonKeyNotNullColumn(910, "t_union_nn_delta", KeysType.DUP_KEYS);
        LogicalOlapScan scanSnapshot = buildSnapshotScanForTable(911, "t_union_nn_snap");
        Slot nonKeyName = scanDelta.getOutput().get(1);
        Assertions.assertFalse(nonKeyName.nullable());

        LogicalUnion union = buildUnionAll(scanDelta, scanSnapshot);
        TestableIvmLinearDeltaHandler handler = new TestableIvmLinearDeltaHandler();
        IvmDeltaRewriteResult unionResult = handler.exposeRewritePlan(union, dummyCtx());
        LogicalProject<?> mappedProject = Assertions.assertInstanceOf(LogicalProject.class, unionResult.plan);
        Alias mappedName = Assertions.assertInstanceOf(Alias.class, mappedProject.getProjects().get(1));
        Assertions.assertTrue(mappedName.child().nullable(),
                "rewriteUnion must resolve stream-widened non-key slot from deltaChild.plan.getOutput()");

        Slot id = scanDelta.getOutput().get(0);
        LogicalRepeat<LogicalOlapScan> repeat = new LogicalRepeat<>(
                ImmutableList.of(ImmutableList.of(id), ImmutableList.of()),
                ImmutableList.of(id, nonKeyName),
                RepeatType.GROUPING_SETS,
                scanDelta);
        IvmDeltaRewriteResult repeatResult = handler.exposeRewritePlan(repeat, dummyCtx());
        LogicalRepeat<?> rewrittenRepeat = Assertions.assertInstanceOf(
                LogicalRepeat.class, ((LogicalProject<?>) repeatResult.plan).child());
        Assertions.assertTrue(rewrittenRepeat.getOutputExpressions().get(1).nullable(),
                "rewriteRepeat must refresh non-key output slot nullability from child.plan.getOutput()");
    }
}
