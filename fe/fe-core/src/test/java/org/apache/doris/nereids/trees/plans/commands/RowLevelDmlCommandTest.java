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

package org.apache.doris.nereids.trees.plans.commands;

import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.ScalarType;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.common.Status;
import org.apache.doris.common.UserException;
import org.apache.doris.connector.spi.handle.ConnectorTransaction;
import org.apache.doris.connector.spi.pushdown.ConnectorComparison;
import org.apache.doris.connector.spi.pushdown.ConnectorPredicate;
import org.apache.doris.datasource.ExternalDatabase;
import org.apache.doris.datasource.ExternalTable;
import org.apache.doris.datasource.connector.converter.WriteConstraintExtractor;
import org.apache.doris.datasource.plugin.PluginDrivenExternalTable;
import org.apache.doris.nereids.CascadesContext;
import org.apache.doris.nereids.NereidsPlanner;
import org.apache.doris.nereids.PlannerHook;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.analyzer.UnboundSlot;
import org.apache.doris.nereids.trees.expressions.EqualTo;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.StatementScopeIdGenerator;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLiteral;
import org.apache.doris.nereids.trees.plans.JoinType;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.commands.insert.BaseExternalTableInsertExecutor;
import org.apache.doris.nereids.trees.plans.logical.LogicalCatalogRelation;
import org.apache.doris.nereids.trees.plans.logical.LogicalExternalRowLevelMergeSink;
import org.apache.doris.nereids.trees.plans.logical.LogicalFilter;
import org.apache.doris.nereids.trees.plans.logical.LogicalJoin;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.nereids.trees.plans.logical.LogicalProject;
import org.apache.doris.nereids.trees.plans.physical.PhysicalSink;
import org.apache.doris.planner.DataSink;
import org.apache.doris.planner.PlanFragment;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.Coordinator;
import org.apache.doris.qe.SessionVariable;
import org.apache.doris.qe.StmtExecutor;
import org.apache.doris.thrift.TStatusCode;
import org.apache.doris.thrift.TUniqueId;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;
import org.mockito.MockedConstruction;
import org.mockito.Mockito;

import java.util.BitSet;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Pins the begin→finalize guarded window of {@link RowLevelDmlCommand}: {@code beginTransaction} registers
 * the transaction with the transaction manager and the global external-transaction registry, and the
 * executor's own failure handling only takes over at {@code executeSingleInsert} — so any throw in between
 * must route through {@code onFail} (abort + registry cleanup), mirroring {@code InsertIntoTableCommand}'s
 * guarded prepare. Without the guard those registrations leak until FE restart.
 */
public class RowLevelDmlCommandTest {

    private final RowLevelDmlTransform transform = Mockito.mock(RowLevelDmlTransform.class);
    private final BaseExternalTableInsertExecutor executor = Mockito.mock(BaseExternalTableInsertExecutor.class);
    private final StmtExecutor stmtExecutor = Mockito.mock(StmtExecutor.class);
    private final Plan analyzedPlan = Mockito.mock(Plan.class);
    private final TableIf table = Mockito.mock(TableIf.class);
    private final PlanFragment fragment = Mockito.mock(PlanFragment.class);
    private final DataSink dataSink = Mockito.mock(DataSink.class);
    private final PhysicalSink<?> physicalSink = Mockito.mock(PhysicalSink.class);

    private void invoke() {
        RowLevelDmlCommand.beginTransactionAndFinalizeSink(transform, RowLevelDmlOp.DELETE, executor,
                stmtExecutor, analyzedPlan, table, fragment, dataSink, physicalSink);
    }

    @Test
    public void finalizeSinkFailureRollsBackViaOnFail() {
        // finalizeSink throws AFTER beginTransaction registered the txn (the mid-window failure the guard
        // exists for). MUTATION: dropping the catch lets the exception propagate WITHOUT onFail -> the
        // verify below turns red.
        RuntimeException boom = new RuntimeException("finalize boom");
        Mockito.doThrow(boom).when(transform).finalizeSink(executor, RowLevelDmlOp.DELETE,
                fragment, dataSink, physicalSink);

        RuntimeException thrown = Assertions.assertThrows(RuntimeException.class, this::invoke);

        // A RuntimeException is rethrown as-is (not wrapped), mirroring InsertIntoTableCommand.
        Assertions.assertSame(boom, thrown);
        InOrder inOrder = Mockito.inOrder(executor);
        inOrder.verify(executor).beginTransaction();
        inOrder.verify(executor).onFail(boom);
    }

    @Test
    public void nonRuntimeFailureIsWrappedAndRolledBack() {
        // A non-RuntimeException throwable in the window takes the wrap branch: onFail still runs, and the
        // rethrow is IllegalStateException carrying the original as cause (the window's methods declare no
        // checked exceptions, so an Error stands in for the non-runtime lane).
        Error boom = new AssertionError("begin boom");
        Mockito.doThrow(boom).when(executor).beginTransaction();

        IllegalStateException thrown = Assertions.assertThrows(IllegalStateException.class, this::invoke);

        Assertions.assertSame(boom, thrown.getCause());
        Mockito.verify(executor).onFail(boom);
        // beginTransaction itself failed -> nothing further in the window may run.
        Mockito.verify(transform, Mockito.never()).finalizeSink(Mockito.any(), Mockito.any(), Mockito.any(),
                Mockito.any(), Mockito.any());
    }

    @Test
    public void successPathPreparesCoordinatorWithoutRollback() {
        Coordinator coordinator = Mockito.mock(Coordinator.class);
        Mockito.when(executor.getCoordinator()).thenReturn(coordinator);
        Mockito.when(executor.getTxnId()).thenReturn(42L);

        invoke();

        Mockito.verify(coordinator).setTxnId(42L);
        Mockito.verify(executor, Mockito.never()).onFail(Mockito.any());
    }

    @Test
    public void rowLevelDmlCapturesThePreRewriteAnalyzedPlanLocally() {
        // Ordinary statements leave NereidsPlanner.analyzedPlan null. Both write constraints and metadata
        // DELETE consume the local capture without changing EXPLAIN/lineage retention.
        ConnectContext ctx = Mockito.mock(ConnectContext.class);
        StatementContext statementContext = Mockito.mock(StatementContext.class);
        Mockito.when(ctx.getStatementContext()).thenReturn(statementContext);
        AtomicReference<Plan> captured = new AtomicReference<>();

        RowLevelDmlCommand.captureAnalyzedPlan(ctx, captured);

        ArgumentCaptor<PlannerHook> captor = ArgumentCaptor.forClass(PlannerHook.class);
        Mockito.verify(statementContext).addPlannerHook(captor.capture());
        NereidsPlanner planner = Mockito.mock(NereidsPlanner.class);
        CascadesContext cascadesContext = Mockito.mock(CascadesContext.class);
        Plan analyzed = Mockito.mock(Plan.class);
        Mockito.when(planner.getCascadesContext()).thenReturn(cascadesContext);
        Mockito.when(cascadesContext.getRewritePlan()).thenReturn(analyzed);

        captor.getValue().afterAnalyze(planner);

        Assertions.assertSame(analyzed, captured.get());
        Mockito.verify(planner, Mockito.never()).setAnalyzedPlan(Mockito.any());
    }

    @ParameterizedTest
    @EnumSource(RowLevelDmlOp.class)
    public void ordinaryCommandUsesCapturedSinkPlanForConflictScope(RowLevelDmlOp op) throws Exception {
        PluginDrivenExternalTable target = Mockito.mock(PluginDrivenExternalTable.class);
        Mockito.when(target.getId()).thenReturn(7L);
        Mockito.when(target.getName()).thenReturn("t");
        ExternalDatabase database = Mockito.mock(ExternalDatabase.class);
        Mockito.when(target.getDatabase()).thenReturn(database);
        Column column = new Column("id", ScalarType.INT);
        PluginDrivenExternalTable.WriteSchemaSnapshot writeSchema =
                Mockito.mock(PluginDrivenExternalTable.WriteSchemaSnapshot.class);
        Mockito.when(writeSchema.getBaseSchema()).thenReturn(ImmutableList.of(column));
        Mockito.when(writeSchema.getWriteMetadataIdentity()).thenReturn("uuid-u0/schema-1");
        Mockito.when(target.getWriteSchemaSnapshot()).thenReturn(writeSchema);
        Mockito.when(target.getBaseSchema(true)).thenReturn(ImmutableList.of(column));
        SlotReference id = SlotReference.fromColumn(StatementScopeIdGenerator.newExprId(), target,
                column, ImmutableList.of());
        LogicalCatalogRelation scan = Mockito.mock(LogicalCatalogRelation.class);
        Mockito.when(scan.getTable()).thenReturn(target);
        Mockito.when(scan.getAllChildrenTypes()).thenReturn(new BitSet());
        Mockito.when(scan.getOutput()).thenReturn(ImmutableList.of(id));
        Mockito.when(scan.getOutputExprIdSet()).thenReturn(ImmutableSet.of(id.getExprId()));
        Mockito.doReturn(scan).when(scan).accept(Mockito.any(), Mockito.any());
        LogicalPlan query = new LogicalFilter<>(ImmutableSet.of(new EqualTo(id, new IntegerLiteral(1))), scan);
        ConnectContext ctx = Mockito.mock(ConnectContext.class);
        StatementContext statement = new StatementContext();
        Mockito.when(ctx.getStatementContext()).thenReturn(statement);
        Mockito.when(ctx.getSessionVariable()).thenReturn(new SessionVariable());
        Mockito.when(ctx.queryId()).thenReturn(new TUniqueId(1L, 2L));
        RowLevelDmlArgs args;
        LogicalPlan analyzed;
        if (op == RowLevelDmlOp.DELETE) {
            args = RowLevelDmlArgs.forDelete(target, ImmutableList.of("t"), null, false,
                    ImmutableList.of(), query);
            analyzed = new ExternalRowLevelDeletePlanBuilder(ImmutableList.of("t"), null, false,
                    ImmutableList.of(), query).completeQueryPlan(ctx, query, target);
        } else if (op == RowLevelDmlOp.UPDATE) {
            ImmutableList<EqualTo> assignments = ImmutableList.of(
                    new EqualTo(new UnboundSlot("id"), new IntegerLiteral(2)));
            args = RowLevelDmlArgs.forUpdate(target, ImmutableList.of("t"), null, assignments, query);
            analyzed = new ExternalRowLevelUpdatePlanBuilder(ImmutableList.of("t"), null, assignments, query)
                    .buildMergePlan(ctx, query, assignments, target);
        } else {
            SlotReference sourceId = id.withExprId(StatementScopeIdGenerator.newExprId());
            LogicalCatalogRelation source = Mockito.mock(LogicalCatalogRelation.class);
            TableIf sourceTable = Mockito.mock(TableIf.class);
            Mockito.when(source.getTable()).thenReturn(sourceTable);
            Mockito.when(source.getAllChildrenTypes()).thenReturn(new BitSet());
            Mockito.when(source.getOutput()).thenReturn(ImmutableList.of(sourceId));
            LogicalPlan matching = new LogicalJoin<>(JoinType.INNER_JOIN,
                    ImmutableList.of(new EqualTo(id, sourceId)), scan, source, null);
            analyzed = new LogicalExternalRowLevelMergeSink<>(database, target, ImmutableList.of(column),
                    ImmutableList.of(id), true, Optional.empty(), Optional.empty(),
                    new LogicalProject<>(ImmutableList.of(id), matching));
            args = RowLevelDmlArgs.forMerge(target, ImmutableList.of("t"), Optional.empty(), Optional.empty(),
                    query, null, ImmutableList.of(), ImmutableList.of());
        }
        Mockito.when(transform.synthesize(ctx, args, op)).thenReturn(analyzed);
        Mockito.when(transform.deleteUsingMetadata(Mockito.eq(ctx), Mockito.eq(args), Mockito.any(), Mockito.any()))
                .thenReturn(OptionalLong.empty());
        Mockito.doReturn(physicalSink).when(transform).requirePhysicalSink(Mockito.any(), Mockito.eq(op));
        Mockito.when(transform.newExecutor(Mockito.eq(ctx), Mockito.eq(target), Mockito.anyString(),
                Mockito.any(), Mockito.eq(false), Mockito.eq(op))).thenReturn(executor);
        Mockito.when(fragment.getSink()).thenReturn(dataSink);
        Mockito.when(executor.getCoordinator()).thenReturn(Mockito.mock(Coordinator.class));
        ConnectorTransaction transaction = Mockito.mock(ConnectorTransaction.class);
        Mockito.when(executor.getConnectorTransactionOrNull()).thenReturn(transaction);
        Mockito.when(transform.extractWriteConstraint(Mockito.any(), Mockito.eq(target)))
                .thenAnswer(invocation -> WriteConstraintExtractor.extract(invocation.getArgument(0), 7L, slot -> false));
        try (MockedConstruction<NereidsPlanner> planners = Mockito.mockConstruction(NereidsPlanner.class,
                (planner, mockContext) -> {
                    CascadesContext cascades = Mockito.mock(CascadesContext.class);
                    Mockito.when(planner.getCascadesContext()).thenReturn(cascades);
                    Mockito.when(cascades.getRewritePlan()).thenReturn(analyzed);
                    Mockito.when(planner.getFragments()).thenReturn(ImmutableList.of(fragment));
                    Mockito.doAnswer(invocation -> {
                        statement.getPlannerHooks().forEach(hook -> hook.afterAnalyze(planner));
                        return null;
                    }).when(planner).plan(Mockito.any(), Mockito.any());
                })) {
            new RowLevelDmlCommand(transform, args, op).run(ctx, stmtExecutor);
            if (op == RowLevelDmlOp.MERGE) {
                Mockito.verify(transaction, Mockito.never()).applyWriteConstraint(Mockito.any());
            } else {
                ArgumentCaptor<ConnectorPredicate> constraint = ArgumentCaptor.forClass(ConnectorPredicate.class);
                Mockito.verify(transaction).applyWriteConstraint(constraint.capture());
                Assertions.assertEquals(op == RowLevelDmlOp.DELETE, constraint.getValue().isRowLocalDelete());
                Assertions.assertEquals(ConnectorComparison.Operator.EQ,
                        ((ConnectorComparison) constraint.getValue().getExpression()).getOperator());
            }
            Mockito.verify(executor).executeSingleInsert(stmtExecutor);
            Mockito.verify(planners.constructed().get(0), Mockito.never()).setAnalyzedPlan(Mockito.any());
            if (op == RowLevelDmlOp.DELETE) {
                Mockito.verify(transform).deleteUsingMetadata(Mockito.eq(ctx), Mockito.eq(args),
                        Mockito.same(analyzed), Mockito.any());
            }
        }
    }

    @Test
    public void onlyADeleteMarksItsTargetAsWritingNoRowValues() {
        // Every row-level DML pins the target's writer schema, a DELETE for its delete sink. Only the DELETE writes
        // no row values, so only its target is marked and keeps DEFAULT(column) off the write-only defaults.
        ExternalTable target = Mockito.mock(ExternalTable.class);
        Mockito.when(target.getId()).thenReturn(7L);
        StatementContext statementContext = new StatementContext();
        ConnectContext ctx = Mockito.mock(ConnectContext.class);
        Mockito.when(ctx.getStatementContext()).thenReturn(statementContext);

        new RowLevelDmlCommand(transform, RowLevelDmlArgs.forUpdate(target, ImmutableList.of("t"), null,
                ImmutableList.of(), null), RowLevelDmlOp.UPDATE).getExplainPlan(ctx);
        Assertions.assertFalse(statementContext.isConnectorDeleteTarget(7L));

        new RowLevelDmlCommand(transform, RowLevelDmlArgs.forDelete(target, ImmutableList.of("t"), null, false,
                ImmutableList.of(), null), RowLevelDmlOp.DELETE).getExplainPlan(ctx);
        Assertions.assertTrue(statementContext.isConnectorDeleteTarget(7L));
    }

    @Test
    public void retainedCancellationIsReplayedBeforeTheMetadataDelete() {
        // The row-level path replays the retained cancellation when the coordinator is published. The metadata
        // branch has no coordinator, so it must replay it explicitly before any remote mutation.
        StmtExecutor stmtExecutor = Mockito.mock(StmtExecutor.class);
        Mockito.when(stmtExecutor.getPendingCancelReason())
                .thenReturn(new Status(TStatusCode.CANCELLED, "query was killed"));

        UserException thrown = Assertions.assertThrows(UserException.class,
                () -> RowLevelDmlCommand.throwIfCancelled(stmtExecutor));

        Assertions.assertTrue(thrown.getMessage().contains("query was killed"), thrown.getMessage());
    }
}
