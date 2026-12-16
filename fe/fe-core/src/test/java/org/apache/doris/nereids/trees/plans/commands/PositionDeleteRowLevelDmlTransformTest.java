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
import org.apache.doris.connector.spi.Connector;
import org.apache.doris.connector.spi.ConnectorMetadata;
import org.apache.doris.connector.spi.ConnectorSession;
import org.apache.doris.connector.spi.ConnectorStatementScope;
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.handle.ConnectorTableHandle;
import org.apache.doris.connector.spi.handle.ConnectorTransaction;
import org.apache.doris.connector.spi.handle.WriteOperation;
import org.apache.doris.connector.spi.pushdown.ConnectorPredicate;
import org.apache.doris.connector.spi.write.ConnectorRowChangeStyle;
import org.apache.doris.datasource.ExternalDatabase;
import org.apache.doris.datasource.plugin.PluginDrivenExternalCatalog;
import org.apache.doris.datasource.plugin.PluginDrivenExternalTable;
import org.apache.doris.nereids.CascadesContext;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.analyzer.Scope;
import org.apache.doris.nereids.analyzer.UnboundOneRowRelation;
import org.apache.doris.nereids.analyzer.UnboundSlot;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.memo.GroupExpression;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.properties.LogicalProperties;
import org.apache.doris.nereids.properties.OrderKey;
import org.apache.doris.nereids.rules.analysis.ExpressionAnalyzer;
import org.apache.doris.nereids.trees.expressions.EqualTo;
import org.apache.doris.nereids.trees.expressions.Exists;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.ScalarSubquery;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.StatementScopeIdGenerator;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLiteral;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.PlanType;
import org.apache.doris.nereids.trees.plans.RelationId;
import org.apache.doris.nereids.trees.plans.commands.insert.BaseExternalTableInsertExecutor;
import org.apache.doris.nereids.trees.plans.commands.insert.PluginDrivenInsertExecutor;
import org.apache.doris.nereids.trees.plans.logical.LogicalCatalogRelation;
import org.apache.doris.nereids.trees.plans.logical.LogicalEmptyRelation;
import org.apache.doris.nereids.trees.plans.logical.LogicalExternalRowLevelDeleteSink;
import org.apache.doris.nereids.trees.plans.logical.LogicalFilter;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.nereids.trees.plans.logical.LogicalProject;
import org.apache.doris.nereids.trees.plans.logical.LogicalQualify;
import org.apache.doris.nereids.trees.plans.logical.LogicalSort;
import org.apache.doris.nereids.trees.plans.physical.PhysicalSink;
import org.apache.doris.planner.DataSink;
import org.apache.doris.planner.PlanFragment;
import org.apache.doris.qe.ConnectContext;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

import java.util.EnumSet;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;

/**
 * Unit tests for {@link PositionDeleteRowLevelDmlTransform} (P6.3-T07c).
 *
 * <p>Covers the genuinely new T07c logic: the registry table-type predicate, the frozen per-op label
 * prefixes (profile/txn parity), the O5-2 synthetic-column exclusion supplied to {@link WriteConstraintExtractor
 * via the iceberg-specific predicate}, and the dormant O5-2 {@code applyWriteConstraint} round-trip. The
 * synthesis/executor/sink delegation had native end-to-end coverage in {@code IcebergDDLAndDMLPlanTest},
 * retired with the P6.6 iceberg cutover (the native arm is no longer reachable).</p>
 */
public class PositionDeleteRowLevelDmlTransformTest {

    private static final long TARGET_ID = 7L;
    private final PositionDeleteRowLevelDmlTransform transform = new PositionDeleteRowLevelDmlTransform();

    private SlotReference slot(TableIf table, String name) {
        return SlotReference.fromColumn(StatementScopeIdGenerator.newExprId(), table,
                new Column(name, ScalarType.INT), ImmutableList.of());
    }

    private Plan filterOver(TableIf table, String columnName) {
        SlotReference slot = slot(table, columnName);
        Set<Expression> conjuncts = ImmutableSet.of(new EqualTo(slot, new IntegerLiteral(1)));
        LogicalEmptyRelation child = new LogicalEmptyRelation(new RelationId(0),
                ImmutableList.of((NamedExpression) slot));
        return new LogicalFilter<>(conjuncts, child);
    }

    /**
     * A {@link PluginDrivenExternalTable} whose connector reports the given row-level DML capabilities.
     * Mirrors {@code InsertOverwriteTableCommandTest.pluginTable} — the established way to exercise the
     * {@code getConnector().getWritePlanProvider(handle).supportedOperations()} probe.
     */
    private static PluginDrivenExternalTable pluginTable(boolean supportsDelete, boolean supportsMerge) {
        return pluginTable(supportsDelete, supportsMerge, ConnectorRowChangeStyle.POSITION_DELETE);
    }

    private static PluginDrivenExternalTable pluginTable(boolean supportsDelete, boolean supportsMerge,
            ConnectorRowChangeStyle style) {
        PluginDrivenExternalTable table = Mockito.mock(PluginDrivenExternalTable.class);
        PluginDrivenExternalCatalog catalog = Mockito.mock(PluginDrivenExternalCatalog.class);
        Connector connector = Mockito.mock(Connector.class);
        Set<WriteOperation> ops = EnumSet.noneOf(WriteOperation.class);
        if (supportsDelete) {
            ops.add(WriteOperation.DELETE);
        }
        if (supportsMerge) {
            ops.add(WriteOperation.MERGE);
        }
        Mockito.when(table.getCatalog()).thenReturn(catalog);
        Mockito.when(catalog.getConnector()).thenReturn(connector);
        Mockito.when(table.getConnectorRowChangeStyle()).thenReturn(style);
        // The row-level DML admission probe now resolves per-handle via the table helper; stub it directly. The
        // catalog -> connector chain is still needed for checkMode (validateRowLevelDmlMode).
        Mockito.when(table.connectorSupportedWriteOperations()).thenReturn(ops);
        return table;
    }

    @Test
    public void handlesPluginDrivenTableByRowLevelDmlCapability() {
        // Position-delete tables are admitted by representation and capability, not a concrete source cast.
        Assertions.assertTrue(transform.handles(pluginTable(true, false)));
        Assertions.assertTrue(transform.handles(pluginTable(false, true)));
        Assertions.assertTrue(transform.handles(pluginTable(true, true)));
        PluginDrivenExternalTable updateOnly = pluginTable(false, false);
        Mockito.when(updateOnly.connectorSupportedWriteOperations())
                .thenReturn(EnumSet.of(WriteOperation.UPDATE));
        Assertions.assertTrue(transform.handles(updateOnly));
        // A plugin connector with neither capability (e.g. jdbc/es) must NOT be admitted,
        // else its row-level DML would route through the iceberg synthesis path.
        Assertions.assertFalse(transform.handles(pluginTable(false, false)));
        // Non-plugin table types and null are never admitted.
        Assertions.assertFalse(transform.handles(Mockito.mock(TableIf.class)));
        Assertions.assertFalse(transform.handles(null));
        Assertions.assertTrue(transform.requiresExternalTableBatchModeDisabled());
    }

    @Test
    public void registryRoutesEachRowChangeRepresentationToItsTransform() {
        PluginDrivenExternalTable changelog = pluginTable(true, true, ConnectorRowChangeStyle.CHANGELOG);
        PluginDrivenExternalTable undeclared = pluginTable(true, false, ConnectorRowChangeStyle.NONE);

        Assertions.assertFalse(transform.handles(changelog));
        Assertions.assertFalse(transform.handles(undeclared));
        Assertions.assertTrue(RowLevelDmlRegistry.find(changelog)
                .orElseThrow(AssertionError::new) instanceof ChangelogRowLevelDmlTransform);
        Assertions.assertThrows(AnalysisException.class, () -> RowLevelDmlRegistry.find(undeclared));
        Assertions.assertTrue(RowLevelDmlRegistry.find(pluginTable(true, true))
                .orElseThrow(AssertionError::new) instanceof PositionDeleteRowLevelDmlTransform);
    }

    /**
     * A {@link PluginDrivenExternalTable} (db1.t1) whose connector resolves to {@code metadata}. Used to
     * drive the post-flip {@link PositionDeleteRowLevelDmlTransform#checkMode} plugin arm, which routes the
     * copy-on-write rejection through the connector's neutral {@code validateRowLevelDmlMode} SPI.
     */
    private static PluginDrivenExternalTable pluginTableWithMetadata(
            ConnectorMetadata metadata, ConnectorSession session) {
        PluginDrivenExternalTable table = Mockito.mock(PluginDrivenExternalTable.class);
        PluginDrivenExternalCatalog catalog = Mockito.mock(PluginDrivenExternalCatalog.class);
        Connector connector = Mockito.mock(Connector.class);
        Mockito.when(table.getCatalog()).thenReturn(catalog);
        Mockito.when(table.getRemoteDbName()).thenReturn("db1");
        Mockito.when(table.getRemoteName()).thenReturn("t1");
        Mockito.when(catalog.getName()).thenReturn("ice_cat");
        Mockito.when(catalog.buildConnectorSession()).thenReturn(session);
        Mockito.when(catalog.getConnector()).thenReturn(connector);
        Mockito.when(connector.getMetadata(session)).thenReturn(metadata);
        Mockito.when(table.connectorSupportedWriteOperations()).thenReturn(
                EnumSet.of(WriteOperation.DELETE, WriteOperation.UPDATE, WriteOperation.MERGE));
        // checkMode now resolves metadata through the per-statement funnel, which reads the session's statement
        // scope; offline tests use NONE (a fresh getMetadata per call, byte-identical to pre-funnel).
        Mockito.when(session.getStatementScope()).thenReturn(ConnectorStatementScope.NONE);
        return table;
    }

    @Test
    public void checkModePluginArmRoutesEachOpToConnectorMode() {
        ConnectorSession session = Mockito.mock(ConnectorSession.class);
        ConnectorMetadata metadata = Mockito.mock(ConnectorMetadata.class);
        ConnectorTableHandle handle = Mockito.mock(ConnectorTableHandle.class);
        Mockito.when(metadata.getTableHandle(session, "db1", "t1")).thenReturn(Optional.of(handle));
        PluginDrivenExternalTable table = pluginTableWithMetadata(metadata, session);

        transform.checkMode(table, RowLevelDmlOp.DELETE);
        transform.checkMode(table, RowLevelDmlOp.UPDATE);
        transform.checkMode(table, RowLevelDmlOp.MERGE);

        // Post-flip: the mode check delegates to the connector SPI on the resolved handle. The neutral op axis
        // must map DELETE->DELETE, UPDATE->UPDATE, MERGE->MERGE so the connector reads the matching
        // write.{delete,update,merge}.mode property. MUTATION: collapsing toWriteOperation to one value -> the
        // wrong property is checked -> these verifies fail.
        Mockito.verify(metadata).validateRowLevelDmlMode(session, handle, WriteOperation.DELETE);
        Mockito.verify(metadata).validateRowLevelDmlMode(session, handle, WriteOperation.UPDATE);
        Mockito.verify(metadata).validateRowLevelDmlMode(session, handle, WriteOperation.MERGE);
    }

    @Test
    public void checkModePluginArmWrapsConnectorRejectionAsAnalysisException() {
        ConnectorSession session = Mockito.mock(ConnectorSession.class);
        ConnectorMetadata metadata = Mockito.mock(ConnectorMetadata.class);
        ConnectorTableHandle handle = Mockito.mock(ConnectorTableHandle.class);
        Mockito.when(metadata.getTableHandle(session, "db1", "t1")).thenReturn(Optional.of(handle));
        Mockito.doThrow(new DorisConnectorException(
                        "Doris does not support DELETE on Iceberg copy-on-write tables."))
                .when(metadata).validateRowLevelDmlMode(session, handle, WriteOperation.DELETE);
        PluginDrivenExternalTable table = pluginTableWithMetadata(metadata, session);

        // The connector throws its own DorisConnectorException; the transform surfaces it as the analysis-time
        // AnalysisException the legacy path threw, preserving the message. MUTATION: dropping the catch/rethrow
        // -> a DorisConnectorException escapes (wrong type) -> red.
        AnalysisException e = Assertions.assertThrows(AnalysisException.class,
                () -> transform.checkMode(table, RowLevelDmlOp.DELETE));
        Assertions.assertTrue(e.getMessage().contains("copy-on-write"), e.getMessage());
    }

    @Test
    public void checkModePluginArmThrowsWhenTableHandleMissing() {
        ConnectorSession session = Mockito.mock(ConnectorSession.class);
        ConnectorMetadata metadata = Mockito.mock(ConnectorMetadata.class);
        Mockito.when(metadata.getTableHandle(session, "db1", "t1")).thenReturn(Optional.empty());
        PluginDrivenExternalTable table = pluginTableWithMetadata(metadata, session);

        AnalysisException e = Assertions.assertThrows(AnalysisException.class,
                () -> transform.checkMode(table, RowLevelDmlOp.DELETE));
        Assertions.assertTrue(e.getMessage().contains("Table not found"), e.getMessage());
    }

    @Test
    public void systemTableLookupCannotDeleteFromTheResolvedBaseTable() {
        PluginDrivenExternalTable table = pluginTable(true, false);
        Mockito.when(table.getName()).thenReturn("orders");
        RowLevelDmlArgs args = RowLevelDmlArgs.forDelete(table, ImmutableList.of("db", "orders$files"), null,
                false, ImmutableList.of(), (LogicalPlan) filterOver(table, "id"));
        AnalysisException error = Assertions.assertThrows(AnalysisException.class,
                () -> transform.synthesize(null, args, RowLevelDmlOp.DELETE));
        Assertions.assertTrue(error.getMessage().contains("system table"));
    }

    @Test
    public void namedOrTemporaryPartitionsCannotFallThroughToAnUnrestrictedDelete() {
        PluginDrivenExternalTable table = pluginTable(true, false);
        LogicalPlan query = (LogicalPlan) filterOver(table, "id");
        for (boolean temporary : new boolean[] {false, true}) {
            RowLevelDmlArgs args = RowLevelDmlArgs.forDelete(table, ImmutableList.of("db", "t"), null,
                    temporary, temporary ? ImmutableList.of() : ImmutableList.of("p1"), query);
            AnalysisException error = Assertions.assertThrows(AnalysisException.class,
                    () -> transform.synthesize(null, args, RowLevelDmlOp.DELETE));
            Assertions.assertTrue(error.getMessage().contains("partition name lists"));
        }
    }

    private static PluginDrivenExternalTable deleteTarget() {
        PluginDrivenExternalTable table = Mockito.mock(PluginDrivenExternalTable.class);
        PluginDrivenExternalTable.WriteSchemaSnapshot writeSchema =
                Mockito.mock(PluginDrivenExternalTable.WriteSchemaSnapshot.class);
        ExternalDatabase database = Mockito.mock(ExternalDatabase.class);
        Mockito.when(table.getDatabase()).thenReturn(database);
        // The DELETE projection and conflict fence must be bound to the same metadata generation.
        Mockito.doReturn(ImmutableList.of(new Column("id", ScalarType.INT))).when(writeSchema).getBaseSchema();
        Mockito.doReturn("uuid-u0/schema-1").when(writeSchema).getWriteMetadataIdentity();
        Mockito.doReturn(writeSchema).when(table).getWriteSchemaSnapshot();
        Mockito.when(table.getId()).thenReturn(TARGET_ID);

        return table;
    }

    @Test
    public void synthesizeDeleteOnPluginTableBuildsSinkTargetingIt() {
        PluginDrivenExternalTable table = deleteTarget();
        LogicalPlan query = (LogicalPlan) filterOver(table, "id");
        RowLevelDmlArgs args = RowLevelDmlArgs.forDelete(table, ImmutableList.of("db", "t"), null,
                false, ImmutableList.of(), query);

        ConnectContext context = Mockito.mock(ConnectContext.class);
        Mockito.when(context.getStatementContext()).thenReturn(new StatementContext());
        LogicalPlan plan = transform.synthesize(context, args, RowLevelDmlOp.DELETE);

        Assertions.assertTrue(plan instanceof LogicalExternalRowLevelDeleteSink, plan.getClass().getName());
        Assertions.assertSame(table, ((LogicalExternalRowLevelDeleteSink<?>) plan).getTargetTable());
        Assertions.assertEquals("uuid-u0/schema-1",
                ((LogicalExternalRowLevelDeleteSink<?>) plan).getBoundWriteMetadataIdentity());
        Mockito.verify(table, Mockito.times(1)).getWriteSchemaSnapshot();
        LogicalProject<?> project = (LogicalProject<?>) plan.child(0);
        Assertions.assertEquals(ImmutableList.of("db", "t", Column.ICEBERG_ROWID_COL),
                ((UnboundSlot) project.getProjects().get(1)).getNameParts());
        RowLevelDmlArgs aliased = RowLevelDmlArgs.forDelete(table, ImmutableList.of("db", "t"), "victim",
                false, ImmutableList.of(), query, true);
        LogicalProject<?> aliasProject = (LogicalProject<?>) transform.synthesize(context, aliased,
                RowLevelDmlOp.DELETE).child(0);
        Assertions.assertEquals(ImmutableList.of("victim", Column.ICEBERG_ROWID_COL),
                ((UnboundSlot) aliasProject.getProjects().get(1)).getNameParts());
    }

    @Test
    public void selfJoinDeleteTargetsOnlyTheNamedAliasAndRejectsDebugMode() {
        DeleteFromUsingCommand command = (DeleteFromUsingCommand) new NereidsParser()
                .parseSingle("DELETE FROM t a USING t b WHERE a.id = b.id + 1");
        RowLevelDmlArgs args = command.rowLevelDmlArgs(deleteTarget());
        Assertions.assertTrue(args.shouldDeduplicateTargetRows());
        ConnectContext context = new ConnectContext();
        context.setStatementContext(new StatementContext());
        LogicalPlan sink = transform.synthesize(context, args, RowLevelDmlOp.DELETE);
        LogicalProject<?> project = (LogicalProject<?>) sink.child(0);
        Assertions.assertEquals(ImmutableList.of("a", Column.ICEBERG_ROWID_COL),
                ((UnboundSlot) project.getProjects().get(1)).getNameParts());

        context.getSessionVariable().setShowHiddenColumns(true);
        AnalysisException error = Assertions.assertThrows(AnalysisException.class, () -> command.run(context, null));
        Assertions.assertTrue(error.getMessage().contains("debug mode"), error::getMessage);
    }

    @Test
    public void rejectOnlyBoundHiddenLocatorsInUserExpressions() {
        PluginDrivenExternalTable table = deleteTarget();
        Column hidden = new Column(Column.ICEBERG_ROWID_COL, ScalarType.BIGINT);
        hidden.setIsVisible(false);
        SlotReference locator = SlotReference.fromColumn(StatementScopeIdGenerator.newExprId(), table,
                hidden, ImmutableList.of("b"));
        SlotReference visible = slot(table, Column.ICEBERG_ROWID_COL).withQualifier(ImmutableList.of("b"));
        LogicalEmptyRelation input = new LogicalEmptyRelation(new RelationId(0), ImmutableList.of(locator));
        UnboundSlot user = new UnboundSlot("b", Column.ICEBERG_ROWID_COL);
        LogicalPlan projection = new LogicalProject<>(ImmutableList.of(user), input);
        LogicalPlan subquery = new LogicalFilter<>(ImmutableSet.of(new EqualTo(
                new IntegerLiteral(1), new ScalarSubquery(projection))), input);
        CascadesContext context = Mockito.mock(CascadesContext.class);
        Mockito.when(context.getStatementContext()).thenReturn(new StatementContext());
        Mockito.when(context.getConnectContext()).thenReturn(new ConnectContext());
        ExpressionAnalyzer hiddenScope = new ExpressionAnalyzer(null, new Scope(ImmutableList.of(locator)),
                context, true, true);
        ExpressionAnalyzer visibleScope = new ExpressionAnalyzer(null, new Scope(ImmutableList.of(visible)),
                context, true, true);
        UnboundOneRowRelation noFrom = new UnboundOneRowRelation(StatementScopeIdGenerator.newRelationId(),
                ImmutableList.of(user));
        for (Plan plan : ImmutableList.of(projection, subquery,
                new LogicalFilter<>(ImmutableSet.of(new Exists(noFrom, false)), input),
                new LogicalQualify<>(ImmutableSet.of(new EqualTo(user, new IntegerLiteral(1))), input),
                new LogicalFilter<>(ImmutableSet.of(new EqualTo(user, new IntegerLiteral(1))), input),
                new LogicalSort<>(ImmutableList.of(new OrderKey(user, true, true)), input))) {
            Plan guarded = ExternalRowLevelDeletePlanBuilder.guardUserQuery(plan, context);
            Expression expression = guarded.getExpressions().get(0);
            if (expression instanceof Exists exists) {
                expression = exists.getQueryPlan().getExpressions().get(0);
            } else if (plan == subquery) {
                expression = ((ScalarSubquery) expression.child(1)).getQueryPlan().getExpressions().get(0);
            }
            Expression reference = expression instanceof EqualTo ? expression.child(0) : expression;
            AnalysisException error = Assertions.assertThrows(AnalysisException.class,
                    () -> hiddenScope.analyze(reference));
            Assertions.assertTrue(error.getMessage().contains(Column.ICEBERG_ROWID_COL), error::getMessage);
            Assertions.assertEquals(visible, visibleScope.analyze(reference));
        }
        Assertions.assertEquals(locator, hiddenScope.analyze(user));
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "DELETE FROM t a USING s b WHERE a.id = b.id LIMIT 2",
            "DELETE FROM t a USING s b WHERE a.id = b.id ORDER BY a.id LIMIT 2",
            "DELETE FROM t a USING s b WHERE a.id = b.id LIMIT 2 OFFSET 1",
            "DELETE FROM t a USING s b WHERE a.id = b.id LIMIT 1, 2",
            "DELETE FROM t a USING s b WHERE a.id = b.id LIMIT 0",
            "WITH s AS (SELECT id FROM u) DELETE FROM t a USING s b WHERE a.id = b.id LIMIT 2",
            "DELETE FROM t a USING UNNEST([1, 2]) b(id) WHERE a.id = b.id LIMIT 2"
    })
    public void rejectTopLevelLimitOnDuplicateProducingDeletes(String sql) {
        AnalysisException error = Assertions.assertThrows(AnalysisException.class, () -> synthesizeDelete(sql));
        Assertions.assertTrue(error.getMessage().contains("cannot combine USING with LIMIT/OFFSET"),
                error::getMessage);
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "DELETE FROM t a USING (SELECT id FROM s LIMIT 2) b WHERE a.id = b.id",
            "WITH s AS (SELECT id FROM u LIMIT 2) DELETE FROM t a USING s b WHERE a.id = b.id",
            "DELETE FROM t WHERE id > 0 LIMIT 2",
            "DELETE FROM t WHERE id > 0 ORDER BY id LIMIT 2",
            "DELETE FROM t LIMIT 0",
            "DELETE FROM t a USING s b WHERE a.id = b.id",
            "DELETE FROM t a USING s b WHERE a.id = b.id ORDER BY a.id",
            "DELETE FROM t a USING UNNEST([1, 2]) b(id) WHERE a.id = b.id"
    })
    public void allowSingleTargetLimitsAndLimitedSources(String sql) {
        Assertions.assertInstanceOf(LogicalExternalRowLevelDeleteSink.class, synthesizeDelete(sql));
    }

    private LogicalPlan synthesizeDelete(String sql) {
        DeleteFromCommand command = (DeleteFromCommand) new NereidsParser().parseSingle(sql);
        ConnectContext context = new ConnectContext();
        context.setStatementContext(new StatementContext());
        return transform.synthesize(context, command.rowLevelDmlArgs(deleteTarget()), RowLevelDmlOp.DELETE);
    }

    @Test
    public void finalizeSinkPluginArmRoutesToConnectorFinalize() {
        // Finalize goes through the connector's single transaction model (no rewritable-delete
        // overlay); the shell routes to PluginDrivenInsertExecutor.finalizeRowLevelDmlSink.
        PluginDrivenInsertExecutor executor = Mockito.mock(PluginDrivenInsertExecutor.class);
        PlanFragment fragment = Mockito.mock(PlanFragment.class);
        DataSink sink = Mockito.mock(DataSink.class);
        PhysicalSink<?> physicalSink = Mockito.mock(PhysicalSink.class);

        transform.finalizeSink(executor, RowLevelDmlOp.DELETE, fragment, sink, physicalSink);

        Mockito.verify(executor).finalizeRowLevelDmlSink(fragment, sink, physicalSink);
    }

    @Test
    public void labelPrefixIsFrozenPerOp() {
        // These are profile/txn-visible and must stay byte-identical to the legacy Iceberg*Command labels.
        PluginDrivenExternalTable table = Mockito.mock(PluginDrivenExternalTable.class);
        Mockito.when(table.getConnectorRowLevelDmlLabelPrefix(WriteOperation.DELETE))
                .thenReturn("iceberg_delete");
        Mockito.when(table.getConnectorRowLevelDmlLabelPrefix(WriteOperation.UPDATE))
                .thenReturn("iceberg_update_merge");
        Mockito.when(table.getConnectorRowLevelDmlLabelPrefix(WriteOperation.MERGE))
                .thenReturn("iceberg_merge_into");
        Assertions.assertEquals("iceberg_delete", transform.labelPrefix(table, RowLevelDmlOp.DELETE));
        Assertions.assertEquals("iceberg_update_merge", transform.labelPrefix(table, RowLevelDmlOp.UPDATE));
        Assertions.assertEquals("iceberg_merge_into", transform.labelPrefix(table, RowLevelDmlOp.MERGE));
    }

    @Test
    public void extractWriteConstraintKeepsRegularTargetColumn() {
        PluginDrivenExternalTable target = Mockito.mock(PluginDrivenExternalTable.class);
        Mockito.when(target.getId()).thenReturn(TARGET_ID);
        Mockito.when(target.getConnectorRowLevelWriteConstraintExcludedColumns())
                .thenReturn(ImmutableSet.of(Column.ICEBERG_ROWID_COL));
        Optional<ConnectorPredicate> result = transform.extractWriteConstraint(filterOver(target, "id"), target);
        Assertions.assertTrue(result.isPresent());
    }

    @Test
    public void extractWriteConstraintExcludesRowIdColumn() {
        // Load-bearing: the synthetic $row_id slot has originalTable == target, so the origin-table check alone
        // would keep it; only the iceberg ICEBERG_EXCLUSION predicate drops it (closes T07b critic BLOCKER).
        PluginDrivenExternalTable target = Mockito.mock(PluginDrivenExternalTable.class);
        Mockito.when(target.getId()).thenReturn(TARGET_ID);
        Mockito.when(target.getConnectorRowLevelWriteConstraintExcludedColumns())
                .thenReturn(ImmutableSet.of(Column.ICEBERG_ROWID_COL));
        Plan plan = filterOver(target, Column.ICEBERG_ROWID_COL);
        Assertions.assertFalse(transform.extractWriteConstraint(plan, target).isPresent());
    }

    @Test
    public void extractWriteConstraintExcludesMetadataColumn() {
        PluginDrivenExternalTable target = Mockito.mock(PluginDrivenExternalTable.class);
        Mockito.when(target.getId()).thenReturn(TARGET_ID);
        Mockito.when(target.getConnectorRowLevelWriteConstraintExcludedColumns())
                .thenReturn(ImmutableSet.of("$partition_spec_id"));
        // "$partition_spec_id" is a position-delete metadata column -> excluded.
        Plan plan = filterOver(target, "$partition_spec_id");
        Assertions.assertFalse(transform.extractWriteConstraint(plan, target).isPresent());
    }

    @Test
    public void applyWriteConstraintPushesToConnectorTransactionWhenPresent() {
        // O5-2 round-trip (D2): when the executor exposes an SPI ConnectorTransaction, the extracted predicate
        // is pushed onto it via applyWriteConstraint. (Reachable only post-P6.6 in production; tested via stub.)
        RowLevelDmlTransform t = Mockito.mock(RowLevelDmlTransform.class);
        BaseExternalTableInsertExecutor executor = Mockito.mock(BaseExternalTableInsertExecutor.class);
        ConnectorTransaction connectorTx = Mockito.mock(ConnectorTransaction.class);
        ConnectorPredicate predicate = Mockito.mock(ConnectorPredicate.class);
        TableIf table = Mockito.mock(TableIf.class);
        Plan analyzedPlan = Mockito.mock(Plan.class);

        Mockito.when(executor.getConnectorTransactionOrNull()).thenReturn(connectorTx);
        Mockito.when(t.extractWriteConstraint(analyzedPlan, table)).thenReturn(Optional.of(predicate));

        RowLevelDmlCommand.applyWriteConstraintIfPresent(t, executor, analyzedPlan, table);

        Mockito.verify(connectorTx).applyWriteConstraint(predicate);
    }

    @Test
    public void applyWriteConstraintIsNoOpOnLegacyTransactionPath() {
        // Dormant today: iceberg DELETE/MERGE run on the legacy IcebergTransaction, so the base executor's
        // getConnectorTransactionOrNull() returns null and the O5-2 path is skipped entirely.
        RowLevelDmlTransform t = Mockito.mock(RowLevelDmlTransform.class);
        BaseExternalTableInsertExecutor executor = Mockito.mock(BaseExternalTableInsertExecutor.class);
        TableIf table = Mockito.mock(TableIf.class);
        Plan analyzedPlan = Mockito.mock(Plan.class);

        Mockito.when(executor.getConnectorTransactionOrNull()).thenReturn(null);

        RowLevelDmlCommand.applyWriteConstraintIfPresent(t, executor, analyzedPlan, table);

        Mockito.verify(t, Mockito.never()).extractWriteConstraint(Mockito.any(), Mockito.any());
    }

    // ─────────────── whole-file metadata-delete fast path ───────────────

    /** A minimal concrete target-table scan: the leaf an analyzed single-table DELETE filters over. */
    private static final class TargetScan extends LogicalCatalogRelation {
        private final List<SlotReference> output;

        TargetScan(TableIf table, List<SlotReference> output) {
            super(new RelationId(0), PlanType.LOGICAL_FILE_SCAN, table, ImmutableList.of("db1"));
            this.output = ImmutableList.copyOf(output);
        }

        @Override
        public List<org.apache.doris.nereids.trees.expressions.Slot> computeOutput() {
            return ImmutableList.copyOf(output);
        }

        @Override
        public LogicalCatalogRelation withRelationId(RelationId relationId) {
            return this;
        }

        @Override
        public LogicalCatalogRelation withTableAlias(String tableAlias) {
            return this;
        }

        @Override
        public Plan withGroupExprLogicalPropChildren(Optional<GroupExpression> groupExpression,
                Optional<LogicalProperties> logicalProperties, List<Plan> children) {
            return this;
        }

        @Override
        public Plan withGroupExpression(Optional<GroupExpression> groupExpression) {
            return this;
        }
    }

    private RowLevelDmlArgs deleteArgs(TableIf table) {
        return RowLevelDmlArgs.forDelete(table, ImmutableList.of("db1", "t1"), null, false,
                ImmutableList.of(), null);
    }

    @Test
    public void deleteUsingMetadataForwardsTheCompletePredicateToTheConnector() {
        ConnectorSession session = Mockito.mock(ConnectorSession.class);
        ConnectorMetadata metadata = Mockito.mock(ConnectorMetadata.class);
        ConnectorTableHandle handle = Mockito.mock(ConnectorTableHandle.class);
        Mockito.when(metadata.getTableHandle(session, "db1", "t1")).thenReturn(Optional.of(handle));
        Mockito.when(metadata.deleteUsingMetadata(
                        Mockito.eq(session), Mockito.eq(handle), Mockito.any(), Mockito.any(), Mockito.any()))
                .thenReturn(OptionalLong.of(3L));
        PluginDrivenExternalTable table = pluginTableWithMetadata(metadata, session);
        SlotReference slot = slot(table, "id");
        Plan plan = new LogicalFilter<>(ImmutableSet.of(new EqualTo(slot, new IntegerLiteral(1))),
                new TargetScan(table, ImmutableList.of(slot)));

        OptionalLong deleted = transform.deleteUsingMetadata(
                Mockito.mock(ConnectContext.class), deleteArgs(table), plan, () -> false);

        Assertions.assertEquals(OptionalLong.of(3L), deleted);
        @SuppressWarnings("unchecked")
        ArgumentCaptor<Optional<org.apache.doris.connector.spi.pushdown.ConnectorExpression>> captor =
                ArgumentCaptor.forClass(Optional.class);
        Mockito.verify(metadata).deleteUsingMetadata(
                Mockito.eq(session), Mockito.eq(handle), captor.capture(), Mockito.any(), Mockito.any());
        Assertions.assertTrue(captor.getValue().isPresent(), "the statement predicate must reach the connector");
        Assertions.assertInstanceOf(org.apache.doris.connector.spi.pushdown.ConnectorComparison.class,
                captor.getValue().get());
    }

    @Test
    public void deleteUsingMetadataStaysOutWhenThePredicateIsNotProvablyComplete() {
        ConnectorSession session = Mockito.mock(ConnectorSession.class);
        ConnectorMetadata metadata = Mockito.mock(ConnectorMetadata.class);
        ConnectorTableHandle handle = Mockito.mock(ConnectorTableHandle.class);
        Mockito.when(metadata.getTableHandle(session, "db1", "t1")).thenReturn(Optional.of(handle));
        PluginDrivenExternalTable table = pluginTableWithMetadata(metadata, session);

        // The leaf is not the target catalog relation, so completeness cannot be proven.
        OptionalLong deleted = transform.deleteUsingMetadata(
                Mockito.mock(ConnectContext.class), deleteArgs(table), filterOver(table, "id"), () -> false);

        Assertions.assertEquals(OptionalLong.empty(), deleted);
        Mockito.verify(metadata, Mockito.never())
                .deleteUsingMetadata(Mockito.any(), Mockito.any(), Mockito.any(), Mockito.any(), Mockito.any());
    }
}
