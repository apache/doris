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
import org.apache.doris.catalog.PrimitiveType;
import org.apache.doris.catalog.ScalarType;
import org.apache.doris.common.FeConstants;
import org.apache.doris.datasource.ExternalDatabase;
import org.apache.doris.datasource.plugin.PluginDrivenExternalTable;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.analyzer.UnboundAlias;
import org.apache.doris.nereids.analyzer.UnboundSlot;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.trees.expressions.Cast;
import org.apache.doris.nereids.trees.expressions.EqualTo;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLiteral;
import org.apache.doris.nereids.trees.expressions.literal.Literal;
import org.apache.doris.nereids.trees.plans.RelationId;
import org.apache.doris.nereids.trees.plans.commands.merge.MergeOperation;
import org.apache.doris.nereids.trees.plans.logical.LogicalExternalRowLevelMergeSink;
import org.apache.doris.nereids.trees.plans.logical.LogicalOneRowRelation;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.nereids.trees.plans.logical.LogicalProject;
import org.apache.doris.qe.ConnectContext;

import com.google.common.collect.ImmutableList;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.mockito.InOrder;
import org.mockito.Mockito;

import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;

public class ExternalRowLevelUpdatePlanBuilderTest {

    @BeforeAll
    public static void setUp() {
        FeConstants.runningUnitTest = true;
    }

    @AfterEach
    public void tearDown() {
        ConnectContext.remove();
    }

    @Test
    public void testBuildMergeProjectPlanProjectsRowId() {
        ConnectContext ctx = new ConnectContext();
        // Writer schemas are pinned per statement in production; the focused builder test needs the same scope.
        ctx.setStatementContext(new StatementContext());
        ctx.setThreadLocalInfo();
        LogicalPlan basePlan = new LogicalOneRowRelation(new RelationId(0),
                ImmutableList.of(new UnboundAlias(new IntegerLiteral(1), "dummy")));
        ExternalRowLevelUpdatePlanBuilder command = new ExternalRowLevelUpdatePlanBuilder(
                ImmutableList.of("test_catalog", "test_db", "test_table"),
                null,
                ImmutableList.of(),
                basePlan);

        List<Column> columns = ImmutableList.of(new Column("c1", ScalarType.createType(PrimitiveType.INT)));
        LogicalPlan plan = command.buildMergeProjectPlan(
                ctx, basePlan, ImmutableList.of(), columns, "t", RowLevelAssignments.DEFAULT);
        Assertions.assertTrue(plan instanceof LogicalProject);
        List<NamedExpression> projects = ((LogicalProject<?>) plan).getProjects();
        Assertions.assertEquals(3, projects.size());
        boolean hasOperation = false;
        boolean hasRowId = false;
        boolean hasC1 = false;
        for (NamedExpression project : projects) {
            if (project instanceof UnboundAlias
                    && project.toString().contains(MergeOperation.OPERATION_COLUMN)) {
                hasOperation = true;
            }
            if (project instanceof UnboundSlot
                    && ImmutableList.of("test_catalog", "test_db", "test_table", Column.ICEBERG_ROWID_COL)
                            .equals(((UnboundSlot) project).getNameParts())) {
                hasRowId = true;
            }
            if (project instanceof UnboundSlot
                    && "c1".equalsIgnoreCase(((UnboundSlot) project).getNameParts().get(
                    ((UnboundSlot) project).getNameParts().size() - 1))) {
                hasC1 = true;
            }
        }
        Assertions.assertTrue(hasOperation);
        Assertions.assertTrue(hasRowId);
        Assertions.assertTrue(hasC1);
    }

    @Test
    public void updateUsesTargetAliasAndRejectsDuplicateAssignments() {
        ConnectContext ctx = new ConnectContext();
        LogicalPlan input = new LogicalOneRowRelation(new RelationId(0),
                ImmutableList.of(new UnboundAlias(new IntegerLiteral(1), "dummy")));
        ExternalRowLevelUpdatePlanBuilder builder = new ExternalRowLevelUpdatePlanBuilder(
                ImmutableList.of("db", "tbl"), "dest", ImmutableList.of(), input);
        List<Column> columns = ImmutableList.of(new Column("c1", ScalarType.createType(PrimitiveType.INT)));
        EqualTo assignment = new EqualTo(new UnboundSlot("c1"), new IntegerLiteral(1));
        LogicalProject<?> project = (LogicalProject<?>) builder.buildMergeProjectPlan(
                ctx, input, ImmutableList.of(assignment), columns, "dest", RowLevelAssignments.DEFAULT);
        Assertions.assertFalse(project.getProjects().get(2).anyMatch(e -> e instanceof Cast));
        Assertions.assertEquals(ImmutableList.of("dest", Column.ICEBERG_ROWID_COL),
                ((UnboundSlot) project.getProjects().get(1)).getNameParts());
        EqualTo duplicate = new EqualTo(new UnboundSlot("C1"), new IntegerLiteral(2));
        AnalysisException error = Assertions.assertThrows(AnalysisException.class,
                () -> builder.buildMergeProjectPlan(ctx, input, ImmutableList.of(assignment, duplicate),
                        columns, "dest", RowLevelAssignments.DEFAULT));
        Assertions.assertTrue(error.getMessage().contains("Duplicate UPDATE assignment"));
    }

    @Test
    public void updateSinkCarriesNoSqlMergeCardinalityRequirement() {
        // #66112: UPDATE and SQL MERGE INTO synthesize the SAME sink, so the statement kind has to be
        // stamped onto the sink here -- it is the last place that knows it. UPDATE must stamp false: it has
        // no one-source-row rule, and stamping true would both reject legal UPDATEs at the BE and force the
        // merge distribution even when enable_strict_consistency_dml is off.
        ConnectContext ctx = new ConnectContext();
        // Writer schemas are pinned per statement in production; the focused builder test needs the same scope.
        ctx.setStatementContext(new StatementContext());
        ctx.setThreadLocalInfo();
        LogicalPlan basePlan = new LogicalOneRowRelation(new RelationId(0),
                ImmutableList.of(new UnboundAlias(new IntegerLiteral(1), "dummy")));
        ExternalRowLevelUpdatePlanBuilder builder = new ExternalRowLevelUpdatePlanBuilder(
                ImmutableList.of("test_catalog", "test_db", "test_table"), null, ImmutableList.of(), basePlan);

        PluginDrivenExternalTable table = Mockito.mock(PluginDrivenExternalTable.class);
        PluginDrivenExternalTable.WriteSchemaSnapshot writeSchema =
                Mockito.mock(PluginDrivenExternalTable.WriteSchemaSnapshot.class);
        Column data = new Column("c1", ScalarType.createType(PrimitiveType.INT));
        Mockito.when(table.getName()).thenReturn("test_table");
        Mockito.doReturn(Mockito.mock(ExternalDatabase.class)).when(table).getDatabase();
        Mockito.doReturn(ImmutableList.of(data)).when(writeSchema).getBaseSchema();
        Mockito.doReturn("uuid-u0/schema-1").when(writeSchema).getWriteMetadataIdentity();
        Mockito.doReturn(writeSchema).when(table).getWriteSchemaSnapshot();
        Mockito.doReturn(Optional.of(ImmutableList.of(data)))
                .when(table).resolveWriteColumns(Optional.empty());

        LogicalPlan plan = builder.buildMergePlan(ctx, basePlan, ImmutableList.of(), table);

        Assertions.assertTrue(plan instanceof LogicalExternalRowLevelMergeSink);
        Assertions.assertFalse(((LogicalExternalRowLevelMergeSink<?>) plan).isRequireMergeCardinalityCheck(),
                "UPDATE must not request the SQL MERGE cardinality validation");
        // Projection, sink metadata, and the conflict fence must share one schema generation.
        Assertions.assertEquals("uuid-u0/schema-1",
                ((LogicalExternalRowLevelMergeSink<?>) plan).getBoundWriteMetadataIdentity());
        // The snapshot identity must be read only after resolving the request-scoped writer columns.
        InOrder metadataOrder = Mockito.inOrder(table);
        metadataOrder.verify(table).resolveWriteColumns(Optional.empty());
        metadataOrder.verify(table).getWriteSchemaSnapshot();
    }

    @Test
    public void updateKeepsUnassignedTargetValuesInsteadOfInjectingWriteDefaults() {
        // UPDATE rewrites only the assigned columns. An unassigned column keeps the target row's value even when the
        // pinned writer schema gives it a write default; write defaults only fill values a write leaves out.
        ConnectContext ctx = new ConnectContext();
        ctx.setStatementContext(new StatementContext());
        ctx.setThreadLocalInfo();
        LogicalPlan basePlan = new LogicalOneRowRelation(new RelationId(0),
                ImmutableList.of(new UnboundAlias(new IntegerLiteral(1), "dummy")));
        ExternalRowLevelUpdatePlanBuilder builder = new ExternalRowLevelUpdatePlanBuilder(
                ImmutableList.of("test_catalog", "test_db", "test_table"), null, ImmutableList.of(), basePlan);
        Column assigned = new Column("c1", ScalarType.createType(PrimitiveType.INT));
        assigned.setConnectorDefaultValueSql("4141");
        Column unassigned = new Column("c2", ScalarType.createType(PrimitiveType.INT));
        unassigned.setConnectorDefaultValueSql("4242");
        PluginDrivenExternalTable table = Mockito.mock(PluginDrivenExternalTable.class);
        PluginDrivenExternalTable.WriteSchemaSnapshot writeSchema =
                Mockito.mock(PluginDrivenExternalTable.WriteSchemaSnapshot.class);
        Mockito.when(table.getName()).thenReturn("test_table");
        Mockito.doReturn(Mockito.mock(ExternalDatabase.class)).when(table).getDatabase();
        Mockito.doReturn(writeSchema).when(table).getWriteSchemaSnapshot();
        Mockito.doReturn(Optional.of(ImmutableList.of(assigned, unassigned)))
                .when(table).resolveWriteColumns(Optional.empty());
        Mockito.when(table.requiresStrictRowLevelAssignments()).thenReturn(true);

        LogicalPlan plan = builder.buildMergePlan(ctx, basePlan,
                ImmutableList.of(new EqualTo(new UnboundSlot("c1"), new IntegerLiteral(1))), table);

        List<NamedExpression> outputs = ((LogicalProject<?>) plan.child(0)).getProjects();
        Cast assignment = Assertions.assertInstanceOf(Cast.class, outputs.get(2).child(0));
        Assertions.assertTrue(assignment.isStrict());
        Assertions.assertInstanceOf(UnboundSlot.class, outputs.get(3));
        Assertions.assertTrue(outputs.stream().anyMatch(output -> output instanceof UnboundSlot
                && "c2".equalsIgnoreCase(((UnboundSlot) output).getNameParts().get(
                        ((UnboundSlot) output).getNameParts().size() - 1))), outputs.toString());
        Assertions.assertFalse(outputs.stream().anyMatch(output -> output.anyMatch(expression ->
                expression instanceof Literal && (((Literal) expression).getStringValue().equals("4141")
                        || ((Literal) expression).getStringValue().equals("4242")))), outputs.toString());
    }

    @Test
    public void testBuildUpdateSelectItemsSkipsHiddenColumns() {
        ExternalRowLevelUpdatePlanBuilder command = new ExternalRowLevelUpdatePlanBuilder(
                ImmutableList.of("test_catalog", "test_db", "test_table"),
                "t",
                ImmutableList.of(),
                new LogicalOneRowRelation(new RelationId(1),
                        ImmutableList.of(new UnboundAlias(new IntegerLiteral(1), "dummy"))));

        Map<String, org.apache.doris.nereids.trees.expressions.Expression> assignments =
                new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        assignments.put("c1", new IntegerLiteral(1));

        Column col1 = new Column("c1", ScalarType.createType(PrimitiveType.INT));
        Column hidden = new Column(Column.ICEBERG_ROWID_COL, ScalarType.createStringType());
        hidden.setIsVisible(false);
        Column col2 = new Column("c2", ScalarType.createType(PrimitiveType.INT));
        List<Column> columns = Arrays.asList(col1, hidden, col2);

        List<NamedExpression> selectItems = command.buildUpdateSelectItems(
                assignments, columns, "t", RowLevelAssignments.DEFAULT);
        Assertions.assertEquals(2, selectItems.size());

        boolean hasRowId = selectItems.stream()
                .filter(UnboundSlot.class::isInstance)
                .map(UnboundSlot.class::cast)
                .anyMatch(slot -> Column.ICEBERG_ROWID_COL.equals(slot.getNameParts().get(0)));
        Assertions.assertFalse(hasRowId);

        boolean hasC2Slot = selectItems.stream()
                .filter(UnboundSlot.class::isInstance)
                .map(UnboundSlot.class::cast)
                .anyMatch(slot -> "c2".equalsIgnoreCase(
                        slot.getNameParts().get(slot.getNameParts().size() - 1)));
        Assertions.assertTrue(hasC2Slot);
    }
}
