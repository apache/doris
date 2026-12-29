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
import org.apache.doris.common.util.Util;
import org.apache.doris.datasource.ExternalDatabase;
import org.apache.doris.datasource.ExternalTable;
import org.apache.doris.datasource.plugin.PluginDrivenExternalTable;
import org.apache.doris.nereids.analyzer.UnboundAlias;
import org.apache.doris.nereids.analyzer.UnboundSlot;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.trees.expressions.EqualTo;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.literal.TinyIntLiteral;
import org.apache.doris.nereids.trees.plans.commands.merge.MergeOperation;
import org.apache.doris.nereids.trees.plans.logical.LogicalExternalRowLevelMergeSink;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.nereids.trees.plans.logical.LogicalProject;
import org.apache.doris.nereids.util.Utils;
import org.apache.doris.qe.ConnectContext;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.Maps;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;

/**
 * Merge-plan synthesizer for UPDATE on position-based tables, invoked via
 * PositionDeleteRowLevelDmlTransform.synthesize. The legacy Command execution half
 * was removed as dead code.
 *
 * UPDATE operations are implemented as a single scan + merge sink:
 *   1. Scan rows matching WHERE condition with row_id injected
 *   2. Project operation + row_id + updated columns
 *   3. Merge sink writes position deletes and new data files
 *   4. The connector commits both images atomically
 */
public class ExternalRowLevelUpdatePlanBuilder {

    private final List<EqualTo> assignments;
    private final List<String> nameParts;
    private final String tableAlias;
    private final LogicalPlan logicalQuery;

    /**
     * constructor
     */
    public ExternalRowLevelUpdatePlanBuilder(
            List<String> nameParts,
            String tableAlias,
            List<EqualTo> assignments,
            LogicalPlan logicalQuery) {
        this.nameParts = Utils.copyRequiredList(nameParts);
        this.assignments = Utils.copyRequiredList(assignments);
        this.tableAlias = tableAlias;
        this.logicalQuery = logicalQuery;
    }

    @VisibleForTesting
    LogicalPlan buildMergeProjectPlan(ConnectContext ctx, LogicalPlan logicalQuery,
                                      List<EqualTo> assignments, List<Column> columns, String tableName) {
        Map<String, Expression> colNameToExpression = Maps.newTreeMap(String.CASE_INSENSITIVE_ORDER);
        for (EqualTo equalTo : assignments) {
            List<String> colNameParts = ((UnboundSlot) equalTo.left()).getNameParts();
            UpdateCommand.checkAssignmentColumn(ctx, colNameParts, this.nameParts, this.tableAlias);
            String name = colNameParts.get(colNameParts.size() - 1);
            if (colNameToExpression.put(name, equalTo.right()) != null) {
                throw new AnalysisException("Duplicate UPDATE assignment for column: " + name);
            }
        }
        List<NamedExpression> updateColumns = buildUpdateSelectItems(colNameToExpression, columns, tableName);
        LogicalPlan planWithRowId = RowLevelDmlRowIdUtils.injectRowIdColumn(logicalQuery);
        // A self-join in UPDATE ... FROM exposes a locator on both relations.
        List<String> qualifier = tableAlias == null ? nameParts : ImmutableList.of(tableAlias);
        NamedExpression rowIdColumn = new UnboundSlot(ImmutableList.<String>builder()
                .addAll(qualifier).add(Column.ICEBERG_ROWID_COL).build());
        NamedExpression operationColumn = new UnboundAlias(
                new TinyIntLiteral(MergeOperation.UPDATE_OPERATION_NUMBER),
                MergeOperation.OPERATION_COLUMN);
        List<NamedExpression> projectItems = new ArrayList<>(2 + updateColumns.size());
        projectItems.add(operationColumn);
        projectItems.add(rowIdColumn);
        projectItems.addAll(updateColumns);
        for (Column col : columns) {
            if (col.isReservedPassthrough()) {
                projectItems.add(new UnboundSlot(tableName, col.getName()));
            }
        }
        return new LogicalProject<>(projectItems, planWithRowId);
    }

    // package-visible: the generic RowLevelDmlCommand shell delegates synthesis here.
    LogicalPlan buildMergePlan(ConnectContext ctx, ExternalTable target, Optional<LogicalPlan> cte) {
        String tableName = tableAlias != null
                ? tableAlias
                : Util.getTempTableDisplayName(target.getName());
        List<Column> writeColumns = ConnectorWriteSchemaUtils.pinAndGet(ctx, target);
        // pinAndGet records the identity paired with these request-scoped columns. Capture the sink snapshot
        // afterwards so a cached identity can never fence output bound from a newer connector generation.
        PluginDrivenExternalTable table = (PluginDrivenExternalTable) target;
        PluginDrivenExternalTable.WriteSchemaSnapshot writeSchema = table.getWriteSchemaSnapshot();
        for (EqualTo assignment : assignments) {
            List<String> parts = ((UnboundSlot) assignment.left()).getNameParts();
            ConnectorWriteSchemaUtils.rejectGeneratedAssignment(ctx, table, parts.get(parts.size() - 1));
        }
        List<EqualTo> resolvedAssignments = assignments.stream()
                .map(assignment -> (EqualTo) assignment.withChildren(ImmutableList.of(
                        assignment.left(),
                        ConnectorWriteSchemaUtils.resolveDefaultReferences(
                                assignment.right(), writeColumns, target,
                                ctx, nameParts, tableAlias))))
                .collect(Collectors.toList());
        LogicalPlan queryPlan = buildMergeProjectPlan(
                ctx, logicalQuery, resolvedAssignments, writeColumns, tableName);
        if (cte.isPresent()) {
            // SET subqueries must see the same WITH definitions as FROM and WHERE.
            queryPlan = (LogicalPlan) cte.get().withChildren(queryPlan);
        }

        List<NamedExpression> outputExprs;
        if (!RowLevelDmlRowIdUtils.hasUnboundPlan(queryPlan)) {
            outputExprs = queryPlan.getOutput().stream()
                    .map(NamedExpression.class::cast)
                    .collect(Collectors.toList());
        } else if (queryPlan instanceof LogicalProject) {
            outputExprs = ((LogicalProject<?>) queryPlan).getProjects();
        } else {
            outputExprs = ImmutableList.of();
        }

        return new LogicalExternalRowLevelMergeSink<>(
                (ExternalDatabase) target.getDatabase(),
                target,
                writeSchema.getWriteMetadataIdentity(),
                writeColumns,
                outputExprs,
                true,
                false,
                Optional.empty(),
                Optional.empty(),
                queryPlan);
    }

    @VisibleForTesting
    List<NamedExpression> buildUpdateSelectItems(Map<String, Expression> colNameToExpression,
                                                 List<Column> columns, String tableName) {
        List<NamedExpression> selectItems = new ArrayList<>();
        for (Column column : columns) {
            if (!column.isVisible()) {
                continue;
            }
            if (colNameToExpression.containsKey(column.getName())) {
                Expression expr = colNameToExpression.get(column.getName());
                selectItems.add(expr instanceof UnboundSlot
                        ? ((NamedExpression) expr)
                        : new UnboundAlias(expr));
                colNameToExpression.remove(column.getName());
            } else {
                selectItems.add(new UnboundSlot(tableName, column.getName()));
            }
        }
        if (!colNameToExpression.isEmpty()) {
            throw new AnalysisException("unknown column in assignment list: "
                    + String.join(", ", colNameToExpression.keySet()));
        }
        return selectItems;
    }

}
