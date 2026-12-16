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
import org.apache.doris.datasource.ExternalDatabase;
import org.apache.doris.datasource.ExternalTable;
import org.apache.doris.datasource.plugin.PluginDrivenExternalTable;
import org.apache.doris.nereids.CascadesContext;
import org.apache.doris.nereids.NereidsPlanner;
import org.apache.doris.nereids.PlannerHook;
import org.apache.doris.nereids.analyzer.UnboundAlias;
import org.apache.doris.nereids.analyzer.UnboundOneRowRelation;
import org.apache.doris.nereids.analyzer.UnboundSlot;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.rules.Rule;
import org.apache.doris.nereids.rules.analysis.ExpressionAnalyzer;
import org.apache.doris.nereids.rules.expression.ExpressionRewrite;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.StatementScopeIdGenerator;
import org.apache.doris.nereids.trees.expressions.SubqueryExpr;
import org.apache.doris.nereids.trees.expressions.literal.TinyIntLiteral;
import org.apache.doris.nereids.trees.expressions.visitor.ExpressionVisitor;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.commands.merge.MergeOperation;
import org.apache.doris.nereids.trees.plans.logical.LogicalCTE;
import org.apache.doris.nereids.trees.plans.logical.LogicalExternalRowLevelDeleteSink;
import org.apache.doris.nereids.trees.plans.logical.LogicalJoin;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.nereids.trees.plans.logical.LogicalProject;
import org.apache.doris.nereids.trees.plans.logical.LogicalQualify;
import org.apache.doris.nereids.trees.plans.logical.LogicalSubQueryAlias;
import org.apache.doris.nereids.trees.plans.logical.LogicalUsingJoin;
import org.apache.doris.nereids.util.Utils;
import org.apache.doris.qe.ConnectContext;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;

import java.util.List;
import java.util.Optional;

/** Projects the operation and a connector-defined row locator for each matching target row. */
public class ExternalRowLevelDeletePlanBuilder {

    private static final List<Rule> GUARD_RULES = new ExpressionRewrite(
            (expr, ctx) -> guardExpression(expr, ctx.cascadesContext)).buildRules();

    protected final List<String> nameParts;
    protected final String tableAlias;
    protected final boolean isTempPart;
    protected final List<String> partitions;
    protected final LogicalPlan logicalQuery;

    /**
     * constructor
     */
    public ExternalRowLevelDeletePlanBuilder(
            List<String> nameParts,
            String tableAlias,
            boolean isTempPart,
            List<String> partitions,
            LogicalPlan logicalQuery) {
        this.nameParts = Utils.copyRequiredList(nameParts);
        this.tableAlias = tableAlias;
        this.isTempPart = isTempPart;
        this.partitions = Utils.copyRequiredList(partitions);
        this.logicalQuery = logicalQuery;
    }

    /**
     * Complete the query plan by adding necessary columns for position delete operation.
     * Select $row_id (file_path, row_position, partition info).
     */
    // package-visible: the generic RowLevelDmlCommand shell delegates synthesis here.
    LogicalPlan completeQueryPlan(ConnectContext ctx, LogicalPlan logicalQuery,
                                         ExternalTable targetTable) {
        // The row shape and conflict fence must come from one cache generation; otherwise a replacement
        // between planning and beginWrite could become the new baseline instead of aborting the stale DELETE.
        PluginDrivenExternalTable.WriteSchemaSnapshot writeSchema =
                ((PluginDrivenExternalTable) targetTable).getWriteSchemaSnapshot();
        LogicalPlan queryPlan = buildPositionDeletePlan(logicalQuery, targetTable);

        // Convert output to NamedExpression list
        List<NamedExpression> outputExprs;
        if (!RowLevelDmlRowIdUtils.hasUnboundPlan(queryPlan)) {
            outputExprs = queryPlan.getOutput().stream()
                    .map(slot -> (NamedExpression) slot)
                    .collect(java.util.stream.Collectors.toList());
        } else if (queryPlan instanceof LogicalProject) {
            outputExprs = ((LogicalProject<?>) queryPlan).getProjects();
        } else {
            outputExprs = ImmutableList.of();
        }

        // Wrap query plan with LogicalExternalRowLevelDeleteSink
        LogicalExternalRowLevelDeleteSink<LogicalPlan> deleteSink = new LogicalExternalRowLevelDeleteSink<>(
                (ExternalDatabase) targetTable.getDatabase(),
                targetTable,
                writeSchema.getWriteMetadataIdentity(),
                ConnectorWriteSchemaUtils.pinAndGet(ctx, targetTable),  // cols
                outputExprs,  // outputExprs
                Optional.empty(),  // groupExpression
                Optional.empty(),  // logicalProperties
                queryPlan  // child
        );

        ctx.getStatementContext().addPlannerHook(new PlannerHook() {
            @Override
            public void beforeAnalyze(NereidsPlanner planner) {
                CascadesContext context = planner.getCascadesContext();
                if (context.getRewritePlan() instanceof LogicalExternalRowLevelDeleteSink<?> sink) {
                    // Only mark user references below the generated target projection. Subquery folding
                    // can discard them before afterAnalyze, and Apply/UNNEST can introduce passthrough slots.
                    Plan project = sink.child();
                    Plan guarded = guardUserQuery(project.child(0), context);
                    if (guarded != project.child(0)) {
                        context.setRewritePlan(sink.withChildren(project.withChildren(guarded)));
                    }
                }
            }
        });
        return deleteSink;
    }

    static Plan guardUserQuery(Plan query, CascadesContext context) {
        return query.rewriteUp(plan -> {
            if (plan instanceof LogicalCTE<?> cte) {
                List<LogicalSubQueryAlias<Plan>> queries = cte.getAliasQueries().stream()
                        .map(alias -> (LogicalSubQueryAlias<Plan>) guardUserQuery(alias, context))
                        .collect(ImmutableList.toImmutableList());
                return new LogicalCTE<>(cte.isRecursive(), queries, cte.child());
            }
            if (plan.getExpressions().stream().noneMatch(expr -> expr.anyMatch(node ->
                    node instanceof SubqueryExpr || (node instanceof UnboundSlot slot && isLocatorName(slot))))) {
                return plan;
            }
            // The generic join rewrite needs bound child outputs to classify hash conjuncts.
            // At this point the parser keeps ON conditions in otherJoinConjuncts.
            if (plan instanceof LogicalJoin<?, ?> join) {
                return join.withJoinConjuncts(join.getHashJoinConjuncts(), join.getOtherJoinConjuncts().stream()
                        .map(expr -> guardExpression(expr, context)).collect(ImmutableList.toImmutableList()),
                        join.getJoinReorderContext());
            }
            // The following nodes disappear during binding and have no ExpressionRewrite rule.
            if (plan instanceof LogicalUsingJoin<?, ?> join) {
                return new LogicalUsingJoin<>(join.getJoinType(), join.left(), join.right(),
                        join.getUsingSlots().stream().map(expr -> guardExpression(expr, context))
                                .collect(ImmutableList.toImmutableList()), join.getMatchCondition(),
                        join.getDistributeHint());
            }
            if (plan instanceof UnboundOneRowRelation row) {
                // Relation equality uses only the id. A fresh id keeps an enclosing EXISTS from
                // treating the changed no-FROM subquery as equal and discarding its guarded slots.
                return new UnboundOneRowRelation(StatementScopeIdGenerator.newRelationId(), row.getProjects().stream()
                        .map(expr -> (NamedExpression) guardExpression(expr, context))
                        .collect(ImmutableList.toImmutableList()));
            }
            if (plan instanceof LogicalQualify<?> qualify) {
                return qualify.withConjuncts(qualify.getConjuncts().stream().map(expr -> guardExpression(expr, context))
                        .collect(ImmutableSet.toImmutableSet()));
            }
            for (Rule rule : GUARD_RULES) {
                if (rule.getPattern().matchPlanTree(plan)) {
                    return rule.transform(plan, context).get(0);
                }
            }
            return plan;
        });
    }

    private static boolean isLocatorName(UnboundSlot slot) {
        return slot.getNameParts().stream().anyMatch(Column.ICEBERG_ROWID_COL::equalsIgnoreCase);
    }

    private static Expression guardExpression(Expression expr, CascadesContext context) {
        return expr.rewriteUp(node -> {
            if (node instanceof UnboundSlot slot && isLocatorName(slot)) {
                return new DeleteUserSlot(slot);
            }
            if (node instanceof SubqueryExpr subquery) {
                Plan query = guardUserQuery(subquery.getQueryPlan(), context);
                if (query != subquery.getQueryPlan()) {
                    return subquery.withSubquery((LogicalPlan) query);
                }
            }
            return node;
        });
    }

    // The spelling alone is ambiguous: a visible source column or alias may have the reserved name.
    private static class DeleteUserSlot extends UnboundSlot {
        DeleteUserSlot(UnboundSlot slot) {
            super(slot.getNameParts(), slot.getIndexInSqlString());
        }

        @Override
        public <R, C> R accept(ExpressionVisitor<R, C> visitor, C context) {
            R result = super.accept(visitor, context);
            if (visitor instanceof ExpressionAnalyzer && result instanceof Expression bound) {
                for (Slot input : bound.getInputSlots()) {
                    if (input instanceof SlotReference slot && !slot.isVisible() && slot.getOriginalColumn()
                            .map(column -> Column.ICEBERG_ROWID_COL.equalsIgnoreCase(column.getName())).orElse(false)) {
                        throw new AnalysisException("Position DELETE cannot reference internal row locator "
                                + Column.ICEBERG_ROWID_COL);
                    }
                }
            }
            return result;
        }
    }

    private LogicalPlan buildPositionDeletePlan(LogicalPlan logicalQuery, ExternalTable targetTable) {
        LogicalPlan planWithRowId = RowLevelDmlRowIdUtils.injectRowIdColumn(logicalQuery, targetTable);
        NamedExpression operationColumn = new UnboundAlias(
                new TinyIntLiteral(MergeOperation.DELETE_OPERATION_NUMBER),
                MergeOperation.OPERATION_COLUMN);
        // In DELETE FROM t a USING t b both scans have the same table ID. Let the analyzer bind
        // the qualified reference to a's slot, even if b also exposes its own row locator.
        List<String> qualifier = tableAlias == null ? nameParts : ImmutableList.of(tableAlias);
        NamedExpression rowIdColumn = new UnboundSlot(ImmutableList.<String>builder()
                .addAll(qualifier).add(Column.ICEBERG_ROWID_COL).build());
        return new LogicalProject<>(ImmutableList.of(operationColumn, rowIdColumn), planWithRowId);
    }
}
