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
import org.apache.doris.catalog.TableIf;
import org.apache.doris.common.util.Util;
import org.apache.doris.datasource.ExternalDatabase;
import org.apache.doris.datasource.ExternalTable;
import org.apache.doris.datasource.plugin.PluginDrivenExternalTable;
import org.apache.doris.nereids.analyzer.UnboundAlias;
import org.apache.doris.nereids.analyzer.UnboundRelation;
import org.apache.doris.nereids.analyzer.UnboundSlot;
import org.apache.doris.nereids.analyzer.UnboundStar;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.parser.LogicalPlanBuilderAssistant;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.EqualTo;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.IsNull;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.Not;
import org.apache.doris.nereids.trees.expressions.StatementScopeIdGenerator;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLiteral;
import org.apache.doris.nereids.trees.expressions.literal.NullLiteral;
import org.apache.doris.nereids.trees.expressions.literal.TinyIntLiteral;
import org.apache.doris.nereids.trees.plans.commands.merge.MergeClauses;
import org.apache.doris.nereids.trees.plans.commands.merge.MergeMatchedClause;
import org.apache.doris.nereids.trees.plans.commands.merge.MergeNotMatchedClause;
import org.apache.doris.nereids.trees.plans.commands.merge.MergeOperation;
import org.apache.doris.nereids.trees.plans.commands.merge.MergeUtils;
import org.apache.doris.nereids.trees.plans.logical.LogicalExternalRowLevelMergeSink;
import org.apache.doris.nereids.trees.plans.logical.LogicalFilter;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.nereids.trees.plans.logical.LogicalProject;
import org.apache.doris.nereids.trees.plans.logical.LogicalSubQueryAlias;
import org.apache.doris.nereids.types.DataType;
import org.apache.doris.nereids.types.IntegerType;
import org.apache.doris.nereids.types.TinyIntType;
import org.apache.doris.nereids.util.RelationUtil;
import org.apache.doris.nereids.util.TypeCoercionUtils;
import org.apache.doris.nereids.util.Utils;
import org.apache.doris.qe.ConnectContext;

import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Function;

/**
 * Position-delete MERGE INTO plan synthesizer, invoked via PositionDeleteRowLevelDmlTransform.synthesize
 * (legacy execution half removed as dead code).
 */
public class ExternalRowLevelMergePlanBuilder {
    private static final String BRANCH_LABEL = "__DORIS_ICEBERG_MERGE_INTO_BRANCH_LABEL__";

    private final List<String> targetNameParts;
    private final Optional<String> targetAlias;
    private final List<String> targetNameInPlan;
    private final Optional<LogicalPlan> cte;
    private final LogicalPlan source;
    private final Expression onClause;
    private final MergeClauses clauses;
    private final List<MergeMatchedClause> matchedClauses;
    private final List<MergeNotMatchedClause> notMatchedClauses;
    private final List<MergeMatchedClause> notMatchedBySource;
    private final boolean writesDataFiles;

    /**
     * constructor.
     */
    public ExternalRowLevelMergePlanBuilder(List<String> targetNameParts, Optional<String> targetAlias,
            Optional<LogicalPlan> cte, LogicalPlan source, Expression onClause,
            List<MergeMatchedClause> matchedClauses, List<MergeNotMatchedClause> notMatchedClauses) {
        this(targetNameParts, targetAlias, cte, source, onClause,
                new MergeClauses(matchedClauses, notMatchedClauses, ImmutableList.of()));
    }

    ExternalRowLevelMergePlanBuilder(List<String> targetNameParts, Optional<String> targetAlias,
            Optional<LogicalPlan> cte, LogicalPlan source, Expression onClause, MergeClauses clauses) {
        this.targetNameParts = Utils.copyRequiredList(targetNameParts);
        this.targetAlias = Objects.requireNonNull(targetAlias, "targetAlias should not be null");
        if (targetAlias.isPresent()) {
            this.targetNameInPlan = ImmutableList.of(targetAlias.get());
        } else {
            this.targetNameInPlan = ImmutableList.copyOf(targetNameParts);
        }
        this.cte = Objects.requireNonNull(cte, "cte should not be null");
        this.source = Objects.requireNonNull(source, "source should not be null");
        this.onClause = Objects.requireNonNull(onClause, "onClause should not be null");
        this.clauses = clauses;
        this.matchedClauses = clauses.getMatched();
        this.notMatchedClauses = clauses.getNotMatched();
        this.notMatchedBySource = clauses.getNotMatchedBySource();
        this.writesDataFiles = matchedClauses.stream().anyMatch(clause -> !clause.isDelete())
                || notMatchedBySource.stream().anyMatch(clause -> !clause.isDelete())
                || !notMatchedClauses.isEmpty();
    }

    private TableIf getTargetTable(ConnectContext ctx) {
        List<String> qualifiedTableName = RelationUtil.getQualifierName(ctx, targetNameParts);
        return RelationUtil.getTable(qualifiedTableName, ctx.getEnv(), Optional.empty());
    }

    private LogicalPlan generateBasePlan(MergeClauseScope targetScope, MergeClauseScope sourceScope,
            List<NamedExpression> hidden) {
        LogicalPlan targetPlan = LogicalPlanBuilderAssistant.withCheckPolicy(
                new UnboundRelation(
                        StatementScopeIdGenerator.newRelationId(),
                        targetNameParts
                )
        );
        if (targetAlias.isPresent()) {
            targetPlan = new LogicalSubQueryAlias<>(targetAlias.get(), targetPlan);
        }
        return MergeUtils.buildMergeJoin(targetScope.project(targetPlan, hidden),
                sourceScope.project(source, ImmutableList.of()), onClause,
                !notMatchedClauses.isEmpty(), !notMatchedBySource.isEmpty());
    }

    private NamedExpression generateBranchLabel(Expression rowIdExpr, boolean retainUnselectedMatches,
            MergeClauseScope targetScope, MergeClauseScope sourceScope) {
        int targetOffset = matchedClauses.size() + notMatchedClauses.size();
        // A non-null fallback survives the action filter, but only on the matched side.
        Expression matchedLabel = retainUnselectedMatches
                ? new IntegerLiteral(targetOffset + notMatchedBySource.size())
                : new NullLiteral(IntegerType.INSTANCE);
        matchedLabel = chooseAction(matchedClauses, MergeMatchedClause::getCasePredicate,
                "Only the last matched clause could without case predicate.", 0, matchedLabel);
        Expression inserted = chooseAction(notMatchedClauses,
                clause -> clause.getCasePredicate().map(sourceScope::bind),
                "Only the last not matched clause could without case predicate.",
                matchedClauses.size(), new NullLiteral(IntegerType.INSTANCE));
        Expression label = MergeUtils.selectBranch(new Not(new IsNull(rowIdExpr)), matchedLabel, inserted);
        if (!notMatchedBySource.isEmpty()) {
            Expression targetOnly = chooseAction(notMatchedBySource,
                    clause -> clause.getCasePredicate().map(targetScope::bind),
                    "Only the last not matched by source clause can omit its predicate",
                    targetOffset, new NullLiteral(IntegerType.INSTANCE));
            label = MergeUtils.selectBranch(new IsNull(sourceScope.presence()), targetOnly, label);
        }
        return new UnboundAlias(label, BRANCH_LABEL);
    }

    private static <T> Expression chooseAction(List<T> clauses, Function<T, Optional<Expression>> predicate,
            String missingPredicateError, int offset, Expression fallback) {
        Expression label = fallback;
        for (int i = clauses.size() - 1; i >= 0; i--) {
            Optional<Expression> condition = predicate.apply(clauses.get(i));
            if (i != clauses.size() - 1 && !condition.isPresent()) {
                throw new AnalysisException(missingPredicateError);
            }
            Expression action = new IntegerLiteral(offset + i);
            label = condition.isPresent() ? MergeUtils.selectBranch(condition.get(), action, label) : action;
        }
        return label;
    }

    private List<Expression> buildPositionProjection(Expression rowIdExpr, MergeWriteSchema schema, byte operation) {
        List<Expression> projection = new ArrayList<>();
        projection.add(new TinyIntLiteral(operation));
        projection.add(rowIdExpr);
        for (Column column : schema.output()) {
            if (!column.isVisible() && !column.isReservedPassthrough()) {
                continue;
            }
            // A delete-only position sink consumes the locator. Keep its output layout without
            // pulling payload columns through the scan and join. ON and WHEN bind their own inputs.
            boolean omitPayload = (!writesDataFiles && !column.isReservedPassthrough())
                    || operation == MergeOperation.MATCH_ONLY_OPERATION_NUMBER || schema.isNew(column);
            projection.add(omitPayload
                    ? new NullLiteral(DataType.fromCatalogType(column.getType())) : targetSlot(column.getName()));
        }
        return projection;
    }

    private List<Expression> buildUpdateProjection(MergeMatchedClause clause, Expression rowIdExpr,
            MergeWriteSchema schema, ConnectContext ctx, ExternalTable targetTable,
            Function<Expression, Expression> bind) {
        List<Column> columns = schema.output();
        Map<String, Expression> colNameToExpression = Maps.newTreeMap(String.CASE_INSENSITIVE_ORDER);
        for (EqualTo equalTo : clause.getAssignments()) {
            List<String> nameParts = ((UnboundSlot) equalTo.left()).getNameParts();
            UpdateCommand.checkAssignmentColumn(ctx, nameParts, targetNameParts, targetAlias.orElse(null));
            String columnName = nameParts.get(nameParts.size() - 1);
            if (colNameToExpression.put(columnName, equalTo.right()) != null) {
                throw new AnalysisException("Duplicate column name in update: " + columnName);
            }
        }
        List<Expression> projection = new ArrayList<>();
        projection.add(new TinyIntLiteral(MergeOperation.UPDATE_OPERATION_NUMBER));
        projection.add(rowIdExpr);
        for (Column column : columns) {
            if (column.isReservedPassthrough()) {
                List<String> nameParts = Lists.newArrayList(targetNameInPlan);
                nameParts.add(column.getName());
                projection.add(new UnboundSlot(nameParts));
                continue;
            }
            if (!column.isVisible()) {
                continue;
            }
            if (column.isGeneratedColumn()) {
                throw new AnalysisException("The value specified for generated column '"
                        + column.getName() + "' in table '" + getTargetTable(ctx).getName() + "' is not allowed.");
            }
            if (clause.isStar() && schema.hasSource(column)) {
                projection.add(bind.apply(schema.sourceSlot(column)));
            } else if (colNameToExpression.containsKey(column.getName())) {
                Expression value = ConnectorWriteSchemaUtils.resolveExplicitDefault(
                        colNameToExpression.remove(column.getName()), column);
                projection.add(bind.apply(ConnectorWriteSchemaUtils.resolveDefaultReferences(
                        value, columns, targetTable, ctx,
                        targetNameParts, targetAlias.orElse(null))));
            } else if (schema.isNew(column)) {
                projection.add(new NullLiteral(DataType.fromCatalogType(column.getType())));
            } else {
                projection.add(targetSlot(column.getName()));
            }
        }
        if (!colNameToExpression.isEmpty()) {
            throw new AnalysisException("unknown column in assignment list: "
                    + String.join(", ", colNameToExpression.keySet()));
        }
        return projection;
    }

    private List<Expression> buildInsertProjection(MergeNotMatchedClause clause,
            MergeWriteSchema schema, ConnectContext ctx, ExternalTable targetTable,
            DataType rowIdType, MergeClauseScope sourceScope) {
        List<Column> columns = schema.output();
        Map<String, Expression> colNameToExpression = Maps.newTreeMap(String.CASE_INSENSITIVE_ORDER);
        if (!clause.getColNames().isEmpty()) {
            if (clause.getColNames().size() != clause.getRow().size()) {
                throw new AnalysisException("Column count doesn't match value count");
            }
            for (int i = 0; i < clause.getColNames().size(); i++) {
                String targetColumnName = clause.getColNames().get(i);
                NamedExpression rowItem = clause.getRow().get(i);
                Expression value = rowItem instanceof UnboundAlias ? rowItem.child(0) : rowItem;
                if (rowItem instanceof Alias) {
                    value = rowItem.child(0);
                }
                if (colNameToExpression.put(targetColumnName, value) != null) {
                    throw new AnalysisException("insert has duplicate column names");
                }
            }
        } else if (!clause.isStar()) {
            long visibleColumnCount = columns.stream().filter(Column::isVisible).count();
            if (visibleColumnCount != clause.getRow().size()) {
                throw new AnalysisException("Column count doesn't match value count");
            }
        }

        List<Expression> projection = new ArrayList<>();
        projection.add(new TinyIntLiteral(MergeOperation.INSERT_OPERATION_NUMBER));
        projection.add(new NullLiteral(rowIdType));

        int visibleIndex = 0;
        for (Column column : columns) {
            if (column.isReservedPassthrough()) {
                projection.add(new NullLiteral(DataType.fromCatalogType(column.getType())));
                continue;
            }
            if (!column.isVisible()) {
                continue;
            }
            if (column.isGeneratedColumn()) {
                throw new AnalysisException("The value specified for generated column '"
                        + column.getName() + "' in table '" + getTargetTable(ctx).getName() + "' is not allowed.");
            }
            Expression value = null;
            if (clause.isStar()) {
                value = schema.hasSource(column) ? schema.sourceSlot(column) : null;
            } else if (!clause.getColNames().isEmpty()) {
                value = colNameToExpression.remove(column.getName());
            } else {
                NamedExpression rowItem = clause.getRow().get(visibleIndex++);
                value = rowItem instanceof UnboundAlias ? rowItem.child(0) : rowItem;
                if (rowItem instanceof Alias) {
                    value = rowItem.child(0);
                }
            }
            if (value == null) {
                value = ConnectorWriteSchemaUtils.resolveDefault(column);
            } else {
                value = ConnectorWriteSchemaUtils.resolveExplicitDefault(value, column);
                value = ConnectorWriteSchemaUtils.resolveDefaultReferences(
                        value, columns, targetTable, ctx,
                        targetNameParts, targetAlias.orElse(null));
            }
            projection.add(sourceScope.bind(value));
        }
        if (!colNameToExpression.isEmpty()) {
            throw new AnalysisException("unknown column in target table: "
                    + String.join(", ", colNameToExpression.keySet()));
        }
        return projection;
    }

    static List<NamedExpression> generateFinalProjections(List<String> colNames,
            List<DataType> outputTypes, List<List<Expression>> finalProjections) {
        return generateFinalProjections(colNames, outputTypes, finalProjections, RowLevelAssignments.DEFAULT);
    }

    static List<NamedExpression> generateFinalProjections(List<String> colNames,
            List<DataType> outputTypes, List<List<Expression>> finalProjections, RowLevelAssignments assignments) {
        for (List<Expression> projection : finalProjections) {
            if (projection.size() != finalProjections.get(0).size()) {
                throw new AnalysisException("Column count doesn't match each other");
            }
        }
        Preconditions.checkState(colNames.size() == outputTypes.size()
                        && colNames.size() == finalProjections.get(0).size(),
                "Merge projection must match the pinned writer schema");
        List<NamedExpression> output = new ArrayList<>();
        for (int i = 0; i < finalProjections.get(0).size(); i++) {
            DataType outputType = outputTypes.get(i);
            Expression project = new NullLiteral(outputType);
            for (int j = 0; j < finalProjections.size(); j++) {
                Expression value = finalProjections.get(j).get(i);
                // When widening is disabled an incoming BIGINT can still fit an INT target. A
                // value that does not fit must fail the selected action, never become a silent NULL.
                Expression branch = i < 2 ? TypeCoercionUtils.castUnbound(value, outputType)
                        : assignments.cast(value, outputType);
                project = MergeUtils.selectBranch(
                        new EqualTo(new UnboundSlot(BRANCH_LABEL), new IntegerLiteral(j)),
                        branch, project);
            }
            output.add(new UnboundAlias(project, colNames.get(i)));
        }
        return output;
    }

    private LogicalPlan buildMergeProjectPlan(ConnectContext ctx, PluginDrivenExternalTable table,
            MergeWriteSchema schema) {
        List<Column> columns = schema.output();

        // A self-merge has two relations with the same table id. Only the target locator
        // distinguishes matched rows from right-outer inserts.
        NamedExpression rowIdExpr = targetSlot(Column.ICEBERG_ROWID_COL);
        boolean trackMatches = table.requiresMergeMatchTracking();
        // A pure INSERT skips duplicate matched rows. BY SOURCE still needs the cardinality
        // check even if the statement has no WHEN MATCHED actions at all.
        boolean retainUnselectedMatches = trackMatches && (matchedClauses.isEmpty()
                ? !notMatchedBySource.isEmpty()
                : matchedClauses.get(matchedClauses.size() - 1).getCasePredicate().isPresent());
        boolean deleteOnce = trackMatches && matchedClauses.size() == 1 && matchedClauses.get(0).isDelete()
                && !matchedClauses.get(0).getCasePredicate().isPresent();
        MergeClauseScope targetScope = new MergeClauseScope(ctx.getStatementContext(), true);
        MergeClauseScope sourceScope = new MergeClauseScope(ctx.getStatementContext(),
                clauses.requiresSourceSchema() || table.supportsMergeNotMatchedBySource());
        List<NamedExpression> hidden = new ArrayList<>();
        if (!Util.showHiddenColumns()) {
            hidden.add(rowIdExpr);
            // Pass through the connector-reserved row-lineage columns in schema order (the connector appends
            // _row_id before _last_updated_sequence_number), read via the neutral reservedPassthrough marker
            // instead of matching iceberg column names.
            for (Column column : columns) {
                if (column.isReservedPassthrough()) {
                    hidden.add(targetSlot(column.getName()));
                }
            }
        }
        List<List<Expression>> finalProjections = new ArrayList<>();
        for (MergeMatchedClause clause : matchedClauses) {
            if (clause.isDelete()) {
                finalProjections.add(buildPositionProjection(rowIdExpr, schema, deleteOnce
                        ? MergeOperation.DELETE_ONCE_OPERATION_NUMBER : MergeOperation.DELETE_OPERATION_NUMBER));
            } else {
                finalProjections.add(buildUpdateProjection(clause, rowIdExpr, schema, ctx, table,
                        clause.isStar() ? sourceScope::bind : Function.identity()));
            }
        }

        DataType rowIdType = DataType.fromCatalogType(
                RowLevelDmlRowIdUtils.getRowIdColumn(table).getType());
        for (MergeNotMatchedClause clause : notMatchedClauses) {
            finalProjections.add(buildInsertProjection(
                    clause, schema, ctx, table, rowIdType, sourceScope));
        }
        for (MergeMatchedClause clause : notMatchedBySource) {
            finalProjections.add(clause.isDelete()
                    ? buildPositionProjection(rowIdExpr, schema, MergeOperation.DELETE_OPERATION_NUMBER)
                    : buildUpdateProjection(clause, rowIdExpr, schema, ctx, table, targetScope::bind));
        }
        if (retainUnselectedMatches) {
            finalProjections.add(buildPositionProjection(rowIdExpr, schema,
                    MergeOperation.MATCH_ONLY_OPERATION_NUMBER));
        }

        NamedExpression label = generateBranchLabel(rowIdExpr, retainUnselectedMatches, targetScope, sourceScope);
        LogicalPlan plan = generateBasePlan(targetScope, sourceScope, hidden);
        plan = injectRowIdColumn(plan, table);
        List<NamedExpression> outputProjections = new ArrayList<>();
        outputProjections.add(new UnboundStar(ImmutableList.of()));
        outputProjections.addAll(hidden);
        outputProjections.add(label);
        plan = new LogicalProject<>(outputProjections, plan);
        plan = new LogicalFilter<>(ImmutableSet.of(new Not(new IsNull(new UnboundSlot(BRANCH_LABEL)))), plan);

        List<String> colNames = new ArrayList<>();
        colNames.add(MergeOperation.OPERATION_COLUMN);
        colNames.add(Column.ICEBERG_ROWID_COL);
        List<DataType> outputTypes = new ArrayList<>();
        outputTypes.add(TinyIntType.INSTANCE);
        outputTypes.add(rowIdType);
        for (Column column : columns) {
            if (column.isVisible() || column.isReservedPassthrough()) {
                colNames.add(column.getName());
                outputTypes.add(DataType.fromCatalogType(column.getType()));
            }
        }
        plan = new LogicalProject<>(generateFinalProjections(colNames, outputTypes, finalProjections,
                RowLevelAssignments.forTable(table)), plan);

        if (cte.isPresent()) {
            plan = (LogicalPlan) cte.get().withChildren(plan);
        }
        return plan;
    }

    // package-visible: the generic RowLevelDmlCommand shell delegates synthesis here.
    LogicalPlan buildMergePlan(ConnectContext ctx, ExternalTable target) {
        PluginDrivenExternalTable table = (PluginDrivenExternalTable) target;
        MergeWriteSchema schema = MergeWriteSchema.resolve(ctx, table, source, cte, clauses);
        LogicalPlan projectPlan = buildMergeProjectPlan(ctx, table, schema);
        // Project synthesis pins both the request-scoped writer columns and their identity. Read the snapshot
        // afterwards so the sink fence cannot retain the older cached identity while carrying newer columns.
        PluginDrivenExternalTable.WriteSchemaSnapshot writeSchema = table.getWriteSchemaSnapshot();

        List<NamedExpression> outputExprs;
        if (!RowLevelDmlRowIdUtils.hasUnboundPlan(projectPlan)) {
            outputExprs = projectPlan.getOutput().stream()
                    .map(NamedExpression.class::cast)
                    .collect(ImmutableList.toImmutableList());
        } else if (projectPlan instanceof LogicalProject) {
            outputExprs = ((LogicalProject<?>) projectPlan).getProjects();
        } else {
            outputExprs = ImmutableList.of();
        }

        return new LogicalExternalRowLevelMergeSink<>(
                (ExternalDatabase) table.getDatabase(),
                table,
                writeSchema.getWriteMetadataIdentity(),
                schema.output(),
                outputExprs,
                writesDataFiles,
                true,
                Optional.empty(),
                Optional.empty(),
                projectPlan);
    }

    private LogicalPlan injectRowIdColumn(LogicalPlan plan, ExternalTable targetTable) {
        if (RowLevelDmlRowIdUtils.hasUnboundPlan(plan)) {
            return plan;
        }
        return RowLevelDmlRowIdUtils.injectRowIdColumn(plan, targetTable);
    }

    private NamedExpression targetSlot(String columnName) {
        List<String> nameParts = Lists.newArrayList(targetNameInPlan);
        nameParts.add(columnName);
        return new UnboundSlot(nameParts);
    }

}
