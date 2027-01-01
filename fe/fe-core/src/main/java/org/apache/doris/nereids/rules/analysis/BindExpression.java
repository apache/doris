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

package org.apache.doris.nereids.rules.analysis;

import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.FunctionRegistry;
import org.apache.doris.common.Pair;
import org.apache.doris.connector.ConnectorFactory;
import org.apache.doris.connector.PluginMetadataTableFunction;
import org.apache.doris.connector.spi.search.ConnectorSearchFilter;
import org.apache.doris.datasource.VariantWritePlanValidator;
import org.apache.doris.datasource.connector.converter.ConnectorSpatialWriteNormalizer;
import org.apache.doris.datasource.connector.converter.ConnectorSpatialWriteValidator;
import org.apache.doris.nereids.CTEContext;
import org.apache.doris.nereids.CascadesContext;
import org.apache.doris.nereids.SqlCacheContext;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.analyzer.MappingSlot;
import org.apache.doris.nereids.analyzer.Scope;
import org.apache.doris.nereids.analyzer.Unbound;
import org.apache.doris.nereids.analyzer.UnboundFunction;
import org.apache.doris.nereids.analyzer.UnboundOneRowRelation;
import org.apache.doris.nereids.analyzer.UnboundResultSink;
import org.apache.doris.nereids.analyzer.UnboundSlot;
import org.apache.doris.nereids.analyzer.UnboundStar;
import org.apache.doris.nereids.analyzer.UnboundTVFRelation;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.parser.LogicalPlanBuilder;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.pattern.MatchingContext;
import org.apache.doris.nereids.properties.OrderKey;
import org.apache.doris.nereids.rules.AppliedAwareRule.AppliedAwareRuleCondition;
import org.apache.doris.nereids.rules.Rule;
import org.apache.doris.nereids.rules.RuleType;
import org.apache.doris.nereids.rules.expression.ExpressionRewriteContext;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.BoundStar;
import org.apache.doris.nereids.trees.expressions.Cast;
import org.apache.doris.nereids.trees.expressions.ComparisonPredicate;
import org.apache.doris.nereids.trees.expressions.DefaultValueSlot;
import org.apache.doris.nereids.trees.expressions.EqualTo;
import org.apache.doris.nereids.trees.expressions.ExprId;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.Placeholder;
import org.apache.doris.nereids.trees.expressions.Properties;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.StatementScopeIdGenerator;
import org.apache.doris.nereids.trees.expressions.SubqueryExpr;
import org.apache.doris.nereids.trees.expressions.WindowExpression;
import org.apache.doris.nereids.trees.expressions.functions.BoundFunction;
import org.apache.doris.nereids.trees.expressions.functions.Function;
import org.apache.doris.nereids.trees.expressions.functions.FunctionBuilder;
import org.apache.doris.nereids.trees.expressions.functions.agg.AggregateFunction;
import org.apache.doris.nereids.trees.expressions.functions.agg.AnyValue;
import org.apache.doris.nereids.trees.expressions.functions.generator.Stack;
import org.apache.doris.nereids.trees.expressions.functions.generator.TableGeneratingFunction;
import org.apache.doris.nereids.trees.expressions.functions.generator.Unnest;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Coalesce;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ElementAt;
import org.apache.doris.nereids.trees.expressions.functions.table.ExternalSearch;
import org.apache.doris.nereids.trees.expressions.functions.table.PluginMetadataTable;
import org.apache.doris.nereids.trees.expressions.functions.table.TableValuedFunction;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLikeLiteral;
import org.apache.doris.nereids.trees.expressions.literal.Literal;
import org.apache.doris.nereids.trees.expressions.literal.NullLiteral;
import org.apache.doris.nereids.trees.expressions.literal.StringLiteral;
import org.apache.doris.nereids.trees.expressions.visitor.DefaultExpressionRewriter;
import org.apache.doris.nereids.trees.plans.JoinType;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.algebra.Aggregate;
import org.apache.doris.nereids.trees.plans.algebra.InlineTable;
import org.apache.doris.nereids.trees.plans.algebra.OneRowRelation;
import org.apache.doris.nereids.trees.plans.algebra.SetOperation;
import org.apache.doris.nereids.trees.plans.algebra.SetOperation.Qualifier;
import org.apache.doris.nereids.trees.plans.commands.merge.MergeOperation;
import org.apache.doris.nereids.trees.plans.logical.LogicalAggregate;
import org.apache.doris.nereids.trees.plans.logical.LogicalCTEAnchor;
import org.apache.doris.nereids.trees.plans.logical.LogicalCatalogRelation;
import org.apache.doris.nereids.trees.plans.logical.LogicalExcept;
import org.apache.doris.nereids.trees.plans.logical.LogicalExternalRowLevelDeleteSink;
import org.apache.doris.nereids.trees.plans.logical.LogicalExternalRowLevelMergeSink;
import org.apache.doris.nereids.trees.plans.logical.LogicalFilter;
import org.apache.doris.nereids.trees.plans.logical.LogicalGenerate;
import org.apache.doris.nereids.trees.plans.logical.LogicalHaving;
import org.apache.doris.nereids.trees.plans.logical.LogicalIntersect;
import org.apache.doris.nereids.trees.plans.logical.LogicalJoin;
import org.apache.doris.nereids.trees.plans.logical.LogicalLoadProject;
import org.apache.doris.nereids.trees.plans.logical.LogicalOneRowRelation;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.nereids.trees.plans.logical.LogicalPreFilter;
import org.apache.doris.nereids.trees.plans.logical.LogicalProject;
import org.apache.doris.nereids.trees.plans.logical.LogicalQualify;
import org.apache.doris.nereids.trees.plans.logical.LogicalRepeat;
import org.apache.doris.nereids.trees.plans.logical.LogicalResultSink;
import org.apache.doris.nereids.trees.plans.logical.LogicalSetOperation;
import org.apache.doris.nereids.trees.plans.logical.LogicalSink;
import org.apache.doris.nereids.trees.plans.logical.LogicalSort;
import org.apache.doris.nereids.trees.plans.logical.LogicalSubQueryAlias;
import org.apache.doris.nereids.trees.plans.logical.LogicalTVFRelation;
import org.apache.doris.nereids.trees.plans.logical.LogicalTopN;
import org.apache.doris.nereids.trees.plans.logical.LogicalUsingJoin;
import org.apache.doris.nereids.trees.plans.visitor.InferPlanOutputAlias;
import org.apache.doris.nereids.types.BooleanType;
import org.apache.doris.nereids.types.DataType;
import org.apache.doris.nereids.types.DecimalV3Type;
import org.apache.doris.nereids.types.StructField;
import org.apache.doris.nereids.types.StructType;
import org.apache.doris.nereids.util.ExpressionUtils;
import org.apache.doris.nereids.util.JoinUtils;
import org.apache.doris.nereids.util.PlanUtils;
import org.apache.doris.nereids.util.TypeCoercionUtils;
import org.apache.doris.nereids.util.Utils;
import org.apache.doris.qe.SqlModeHelper;
import org.apache.doris.tablefunction.ExternalSearchTableValuedFunction;

import com.google.common.base.Joiner;
import com.google.common.base.Preconditions;
import com.google.common.base.Suppliers;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableList.Builder;
import com.google.common.collect.ImmutableListMultimap;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.jetbrains.annotations.NotNull;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Consumer;
import java.util.function.Supplier;
import java.util.stream.Collectors;

/**
 * BindSlotReference.
 */
@SuppressWarnings("OptionalUsedAsFieldOrParameterType")
public class BindExpression implements AnalysisRuleFactory {
    public static final Logger LOG = LogManager.getLogger(BindExpression.class);

    @Override
    public List<Rule> buildRules() {
        /*
         * some rules not only depends on the condition Plan::canBind, for example,
         * BINDING_FILTER_SLOT need transform 'filter(unix_timestamp() > 100)' to
         * 'filter(unix_timestamp() > cast(100 as int))'. there is no any unbound expression
         * in the filter, so the Plan::canBind return false.
         *
         * we need `isAppliedRule` to judge whether a plan is applied to a rule, so need convert
         * the normal rule to `AppliedAwareRule` to read and write the mutable state.
         */
        AppliedAwareRuleCondition ruleCondition = new AppliedAwareRuleCondition() {
            @Override
            protected boolean condition(Rule rule, Plan plan) {
                if (!rule.getPattern().matchRoot(plan)) {
                    return false;
                }
                return !isAppliedRule(rule, plan);
            }
        };

        return ImmutableList.of(
            RuleType.BINDING_PROJECT_SLOT.build(
                logicalProject().thenApply(this::bindProject)
            ),
            RuleType.BINDING_LOAD_PROJECT_SLOT.build(
                logicalLoadProject().thenApply(this::bindLoadProject)
            ),
            RuleType.BINDING_FILTER_SLOT.build(
                logicalFilter().thenApply(this::bindFilter)
            ),
            RuleType.BINDING_PRE_FILTER_SLOT.build(
                logicalPreFilter().thenApply(this::bindPreFilter)
            ),
            RuleType.BINDING_USING_JOIN_SLOT.build(
                logicalUsingJoin().thenApply(this::bindUsingJoin)
            ),
            RuleType.BINDING_JOIN_SLOT.build(
                logicalJoin().thenApply(this::bindJoin)
            ),
            RuleType.BINDING_AGGREGATE_SLOT.build(
                logicalAggregate().thenApply(this::bindAggregate)
            ),
            RuleType.BINDING_REPEAT_SLOT.build(
                logicalRepeat().thenApply(this::bindRepeat)
            ),
            RuleType.BINDING_SORT_SLOT.build(
                logicalSort(any().whenNot(SetOperation.class::isInstance))
                        .thenApply(this::bindSortWithoutSetOperation)
            ),
            RuleType.BINDING_SORT_SET_OPERATION_SLOT.build(
                logicalSort(logicalSetOperation()).thenApply(this::bindSortWithSetOperation)
            ),
            RuleType.BINDING_HAVING_SLOT.build(
                logicalHaving(aggregate()).thenApply(this::bindHavingAggregate)
            ),
            RuleType.BINDING_HAVING_SLOT.build(
                logicalHaving(any().whenNot(Aggregate.class::isInstance)).thenApply(this::bindHaving)
            ),
            RuleType.BINDING_QUALIFY_PROJECT_SLOT.build(
                logicalQualify(logicalProject()).thenApply(this::bindQualifyProject)
            ),
            RuleType.BINDING_QUALIFY_AGGREGATE_SLOT.build(
                logicalQualify(aggregate()).thenApply(this::bindQualifyAggregate)
            ),
            RuleType.BINDING_QUALIFY_HAVING_SLOT.build(
                logicalQualify(logicalHaving()).thenApply(this::bindQualifyHaving)
            ),
            RuleType.BINDING_INLINE_TABLE_SLOT.build(
                inlineTable().thenApply(this::bindInlineTable)
            ),
            RuleType.BINDING_ONE_ROW_RELATION_SLOT.build(
                // we should bind UnboundAlias in the UnboundOneRowRelation
                oneRowRelation().thenApply(this::bindOneRowRelation)
            ),
            RuleType.BINDING_SET_OPERATION_SLOT.build(
                // LogicalSetOperation don't bind again if LogicalSetOperation.outputs is not empty, this is special
                // we should not remove LogicalSetOperation::canBind, because in default case, the plan can run into
                // bind callback if not bound or **not run into bind callback yet**.
                logicalSetOperation().then(this::bindSetOperation)
            ),
            RuleType.BINDING_GENERATE_SLOT.build(
                logicalGenerate().thenApply(this::bindGenerate)
            ),
            RuleType.BINDING_UNBOUND_TVF_RELATION_FUNCTION.build(
                unboundTVFRelation().thenApply(this::bindTableValuedFunction)
            ),
            RuleType.BINDING_SUBQUERY_ALIAS_SLOT.build(
                logicalSubQueryAlias().thenApply(this::bindSubqueryAlias)
            ),
            RuleType.BINDING_EXTERNAL_ROW_LEVEL_DELETE_SINK_OUTPUT.build(
                logicalExternalRowLevelDeleteSink().thenApply(this::bindIcebergDeleteSink)
            ),
            RuleType.BINDING_EXTERNAL_ROW_LEVEL_MERGE_SINK_OUTPUT.build(
                logicalExternalRowLevelMergeSink().thenApply(this::bindIcebergMergeSink)
            ),
            RuleType.BINDING_RESULT_SINK.build(
                unboundResultSink().thenApply(this::bindResultSink)
            )
        ).stream().map(ruleCondition).collect(ImmutableList.toImmutableList());
    }

    private LogicalResultSink<Plan> bindResultSink(MatchingContext<UnboundResultSink<Plan>> ctx) {
        LogicalSink<Plan> sink = ctx.root;
        if (ctx.connectContext.getState().isQuery()) {
            List<NamedExpression> outputExprs = sink.child().getOutput().stream()
                    .map(NamedExpression.class::cast)
                    .collect(ImmutableList.toImmutableList());
            return new LogicalResultSink<>(outputExprs, sink.child());
        }
        // Should infer column name for expression when query command
        final ImmutableListMultimap.Builder<ExprId, Integer> exprIdToIndexMapBuilder =
                ImmutableListMultimap.builder();
        List<Slot> childOutput = sink.child().getOutput();
        for (int index = 0; index < childOutput.size(); index++) {
            exprIdToIndexMapBuilder.put(childOutput.get(index).getExprId(), index);
        }
        InferPlanOutputAlias aliasInfer = new InferPlanOutputAlias(childOutput);
        List<NamedExpression> output = aliasInfer.infer(sink.child(), exprIdToIndexMapBuilder.build());
        return new LogicalResultSink<>(output, sink.child());
    }

    private LogicalSubQueryAlias<Plan> bindSubqueryAlias(MatchingContext<LogicalSubQueryAlias<Plan>> ctx) {
        return ctx.root;
    }

    private LogicalExternalRowLevelDeleteSink<Plan> bindIcebergDeleteSink(
            MatchingContext<LogicalExternalRowLevelDeleteSink<Plan>> ctx) {
        LogicalExternalRowLevelDeleteSink<Plan> sink = ctx.root;
        if (hasUnboundPlan(sink.child())) {
            return sink;
        }
        List<NamedExpression> outputExprs = sink.child().getOutput().stream()
                .map(NamedExpression.class::cast)
                .collect(ImmutableList.toImmutableList());
        if (sink.getOutputExprs().equals(outputExprs)) {
            return sink;
        }
        return sink.withOutputExprs(outputExprs);
    }

    private LogicalExternalRowLevelMergeSink<Plan> bindIcebergMergeSink(
            MatchingContext<LogicalExternalRowLevelMergeSink<Plan>> ctx) {
        LogicalExternalRowLevelMergeSink<Plan> sink = ctx.root;
        if (hasUnboundPlan(sink.child())) {
            return sink;
        }
        if (sink.isWritesDataFiles()) {
            // UPDATE projects CAST(NULL AS INT) before folding; restore a target-typed
            // NULL before coercing the output slot, without retagging routing columns.
            LogicalPlan source = validateAndNormalizeMergeOutput(sink.getCols(), (LogicalPlan) sink.child(),
                    ctx.cascadesContext.getCteContext());
            if (source != sink.child()) {
                sink = (LogicalExternalRowLevelMergeSink<Plan>) sink.withChildAndUpdateOutput(source);
            }
        }
        List<NamedExpression> outputExprs = sink.child().getOutput().stream()
                .map(NamedExpression.class::cast)
                .collect(ImmutableList.toImmutableList());
        List<NamedExpression> castExprs = coerceMergeOutput(sink.getCols(), outputExprs);
        if (sink.isWritesDataFiles()) {
            // Delete-only MERGE forwards target values but writes only position-delete row ids.
            validateMergeSpatialTypes(sink.getCols(), sink.child(), outputExprs);
        }
        if (castExprs.equals(outputExprs)) {
            if (sink.getOutputExprs().equals(outputExprs)) {
                return sink;
            }
            return sink.withOutputExprs(outputExprs);
        }
        LogicalProject<?> project = new LogicalProject<>(castExprs, sink.child());
        return (LogicalExternalRowLevelMergeSink<Plan>) sink.withChildAndUpdateOutput(project);
    }

    static void validateMergeSpatialTypes(List<Column> sinkColumns, Plan sourcePlan,
            List<NamedExpression> outputExprs) {
        // MERGE projections already contain target casts. Check the original spatial
        // expressions by the same positions as coerceMergeOutput; data columns can also
        // be named "operation", so their names cannot identify routing columns.
        while (sourcePlan instanceof LogicalCTEAnchor) {
            sourcePlan = ((LogicalCTEAnchor<?, ?>) sourcePlan).right();
        }
        List<? extends NamedExpression> sourceExpressions = sourcePlan instanceof LogicalProject
                ? ((LogicalProject<?>) sourcePlan).getProjects() : outputExprs;
        int sourceOrdinal = 2;
        for (Column column : sinkColumns) {
            if (column.isVisible()) {
                ConnectorSpatialWriteValidator.validate(column, sourceExpressions.get(sourceOrdinal));
            }
            if (column.isVisible() || column.isReservedPassthrough()) {
                sourceOrdinal++;
            }
        }
    }

    /**
     * Validates Variant write lineage and restores proven spatial NULLs before merge sink coercion.
     * See {@link #coerceMergeOutput} for the layout of the sink output.
     */
    static LogicalPlan validateAndNormalizeMergeOutput(
            List<Column> sinkColumns, LogicalPlan sourcePlan, CTEContext cteContext) {
        List<Column> targetColumns = Lists.newArrayList();
        List<Integer> sourceOrdinals = Lists.newArrayList();
        int sourceOrdinal = 2;
        for (Column column : sinkColumns) {
            if (!column.isVisible() && !column.isReservedPassthrough()) {
                continue;
            }
            if (column.isVisible()) {
                targetColumns.add(column);
                sourceOrdinals.add(sourceOrdinal);
            }
            sourceOrdinal++;
        }
        VariantWritePlanValidator.validateNoLossyCoercion(targetColumns, sourcePlan, sourceOrdinals, cteContext);
        return ConnectorSpatialWriteNormalizer.normalize(targetColumns, sourcePlan, sourceOrdinals, cteContext);
    }

    /**
     * Casts the visible data columns of a merge sink output to their target types. The output is the
     * operation and row-id routing columns followed by one column per visible or connector-reserved
     * passthrough target column, in target order. Columns are matched by position rather than by name,
     * since a data column may be named like a routing column, such as `operation`.
     */
    static List<NamedExpression> coerceMergeOutput(List<Column> sinkColumns, List<NamedExpression> outputExprs) {
        List<Column> outputColumns = sinkColumns.stream()
                .filter(column -> column.isVisible() || column.isReservedPassthrough())
                .collect(ImmutableList.toImmutableList());
        if (outputExprs.size() != 2 + outputColumns.size()
                || !MergeOperation.OPERATION_COLUMN.equalsIgnoreCase(outputExprs.get(0).getName())
                || !Column.ICEBERG_ROWID_COL.equalsIgnoreCase(outputExprs.get(1).getName())) {
            throw new AnalysisException("Row-level merge sink output is not aligned with its routing columns "
                    + "and target columns");
        }
        List<NamedExpression> castExprs = Lists.newArrayListWithCapacity(outputExprs.size());
        castExprs.add(outputExprs.get(0));
        castExprs.add(outputExprs.get(1));
        for (int i = 0; i < outputColumns.size(); ++i) {
            Column column = outputColumns.get(i);
            NamedExpression expr = outputExprs.get(i + 2);
            castExprs.add(column.isVisible() ? coerceToColumn(expr, column) : expr);
        }
        return castExprs;
    }

    private static NamedExpression coerceToColumn(NamedExpression expr, Column column) {
        DataType targetType = DataType.fromCatalogType(column.getType());
        Expression castExpr = TypeCoercionUtils.castIfNotSameType(expr, targetType);
        if (castExpr instanceof NamedExpression) {
            NamedExpression namedExpr = (NamedExpression) castExpr;
            if (column.getName().equalsIgnoreCase(namedExpr.getName())) {
                return namedExpr;
            }
            return new Alias(namedExpr, column.getName());
        }
        return new Alias(castExpr, column.getName());
    }

    private static boolean hasUnboundPlan(Plan plan) {
        return plan.anyMatch(node -> node instanceof Unbound || ((Plan) node).hasUnboundExpression());
    }

    private LogicalPlan bindGenerate(MatchingContext<LogicalGenerate<Plan>> ctx) {
        LogicalGenerate<Plan> generate = ctx.root;

        // already bounded, then fast return
        for (Slot slot : generate.getGeneratorOutput()) {
            if (!(slot instanceof UnboundSlot)) {
                return generate;
            }
        }

        CascadesContext cascadesContext = ctx.cascadesContext;

        Builder<Slot> outputSlots = ImmutableList.builder();
        Builder<Function> boundGenerators = ImmutableList.builder();
        List<Alias> expandAlias = Lists.newArrayList();
        SimpleExprAnalyzer analyzer = buildSimpleExprAnalyzer(generate, cascadesContext, generate.children());
        for (int i = 0; i < generate.getGeneratorOutput().size(); i++) {
            UnboundSlot slot = (UnboundSlot) generate.getGeneratorOutput().get(i);
            Preconditions.checkState(slot.getNameParts().size() == 2,
                    "the size of nameParts of UnboundSlot in LogicalGenerate must be 2.");

            Expression boundGenerator = analyzer.analyze(generate.getGenerators().get(i));

            if (!(boundGenerator instanceof TableGeneratingFunction)) {
                throw new AnalysisException(boundGenerator.toSql() + " is not a TableGeneratingFunction");
            }
            Function generator = (Function) boundGenerator;
            if (boundGenerator instanceof Unnest) {
                Unnest unnest = (Unnest) boundGenerator;
                if (cascadesContext.getOuterScope().isPresent()) {
                    Set<Slot> correlatedSlots = Sets.intersection(
                            cascadesContext.getOuterScope().get().getCorrelatedSlots(), unnest.getInputSlots());
                    if (!correlatedSlots.isEmpty()) {
                        throw new AnalysisException(
                                String.format("unnest can't access outer query table's column %s", correlatedSlots));
                    }
                }
                DataType dataType = unnest.child(0).getDataType();
                int columnNamesSize = generate.getExpandColumnAlias().get(0).size();
                int argumentsSize = boundGenerator.getArguments().size() + (unnest.needOrdinality() ? 1 : 0);
                String generateName = generate.getGeneratorOutput().get(0).getQualifier().get(0);
                if (dataType.isArrayType() || dataType.isBitmapType()) {
                    if (columnNamesSize > argumentsSize) {
                        throw new AnalysisException(
                                String.format("table %s has %d columns available but %d columns specified",
                                generateName, argumentsSize, columnNamesSize));
                    }
                } else if (dataType.isMapType()) {
                    if (columnNamesSize > 2) {
                        throw new AnalysisException(
                                String.format("table %s has 2 columns available but %d columns specified",
                                        generateName, columnNamesSize));
                    }
                }

                generator = ExpressionUtils.convertUnnest(unnest);
            }
            boundGenerators.add(generator);

            Slot boundSlot = new SlotReference(slot.getNameParts().get(1), generator.getDataType(),
                    generator.nullable(), ImmutableList.of(slot.getNameParts().get(0)));
            outputSlots.add(boundSlot);
            // the boundSlot may has two situation:
            // 1. the expandColumnsAlias is not empty, we should use make boundSlot expand to multi alias
            // 2. the expandColumnsAlias is empty, we should use origin boundSlot
            if (generate.getExpandColumnAlias() != null && i < generate.getExpandColumnAlias().size()
                    && !CollectionUtils.isEmpty(generate.getExpandColumnAlias().get(i))) {
                int aliasCount = generate.getExpandColumnAlias().get(i).size();
                boolean shouldExpandStruct = boundSlot.getDataType() instanceof StructType && aliasCount > 1;
                if (boundGenerator instanceof Stack) {
                    int outputColumnCount = ((Stack) boundGenerator).getOutputColumnCount();
                    if (aliasCount != outputColumnCount) {
                        throw new AnalysisException(String.format(
                                "table %s has %d columns available but %d columns specified",
                                slot.getQualifier().get(0), outputColumnCount, aliasCount));
                    }
                    shouldExpandStruct = outputColumnCount > 1;
                }
                if (shouldExpandStruct) {
                    Preconditions.checkState(boundSlot.getDataType() instanceof StructType,
                            "multi-column generator output must use a struct carrier");
                    // if the alias is not empty, we should bind it with struct_element as child expr with alias
                    // element_at(#expand_col#k, #k) as #k
                    // element_at(#expand_col#v, #v) as #v
                    List<StructField> fields = ((StructType) boundSlot.getDataType()).getFields();
                    if (aliasCount != fields.size()) {
                        throw new AnalysisException(String.format(
                                "table %s has %d columns available but %d columns specified",
                                slot.getQualifier().get(0), fields.size(), aliasCount));
                    }
                    for (int idx = 0; idx < fields.size(); ++idx) {
                        expandAlias.add(new Alias(new ElementAt(
                                boundSlot, new StringLiteral(fields.get(idx).getName())),
                                generate.getExpandColumnAlias().get(i).get(idx),
                                slot.getQualifier()));
                    }
                } else {
                    expandAlias.add(new Alias(boundSlot, generate.getExpandColumnAlias().get(i).get(0),
                            slot.getQualifier()));
                }
            }
        }
        /*
         * SELECT
         *     id,
         *     tags
         * FROM
         *     items
         *     LEFT JOIN lateral unnest(tags) AS t(tag) ON t.tag = name;
         *
         * t.tag is unnest's output, so the conjunct t.tag = name may reference slot from child and its own output
         *
         */
        int conjunctSize = generate.getConjuncts().size();
        ImmutableList.Builder<Expression> newConjuncts = new Builder();
        if (conjunctSize > 0) {
            List<Slot> childOutputs = generate.child().getOutput();
            List<Slot> conjunctsScopeSlots = new ArrayList<>(expandAlias.size() + childOutputs.size());
            for (Alias alias : expandAlias) {
                conjunctsScopeSlots.add(alias.toSlot());
            }

            conjunctsScopeSlots.addAll(childOutputs);
            Scope conjunctsScope = toScope(cascadesContext, conjunctsScopeSlots);
            ExpressionAnalyzer conjunctsAnalyzer = new ExpressionAnalyzer(
                    generate, conjunctsScope, cascadesContext, true, false);
            Map<Slot, Expression> replaceMap = ExpressionUtils.generateReplaceMap(expandAlias);
            for (Expression expression : generate.getConjuncts()) {
                expression = conjunctsAnalyzer.analyze(expression);
                Expression newExpression = expression.rewriteDownShortCircuit(
                        e -> replaceMap.getOrDefault(e, e));
                newConjuncts.add(newExpression);
            }
        }

        LogicalGenerate<Plan> logicalGenerate = new LogicalGenerate<>(
                boundGenerators.build(), outputSlots.build(), ImmutableList.of(), newConjuncts.build(),
                generate.child());
        if (!expandAlias.isEmpty()) {
            // project should contain: generator.child slot + expandAlias
            List<NamedExpression> allProjectSlots = new ArrayList<>(generate.child().getOutput().size()
                    + expandAlias.size());
            if (!(generate.child() instanceof LogicalOneRowRelation)) {
                // project should contain: generator.child slot + expandAlias except:
                allProjectSlots.addAll(new ArrayList<>(generate.child().getOutput()));
            } else {
                // unnest with literal argument as unnest([1,2,3])
                // we should not add LogicalOneRowRelation's output slot in this case
                // so do nothing
            }
            // we need a project to deal with explode(map) to struct with field alias
            allProjectSlots.addAll(expandAlias);
            return new LogicalProject<>(allProjectSlots, logicalGenerate);
        } else {
            return logicalGenerate;
        }
    }

    private LogicalSetOperation bindSetOperation(LogicalSetOperation setOperation) {
        // check whether the left and right child output columns are the same
        if (setOperation.child(0).getOutput().size() != setOperation.child(1).getOutput().size()) {
            throw new AnalysisException("Operands have unequal number of columns:\n"
                    + "'" + setOperation.child(0).getOutput() + "' has "
                    + setOperation.child(0).getOutput().size() + " column(s)\n"
                    + "'" + setOperation.child(1).getOutput() + "' has "
                    + setOperation.child(1).getOutput().size() + " column(s)");
        }

        // INTERSECT and EXCEPT does not support ALL qualified
        if (setOperation.getQualifier() == Qualifier.ALL
                && (setOperation instanceof LogicalExcept || setOperation instanceof LogicalIntersect)) {
            throw new AnalysisException("INTERSECT and EXCEPT does not support ALL qualified");
        }
        // we need to do cast before set operation, because we maybe use these slot to do shuffle
        // so, we must cast it before shuffle to get correct hash code.
        List<List<NamedExpression>> childrenProjections = setOperation.collectChildrenProjections();
        int childrenProjectionSize = childrenProjections.size();
        Builder<List<SlotReference>> childrenOutputs = ImmutableList.builderWithExpectedSize(childrenProjectionSize);
        Builder<Plan> newChildren = ImmutableList.builderWithExpectedSize(childrenProjectionSize);
        for (int i = 0; i < childrenProjectionSize; i++) {
            Plan newChild;
            Plan child = setOperation.child(i);
            if (childrenProjections.get(i).stream().allMatch(SlotReference.class::isInstance)) {
                newChild = child;
            } else {
                // projects can only be mereged if it's not distinct
                // so we should merge projects after ProjectWithDistinctToAggregate
                newChild = new LogicalProject<>(childrenProjections.get(i), child);
            }
            newChildren.add(newChild);
            childrenOutputs.add((List<SlotReference>) (List) newChild.getOutput());
        }
        setOperation = setOperation.withChildrenAndTheirOutputs(newChildren.build(), childrenOutputs.build());
        List<NamedExpression> newOutputs = setOperation.buildNewOutputs();
        return setOperation.withNewOutputs(newOutputs);
    }

    @NotNull
    private LogicalOneRowRelation bindOneRowRelation(MatchingContext<OneRowRelation> ctx) {
        OneRowRelation oneRowRelation = ctx.root;
        CascadesContext cascadesContext = ctx.cascadesContext;
        SimpleExprAnalyzer analyzer = buildSimpleExprAnalyzer(oneRowRelation, cascadesContext, ImmutableList.of());
        List<NamedExpression> projects = analyzer.analyzeToList(oneRowRelation.getProjects());
        return new LogicalOneRowRelation(oneRowRelation.getRelationId(), projects);
    }

    private LogicalPlan bindInlineTable(MatchingContext<InlineTable> ctx) {
        InlineTable inlineTable = ctx.root;
        // ensure all expressions are valid.
        List<List<NamedExpression>> constantExprsList = inlineTable.getConstantExprsList();
        List<LogicalPlan> relations
                = Lists.newArrayListWithCapacity(constantExprsList.size());
        for (int i = 0; i < constantExprsList.size(); i++) {
            List<NamedExpression> row = constantExprsList.get(i);
            for (NamedExpression constantExpr : row) {
                if (constantExpr instanceof DefaultValueSlot) {
                    throw new AnalysisException("Default expression"
                            + " can't exist in SELECT statement at row " + (i + 1));
                }
            }
            relations.add(new UnboundOneRowRelation(StatementScopeIdGenerator.newRelationId(), row));
        }
        // construct union all tree
        return LogicalPlanBuilder.reduceToLogicalPlanTree(0, relations.size() - 1, relations, Qualifier.ALL);
    }

    private Plan bindHaving(MatchingContext<LogicalHaving<Plan>> ctx) {
        LogicalHaving<Plan> having = ctx.root;
        Plan childPlan = having.child();
        CascadesContext cascadesContext = ctx.cascadesContext;

        // bind slot by child.output first
        Scope childOutput = toScope(cascadesContext, childPlan.getOutput());
        // then bind slot by child.children.output
        Supplier<Scope> childChildrenOutput = Suppliers.memoize(() ->
                toScope(cascadesContext, PlanUtils.fastGetChildrenOutputs(childPlan.children()))
        );
        LogicalHaving<Plan> boundHaving = bindHavingByScopes(having, having.child(),
                cascadesContext, childOutput, childChildrenOutput);
        return rewriteProjectForDisabledFullGroupBy(boundHaving).orElse(boundHaving);
    }

    private LogicalHaving<Plan> bindHavingAggregate(
            MatchingContext<LogicalHaving<Aggregate<Plan>>> ctx) {
        LogicalHaving<Aggregate<Plan>> having = ctx.root;
        Aggregate<Plan> aggregate = having.child();
        CascadesContext cascadesContext = ctx.cascadesContext;

        // keep same behavior as mysql
        Supplier<CustomSlotBinderAnalyzer> bindByAggChild = Suppliers.memoize(() -> {
            Scope aggChildOutputScope
                    = toScope(cascadesContext, PlanUtils.fastGetChildrenOutputs(aggregate.children()));
            return (analyzer, unboundSlot, bindRelationQualifierOnly) ->
                    analyzer.bindSlotByScope(unboundSlot, aggChildOutputScope, bindRelationQualifierOnly);
        });

        Scope aggOutputScope = toScope(cascadesContext, aggregate.getOutput());
        Supplier<CustomSlotBinderAnalyzer> bindByGroupByThenAggOutputThenAggChild = Suppliers.memoize(() -> {
            List<Expression> groupByExprs = aggregate.getGroupByExpressions();
            ImmutableList.Builder<Slot> groupBySlots
                    = ImmutableList.builderWithExpectedSize(groupByExprs.size());
            for (Expression groupBy : groupByExprs) {
                if (groupBy instanceof Slot) {
                    groupBySlots.add((Slot) groupBy);
                }
            }
            Scope groupBySlotsScope = toScope(cascadesContext, groupBySlots.build());

            return (analyzer, unboundSlot, bindRelationQualifierOnly) -> {
                ExpressionAnalyzer.SlotBinding boundInGroupBy = analyzer.bindSlotByScope(
                        unboundSlot, groupBySlotsScope, bindRelationQualifierOnly);
                if (!boundInGroupBy.getBoundSlots().isEmpty()) {
                    return boundInGroupBy.firstOrEmpty();
                }

                ExpressionAnalyzer.SlotBinding boundInAggOutput = analyzer.bindSlotByScope(
                        unboundSlot, aggOutputScope, bindRelationQualifierOnly);
                if (!boundInAggOutput.getBoundSlots().isEmpty()) {
                    return boundInAggOutput.firstOrEmpty().withQualifierOccupancyFrom(boundInGroupBy);
                }

                return bindByAggChild.get().bindSlot(analyzer, unboundSlot, bindRelationQualifierOnly)
                        .firstOrEmpty()
                        .withQualifierOccupancyFrom(boundInGroupBy)
                        .withQualifierOccupancyFrom(boundInAggOutput);
            };
        });

        FunctionRegistry functionRegistry = cascadesContext.getConnectContext().getEnv().getFunctionRegistry();
        ExpressionAnalyzer havingAnalyzer = new ExpressionAnalyzer(having, aggOutputScope, cascadesContext,
                false, true) {
            private boolean currentIsInAggregateFunction;

            @Override
            public Expression visitAggregateFunction(AggregateFunction aggregateFunction,
                    ExpressionRewriteContext context) {
                if (!currentIsInAggregateFunction) {
                    currentIsInAggregateFunction = true;
                    try {
                        return super.visitAggregateFunction(aggregateFunction, context);
                    } finally {
                        currentIsInAggregateFunction = false;
                    }
                } else {
                    return super.visitAggregateFunction(aggregateFunction, context);
                }
            }

            @Override
            public Expression visitUnboundFunction(UnboundFunction unboundFunction, ExpressionRewriteContext context) {
                if (!currentIsInAggregateFunction && isAggregateFunction(unboundFunction, functionRegistry)) {
                    currentIsInAggregateFunction = true;
                    try {
                        return super.visitUnboundFunction(unboundFunction, context);
                    } finally {
                        currentIsInAggregateFunction = false;
                    }
                } else {
                    return super.visitUnboundFunction(unboundFunction, context);
                }
            }

            @Override
            protected List<? extends Expression> bindSlotByThisScope(UnboundSlot unboundSlot) {
                if (currentIsInAggregateFunction) {
                    return bindByAggChild.get().bindSlot(this, unboundSlot, false).getBoundSlots();
                } else {
                    return bindByGroupByThenAggOutputThenAggChild.get()
                            .bindSlot(this, unboundSlot, false).getBoundSlots();
                }
            }

            @Override
            protected SlotBinding bindSlotByRelationQualifierInThisScope(UnboundSlot unboundSlot) {
                if (currentIsInAggregateFunction) {
                    return bindByAggChild.get().bindSlot(this, unboundSlot, true);
                } else {
                    return bindByGroupByThenAggOutputThenAggChild.get().bindSlot(this, unboundSlot, true);
                }
            }
        };

        Set<Expression> havingExprs = having.getConjuncts();
        ImmutableSet.Builder<Expression> analyzedHaving = ImmutableSet.builder();
        ExpressionRewriteContext rewriteContext = new ExpressionRewriteContext(having, cascadesContext);
        GroupByBindings bindUniqueIdReplaceMap
                = getGroupByUniqueFuncReplaceMap(aggregate.getGroupByExpressions());
        for (Expression expression : havingExprs) {
            Expression boundExpr = havingAnalyzer.analyze(expression, rewriteContext);
            // logical plan builder not extract conjunction
            for (Expression conjunct : ExpressionUtils.extractConjunction(boundExpr)) {
                conjunct = bindExprUniqueIdWithGroupBy(conjunct, bindUniqueIdReplaceMap);
                conjunct = TypeCoercionUtils.castIfNotSameType(conjunct, BooleanType.INSTANCE);
                analyzedHaving.add(conjunct);
            }
        }

        return new LogicalHaving<>(analyzedHaving.build(), having.child());
    }

    private LogicalHaving<Plan> bindHavingByScopes(
            LogicalHaving<? extends Plan> having, Plan child,
            CascadesContext cascadesContext, Scope defaultScope, Supplier<Scope> backupScope) {

        SimpleExprAnalyzer analyzer = buildCustomSlotBinderAnalyzer(
                having, cascadesContext, defaultScope, false, true,
                (self, unboundSlot, bindRelationQualifierOnly) -> {
                    ExpressionAnalyzer.SlotBinding slots = self.bindSlotByScope(
                            unboundSlot, defaultScope, bindRelationQualifierOnly);
                    if (!slots.getBoundSlots().isEmpty()) {
                        return slots;
                    }
                    return self.bindSlotByScope(unboundSlot, backupScope.get(), bindRelationQualifierOnly)
                            .withQualifierOccupancyFrom(slots);
                });
        ImmutableSet.Builder<Expression> boundConjuncts = ImmutableSet.builder();
        GroupByBindings bindUniqueIdReplaceMap = getBelowAggregateGroupByUniqueFuncReplaceMap(having);
        for (Expression expr : having.getConjuncts()) {
            Expression boundExpr = analyzer.analyze(expr);
            // logical plan builder not extract conjunction
            for (Expression conjunct : ExpressionUtils.extractConjunction(boundExpr)) {
                conjunct = bindExprUniqueIdWithGroupBy(conjunct, bindUniqueIdReplaceMap);
                conjunct = TypeCoercionUtils.castIfNotSameType(conjunct, BooleanType.INSTANCE);
                boundConjuncts.add(conjunct);
            }
        }
        checkIfOutputAliasNameDuplicatedForGroupBy(boundConjuncts.build(),
                child instanceof LogicalProject ? ((LogicalProject<?>) child).getOutputs() : child.getOutput());
        return new LogicalHaving<>(boundConjuncts.build(), child);
    }

    // if disable only_full_group_by, rewrite project to use any_value for non-aggregate slots.
    // we first rewrite project(a, b + 1) => project(any_value(a) as 'a', b + 1),
    // then for the above having/qualify/sort, if a is not in aggregate function, we rewrite it to the new 'a'.
    private Optional<Plan> rewriteProjectForDisabledFullGroupBy(Plan plan) {
        if (SqlModeHelper.hasOnlyFullGroupBy()
                || !ExpressionUtils.hasNonWindowAggregateFunction(plan.getExpressions())) {
            return Optional.empty();
        }
        Optional<LogicalSort<Plan>> oldSort = Optional.empty();
        Optional<LogicalQualify<Plan>> oldQualify = Optional.empty();
        Optional<LogicalHaving<Plan>> oldHaving = Optional.empty();
        if (plan instanceof LogicalSort) {
            oldSort = Optional.of((LogicalSort<Plan>) plan);
            plan = oldSort.get().child();
        }
        if (plan instanceof LogicalQualify) {
            oldQualify = Optional.of((LogicalQualify<Plan>) plan);
            plan = oldQualify.get().child();
        }
        if (plan instanceof LogicalHaving) {
            oldHaving = Optional.of((LogicalHaving<Plan>) plan);
            plan = oldHaving.get().child();
        }
        if (!(plan instanceof LogicalProject)) {
            return Optional.empty();
        }
        LogicalProject<Plan> oldProject = (LogicalProject<Plan>) plan;
        Map<Slot, Expression> replaceMap = Maps.newHashMap();
        Builder<NamedExpression> newProjectBuilder
                = ImmutableList.builderWithExpectedSize(oldProject.getProjects().size());
        for (NamedExpression expr : oldProject.getProjects()) {
            if (expr instanceof SlotReference) {
                Alias alias = new Alias(new AnyValue(false, true, expr), expr.getName());
                newProjectBuilder.add(alias);
                // replaceMap.put((Slot) expr, alias);
                replaceMap.put((Slot) expr, alias.toSlot());
            } else {
                newProjectBuilder.add(expr);
            }
        }

        // for select sum(a) from t having a > 1 and sum(b) > 10
        // when handle with the having, replace map is empty, no need to rewrite 'a > 1' to 'any_value(a) > 1'
        // latter project rewrite to aggregate, and NormalAggregate can handle it.
        if (replaceMap.isEmpty()) {
            return Optional.empty();
        }

        // rebuild from bottom-up
        Plan result = oldProject.withProjects(newProjectBuilder.build());
        if (oldHaving.isPresent()) {
            LogicalHaving<Plan> having = oldHaving.get();
            ImmutableSet.Builder<Expression> newConjunctsBuilder
                    = ImmutableSet.builderWithExpectedSize(having.getConjuncts().size());
            for (Expression conjunct : having.getConjuncts()) {
                newConjunctsBuilder.add(replaceSlotExcludeNonWindowedAggFunc(conjunct, replaceMap));
            }
            result = having.withConjunctsAndChild(newConjunctsBuilder.build(), result);
        }
        if (oldQualify.isPresent()) {
            LogicalQualify<Plan> qualify = oldQualify.get();
            ImmutableSet.Builder<Expression> newConjunctsBuilder
                    = ImmutableSet.builderWithExpectedSize(qualify.getConjuncts().size());
            for (Expression conjunct : qualify.getConjuncts()) {
                newConjunctsBuilder.add(replaceSlotExcludeNonWindowedAggFunc(conjunct, replaceMap));
            }
            result = new LogicalQualify<>(newConjunctsBuilder.build(), result);
        }
        if (oldSort.isPresent()) {
            LogicalSort<Plan> sort = oldSort.get();
            ImmutableList.Builder<OrderKey> boundKeys
                    = ImmutableList.builderWithExpectedSize(sort.getOrderKeys().size());
            for (OrderKey orderKey : sort.getOrderKeys()) {
                Expression newExpr = replaceSlotExcludeNonWindowedAggFunc(orderKey.getExpr(), replaceMap);
                boundKeys.add(orderKey.withExpression(newExpr));
            }
            result = sort.withOrderKeysAndChild(boundKeys.build(), result);
        }
        return Optional.of(result);
    }

    private Expression replaceSlotExcludeNonWindowedAggFunc(Expression expression, Map<Slot, Expression> replaceMap) {
        return expression.accept(new DefaultExpressionRewriter<Void>() {
            @Override
            public Expression visitSlot(Slot slot, Void context) {
                return replaceMap.getOrDefault(slot, slot);
            }

            @Override
            public Expression visitAggregateFunction(AggregateFunction aggregateFunction, Void context) {
                // do not replace slot in non-windowed agg function
                return aggregateFunction;
            }

            @Override
            public Expression visitWindow(WindowExpression windowExpression, Void context) {
                WindowExpression newWindowExpression = (WindowExpression) super.visitWindow(windowExpression, context);
                Expression function = newWindowExpression.getFunction();
                if (function instanceof AggregateFunction) {
                    ImmutableList.Builder<Expression> newArguments
                            = ImmutableList.builderWithExpectedSize(function.children().size());
                    for (Expression arg : function.children()) {
                        newArguments.add(arg.accept(this, context));
                    }
                    newWindowExpression = newWindowExpression.withFunction(function.withChildren(newArguments.build()));
                }
                return newWindowExpression;
            }
        }, null);
    }

    private LogicalSort<LogicalSetOperation> bindSortWithSetOperation(
            MatchingContext<LogicalSort<LogicalSetOperation>> ctx) {
        LogicalSort<LogicalSetOperation> sort = ctx.root;
        CascadesContext cascadesContext = ctx.cascadesContext;

        List<Slot> childOutput = sort.child().getOutput();
        SimpleExprAnalyzer analyzer = buildSimpleExprAnalyzer(sort, cascadesContext, sort.children());
        Builder<OrderKey> boundKeys = ImmutableList.builderWithExpectedSize(sort.getOrderKeys().size());
        for (OrderKey orderKey : sort.getOrderKeys()) {
            Expression boundKey = bindWithOrdinal(orderKey.getExpr(), analyzer, childOutput);
            boundKeys.add(orderKey.withExpression(boundKey));
        }
        return new LogicalSort<>(boundKeys.build(), sort.child());
    }

    private LogicalJoin<Plan, Plan> bindJoin(MatchingContext<LogicalJoin<Plan, Plan>> ctx) {
        LogicalJoin<Plan, Plan> join = ctx.root;
        CascadesContext cascadesContext = ctx.cascadesContext;

        checkConflictAlias(join);

        SimpleExprAnalyzer analyzer = buildSimpleExprAnalyzer(join, cascadesContext, join.children());

        Builder<Expression> hashJoinConjuncts = ImmutableList.builderWithExpectedSize(
                join.getHashJoinConjuncts().size());
        for (Expression hashJoinConjunct : join.getHashJoinConjuncts()) {
            hashJoinConjunct = analyzer.analyze(hashJoinConjunct);
            hashJoinConjunct = TypeCoercionUtils.castIfNotSameType(hashJoinConjunct, BooleanType.INSTANCE);
            hashJoinConjuncts.add(hashJoinConjunct);
        }
        Builder<Expression> otherJoinConjuncts = ImmutableList.builderWithExpectedSize(
                join.getOtherJoinConjuncts().size());
        for (Expression otherJoinConjunct : join.getOtherJoinConjuncts()) {
            // after analyzed, 'a between 1 and 10' will rewrite to 'a >= 1 and a <= 10'
            Expression boundExpr = analyzer.analyze(otherJoinConjunct);
            for (Expression conjunct : ExpressionUtils.extractConjunction(boundExpr)) {
                conjunct = TypeCoercionUtils.castIfNotSameType(conjunct, BooleanType.INSTANCE);
                otherJoinConjuncts.add(conjunct);
            }
        }
        List<Expression> hashConjuncts = hashJoinConjuncts.build();
        List<Expression> otherConjuncts = otherJoinConjuncts.build();
        if (join.getJoinType().isAsofJoin()) {
            // validate hash conjuncts
            if (!JoinUtils.extractExpressionForHashTable(join.left().getOutput(), join.right().getOutput(),
                    hashConjuncts).second.isEmpty()) {
                throw new AnalysisException(String.format("ASOF join's hash conjuncts must be"
                        + " in form of t1.col = t2.col but its %s", hashConjuncts));
            }
            // validate match_condition's data type and normalize expression order
            // After normalization: left side of MATCH_CONDITION references left table (probe),
            // right side references right table (build). This is required by BE.
            boolean isValid = false;
            if (otherConjuncts.size() == 1) {
                Expression conjunct = otherConjuncts.get(0);
                if (conjunct instanceof ComparisonPredicate) {
                    if (conjunct.child(0).getDataType().isDateLikeType()
                            && conjunct.child(1).getDataType().isDateLikeType()) {
                        Set<Slot> leftSlots = join.left().getOutputSet();
                        Set<Slot> rightSlots = join.right().getOutputSet();
                        Set<Slot> leftUsedSlots = conjunct.child(0).getInputSlots();
                        Set<Slot> rightUsedSlots = conjunct.child(1).getInputSlots();
                        if (rightSlots.containsAll(leftUsedSlots) && leftSlots.containsAll(rightUsedSlots)) {
                            Set<Slot> temp = leftSlots;
                            leftSlots = rightSlots;
                            rightSlots = temp;
                            otherConjuncts = ImmutableList.of(((ComparisonPredicate) conjunct).commute());
                        }
                        if (!(leftSlots.containsAll(leftUsedSlots) && rightSlots.containsAll(rightUsedSlots))) {
                            throw new AnalysisException("MATCH_CONDITION must specify column from both table");
                        }
                        isValid = true;
                    } else {
                        throw new AnalysisException("only allow date, datetime and timestamptz in MATCH_CONDITION");
                    }
                }
            }
            if (!isValid) {
                // other unexpected error
                throw new AnalysisException(String.format("MATCH_CONDITION is invalid %s",
                        Joiner.on(",").join(otherConjuncts)));
            }
        }
        return new LogicalJoin<>(join.getJoinType(),
                hashConjuncts, otherConjuncts,
                join.getDistributeHint(), join.getMarkJoinSlotReference(),
                join.children(), null);
    }

    private void checkConflictAlias(Plan plan) {
        Set<String> existsTableNames = Sets.newLinkedHashSet();
        Consumer<String> checkAlias = tableAliasName -> {
            if (!existsTableNames.add(tableAliasName)) {
                String tableName = tableAliasName.substring(tableAliasName.lastIndexOf('.') + 1);
                throw new AnalysisException("Not unique table/alias: '" + tableName + "'");
            }
        };

        boolean stopCheckChildren = true;
        plan.foreach(p -> {
            if (p instanceof LogicalSubQueryAlias) {
                String alias = ((LogicalSubQueryAlias<?>) p).getAlias();
                String dbName = getDbName(p.children().get(0));
                String result = dbName + "." + alias;
                checkAlias.accept(result);
                return stopCheckChildren;

            } else if (p instanceof LogicalCatalogRelation) {
                String table = ((LogicalCatalogRelation) p).qualifiedName();
                checkAlias.accept(table);
                return stopCheckChildren;
            } else {
                return !stopCheckChildren;
            }
        });
    }

    private String getDbName(Plan plan) {
        if (plan instanceof LogicalCatalogRelation) {
            return ((LogicalCatalogRelation) plan).qualifiedName().split("\\.")[0]
                    + ((LogicalCatalogRelation) plan).qualifiedName().split("\\.")[1];
        } else if (plan instanceof LogicalSubQueryAlias) {
            return ((LogicalSubQueryAlias<?>) plan).getQualifier().get(0)
                    + ((LogicalSubQueryAlias<?>) plan).getQualifier().get(1);

        } else {
            return "default-catalog" + "default-db";
        }
    }

    private LogicalPlan bindUsingJoin(MatchingContext<LogicalUsingJoin<Plan, Plan>> ctx) {
        LogicalUsingJoin<Plan, Plan> using = ctx.root;
        CascadesContext cascadesContext = ctx.cascadesContext;
        List<Expression> unboundHashJoinConjunct = using.getUsingSlots();

        Scope leftScope = toScope(cascadesContext, using.left().getOutput(), using.left().getAsteriskOutput());
        Scope rightScope = toScope(cascadesContext, using.right().getOutput(), using.right().getAsteriskOutput());
        ExpressionRewriteContext rewriteContext = new ExpressionRewriteContext(using, cascadesContext);

        Builder<Expression> hashEqExprs = ImmutableList.builderWithExpectedSize(unboundHashJoinConjunct.size());
        List<Slot> leftConjunctsSlots = Lists.newArrayList();
        List<Slot> rightConjunctsSlots = Lists.newArrayList();
        for (Expression usingColumn : unboundHashJoinConjunct) {
            ExpressionAnalyzer leftExprAnalyzer = new ExpressionAnalyzer(
                    using, leftScope, cascadesContext, true, false);
            Expression usingLeftSlot = leftExprAnalyzer.analyze(usingColumn, rewriteContext);

            ExpressionAnalyzer rightExprAnalyzer = new ExpressionAnalyzer(
                    using, rightScope, cascadesContext, true, false);
            Expression usingRightSlot = rightExprAnalyzer.analyze(usingColumn, rewriteContext);
            leftConjunctsSlots.add((Slot) usingLeftSlot);
            rightConjunctsSlots.add((Slot) usingRightSlot);
            hashEqExprs.add(new EqualTo(usingLeftSlot, usingRightSlot));
        }

        JoinType joinType = using.getJoinType() == JoinType.CROSS_JOIN
                ? JoinType.INNER_JOIN : using.getJoinType();
        LogicalJoin<Plan, Plan> join = new LogicalJoin<>(joinType,
                hashEqExprs.build(), using.getMatchCondition().map(ImmutableList::of).orElse(ImmutableList.of()),
                using.getDistributeHint(), Optional.empty(),
                using.children(), null);

        // Build Project on top of join with correct merge key semantics
        List<Slot> joinOutput = join.getOutput();
        Set<Slot> leftUsingSlotSet = ImmutableSet.copyOf(leftConjunctsSlots);
        Set<Slot> rightUsingSlotSet = ImmutableSet.copyOf(rightConjunctsSlots);

        // Build project expressions: merged key(s) + all join output columns
        ImmutableList.Builder<NamedExpression> projectExprs = ImmutableList.builder();
        ImmutableList.Builder<NamedExpression> asteriskOutputs = ImmutableList.builder();

        // 1. Add merged key columns (without qualifier). A forwarded key keeps the preserved side's
        // ExprId so qualified and unqualified references denote the same column in GROUP BY/HAVING/ORDER BY.
        // Only FULL OUTER JOIN computes a new key and therefore needs a new Alias.
        for (int i = 0; i < leftConjunctsSlots.size(); i++) {
            Slot leftSlot = leftConjunctsSlots.get(i);
            Slot rightSlot = rightConjunctsSlots.get(i);
            String colName = leftSlot.getName();
            NamedExpression mergeExpr;
            if (joinType.isFullOuterJoin()) {
                // FULL OUTER JOIN: COALESCE(left, right)
                mergeExpr = new Alias(new Coalesce(leftSlot, rightSlot), colName);
            } else if (joinType.isRightJoin() || joinType.isRightSemiOrAntiJoin()) {
                // RIGHT OUTER / RIGHT SEMI / RIGHT ANTI: use right side (preserved side)
                mergeExpr = rightSlot.withQualifier(ImmutableList.of());
            } else {
                // LEFT OUTER / INNER / LEFT SEMI / LEFT ANTI / CROSS: use left side
                mergeExpr = leftSlot.withQualifier(ImmutableList.of());
            }
            projectExprs.add(mergeExpr);
            asteriskOutputs.add(mergeExpr);
        }

        // 2. Pass through all join output columns (with original qualifiers)
        for (Slot slot : joinOutput) {
            projectExprs.add(slot);
        }

        // 3. Build asterisk output: merged USING keys + child asterisk output without current USING keys.
        for (Slot slot : join.getAsteriskOutput()) {
            if (!leftUsingSlotSet.contains(slot) && !rightUsingSlotSet.contains(slot)) {
                asteriskOutputs.add(slot);
            }
        }

        return new LogicalProject<>(projectExprs.build(), false,
                asteriskOutputs.build(), ImmutableList.of(join));
    }

    private Plan bindProject(MatchingContext<LogicalProject<Plan>> ctx) {
        LogicalProject<Plan> project = ctx.root;
        CascadesContext cascadesContext = ctx.cascadesContext;

        SimpleExprAnalyzer analyzer = buildSimpleExprAnalyzer(project, cascadesContext, project.children());
        Builder<NamedExpression> boundProjectionsBuilder
                = ImmutableList.builderWithExpectedSize(project.getProjects().size());
        StatementContext statementContext = ctx.statementContext;
        for (Expression expression : project.getProjects()) {
            Expression expr = analyzer.analyze(expression);
            if (!(expr instanceof BoundStar)) {
                // empty group by, NullableAggregateFunction should be always nullable
                boundProjectionsBuilder.add(
                        (NamedExpression) AdjustAggregateNullableForEmptySet.replaceExpression(expr, true));
            } else {
                UnboundStar unboundStar = (UnboundStar) expression;
                List<NamedExpression> excepts = unboundStar.getExceptedSlots();
                Set<NamedExpression> boundExcepts = Suppliers.memoize(() -> analyzer.analyzeToSet(excepts)).get();
                BoundStar boundStar = (BoundStar) expr;

                List<Slot> slots = exceptStarSlots(boundExcepts, boundStar);

                List<NamedExpression> replaces = unboundStar.getReplacedAlias();
                if (!replaces.isEmpty()) {
                    final Map<Expression, Expression> replaceMap = new HashMap<>();
                    final Set<Expression> replaced = new HashSet<>();
                    Supplier<List<NamedExpression>> boundReplaces = Suppliers.memoize(
                            () -> analyzer.analyzeToList(replaces));
                    for (NamedExpression replace : boundReplaces.get()) {
                        Preconditions.checkArgument(replace instanceof Alias);
                        Alias alias = (Alias) replace;
                        UnboundSlot unboundSlot = new UnboundSlot(alias.getName());
                        Expression slot = analyzer.analyze(unboundSlot);
                        if (replaceMap.containsKey(slot)) {
                            throw new AnalysisException("Duplicate replace column name: " + alias.getName());
                        }
                        replaceMap.put(slot, alias);
                    }

                    Collection c = CollectionUtils.intersection(boundExcepts, replaceMap.keySet());
                    if (!c.isEmpty()) {
                        throw new AnalysisException("Replace column name: " + c + " is in excepts");
                    }
                    for (Slot s : slots) {
                        Expression e = ExpressionUtils.replace(s, replaceMap);
                        if (s != e) {
                            replaced.add(s);
                        }
                        boundProjectionsBuilder.add((NamedExpression) e);
                    }

                    if (replaced.size() != replaceMap.size()) {
                        replaceMap.keySet().removeAll(replaced);
                        throw new AnalysisException("Invalid replace column name: " + replaceMap.keySet());
                    }
                } else {
                    boundProjectionsBuilder.addAll(slots);
                }

                // for create view stmt expand star
                List<Slot> slotsForLambda = slots;
                unboundStar.getIndexInSqlString().ifPresent(pair -> {
                    statementContext.addIndexInSqlToString(pair, toSqlWithBackquote(slotsForLambda));
                });
            }
        }
        project = project.withProjects(boundProjectionsBuilder.build());
        return rewriteProjectForDisabledFullGroupBy(project).orElse(project);
    }

    private Plan bindLoadProject(MatchingContext<LogicalLoadProject<Plan>> ctx) {
        LogicalLoadProject<Plan> project = ctx.root;
        CascadesContext cascadesContext = ctx.cascadesContext;

        SimpleExprAnalyzer analyzer = buildSimpleExprAnalyzer(project, cascadesContext, project.children());
        Builder<NamedExpression> boundProjections = ImmutableList.builderWithExpectedSize(project.getProjects().size());
        StatementContext statementContext = ctx.statementContext;
        for (Expression expression : project.getProjects()) {
            Expression expr = analyzer.analyze(expression);
            if (!(expr instanceof BoundStar)) {
                boundProjections.add((NamedExpression) expr);
            } else {
                UnboundStar unboundStar = (UnboundStar) expression;
                List<NamedExpression> excepts = unboundStar.getExceptedSlots();
                Set<NamedExpression> boundExcepts = Suppliers.memoize(() -> analyzer.analyzeToSet(excepts)).get();
                BoundStar boundStar = (BoundStar) expr;

                List<Slot> slots = exceptStarSlots(boundExcepts, boundStar);

                List<NamedExpression> replaces = unboundStar.getReplacedAlias();
                if (!replaces.isEmpty()) {
                    final Map<Expression, Expression> replaceMap = new HashMap<>();
                    final Set<Expression> replaced = new HashSet<>();
                    Supplier<List<NamedExpression>> boundReplaces = Suppliers.memoize(
                            () -> analyzer.analyzeToList(replaces));
                    for (NamedExpression replace : boundReplaces.get()) {
                        Preconditions.checkArgument(replace instanceof Alias);
                        Alias alias = (Alias) replace;
                        UnboundSlot unboundSlot = new UnboundSlot(alias.getName());
                        Expression slot = analyzer.analyze(unboundSlot);
                        if (replaceMap.containsKey(slot)) {
                            throw new AnalysisException("Duplicate replace column name: " + alias.getName());
                        }
                        replaceMap.put(slot, alias);
                    }

                    Collection c = CollectionUtils.intersection(boundExcepts, replaceMap.keySet());
                    if (!c.isEmpty()) {
                        throw new AnalysisException("Replace column name: " + c + " is in excepts");
                    }
                    for (Slot s : slots) {
                        Expression e = ExpressionUtils.replace(s, replaceMap);
                        if (s != e) {
                            replaced.add(s);
                        }
                        boundProjections.add((NamedExpression) e);
                    }

                    if (replaced.size() != replaceMap.size()) {
                        replaceMap.keySet().removeAll(replaced);
                        throw new AnalysisException("Invalid replace column name: " + replaceMap.keySet());
                    }
                } else {
                    boundProjections.addAll(slots);
                }

                // for create view stmt expand star
                List<Slot> slotsForLambda = slots;
                unboundStar.getIndexInSqlString().ifPresent(pair -> {
                    statementContext.addIndexInSqlToString(pair, toSqlWithBackquote(slotsForLambda));
                });
            }
        }
        return project.withProjects(boundProjections.build());
    }

    private Plan bindFilter(MatchingContext<LogicalFilter<Plan>> ctx) {
        LogicalFilter<Plan> filter = ctx.root;
        CascadesContext cascadesContext = ctx.cascadesContext;

        SimpleExprAnalyzer analyzer = buildSimpleExprAnalyzer(filter, cascadesContext, filter.children());
        ImmutableSet.Builder<Expression> boundConjuncts = ImmutableSet.builder();
        boolean changed = false;
        for (Expression expr : filter.getConjuncts()) {
            Expression boundExpr = analyzer.analyze(expr);
            // logical plan builder not extract conjunction
            for (Expression conjunct : ExpressionUtils.extractConjunction(boundExpr)) {
                conjunct = TypeCoercionUtils.castIfNotSameType(conjunct, BooleanType.INSTANCE);
                changed |= conjunct != expr;
                boundConjuncts.add(conjunct);
            }
        }
        if (!changed) {
            return filter;
        }
        return new LogicalFilter<>(boundConjuncts.build(), filter.child());
    }

    private Plan bindPreFilter(MatchingContext<LogicalPreFilter<Plan>> ctx) {
        LogicalPreFilter<Plan> filter = ctx.root;
        CascadesContext cascadesContext = ctx.cascadesContext;

        SimpleExprAnalyzer analyzer = buildSimpleExprAnalyzer(filter, cascadesContext, filter.children());
        ImmutableSet.Builder<Expression> boundConjuncts = ImmutableSet.builder();
        for (Expression conjunct : filter.getConjuncts()) {
            Expression boundExpr = analyzer.analyze(conjunct);
            // create load plan no extract conjunctions
            for (Expression boundConjunct : ExpressionUtils.extractConjunction(boundExpr)) {
                boundConjunct = TypeCoercionUtils.castIfNotSameType(boundConjunct, BooleanType.INSTANCE);
                boundConjuncts.add(boundConjunct);
            }
        }
        return new LogicalPreFilter<>(boundConjuncts.build(), filter.child());
    }

    /**
     * there a dup table sales
     * CREATE TABLE sales (
     *    year INT,
     *    country STRING,
     *    product STRING,
     *    profit INT
     * )
     * DISTRIBUTED BY HASH(`year`)
     * PROPERTIES (
     * "replication_num" = "1"
     * );
     * 1.qualify -> project
     * for example :
     * select year + 1 as year from sales qualify row_number() over (order by year, country) = 1;
     * We are binding the year field of table sales. Instead of renaming year
     * -----------------------------------------------------------------------------------------------------------------
     * 2.qualify -> project(distinct)
     * for example:
     * select distinct year + 1, country from sales qualify row_number() over (order by year + 1) > 1;
     * We are binding the year field of table sales.
     * -----------------------------------------------------------------------------------------------------------------
     * 3.qualify -> project(distinct) -> agg
     * for example:
     * select distinct year + 1 as year from sales group by year qualify row_number() over (order by year) = 1;
     * We are binding the year field of group by output. Instead of renaming year
     * -----------------------------------------------------------------------------------------------------------------
     * 4.qualify -> project(distinct) -> having -> agg
     * for example:
     * select distinct year,country from sales group by year,country having year > 2000
     * qualify row_number() over (order by year + 1) > 1;
     * We are binding the year field of group output.
     *-----------------------------------------------------------------------------------------------------------------
     * Note: For the query without agg, we first bind slot from the child of the project.
     * If it cannot be bound in the child, then bind slot from the project.
     * If query with agg, we bind slot from the group by first. if not then bind slot from the group output
     * or not bind slot from the agg child output finally.
     */
    private Plan bindQualifyProject(MatchingContext<LogicalQualify<LogicalProject<Plan>>> ctx) {
        LogicalQualify<LogicalProject<Plan>> qualify = ctx.root;
        CascadesContext cascadesContext = ctx.cascadesContext;
        LogicalProject<Plan> project = qualify.child();
        ImmutableSet.Builder<Expression> boundConjuncts = ImmutableSet.builder();
        if (project.child() instanceof Aggregate) {
            Aggregate<Plan> aggregate = (Aggregate<Plan>) project.child();
            bindQualifyByAggregate(aggregate, cascadesContext, qualify, boundConjuncts);
        } else if (project.child() instanceof LogicalHaving) {
            LogicalHaving<Plan> having = (LogicalHaving<Plan>) project.child();
            if (having.child() instanceof Aggregate) {
                Aggregate<Plan> aggregate = (Aggregate<Plan>) having.child();
                bindQualifyByAggregate(aggregate, cascadesContext, qualify, boundConjuncts);
            } else {
                throw new AnalysisException("unknown query structure");
            }
        } else {
            bindQualifyByProject(project, cascadesContext, qualify, boundConjuncts);
        }
        return new LogicalQualify<>(boundConjuncts.build(), qualify.child());
    }

    /**
     * 1.qualify -> having -> agg
     * for example:
     * select country, sum(profit) as total, row_number() over (order by country) as rk from sales where year >= 2000
     * group by country having sum(profit) > 100 qualify rk = 1
     * We are binding the country field from group by.
     * -----------------------------------------------------------------------------------------------------------------
     * 2.qualify -> having -> project
     * for example:
     * select year, country, profit, row_number() over (partition by year, country order by profit desc) as rk from
     * (select * from sales) a where year >= 2000 having profit > 200 qualify rk = 1 order by profit,country limit 3
     * We are binding year/country/profit from sales
     * -----------------------------------------------------------------------------------------------------------------
     * 3.qualify -> having -> project(distinct)
     * for example:
     * select distinct year + 1 as year from sales qualify row_number() over (order by year) = 1;
     * we are binding year from sales. Instead of renaming year
     */
    private Plan bindQualifyHaving(MatchingContext<LogicalQualify<LogicalHaving<Plan>>> ctx) {
        LogicalQualify<LogicalHaving<Plan>> qualify = ctx.root;
        CascadesContext cascadesContext = ctx.cascadesContext;
        LogicalHaving<Plan> having = qualify.child();
        ImmutableSet.Builder<Expression> boundConjuncts = ImmutableSet.builder();
        if (having.child() instanceof Aggregate) {
            bindQualifyByAggregate((Aggregate<? extends Plan>) having.child(), cascadesContext, qualify,
                    boundConjuncts);
        } else {
            bindQualifyByProject((LogicalProject<? extends Plan>) having.child(), cascadesContext, qualify,
                    boundConjuncts);
        }
        return new LogicalQualify<>(boundConjuncts.build(), qualify.child());
    }

    /**
     * qualify -> agg
     * for example:
     * select country, sum(profit) as total, row_number() over (order by country) as rk from sales qualify rk > 1
     * we are binding the country field from group by.
     */
    private Plan bindQualifyAggregate(MatchingContext<LogicalQualify<Aggregate<Plan>>> ctx) {
        LogicalQualify<Aggregate<Plan>> qualify = ctx.root;
        CascadesContext cascadesContext = ctx.cascadesContext;
        Aggregate<Plan> aggregate = qualify.child();
        ImmutableSet.Builder<Expression> boundConjuncts = ImmutableSet.builder();
        bindQualifyByAggregate(aggregate, cascadesContext, qualify, boundConjuncts);
        return new LogicalQualify<>(boundConjuncts.build(), qualify.child());
    }

    private void bindQualifyByProject(LogicalProject<? extends Plan> project, CascadesContext cascadesContext,
                                    LogicalQualify<? extends Plan> qualify,
                                    ImmutableSet.Builder<Expression> boundConjuncts) {
        Supplier<Scope> defaultScope = Suppliers.memoize(() ->
                toScope(cascadesContext, PlanUtils.fastGetChildrenOutputs(project.children()))
        );
        Scope backupScope = toScope(cascadesContext, project.getOutput());

        SimpleExprAnalyzer analyzer = buildCustomSlotBinderAnalyzer(
                qualify, cascadesContext, defaultScope.get(), true, true,
                (self, unboundSlot, bindRelationQualifierOnly) -> {
                    ExpressionAnalyzer.SlotBinding slots = self.bindSlotByScope(
                            unboundSlot, defaultScope.get(), bindRelationQualifierOnly);
                    if (!slots.getBoundSlots().isEmpty()) {
                        return slots;
                    }
                    return self.bindSlotByScope(unboundSlot, backupScope, bindRelationQualifierOnly)
                            .withQualifierOccupancyFrom(slots);
                });
        GroupByBindings bindUniqueIdReplaceMap = getBelowAggregateGroupByUniqueFuncReplaceMap(qualify);
        for (Expression expr : qualify.getConjuncts()) {
            Expression boundExpr = analyzer.analyze(expr);
            // logical plan builder no extract conjunctions
            for (Expression conjunct : ExpressionUtils.extractConjunction(boundExpr)) {
                conjunct = bindExprUniqueIdWithGroupBy(conjunct, bindUniqueIdReplaceMap);
                conjunct = TypeCoercionUtils.castIfNotSameType(conjunct, BooleanType.INSTANCE);
                boundConjuncts.add(conjunct);
            }
        }
    }

    private void bindQualifyByAggregate(Aggregate<? extends Plan> aggregate, CascadesContext cascadesContext,
                                      LogicalQualify<? extends Plan> qualify,
                                      ImmutableSet.Builder<Expression> boundConjuncts) {
        Supplier<CustomSlotBinderAnalyzer> bindByAggChild = Suppliers.memoize(() -> {
            Scope aggChildOutputScope
                    = toScope(cascadesContext, PlanUtils.fastGetChildrenOutputs(aggregate.children()));
            return (analyzer, unboundSlot, bindRelationQualifierOnly) ->
                    analyzer.bindSlotByScope(unboundSlot, aggChildOutputScope, bindRelationQualifierOnly);
        });
        Scope aggOutputScope = toScope(cascadesContext, aggregate.getOutput());
        Supplier<CustomSlotBinderAnalyzer> bindByGroupByThenAggOutputThenAggChildOutput = Suppliers.memoize(() -> {
            List<Expression> groupByExprs = aggregate.getGroupByExpressions();
            ImmutableList.Builder<Slot> groupBySlots = ImmutableList.builderWithExpectedSize(groupByExprs.size());
            for (Expression groupBy : groupByExprs) {
                if (groupBy instanceof Slot) {
                    groupBySlots.add((Slot) groupBy);
                }
            }
            Scope groupBySlotsScope = toScope(cascadesContext, groupBySlots.build());

            return (analyzer, unboundSlot, bindRelationQualifierOnly) -> {
                ExpressionAnalyzer.SlotBinding boundInGroupBy = analyzer.bindSlotByScope(
                        unboundSlot, groupBySlotsScope, bindRelationQualifierOnly);
                if (!boundInGroupBy.getBoundSlots().isEmpty()) {
                    return boundInGroupBy.firstOrEmpty();
                }
                ExpressionAnalyzer.SlotBinding boundInAggOutput = analyzer.bindSlotByScope(
                        unboundSlot, aggOutputScope, bindRelationQualifierOnly);
                if (!boundInAggOutput.getBoundSlots().isEmpty()) {
                    return boundInAggOutput.firstOrEmpty().withQualifierOccupancyFrom(boundInGroupBy);
                }
                return bindByAggChild.get().bindSlot(analyzer, unboundSlot, bindRelationQualifierOnly)
                        .firstOrEmpty()
                        .withQualifierOccupancyFrom(boundInGroupBy)
                        .withQualifierOccupancyFrom(boundInAggOutput);
            };
        });

        ExpressionAnalyzer qualifyAnalyzer = new ExpressionAnalyzer(qualify, aggOutputScope, cascadesContext,
                true, true) {
            @Override
            protected List<? extends Expression> bindSlotByThisScope(UnboundSlot unboundSlot) {
                return bindByGroupByThenAggOutputThenAggChildOutput.get()
                        .bindSlot(this, unboundSlot, false).getBoundSlots();
            }

            @Override
            protected SlotBinding bindSlotByRelationQualifierInThisScope(UnboundSlot unboundSlot) {
                return bindByGroupByThenAggOutputThenAggChildOutput.get().bindSlot(this, unboundSlot, true);
            }
        };

        GroupByBindings bindUniqueIdReplaceMap
                = getGroupByUniqueFuncReplaceMap(aggregate.getGroupByExpressions());
        ExpressionRewriteContext rewriteContext = new ExpressionRewriteContext(qualify, cascadesContext);
        for (Expression expression : qualify.getConjuncts()) {
            Expression boundExpr = qualifyAnalyzer.analyze(expression, rewriteContext);
            // logical plan builder no extract conjunction
            for (Expression boundConjunct : ExpressionUtils.extractConjunction(boundExpr)) {
                boundConjunct = bindExprUniqueIdWithGroupBy(boundConjunct, bindUniqueIdReplaceMap);
                boundConjunct = TypeCoercionUtils.castIfNotSameType(boundConjunct, BooleanType.INSTANCE);
                boundConjuncts.add(boundConjunct);
            }
        }
    }

    private List<Slot> exceptStarSlots(Set<NamedExpression> boundExcepts, BoundStar boundStar) {
        List<Slot> slots = boundStar.getSlots();
        if (!boundExcepts.isEmpty()) {
            slots = Utils.filterImmutableList(slots, slot -> !boundExcepts.contains(slot));
            if (slots.isEmpty()) {
                throw new AnalysisException("All slots in * EXCEPT clause are excepted");
            }
        }
        return slots;
    }

    private Plan bindAggregate(MatchingContext<LogicalAggregate<Plan>> ctx) {
        LogicalAggregate<Plan> agg = ctx.root;
        CascadesContext cascadesContext = ctx.cascadesContext;

        SimpleExprAnalyzer aggOutputAnalyzer = buildSimpleExprAnalyzer(agg, cascadesContext, agg.children());
        List<NamedExpression> boundAggOutput = aggOutputAnalyzer.analyzeToList(agg.getOutputExpressions());
        List<NamedExpression> boundProjections = new ArrayList<>(boundAggOutput.size());
        for (int i = 0; i < boundAggOutput.size(); i++) {
            NamedExpression output = boundAggOutput.get(i);
            if (output instanceof BoundStar) {
                UnboundStar unboundStar = (UnboundStar) agg.getOutputExpression(i);
                if (!unboundStar.getReplacedAlias().isEmpty()) {
                    // If user use * replace in agg, witch slot the group by clause should reference is ambiguous.
                    // For example, select * replace (col % 2 as col) from t group by col
                    // The sql should be rewritten like follows:
                    // select * except (col), col % 2 as col1 from t group by ..., col1
                    // or
                    // select * except (col), col % 2 as col1 from t group by ..., col -- group by origin col in t
                    throw new AnalysisException("* REPLACE in agg clause is not supported, use * EXCEPT instead");
                }
                List<NamedExpression> excepts = unboundStar.getExceptedSlots();
                Set<NamedExpression> boundExcepts = Suppliers.memoize(
                        () -> aggOutputAnalyzer.analyzeToSet(excepts)).get();
                List<Slot> slots = exceptStarSlots(boundExcepts, (BoundStar) output);
                boundProjections.addAll(slots);
            } else {
                boundProjections.add(output);
            }
        }

        Supplier<Scope> aggOutputScope = buildAggOutputScope(boundProjections, cascadesContext);
        List<Expression> boundGroupBy = bindGroupBy(
                agg, agg.getGroupByExpressions(), boundProjections, aggOutputScope, cascadesContext);
        boundGroupBy = bindGroupByUniqueId(boundGroupBy);
        boundProjections = bindExprsUniqueIdWithGroupBy(boundProjections, boundGroupBy);
        boundProjections = processNonStandardAggregate(boundProjections, boundGroupBy);
        return agg.withGroupByAndOutput(boundGroupBy, boundProjections);
    }

    /**
     *  Bind unique function's unique id.
     *  If two group by expressions equal when ignore unique id, then they should be the same,
     *  then will replace one to another.
     */
    private List<Expression> bindGroupByUniqueId(List<Expression> groupByExpressions) {
        // if two group expression equals ignore unique id, then their unique function's unique id should the
        // same, for example:
        // 1. for 'group by a + random(), a + random()', the two 'random()' should the same, and replace the second
        //    group by to the first group by;
        // 2. for 'group by a + random(), a + random() + 1', the two 'random()' will be different.
        int containsUniqueGroupByCount = 0;
        for (Expression groupByExpr : groupByExpressions) {
            if (groupByExpr.containsVolatileExpression()) {
                containsUniqueGroupByCount++;
            }
        }
        if (containsUniqueGroupByCount <= 1) {
            return groupByExpressions;
        }

        // ignore unique id expression => origin expression
        Map<Expression, Expression> ignoreUniqueIdGroupByExprs = Maps.newHashMap();
        ImmutableList.Builder<Expression> newGroupByBuilder = ImmutableList.builderWithExpectedSize(
                groupByExpressions.size());
        for (Expression groupByExpr : groupByExpressions) {
            Expression newGroupByExpr = groupByExpr;
            if (groupByExpr.containsVolatileExpression()) {
                Expression ignoreUniqueIdExpr = ExpressionUtils.setIgnoreUniqueIdForVolatileExpression(groupByExpr,
                        true);
                Expression previousGroupByExpr = ignoreUniqueIdGroupByExprs.get(ignoreUniqueIdExpr);
                if (previousGroupByExpr == null) {
                    ignoreUniqueIdGroupByExprs.put(ignoreUniqueIdExpr, groupByExpr);
                } else {
                    // use previous group by replace current
                    newGroupByExpr = previousGroupByExpr;
                }
            }
            newGroupByBuilder.add(newGroupByExpr);
        }

        return newGroupByBuilder.build();
    }

    private <T extends Expression> List<T> bindExprsUniqueIdWithGroupBy(List<T> expressions,
            List<Expression> groupByExpression) {
        GroupByBindings bindings = getGroupByUniqueFuncReplaceMap(groupByExpression);
        if (bindings.isEmpty()) {
            return expressions;
        }
        ImmutableList.Builder<T> newExprBuilder = ImmutableList.builderWithExpectedSize(expressions.size());
        for (T expression : expressions) {
            newExprBuilder.add(bindExprUniqueIdWithGroupBy(expression, bindings));
        }
        return newExprBuilder.build();
    }

    private static final class GroupByBindings {
        private static final GroupByBindings EMPTY = new GroupByBindings(ImmutableMap.of(), ImmutableMap.of());

        private final Map<Expression, Expression> volatileExpressions;
        private final Map<Expression, Expression> comparisonExpressions;

        private GroupByBindings(Map<Expression, Expression> volatileExpressions,
                Map<Expression, Expression> comparisonExpressions) {
            this.volatileExpressions = volatileExpressions;
            this.comparisonExpressions = comparisonExpressions;
        }

        private boolean isEmpty() {
            return volatileExpressions.isEmpty() && comparisonExpressions.isEmpty();
        }
    }

    private static Expression withoutDeferredComparisonRange(
            Expression expression, Map<Expression, Expression> cache) {
        Expression cached = cache.get(expression);
        if (cached != null) {
            return cached;
        }
        if (!expression.containsType(Cast.class)) {
            cache.put(expression, expression);
            return expression;
        }
        ImmutableList.Builder<Expression> children = ImmutableList.builderWithExpectedSize(expression.arity());
        boolean changed = false;
        for (Expression child : expression.children()) {
            Expression normalized = withoutDeferredComparisonRange(child, cache);
            changed |= normalized != child;
            children.add(normalized);
        }
        Expression normalized = changed ? expression.withChildren(children.build()) : expression;
        if (normalized instanceof Cast) {
            normalized = ((Cast) normalized).withoutDeferredComparisonRange();
        }
        cache.put(expression, normalized);
        return normalized;
    }

    private static boolean hasNarrowingDecimalCast(Expression expression) {
        return expression.containsType(Cast.class) && expression.anyMatch(node -> {
            if (!(node instanceof Cast)) {
                return false;
            }
            Cast cast = (Cast) node;
            DataType source = cast.child().getDataType();
            DataType target = cast.getDataType();
            return source instanceof DecimalV3Type && (target.isFloatLikeType()
                    || target instanceof DecimalV3Type && ((DecimalV3Type) target).getScale()
                            < ((DecimalV3Type) source).getScale());
        });
    }

    // for sql 'select a + random(),  a + random(10) + 1 from t group by a + random(), a +random(10)',
    // notice the random() have different unique id, need bind the select list 'a + random' to the first group by
    // expression, and bind the select list 'a + random(10) + 1' to second group by expression.
    // for unique function, we bind their unique id to group by expression's unique id,
    // and bind only for agg/having/sort/qualify plan node.
    // the bind steps:
    // 1. find group by expression which contains unique function, put them into a replaced map M,
    //    the map key is group by expression with ignore unique id, the map value is the origin group by expression.
    // 2. for an expression E, when want to bind its unique ids, do:
    //    a) let E1 = rewrite E with ignore unique ids;
    //    b) let E2 = replace E1's sub expression using the group by replaced map M;
    //    c) let E3 = rewrite E2 with enable unique ids. then E3 is the bind unique id expression for E.
    private <T extends Expression> T bindExprUniqueIdWithGroupBy(T expression,
            GroupByBindings bindings) {
        if (bindings.isEmpty()) {
            return expression;
        }
        Expression resExpr = expression;
        boolean ignoreVolatileId = resExpr.containsVolatileExpression()
                && !bindings.volatileExpressions.isEmpty();
        if (ignoreVolatileId) {
            // Match comparison casts while volatile IDs are still ignored.
            resExpr = ExpressionUtils.setIgnoreUniqueIdForVolatileExpression(resExpr, true);
        }
        if (!bindings.comparisonExpressions.isEmpty() && resExpr.containsType(Cast.class)) {
            Map<Expression, Expression> cache = new IdentityHashMap<>();
            Set<AggregateFunction> regularAggregates = Sets.newIdentityHashSet();
            regularAggregates.addAll(PlanUtils.CollectNonWindowedAggFuncs.collect(resExpr));
            // Only GROUP BY matching ignores the deferred bit; filters keep distinct comparison semantics.
            resExpr = resExpr.rewriteDownShortCircuitDown(candidate -> {
                Expression exact = bindings.comparisonExpressions.get(candidate);
                return exact != null ? exact
                        : bindings.comparisonExpressions.getOrDefault(
                                withoutDeferredComparisonRange(candidate, cache), candidate);
            }, candidate -> !regularAggregates.contains(candidate)
                    && !candidate.equals(bindings.comparisonExpressions.get(candidate)), true);
        }
        if (ignoreVolatileId) {
            resExpr = ExpressionUtils.replace(resExpr, bindings.volatileExpressions);
            resExpr = ExpressionUtils.setIgnoreUniqueIdForVolatileExpression(resExpr, false);
        }
        return (T) resExpr;
    }

    private GroupByBindings getBelowAggregateGroupByUniqueFuncReplaceMap(Plan plan) {
        while (true) {
            // include LogicalAggregate and LogicalRepeat
            if (plan instanceof Aggregate) {
                return getGroupByUniqueFuncReplaceMap(((Aggregate<?>) plan).getGroupByExpressions());
            } else if (plan instanceof LogicalProject) {
                LogicalProject<?> project = (LogicalProject<?>) plan;
                // 'select distinct a, b, c from t' will rewrite to 'select a, b, c from t group by a, b, c'
                if (project.isDistinct() && !ExpressionUtils.hasNonWindowAggregateFunction(project.getProjects())) {
                    List<Expression> groupByExpressions
                            = Lists.newArrayListWithExpectedSize(project.getProjects().size());
                    for (NamedExpression expr : project.getProjects()) {
                        if (expr instanceof Alias) {
                            groupByExpressions.add(((Alias) expr).child());
                        }
                    }
                    return getGroupByUniqueFuncReplaceMap(groupByExpressions);
                }
                // for project in 'select sum(a) from t' will rewrite to 'select sum(a) from t group by ()',
                // since its group by list is empty, so no need to collect its group by expressions.
                break;
            } else if (plan instanceof LogicalSort || plan instanceof LogicalHaving || plan instanceof LogicalQualify) {
                plan = plan.child(0);
            } else {
                break;
            }
        }

        return GroupByBindings.EMPTY;
    }

    private GroupByBindings getGroupByUniqueFuncReplaceMap(List<Expression> groupByByExpressions) {
        Map<Expression, Expression> replaceMap = Maps.newHashMap();
        Map<Expression, Expression> comparisonMap = Maps.newHashMap();
        for (Expression expression : groupByByExpressions) {
            if (expression.containsVolatileExpression()) {
                Expression ignoreUniqueIdExpr = ExpressionUtils.setIgnoreUniqueIdForVolatileExpression(expression,
                        true);
                // for sql:
                //    select distinct a + random(),  a + random()
                //    from t
                //    order by a + random()
                //  the order by 'a + random()' will equal the first 'a + random()' in select list
                replaceMap.putIfAbsent(ignoreUniqueIdExpr, expression);
            }
            if (hasNarrowingDecimalCast(expression)) {
                comparisonMap.putIfAbsent(expression, expression);
                if (expression.containsVolatileExpression()) {
                    comparisonMap.putIfAbsent(
                            ExpressionUtils.setIgnoreUniqueIdForVolatileExpression(expression, true), expression);
                }
            }
        }
        if (!comparisonMap.isEmpty()) {
            Map<Expression, Expression> cache = new IdentityHashMap<>();
            for (Expression expression : groupByByExpressions) {
                if (hasNarrowingDecimalCast(expression)) {
                    comparisonMap.putIfAbsent(withoutDeferredComparisonRange(expression, cache), expression);
                    if (expression.containsVolatileExpression()) {
                        Expression ignored = ExpressionUtils.setIgnoreUniqueIdForVolatileExpression(expression, true);
                        comparisonMap.putIfAbsent(withoutDeferredComparisonRange(ignored, cache), expression);
                    }
                }
            }
        }
        return new GroupByBindings(replaceMap, comparisonMap);
    }

    private Plan bindRepeat(MatchingContext<LogicalRepeat<Plan>> ctx) {
        LogicalRepeat<Plan> repeat = ctx.root;
        CascadesContext cascadesContext = ctx.cascadesContext;

        SimpleExprAnalyzer repeatOutputAnalyzer = buildSimpleExprAnalyzer(repeat, cascadesContext, repeat.children());
        List<NamedExpression> boundRepeatOutput = repeatOutputAnalyzer.analyzeToList(repeat.getOutputExpressions());
        Supplier<Scope> aggOutputScope = buildAggOutputScope(boundRepeatOutput, cascadesContext);
        Builder<List<Expression>> boundGroupingSetsBuilder =
                ImmutableList.builderWithExpectedSize(repeat.getGroupingSets().size());
        Set<Expression> flatBoundGroupingSet = Sets.newHashSet();
        // ignore unique id group by => origin group by expression
        Map<Expression, Expression> ignoreUniqueIdGroupByExpressions = Maps.newHashMap();
        for (List<Expression> groupingSet : repeat.getGroupingSets()) {
            List<Expression> boundGroupingSet = bindGroupBy(
                    repeat, groupingSet, boundRepeatOutput, aggOutputScope, cascadesContext);
            ImmutableList.Builder<Expression> groupByBuilder
                    = ImmutableList.builderWithExpectedSize(boundGroupingSet.size());
            for (Expression groupBy : boundGroupingSet) {
                Expression newGroupBy = groupBy;
                if (groupBy.containsVolatileExpression()) {
                    Expression ignoreUniqueIdGroupBy = ExpressionUtils.setIgnoreUniqueIdForVolatileExpression(groupBy,
                            true);
                    Expression previousGroupBy = ignoreUniqueIdGroupByExpressions.get(ignoreUniqueIdGroupBy);
                    if (previousGroupBy == null) {
                        ignoreUniqueIdGroupByExpressions.put(ignoreUniqueIdGroupBy, groupBy);
                    } else {
                        // replace to previous group by if they equal when ignore unique id
                        newGroupBy = previousGroupBy;
                    }
                }
                groupByBuilder.add(newGroupBy);
            }
            boundGroupingSet = groupByBuilder.build();

            boundGroupingSetsBuilder.add(boundGroupingSet);
            flatBoundGroupingSet.addAll(boundGroupingSet);
        }
        List<List<Expression>> boundGroupingSets = boundGroupingSetsBuilder.build();
        List<NamedExpression> nullableOutput = PlanUtils.adjustNullableForRepeat(boundGroupingSets, boundRepeatOutput);
        for (List<Expression> groupingSet : boundGroupingSets) {
            checkIfOutputAliasNameDuplicatedForGroupBy(groupingSet, nullableOutput);
        }

        List<NamedExpression> boundOutput
                = bindExprsUniqueIdWithGroupBy(nullableOutput, ImmutableList.copyOf(flatBoundGroupingSet));
        boundOutput = processNonStandardAggregate(boundOutput, flatBoundGroupingSet);
        return repeat.withGroupSetsAndOutput(boundGroupingSets, boundOutput);
    }

    /**
     * for support non-standard aggregate, such as SELECT c1, c2 FROM t GROUP BY c1.
     * we around an extra Alias on SlotReference in output expression list
     * to avoid ExprId conflict. Because we will do a transform later like:
     * <p>
     * Repeat([c1#1, c2#2 as c2#3], [[c1#1], [c3#4]])
     * ---
     * Project(c1#1, c2#3)
     * +-- Aggregate([c1#1, any_value(c2#2) as c2#3], [c1#1])
     *     +-- Project(c1#1, c2#2)
     *
     * @param originalProjections original projections in aggregation
     * @param groupingExprs all expressions for group by key
     *
     * @return output with wrapped scalar slots
     */
    private List<NamedExpression> processNonStandardAggregate(
            List<NamedExpression> originalProjections, Collection<Expression> groupingExprs) {
        if (SqlModeHelper.hasOnlyFullGroupBy()) {
            return originalProjections;
        } else {

            ImmutableList.Builder<NamedExpression> finalProjectionsBuilder = ImmutableList.builder();
            for (NamedExpression projection : originalProjections) {
                // we do a trick here
                if (projection instanceof SlotReference && !groupingExprs.contains(projection)) {
                    finalProjectionsBuilder.add(new Alias(projection, projection.getName()));
                } else {
                    finalProjectionsBuilder.add(projection);
                }
            }
            return finalProjectionsBuilder.build();
        }
    }

    private List<Expression> bindGroupBy(
            Aggregate<Plan> agg, List<Expression> groupBy, List<NamedExpression> boundAggOutput,
            Supplier<Scope> aggOutputScope, CascadesContext cascadesContext) {
        Scope childOutputScope = toScope(cascadesContext, agg.child().getOutput());

        SimpleExprAnalyzer analyzer = buildCustomSlotBinderAnalyzer(
                agg, cascadesContext, childOutputScope, true, true,
                (self, unboundSlot, bindRelationQualifierOnly) -> {
                    // see: https://github.com/apache/doris/pull/15240
                    //
                    // first, try to bind by agg.child.output
                    ExpressionAnalyzer.SlotBinding slotsInChildren = self.bindExactSlotsByThisScope(
                            unboundSlot, childOutputScope, bindRelationQualifierOnly);
                    if (slotsInChildren.getBoundSlots().size() == 1) {
                        // bind succeed
                        return slotsInChildren;
                    }
                    // second, bind failed:
                    // if the slot not found, or more than one candidate slots found in agg.child.output,
                    // then try to bind by agg.output
                    ExpressionAnalyzer.SlotBinding slotsInOutput = self.bindExactSlotsByThisScope(
                            unboundSlot, aggOutputScope.get(), bindRelationQualifierOnly);
                    if (slotsInOutput.getBoundSlots().isEmpty()) {
                        // if slotsInChildren.size() > 1 && slotsInOutput.isEmpty(),
                        // we return slotsInChildren to throw an ambiguous slots exception
                        return slotsInChildren.withQualifierOccupancyFrom(slotsInOutput);
                    }

                    Builder<Expression> useOutputExpr = ImmutableList.builderWithExpectedSize(
                            slotsInOutput.getBoundSlots().size());
                    for (Expression slotInOutput : slotsInOutput.getBoundSlots()) {
                        // mappingSlot is provided by aggOutputScope
                        // and no non-MappingSlot slot exist in the Scope, so we
                        // can direct cast it safely
                        MappingSlot mappingSlot = (MappingSlot) slotInOutput;

                        // groupBy can not direct use the slot in agg.output, because
                        // groupBy evaluate before generate agg.output, so we should
                        // replace the output to the real expr tree
                        //
                        // for example:
                        //   select k + 1 as k1 from tbl group by k1
                        //
                        // The k1 in groupBy use the slot in agg.output: Alias(k + 1).toSlot(),
                        // we should rewrite to: select k + 1 as k1 from tbl group by k + 1
                        useOutputExpr.add(mappingSlot.getMappingExpression());
                    }
                    return new ExpressionAnalyzer.SlotBinding(useOutputExpr.build(), false)
                            .withQualifierOccupancyFrom(slotsInChildren)
                            .withQualifierOccupancyFrom(slotsInOutput);
                });

        ImmutableList.Builder<Expression> boundGroupByBuilder = ImmutableList.builderWithExpectedSize(groupBy.size());
        for (Expression key : groupBy) {
            boundGroupByBuilder.add(bindWithOrdinal(key, analyzer, boundAggOutput));
        }
        List<Expression> boundGroupBy = boundGroupByBuilder.build();
        checkIfOutputAliasNameDuplicatedForGroupBy(boundGroupBy, boundAggOutput);
        return boundGroupBy;
    }

    private Supplier<Scope> buildAggOutputScope(
            List<? extends NamedExpression> boundAggOutput, CascadesContext cascadesContext) {
        return Suppliers.memoize(() -> {
            Builder<Slot> outputBuilder = ImmutableList.builderWithExpectedSize(boundAggOutput.size());
            for (NamedExpression output : boundAggOutput) {
                Slot outputSlot = output.toSlot();
                Slot mappingSlot = new MappingSlot(outputSlot,
                        output instanceof Alias ? output.child(0) : output);
                outputBuilder.add(mappingSlot);
            }
            return toScope(cascadesContext, outputBuilder.build());
        });
    }

    private Plan bindSortWithoutSetOperation(MatchingContext<LogicalSort<Plan>> ctx) {
        CascadesContext cascadesContext = ctx.cascadesContext;
        LogicalSort<Plan> sort = ctx.root;
        Plan input = sort.child();
        List<Slot> childOutput = input.getOutput();

        if (input instanceof LogicalQualify) {
            input = input.child(0);
        }

        // we should skip distinct project to bind slot in LogicalSort;
        // check input.child(0) to avoid process SELECT DISTINCT a FROM t ORDER BY b by mistake
        // NOTICE: SELECT a FROM (SELECT sum(a) AS a FROM t GROUP BY b) v ORDER BY b will not raise error result
        //   because input.child(0) is LogicalSubqueryAlias
        if (input instanceof LogicalProject && ((LogicalProject<?>) input).isDistinct()
                && (input.child(0) instanceof LogicalHaving
                || input.child(0) instanceof LogicalAggregate
                || input.child(0) instanceof LogicalRepeat)) {
            input = input.child(0);
        }

        // we should skip LogicalHaving to bind slot in LogicalSort;
        if (input instanceof LogicalHaving) {
            input = input.child(0);
        }

        // 1. We should deduplicate the slots, otherwise the binding process will fail due to the
        //    ambiguous slots exist.
        // 2. try to bound order-key with agg output, if failed, try to bound with output of agg.child
        //    binding priority example:
        //        select
        //        col1 * -1 as col1    # inner_col1 * -1 as alias_col1
        //        from
        //                (
        //                        select 1 as col1
        //                        union
        //                        select -2 as col1
        //                ) t
        //        group by col1
        //        order by col1;     # order by order_col1
        //    bind order_col1 with alias_col1, then, bind it with inner_col1
        List<Slot> inputSlots = input.getOutput();
        Scope inputScope = toScope(cascadesContext, inputSlots);

        final Plan finalInput = input;
        Supplier<Scope> inputChildrenScope = Suppliers.memoize(
                () -> toScope(cascadesContext, PlanUtils.fastGetChildrenOutputs(finalInput.children())));
        SimpleExprAnalyzer bindInInputScopeThenInputChildScope = buildCustomSlotBinderAnalyzer(
                sort, cascadesContext, inputScope, true, false,
                (self, unboundSlot, bindRelationQualifierOnly) -> {
                    // first, try to bind slot in Scope(input.output)
                    ExpressionAnalyzer.SlotBinding slotsInInput = self.bindExactSlotsByThisScope(
                            unboundSlot, inputScope, bindRelationQualifierOnly);
                    if (!slotsInInput.getBoundSlots().isEmpty()) {
                        // bind succeed
                        return slotsInInput.firstOrEmpty();
                    }
                    // second, bind failed:
                    // if the slot not found, or more than one candidate slots found in input.output,
                    // then try to bind by input.children.output
                    return self.bindExactSlotsByThisScope(
                            unboundSlot, inputChildrenScope.get(), bindRelationQualifierOnly)
                            .withQualifierOccupancyFrom(slotsInInput);
                });

        SimpleExprAnalyzer bindInInputChildScope = getAnalyzerForOrderByAggFunc(finalInput, cascadesContext, sort,
                inputChildrenScope, inputScope);
        Builder<OrderKey> boundOrderKeys = ImmutableList.builderWithExpectedSize(sort.getOrderKeys().size());
        FunctionRegistry functionRegistry = cascadesContext.getConnectContext().getEnv().getFunctionRegistry();
        GroupByBindings bindUniqueIdReplaceMap = getBelowAggregateGroupByUniqueFuncReplaceMap(sort);
        for (OrderKey orderKey : sort.getOrderKeys()) {
            Expression boundKey;
            if (hasAggregateFunction(orderKey.getExpr(), functionRegistry)) {
                boundKey = bindInInputChildScope.analyze(orderKey.getExpr());
            } else {
                boundKey = bindWithOrdinal(orderKey.getExpr(), bindInInputScopeThenInputChildScope, childOutput);
            }
            boundKey = bindExprUniqueIdWithGroupBy(boundKey, bindUniqueIdReplaceMap);
            boundOrderKeys.add(orderKey.withExpression(boundKey));
        }
        LogicalSort<Plan> boundSort = new LogicalSort<>(boundOrderKeys.build(), sort.child());
        return rewriteProjectForDisabledFullGroupBy(boundSort).orElse(boundSort);
    }

    private Plan bindTableValuedFunction(MatchingContext<UnboundTVFRelation> ctx) {
        UnboundTVFRelation unboundTVFRelation = ctx.root;
        StatementContext statementContext = ctx.statementContext;
        Env env = statementContext.getConnectContext().getEnv();
        FunctionRegistry functionRegistry = env.getFunctionRegistry();

        String functionName = unboundTVFRelation.getFunctionName();
        Properties arguments = unboundTVFRelation.getProperties();
        Set<String> deferredArguments = ImmutableSet.of();
        if (!unboundTVFRelation.getPropertyParameters().isEmpty()) {
            if (statementContext.isPrepareStage()) {
                // PREPARE only learns the columns: the function is built without these values.
                deferredArguments = unboundTVFRelation.getPropertyParameters().keySet();
            } else {
                // The unbound plan is kept across EXECUTEs: bind each execution's values into a copy, so that
                // no execution sees another's arguments or what the function pinned for them.
                Map<String, String> boundProperties = new HashMap<>(arguments.getMap());
                for (Map.Entry<String, Placeholder> parameter
                        : unboundTVFRelation.getPropertyParameters().entrySet()) {
                    Expression value = statementContext.getIdToPlaceholderRealExpr()
                            .get(parameter.getValue().getPlaceholderId());
                    if (!(value instanceof Literal) || value instanceof NullLiteral) {
                        throw new AnalysisException(functionName + " parameter '" + parameter.getKey()
                                + "' must be a non-null literal");
                    }
                    boundProperties.put(parameter.getKey(), ((Literal) value).getStringValue());
                }
                arguments = new Properties(boundProperties);
            }
        }
        // A plugin cannot declare the name of a table function the engine implements itself, so the engine's own
        // table functions keep their names whichever plugins are loaded.
        Optional<PluginMetadataTableFunction> pluginFunction = ConnectorFactory.getMetadataTableFunction(functionName);
        Expression bound;
        if (pluginFunction.isPresent()) {
            bound = new PluginMetadataTable(pluginFunction.get(), arguments);
        } else {
            FunctionBuilder functionBuilder = functionRegistry.findFunctionBuilder(functionName, arguments);
            Pair<? extends Expression, ? extends BoundFunction> bindResult
                    = functionBuilder.build(functionName, arguments);
            bound = bindResult.first;
        }
        if (!(bound instanceof TableValuedFunction)) {
            throw new AnalysisException(bound.toSql() + " is not a TableValuedFunction");
        }
        Optional<SqlCacheContext> sqlCacheContext = statementContext.getSqlCacheContext();
        if (sqlCacheContext.isPresent()) {
            sqlCacheContext.get().setCannotProcessExpression(true);
        }
        TableValuedFunction tableValuedFunction = (TableValuedFunction) bound;
        if (!(tableValuedFunction instanceof ExternalSearch)) {
            return new LogicalTVFRelation(unboundTVFRelation.getRelationId(), tableValuedFunction, ImmutableList.of());
        }
        ExternalSearch search = (ExternalSearch) tableValuedFunction;
        if (!deferredArguments.isEmpty()) {
            search = search.withDeferredArguments(deferredArguments);
        }
        LogicalTVFRelation relation = new LogicalTVFRelation(
                unboundTVFRelation.getRelationId(), search, ImmutableList.of());
        // Each range of the scan returns its own best top_k + offset candidates. This TopN keeps the best of all
        // of them. The connector's WHERE policy determines whether PushDownWhereThroughSearchTopN moves the
        // function's outer WHERE below this merge to filter candidates or keeps it above the merged results.
        ExternalSearchTableValuedFunction function = search.getSearchFunction();
        Plan input = relation;
        LogicalFilter<Plan> postfilter = null;
        if (function.getEngineFilter().isPresent()) {
            ConnectorSearchFilter filter = function.getEngineFilter().get();
            Expression parsedFilter = new NereidsParser().parseExpression(filter.getExpression());
            if (parsedFilter.anyMatch(expression -> expression instanceof SubqueryExpr
                    || expression instanceof WindowExpression)) {
                throw new AnalysisException(functionName + " filter requires scalar predicates over search columns");
            }
            Expression predicate = buildSimpleExprAnalyzer(relation, ctx.cascadesContext,
                    ImmutableList.of(relation)).analyze(parsedFilter);
            if (predicate.anyMatch(expression -> expression instanceof SubqueryExpr
                    || expression instanceof AggregateFunction || expression instanceof WindowExpression)) {
                throw new AnalysisException(functionName + " filter requires scalar predicates over search columns");
            }
            LogicalFilter<Plan> filtered = new LogicalFilter<>(
                    ImmutableSet.copyOf(ExpressionUtils.extractConjunction(predicate)), relation);
            if (filter.getPlacement() == ConnectorSearchFilter.Placement.BEFORE_SEARCH) {
                ExternalSearchTableValuedFunction.BoundFilter boundFilter =
                        function.bindFilter(filtered, ctx.cascadesContext);
                search = search.withSearchFunction(boundFilter.function());
                relation = relation.withBoundSearch(search, boundFilter.predicates());
                filtered = filtered.withConjunctsAndChild(filtered.getConjuncts(), relation);
                input = filtered;
            } else {
                postfilter = filtered;
            }
        }
        Slot result = relation.getOutput().stream()
                .filter(slot -> slot.getName().equalsIgnoreCase(function.getResultColumn()))
                .findFirst()
                .orElseThrow(() -> new IllegalStateException(functionName + "() output is missing '"
                        + function.getResultColumn() + "'"));
        Plan merge = new LogicalTopN<>(
                ImmutableList.of(new OrderKey(result, function.getFunction().isResultAscending(), false)),
                function.getTopK(), function.getOffset(), input);
        // The scan-provider vector path applies its postfilter after the global candidate merge.
        return postfilter == null ? merge : postfilter.withChildren(merge);
    }

    private void checkIfOutputAliasNameDuplicatedForGroupBy(Collection<Expression> expressions,
            List<? extends NamedExpression> output) {
        // if group_by_and_having_use_alias_first=true, we should fall back to original planner until we
        // support the session variable.
        if (output.stream().noneMatch(Alias.class::isInstance)) {
            return;
        }
        List<Alias> aliasList = ExpressionUtils.filter(output, Alias.class);

        List<NamedExpression> exprAliasList =
                ExpressionUtils.collectAll(expressions, NamedExpression.class::isInstance);

        boolean isGroupByContainAlias = false;
        for (NamedExpression ne : exprAliasList) {
            for (Alias alias : aliasList) {
                if (!alias.getExprId().equals(ne.getExprId()) && alias.getName().equalsIgnoreCase(ne.getName())) {
                    isGroupByContainAlias = true;
                }
            }
            if (isGroupByContainAlias) {
                break;
            }
        }
    }

    private boolean isAggregateFunction(UnboundFunction unboundFunction, FunctionRegistry functionRegistry) {
        return functionRegistry.isAggregateFunction(
                    unboundFunction.getDbName(), unboundFunction.getName());
    }

    private Expression bindWithOrdinal(
            Expression unbound, SimpleExprAnalyzer analyzer, List<? extends Expression> boundSelectOutput) {
        if (unbound instanceof IntegerLikeLiteral) {
            // Decide positional-vs-constant on the value the user actually wrote.
            // getIntValue() is getNumber().intValue(), which truncates a BIGINT or a
            // LARGEINT to its low 32 bits, so an ordinal congruent to a valid one
            // modulo 2^32 passed this test and bound to a real select item:
            // `GROUP BY 4294967297` silently became `GROUP BY <select item 1>`.
            // LargeIntLiteral overrides getBigDecimalValue but not getLongValue, so
            // the BigDecimal form is the only one that is width independent.
            BigDecimal ordinal = ((IntegerLikeLiteral) unbound).getBigDecimalValue();
            if (ordinal.compareTo(BigDecimal.ONE) >= 0
                    && ordinal.compareTo(BigDecimal.valueOf(boundSelectOutput.size())) <= 0) {
                Expression boundSelectItem = boundSelectOutput.get(ordinal.intValue() - 1);
                return boundSelectItem instanceof Alias ? boundSelectItem.child(0) : boundSelectItem;
            } else {
                return unbound; // bound literal
            }
        } else {
            return analyzer.analyze(unbound);
        }
    }

    private Scope toScope(CascadesContext cascadesContext, List<Slot> slots) {
        Optional<Scope> outerScope = cascadesContext.getOuterScope();
        if (outerScope.isPresent()) {
            return new Scope(outerScope, slots);
        } else {
            return new Scope(slots);
        }
    }

    private Scope toScope(CascadesContext cascadesContext, List<Slot> slots, List<Slot> asteriskSlots) {
        Optional<Scope> outerScope = cascadesContext.getOuterScope();
        if (outerScope.isPresent()) {
            return new Scope(outerScope, slots, asteriskSlots);
        } else {
            return new Scope(slots, asteriskSlots);
        }
    }

    protected SimpleExprAnalyzer buildSimpleExprAnalyzer(
            Plan currentPlan, CascadesContext cascadesContext, List<Plan> children) {
        Scope scope = toScope(cascadesContext, PlanUtils.fastGetChildrenOutputs(children),
                PlanUtils.fastGetChildrenAsteriskOutputs(children));
        ExpressionRewriteContext rewriteContext = new ExpressionRewriteContext(currentPlan, cascadesContext);
        ExpressionAnalyzer expressionAnalyzer = new ExpressionAnalyzer(currentPlan,
                scope, cascadesContext, true, true);
        return expr -> expressionAnalyzer.analyze(expr, rewriteContext);
    }

    private SimpleExprAnalyzer buildCustomSlotBinderAnalyzer(
            Plan currentPlan, CascadesContext cascadesContext, Scope defaultScope,
            boolean enableExactMatch, boolean bindSlotInOuterScope, CustomSlotBinderAnalyzer customSlotBinder) {
        ExpressionRewriteContext rewriteContext = new ExpressionRewriteContext(currentPlan, cascadesContext);
        ExpressionAnalyzer expressionAnalyzer = new ExpressionAnalyzer(currentPlan, defaultScope, cascadesContext,
                enableExactMatch, bindSlotInOuterScope) {
            @Override
            protected List<? extends Expression> bindSlotByThisScope(UnboundSlot unboundSlot) {
                return customSlotBinder.bindSlot(this, unboundSlot, false).getBoundSlots();
            }

            @Override
            protected SlotBinding bindSlotByRelationQualifierInThisScope(UnboundSlot unboundSlot) {
                return customSlotBinder.bindSlot(this, unboundSlot, true);
            }
        };
        return expr -> expressionAnalyzer.analyze(expr, rewriteContext);
    }

    /**SimpleExprAnalyzer*/
    protected interface SimpleExprAnalyzer {
        Expression analyze(Expression expr);

        default <E extends Expression> List<E> analyzeToList(List<E> exprs) {
            ImmutableList.Builder<E> result = ImmutableList.builderWithExpectedSize(exprs.size());
            for (E expr : exprs) {
                result.add((E) analyze(expr));
            }
            return result.build();
        }

        default <E extends Expression> Set<E> analyzeToSet(List<E> exprs) {
            ImmutableSet.Builder<E> result = ImmutableSet.builderWithExpectedSize(exprs.size() * 2);
            for (E expr : exprs) {
                result.add((E) analyze(expr));
            }
            return result.build();
        }
    }

    private interface CustomSlotBinderAnalyzer {
        ExpressionAnalyzer.SlotBinding bindSlot(
                ExpressionAnalyzer analyzer, UnboundSlot unboundSlot, boolean bindRelationQualifierOnly);
    }

    public String toSqlWithBackquote(List<Slot> slots) {
        return slots.stream().map(slot -> ((SlotReference) slot).getQualifiedNameWithBackquote())
                .collect(Collectors.joining(", "));
    }

    private boolean hasAggregateFunction(Expression expression, FunctionRegistry functionRegistry) {
        return expression.anyMatch(expr -> {
            if (expr instanceof AggregateFunction) {
                return true;
            } else if (expr instanceof UnboundFunction) {
                UnboundFunction unboundFunction = (UnboundFunction) expr;
                boolean isAggregateFunction = functionRegistry
                        .isAggregateFunction(
                                unboundFunction.getDbName(),
                                unboundFunction.getName()
                        );
                return isAggregateFunction;
            }
            return false;
        });
    }

    private SimpleExprAnalyzer getAnalyzerForOrderByAggFunc(Plan finalInput, CascadesContext cascadesContext,
            LogicalSort<Plan> sort, Supplier<Scope> inputChildrenScope, Scope inputScope) {
        ImmutableList.Builder<Slot> outputSlots = ImmutableList.builder();
        if (finalInput instanceof LogicalAggregate) {
            LogicalAggregate<Plan> aggregate = (LogicalAggregate<Plan>) finalInput;
            List<NamedExpression> outputExpressions = aggregate.getOutputExpressions();
            for (NamedExpression outputExpr : outputExpressions) {
                if (!outputExpr.anyMatch(expr -> expr instanceof AggregateFunction)) {
                    outputSlots.add(outputExpr.toSlot());
                }
            }
        }
        Scope outputWithoutAggFunc = toScope(cascadesContext, outputSlots.build());
        SimpleExprAnalyzer bindInInputChildScope = buildCustomSlotBinderAnalyzer(
                sort, cascadesContext, inputScope, true, false,
                (analyzer, unboundSlot, bindRelationQualifierOnly) -> {
                    if (finalInput instanceof LogicalAggregate) {
                        ExpressionAnalyzer.SlotBinding boundInOutputWithoutAggFunc = analyzer.bindSlotByScope(
                                unboundSlot, outputWithoutAggFunc, bindRelationQualifierOnly);
                        if (!boundInOutputWithoutAggFunc.getBoundSlots().isEmpty()) {
                            return boundInOutputWithoutAggFunc.firstOrEmpty();
                        }
                        return analyzer.bindExactSlotsByThisScope(
                                unboundSlot, inputChildrenScope.get(), bindRelationQualifierOnly)
                                .withQualifierOccupancyFrom(boundInOutputWithoutAggFunc);
                    }
                    return analyzer.bindExactSlotsByThisScope(
                            unboundSlot, inputChildrenScope.get(), bindRelationQualifierOnly);
                });
        return bindInInputChildScope;
    }
}
