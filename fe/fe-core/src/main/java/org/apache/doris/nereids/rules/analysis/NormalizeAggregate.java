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

import org.apache.doris.datasource.plugin.PluginDrivenExternalTable;
import org.apache.doris.nereids.CascadesContext;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.properties.DataTrait;
import org.apache.doris.nereids.rules.Rule;
import org.apache.doris.nereids.rules.RuleType;
import org.apache.doris.nereids.rules.expression.ExpressionRewriteContext;
import org.apache.doris.nereids.rules.expression.rules.FoldConstantRuleOnFE;
import org.apache.doris.nereids.rules.rewrite.NormalizeToSlot;
import org.apache.doris.nereids.rules.rewrite.RewriteRuleFactory;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.ExprId;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.OrderExpression;
import org.apache.doris.nereids.trees.expressions.PreferPushDownProject;
import org.apache.doris.nereids.trees.expressions.SessionVarGuardExpr;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.SlotNotFromChildren;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.SubqueryExpr;
import org.apache.doris.nereids.trees.expressions.WindowExpression;
import org.apache.doris.nereids.trees.expressions.functions.agg.AggregateFunction;
import org.apache.doris.nereids.trees.expressions.functions.agg.AnyValue;
import org.apache.doris.nereids.trees.expressions.functions.agg.Avg;
import org.apache.doris.nereids.trees.expressions.functions.agg.Count;
import org.apache.doris.nereids.trees.expressions.functions.agg.Sum;
import org.apache.doris.nereids.trees.expressions.functions.generator.Unnest;
import org.apache.doris.nereids.trees.expressions.literal.TinyIntLiteral;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.logical.LogicalAggregate;
import org.apache.doris.nereids.trees.plans.logical.LogicalFileScan;
import org.apache.doris.nereids.trees.plans.logical.LogicalFilter;
import org.apache.doris.nereids.trees.plans.logical.LogicalHaving;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.nereids.trees.plans.logical.LogicalProject;
import org.apache.doris.nereids.trees.plans.logical.LogicalSubQueryAlias;
import org.apache.doris.nereids.types.DecimalV3Type;
import org.apache.doris.nereids.util.ExpressionUtils;
import org.apache.doris.nereids.util.PlanUtils.CollectNonWindowedAggFuncsWithSessionVar;
import org.apache.doris.qe.SqlModeHelper;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableList.Builder;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * normalize aggregate's group keys and AggregateFunction's child to SlotReference
 * and generate a LogicalProject top on LogicalAggregate to hold to order of aggregate output,
 * since aggregate output's order could change when we do translate.
 * <p>
 * Apply this rule could simplify the processing of enforce and translate.
 * <pre>
 * Original Plan:
 * Aggregate(
 *   keys:[k1#1, K2#2 + 1],
 *   outputs:[k1#1, Alias(K2# + 1)#4, Alias(k1#1 + 1)#5, Alias(SUM(v1#3))#6,
 *            Alias(SUM(v1#3 + 1))#7, Alias(SUM(v1#3) + 1)#8])
 * </pre>
 * After rule:
 * <pre>
 * Project(k1#1, Alias(SR#9)#4, Alias(k1#1 + 1)#5, Alias(SR#10))#6, Alias(SR#11))#7, Alias(SR#10 + 1)#8)
 * +-- Aggregate(keys:[k1#1, SR#9], outputs:[k1#1, SR#9, Alias(SUM(v1#3))#10, Alias(SUM(v1#3 + 1))#11])
 *   +-- Project(k1#1, Alias(K2#2 + 1)#9, v1#3)
 * </pre>
 * Note: window function will be moved to upper project
 * all agg functions except the top agg should be pushed to Aggregate node.
 * example 1:
 * <pre>
 *    select min(x), sum(x) over () ...
 * the 'sum(x)' is top agg of window function, it should be moved to upper project
 * plan:
 *    project(sum(x) over())
 *        Aggregate(min(x), x)
 * </pre>
 * example 2:
 * <pre>
 *    select min(x), avg(sum(x)) over() ...
 * the 'sum(x)' should be moved to Aggregate
 * plan:
 *    project(avg(y) over())
 *         Aggregate(min(x), sum(x) as y)
 * </pre>
 * example 3:
 * <pre>
 *    select sum(x+1), x+1, sum(x+1) over() ...
 * window function should use x instead of x+1
 * plan:
 *    project(sum(x+1) over())
 *        Agg(sum(y), x)
 *            project(x+1 as y)
 * </pre>
 * More example could get from UT {NormalizeAggregateTest}
 */
public class NormalizeAggregate implements RewriteRuleFactory, NormalizeToSlot {
    // The execution protocol first carried strict casts in version 14. Older workers
    // may interpret a failed narrowing cast as NULL, even when overflow checks are on.
    private static final int STRICT_DECIMAL_CAST_EXEC_VERSION = 14;

    private static boolean shouldWidenDecimalSums(LogicalAggregate<Plan> agg, CascadesContext ctx) {
        if (!ctx.getConnectContext().getSessionVariable().checkOverflowForDecimal()
                || !ctx.getStatementContext().hasBeExecVersion()
                || agg.getGroupByExpressions().size() != 2 || agg.getSourceRepeat().isPresent()
                || !agg.getGroupByExpressions().stream().allMatch(key ->
                        key instanceof SlotReference && key.getDataType().isStringLikeType())
                || agg.getOutputExpressions().stream().anyMatch(e -> e.anyMatch(part ->
                        part instanceof WindowExpression || part instanceof SessionVarGuardExpr))) {
            return false;
        }
        Plan child = agg.child();
        while (child instanceof LogicalFilter || child instanceof LogicalProject
                || child instanceof LogicalSubQueryAlias) {
            child = child.child(0);
        }
        if (!(child instanceof LogicalFileScan)) {
            return false;
        }
        LogicalFileScan scan = (LogicalFileScan) child;
        if (scan.getTableSample().isPresent() || scan.getTableSnapshot().isPresent()
                || scan.getScanParams().isPresent() || !(scan.getTable() instanceof PluginDrivenExternalTable)
                || !((PluginDrivenExternalTable) scan.getTable()).hasPinnedIcebergDataSchema()) {
            return false;
        }
        Set<AggregateFunction> functions = agg.getAggregateFunctions();
        if (functions.stream().noneMatch(fn -> fn.getClass() == Sum.class)
                || !functions.stream().allMatch(NormalizeAggregate::supportsExactPartial)) {
            return false;
        }
        int version = ctx.getStatementContext().getBeExecVersion();
        // Register the dependency on both sides, including a cached legacy result.
        ctx.getStatementContext().getSqlCacheContext().ifPresent(cache -> cache.recordResultExecVersion(version));
        return version >= STRICT_DECIMAL_CAST_EXEC_VERSION;
    }

    private static boolean supportsExactPartial(AggregateFunction fn) {
        if (fn.isDistinct() || fn.isSkew()) {
            return false;
        }
        if (fn instanceof Count) {
            return true;
        }
        if (!(fn instanceof Sum || fn instanceof Avg) || !(fn.child(0).getDataType() instanceof DecimalV3Type)
                || !(fn.getDataType() instanceof DecimalV3Type)) {
            return false;
        }
        DecimalV3Type input = (DecimalV3Type) fn.child(0).getDataType();
        DecimalV3Type result = (DecimalV3Type) fn.getDataType();
        return result.getPrecision() == DecimalV3Type.MAX_DECIMAL128_PRECISION
                && (fn instanceof Sum || input.getPrecision() + Math.max(0, 4 - input.getScale()) <= 18);
    }

    @Override
    public List<Rule> buildRules() {
        return ImmutableList.of(
                logicalHaving(logicalAggregate()
                        .whenNot(LogicalAggregate::isNormalized))
                        .thenApply(ctx -> normalizeAgg(ctx.root.child(), Optional.of(ctx.root), ctx.cascadesContext))
                        .toRule(RuleType.NORMALIZE_AGGREGATE),
                logicalAggregate()
                        .whenNot(LogicalAggregate::isNormalized)
                        .thenApply(ctx -> normalizeAgg(ctx.root, Optional.empty(), ctx.cascadesContext))
                        .toRule(RuleType.NORMALIZE_AGGREGATE));
    }

    /**
     * The LogicalAggregate node may contain window agg functions and usual agg functions
     *         we call window agg functions as window-agg and usual agg functions as trivial-agg for short
     *         This rule simplify LogicalAggregate node by:
     *         1. Push down some exprs from old LogicalAggregate node to a new child LogicalProject Node,
     *         2. create a new LogicalAggregate with normalized group by exprs and trivial-aggs
     *         3. Pull up normalized old LogicalAggregate's output exprs to a new parent LogicalProject Node
     *         Push down exprs:
     *         1. all group by exprs
     *         2. child contains subquery expr in trivial-agg
     *         3. child contains window expr in trivial-agg
     *         4. all input slots of trivial-agg
     *         5. expr(including subquery) in distinct trivial-agg
     *         Normalize LogicalAggregate's output.
     *         1. normalize group by exprs by outputs of bottom LogicalProject
     *         2. normalize trivial-aggs by outputs of bottom LogicalProject
     *         3. build normalized agg outputs
     *         Pull up exprs:
     *         normalize all output exprs in old LogicalAggregate to build a parent project node, typically includes:
     *         1. simple slots
     *         2. aliases
     *            a. alias with no aggs child
     *            b. alias with trivial-agg child
     *            c. alias with window-agg
     */
    @SuppressWarnings("checkstyle:UnusedLocalVariable")
    private LogicalPlan normalizeAgg(LogicalAggregate<Plan> aggregate, Optional<LogicalHaving<?>> having,
            CascadesContext ctx) {
        // Push down exprs:
        // collect group by exprs
        // Keep first-occurrence order of group-by keys. IVM row-id is a hash over the group keys in
        // order, so group-by order must be stable across parses; HashSet order depends on hashCode
        // (ExprId) and is not stable across parses, while ImmutableSet only "typically" preserves
        // insertion order and its iteration order is not contractual.
        Set<Expression> groupingByExprs = new LinkedHashSet<>(aggregate.getGroupByExpressions());

        // collect all trivial-agg
        List<NamedExpression> aggregateOutput = normalizeMultiColumnDistinctCount(
                aggregate.getOutputExpressions());
        // Narrow only the SQL result. The two physical aggregation phases must retain
        // the exact subtotal, including when positive and negative partials cancel.
        if (shouldWidenDecimalSums(aggregate, ctx)) {
            aggregateOutput = ExpressionUtils.rewriteDownShortCircuit(aggregateOutput, expr -> {
                if (expr.getClass() == Sum.class && !((Sum) expr).isDistinct()
                        && expr.child(0).getDataType() instanceof DecimalV3Type
                        && expr.getDataType() instanceof DecimalV3Type
                        && ((DecimalV3Type) expr.getDataType()).getPrecision()
                                == DecimalV3Type.MAX_DECIMAL128_PRECISION) {
                    return ((Sum) expr).withExactDecimalResult();
                }
                return expr;
            });
        }
        Map<AggregateFunction, Map<String, String>> aggFuncs =
                CollectNonWindowedAggFuncsWithSessionVar.collect(aggregateOutput);

        // split agg child as two part
        // TRUE part 1: need push down itself, if it contains subquery or window expression
        // FALSE part 2: need push down its input slots, if it DOES NOT contain subquery or window expression
        ImmutableSet.Builder<Expression> needPushDownSelfExprs = ImmutableSet.builder();
        ImmutableSet.Builder<Expression> needPushDownInputs = ImmutableSet.builder();
        for (AggregateFunction aggFunc : aggFuncs.keySet()) {
            for (Expression child : aggFunc.children()) {
                if (ExpressionUtils.hasNonWindowAggregateFunction(child)) {
                    throw new AnalysisException(
                            "aggregate function cannot contain aggregate parameters");
                }
            }
            if (!aggFunc.isDistinct()) {
                for (Expression arg : aggFunc.children()) {
                    // should not push down literal under aggregate
                    // e.g. group_concat(distinct xxx, ','), the ',' literal show stay in aggregate
                    if (arg.isConstant()) {
                        continue;
                    }
                    if (arg.containsType(SubqueryExpr.class, WindowExpression.class, Unnest.class,
                            PreferPushDownProject.class)) {
                        if (arg instanceof OrderExpression) {
                            needPushDownSelfExprs.add(arg.child(0));
                        } else {
                            needPushDownSelfExprs.add(arg);
                        }
                    } else {
                        needPushDownInputs.add(arg);
                    }
                }
            } else {
                for (Expression arg : aggFunc.children()) {
                    // should not push down literal under aggregate
                    // e.g. group_concat(distinct xxx, ','), the ',' literal show stay in aggregate
                    if (arg.isConstant()) {
                        continue;
                    }

                    Collection<? extends Expression> inputSlots = arg instanceof OrderExpression
                            ? ImmutableList.of(((OrderExpression) arg).child()) : ImmutableList.of(arg);
                    for (Expression input : inputSlots) {
                        if (input instanceof SlotReference) {
                            needPushDownInputs.add(input);
                        } else {
                            needPushDownSelfExprs.add(input);
                        }
                    }
                }
            }
        }

        Set<Expression> needPushSelf = needPushDownSelfExprs.build();
        Set<Slot> needPushInputSlots = ExpressionUtils.getInputSlotSet(needPushDownInputs.build());

        Set<Alias> existsAlias =
                ExpressionUtils.mutableCollect(aggregateOutput, Alias.class::isInstance);

        // push down 3 kinds of exprs, these pushed exprs will be used to normalize agg output later
        // 1. group by exprs
        // 2. trivialAgg children
        // 3. trivialAgg input slots
        // We need to distinguish between expressions in aggregate function arguments and group by expressions.
        NormalizeToSlotContext groupByExprContext = NormalizeToSlotContext.buildContext(existsAlias, groupingByExprs);
        Set<Alias> existsAliasAndGroupByAlias = getExistsAlias(existsAlias, groupByExprContext.getNormalizeToSlotMap());
        Set<Expression> argsOfAggFuncNeedPushDown = Sets.union(needPushSelf, needPushInputSlots);
        NormalizeToSlotContext argsOfAggFuncNeedPushDownContext = NormalizeToSlotContext
                .buildContext(existsAliasAndGroupByAlias, argsOfAggFuncNeedPushDown);
        NormalizeToSlotContext bottomSlotContext = argsOfAggFuncNeedPushDownContext.mergeContext(groupByExprContext);

        Set<NamedExpression> pushedGroupByExprs =
                bottomSlotContext.pushDownToNamedExpression(groupingByExprs);
        Set<NamedExpression> pushedTrivialAggChildren =
                bottomSlotContext.pushDownToNamedExpression(needPushSelf);
        Set<NamedExpression> pushedTrivialAggInputSlots =
                bottomSlotContext.pushDownToNamedExpression(needPushInputSlots);
        Set<NamedExpression> bottomProjects = Sets.union(pushedGroupByExprs,
                Sets.union(pushedTrivialAggChildren, pushedTrivialAggInputSlots));

        // use group by context to normalize agg functions to process
        //   sql like: select sum(a + 1) from t group by a + 1
        //
        // before normalize:
        // agg(output: sum(a[#0] + 1)[#2], group_by: alias(a + 1)[#1])
        // +-- project(a[#0], (a[#0] + 1)[#1])
        //
        // after normalize:
        // agg(output: sum(alias(a + 1)[#1])[#2], group_by: alias(a + 1)[#1])
        // +-- project((a[#0] + 1)[#1])

        // normalize group by exprs by bottomProjects
        List<Expression> normalizedGroupExprs =
                bottomSlotContext.normalizeToUseSlotRef(groupingByExprs);

        // normalize trivial-aggs by bottomProjects
        List<Expression> normalizedAggFuncs =
                bottomSlotContext.normalizeToUseSlotRef(SessionVarGuardExpr.getExprWithGuard(aggFuncs));

        // build normalized agg output
        NormalizeToSlotContext normalizedAggFuncsToSlotContext =
                NormalizeToSlotContext.buildContext(existsAlias, normalizedAggFuncs);

        // agg output include 2 parts
        // pushedGroupByExprs and normalized agg functions

        ImmutableList.Builder<NamedExpression> normalizedAggOutputBuilder
                = ImmutableList.builderWithExpectedSize(groupingByExprs.size() + normalizedAggFuncs.size());
        for (NamedExpression pushedGroupByExpr : pushedGroupByExprs) {
            normalizedAggOutputBuilder.add(pushedGroupByExpr.toSlot());
        }
        normalizedAggOutputBuilder.addAll(
                normalizedAggFuncsToSlotContext.pushDownToNamedExpression(normalizedAggFuncs)
        );
        // create new agg node
        ImmutableList<NamedExpression> normalizedAggOutput = normalizedAggOutputBuilder.build();

        // create upper projects by normalize all output exprs in old LogicalAggregate
        // In aggregateOutput, the expressions inside the agg function can be rewritten
        // with expressions in aggregate function arguments and group by expressions,
        // but the ones outside the agg function can only be rewritten with group by expressions.
        // After the above two rewrites are completed, use aggregate output agg functions to rewrite.
        List<NamedExpression> upperProjects = normalizeOutput(aggregateOutput,
                groupByExprContext, argsOfAggFuncNeedPushDownContext, normalizedAggFuncsToSlotContext);

        // verify project used slots are all coming from agg's output
        List<Slot> slotsUsedInUpperProject = collectAllUsedSlots(upperProjects);
        if (!slotsUsedInUpperProject.isEmpty()) {
            Set<ExprId> aggOutputExprIds = new HashSet<>(slotsUsedInUpperProject.size());
            for (NamedExpression expression : normalizedAggOutput) {
                aggOutputExprIds.add(expression.getExprId());
            }
            // Keep insertion order: missing slots append to the group-by/output in a stable order,
            // which IVM relies on for row-id (hash of group keys).
            Set<Slot> missingSlotsInAggregate = new LinkedHashSet<>(slotsUsedInUpperProject.size());
            for (Slot slot : slotsUsedInUpperProject) {
                if (!aggOutputExprIds.contains(slot.getExprId()) && !(slot instanceof SlotNotFromChildren)) {
                    missingSlotsInAggregate.add(slot);
                }
            }
            if (!missingSlotsInAggregate.isEmpty()) {
                // Under only_full_group_by, a non-grouped, non-aggregated output column that is constant for
                // every input row (uniform and not null) is valid (MySQL functional dependency), e.g.
                //   SELECT a AS b, b AS c FROM (SELECT 1 AS a, 2 AS b) t GROUP BY b, c
                // where 'a' is a constant column of the derived table. We add such a column to the group-by
                // keys rather than wrapping it in any_value(): grouping by a constant does not change the
                // grouping, makes the column a valid output, and changes no exprId, so references in ancestors
                // (e.g. the result sink) stay valid -- any_value() would need a new exprId that this rule
                // cannot propagate upward. The redundant uniform key is later removed by
                // EliminateGroupByKeyByUniform. Only done when the aggregate already has group-by keys; for a
                // global aggregate adding a key would change empty-input semantics. isUniformAndNotNull (not
                // isUniform) excludes the nullable side of an outer join, which holds the uniform value on
                // matched rows but NULL on unmatched rows of the same group.
                // Same order-stability requirement as missingSlotsInAggregate: constant keys append
                // to the group-by in first-occurrence order.
                Set<Slot> constantMissingSlots = new LinkedHashSet<>();
                if (SqlModeHelper.hasOnlyFullGroupBy() && !normalizedGroupExprs.isEmpty()) {
                    DataTrait childTrait = aggregate.child().getLogicalProperties().getTrait();
                    for (Slot slot : missingSlotsInAggregate) {
                        if (childTrait.isUniformAndNotNull(slot)) {
                            constantMissingSlots.add(slot);
                        }
                    }
                }
                if (!constantMissingSlots.isEmpty()) {
                    bottomProjects = Sets.union(bottomProjects, constantMissingSlots);
                    normalizedGroupExprs = ImmutableList.<Expression>builder()
                            .addAll(normalizedGroupExprs).addAll(constantMissingSlots).build();
                    for (Slot slot : constantMissingSlots) {
                        normalizedAggOutputBuilder.add(slot);
                    }
                    missingSlotsInAggregate.removeAll(constantMissingSlots);
                }
                if (!missingSlotsInAggregate.isEmpty()) {
                    if (SqlModeHelper.hasOnlyFullGroupBy()) {
                        List<String> invalidSlotNames = new ArrayList<>();
                        for (Slot slot : missingSlotsInAggregate) {
                            invalidSlotNames.add("'" + slot.getName() + "'");
                        }
                        throw new AnalysisException(String.format("PROJECT expression %s must appear in the GROUP BY"
                                + " clause or be used in an aggregate function", String.join(", ", invalidSlotNames)));
                    }
                    // only_full_group_by disabled: for the remaining missing slots add an any_value(slot) into
                    // the aggregate's output and the slot itself into the bottom project's output.
                    bottomProjects = Sets.union(bottomProjects, missingSlotsInAggregate);
                    Map<Expression, Expression> replaceMap = Maps.newHashMap();
                    Map<String, Alias> normalizedAggExistingAlias = Maps.newHashMap();
                    for (NamedExpression output : normalizedAggOutputBuilder.build()) {
                        if (output instanceof Alias) {
                            normalizedAggExistingAlias.put(output.getName(), (Alias) output);
                        }
                    }
                    for (Slot slot : missingSlotsInAggregate) {
                        AnyValue anyValue = new AnyValue(false, normalizedGroupExprs.isEmpty(), slot);
                        Alias exisitingAlias = normalizedAggExistingAlias.get(slot.getName());
                        if (exisitingAlias != null && anyValue.equals(exisitingAlias.child())) {
                            replaceMap.put(slot, exisitingAlias.toSlot());
                        } else {
                            Alias anyValueAlias = new Alias(anyValue, slot.getName());
                            replaceMap.put(slot, anyValueAlias.toSlot());
                            normalizedAggOutputBuilder.add(anyValueAlias);
                        }
                    }
                    upperProjects = upperProjects.stream()
                            .map(e -> (NamedExpression) ExpressionUtils.replace(e, replaceMap))
                            .collect(ImmutableList.toImmutableList());
                }
            }
        }
        // create normalized plan
        Plan bottomPlan;
        if (!bottomProjects.isEmpty()) {
            bottomPlan = new LogicalProject<>(ImmutableList.copyOf(bottomProjects), aggregate.child());
        } else {
            bottomPlan = aggregate.child();
        }
        // NOTICE: we must call normalizedAggOutputBuilder.build() here, normalizedAggOutputBuilder could be updated
        // if we need to process non-standard aggregate: SELECT c1, c2 FROM t GROUP BY c1
        LogicalAggregate<?> newAggregate =
                aggregate.withNormalized(normalizedGroupExprs, normalizedAggOutputBuilder.build(), bottomPlan);
        ExpressionRewriteContext rewriteContext = new ExpressionRewriteContext(ctx);
        // Use the current aggregate output (newAggregate already contains the constant group-key slots added
        // for missing slots above), not the stale normalizedAggOutput snapshot, so constant group-key
        // elimination keeps those outputs and does not leave dangling references in upperProjects.
        LogicalProject<Plan> project = eliminateGroupByConstant(groupByExprContext, rewriteContext,
                normalizedGroupExprs, newAggregate.getOutputExpressions(), bottomProjects, aggregate,
                upperProjects, newAggregate);

        if (!having.isPresent()) {
            return project;
        }

        Set<Slot> havingUsedSlots = having.get().getInputSlots();
        Set<Slot> aggOutputExprIds = newAggregate.getOutputSet();
        if (aggOutputExprIds.containsAll(havingUsedSlots)) {
            // when having just use output slots from agg, we push down having as parent of agg
            return project.withChildren(ImmutableList.of(
                    new LogicalHaving<>(
                            ExpressionUtils.replace(having.get().getConjuncts(), project.getAliasToProducer()),
                            project.child()
                    )));
        }

        // after build logical plan, it will not extract window expression from the SELECT lists,
        // so aggregate may contains window expression.
        // after we extract the window expression from the aggregate, we need to put them above the having node.
        // because having run after window.
        Map<Slot, Expression> windowExpressions = Maps.newHashMap();
        for (NamedExpression expression : project.getProjects()) {
            if (expression instanceof Alias && expression.containsType(WindowExpression.class)) {
                Expression windowExpr = (Expression) ExpressionUtils.collect(
                        ImmutableList.of(expression), WindowExpression.class::isInstance).iterator().next();
                windowExpressions.put(expression.toSlot(), windowExpr);
            }
        }
        if (windowExpressions.isEmpty()) {
            return (LogicalPlan) having.get().withChildren(project);
        }

        ImmutableList.Builder<NamedExpression> bottomProjectsBuilder = ImmutableList.builderWithExpectedSize(
                project.getProjects().size() - windowExpressions.size());
        ImmutableList.Builder<NamedExpression> topProjectsBuilder = ImmutableList.builderWithExpectedSize(
                project.getProjects().size());
        Set<Slot> windowExprInputSlots = Sets.newLinkedHashSet();
        Set<Slot> bottomProjectOutputSlots = Sets.newHashSet();
        for (NamedExpression expression : project.getProjects()) {
            if (expression.containsType(WindowExpression.class)) {
                topProjectsBuilder.add(expression);
                windowExprInputSlots.addAll(expression.getInputSlots());
            } else {
                Slot slot = expression.toSlot();
                bottomProjectsBuilder.add(expression);
                topProjectsBuilder.add(slot);
                bottomProjectOutputSlots.add(slot);
            }
        }
        for (Slot slot : windowExprInputSlots) {
            // make sure the top project can calculate the window expression
            if (bottomProjectOutputSlots.add(slot)) {
                bottomProjectsBuilder.add(slot);
            }
        }

        return new LogicalProject<>(topProjectsBuilder.build(),
                having.get().withChildren(new LogicalProject<>(bottomProjectsBuilder.build(), newAggregate)));
    }

    private List<NamedExpression> normalizeMultiColumnDistinctCount(List<NamedExpression> aggregateOutput) {
        // Multi-column distinct counts treat arguments as a set: remove duplicates and canonicalize
        // equivalent counts to the first-occurrence source order so the structural equality below can
        // share one aggregate result. The order matters for IVM, since these arguments become internal
        // group-by keys for row-id; the map key stays an ImmutableSet (set semantics, lookup only).
        Map<ImmutableSet<Expression>, Count> distinctArgumentsToCount = new HashMap<>();
        return ExpressionUtils.rewriteDownShortCircuit(aggregateOutput, expression -> {
            if (!(expression instanceof Count)) {
                return expression;
            }
            Count count = (Count) expression;
            if (!count.isDistinct() || count.arity() <= 1) {
                return count;
            }
            ImmutableSet<Expression> distinctArguments = ImmutableSet.copyOf(count.getDistinctArguments());
            Count normalizedCount = distinctArgumentsToCount.get(distinctArguments);
            if (normalizedCount == null) {
                normalizedCount = count.withDistinctAndChildren(true,
                        ImmutableList.copyOf(new LinkedHashSet<>(count.getDistinctArguments())));
                distinctArgumentsToCount.put(distinctArguments, normalizedCount);
            }
            return count.withDistinctAndChildren(true, normalizedCount.children());
        });
    }

    private List<NamedExpression> normalizeOutput(List<NamedExpression> aggregateOutput,
            NormalizeToSlotContext groupByToSlotContext, NormalizeToSlotContext argsOfAggFuncNeedPushDownContext,
            NormalizeToSlotContext normalizedAggFuncsToSlotContext) {
        // build upper project, use two context to do pop up, because agg output maybe contain two part:
        // group by keys and agg expressions
        List<NamedExpression> upperProjects = new ArrayList<>();
        for (Expression expr : aggregateOutput) {
            Expression rewrittenExpr = expr.rewriteDownShortCircuit(
                    e -> normalizeAggFuncChildren(
                            argsOfAggFuncNeedPushDownContext, e));
            upperProjects.add((NamedExpression) rewrittenExpr);
        }
        upperProjects = groupByToSlotContext.normalizeToUseSlotRefWithoutWindowFunction(upperProjects);
        upperProjects = normalizedAggFuncsToSlotContext.normalizeToUseSlotRefWithoutWindowFunction(upperProjects);

        Builder<NamedExpression> builder = new ImmutableList.Builder<>();
        for (int i = 0; i < aggregateOutput.size(); i++) {
            NamedExpression e = upperProjects.get(i);
            // process Expression like Alias(SlotReference#0)#0
            if (e instanceof Alias && e.child(0) instanceof SlotReference) {
                SlotReference slotReference = (SlotReference) e.child(0);
                if (slotReference.getExprId().equals(e.getExprId())) {
                    e = slotReference;
                }
            }
            // Make the output ExprId unchanged
            if (!e.getExprId().equals(aggregateOutput.get(i).getExprId())) {
                e = new Alias(aggregateOutput.get(i).getExprId(), e, aggregateOutput.get(i).getName());
            }
            builder.add(e);
        }
        return builder.build();
    }

    private List<Slot> collectAllUsedSlots(List<NamedExpression> expressions) {
        Set<Slot> inputSlots = ExpressionUtils.getInputSlotSet(expressions);
        List<SubqueryExpr> subqueries = ExpressionUtils.collectAll(expressions, SubqueryExpr.class::isInstance);
        List<Slot> slots = new ArrayList<>(inputSlots.size() + subqueries.size());
        for (SubqueryExpr subqueryExpr : subqueries) {
            slots.addAll(subqueryExpr.getCorrelateSlots());
        }
        slots.addAll(ExpressionUtils.getInputSlotSet(expressions));
        return slots;
    }

    private Set<Alias> getExistsAlias(Set<Alias> originAliases,
            Map<Expression, NormalizeToSlotTriplet> groupingExprMap) {
        Set<Alias> existsAlias = Sets.newHashSet();
        existsAlias.addAll(originAliases);
        for (NormalizeToSlotTriplet triplet : groupingExprMap.values()) {
            if (triplet.pushedExpr instanceof Alias) {
                Alias alias = (Alias) triplet.pushedExpr;
                existsAlias.add(alias);
            }
        }
        return existsAlias;
    }

    private Expression normalizeAggFuncChildren(NormalizeToSlotContext context, Expression expr) {
        if (expr instanceof AggregateFunction) {
            AggregateFunction function = (AggregateFunction) expr;
            List<Expression> normalizedRealExpressions = context.normalizeToUseSlotRef(function.getArguments());
            function = function.withChildren(normalizedRealExpressions);
            return function;
        } else {
            return expr;
        }
    }

    private LogicalProject<Plan> eliminateGroupByConstant(NormalizeToSlotContext groupByExprContext,
            ExpressionRewriteContext rewriteContext, List<Expression> normalizedGroupExprs,
            List<NamedExpression> normalizedAggOutput, Set<NamedExpression> bottomProjects,
            LogicalAggregate<Plan> aggregate, List<NamedExpression> upperProjects, LogicalAggregate<?> newAggregate) {
        // 1. Find the expressions in group by that can be folded into constants and build a map(slot, literal)
        Map<Expression, NormalizeToSlotTriplet> replaceMap = groupByExprContext.getNormalizeToSlotMap();
        if (replaceMap.isEmpty()) {
            return new LogicalProject<>(upperProjects, newAggregate);
        }
        Map<Slot, Expression> slotToLiteral = new HashMap<>();
        for (Map.Entry<Expression, NormalizeToSlotTriplet> entry : replaceMap.entrySet()) {
            Expression foldExpression = FoldConstantRuleOnFE.evaluate(entry.getKey(), rewriteContext);
            if (foldExpression.isConstant()) {
                slotToLiteral.put(entry.getValue().remainExpr, foldExpression);
            }
        }
        if (slotToLiteral.isEmpty()) {
            return new LogicalProject<>(upperProjects, newAggregate);
        }
        // 2. Regenerate a group by list without constant key
        List<Expression> newNormalizedGroupExprs = new ArrayList<>();
        for (Expression normalizedGroupExpr : normalizedGroupExprs) {
            if (!slotToLiteral.containsKey((Slot) normalizedGroupExpr)) {
                newNormalizedGroupExprs.add(normalizedGroupExpr);
            }
        }
        if (newNormalizedGroupExprs.size() == normalizedGroupExprs.size()) {
            return new LogicalProject<>(upperProjects, newAggregate);
        }
        if (newNormalizedGroupExprs.isEmpty()) {
            Alias tinyInt = new Alias(new TinyIntLiteral((byte) 1));
            // Append the tiny-int key last with a stable order: bottom-project column order feeds the
            // final group-by/output layout, which IVM row-id depends on.
            bottomProjects = new LinkedHashSet<>(bottomProjects);
            bottomProjects.add(tinyInt);
            normalizedAggOutput = new ArrayList<>(normalizedAggOutput);
            Slot tinyIntSlot = tinyInt.toSlot();
            normalizedAggOutput.add(tinyIntSlot);
            newNormalizedGroupExprs.add(tinyIntSlot);
        }
        // 3. Replace the agg output expression and delete the constant group by key in the output
        ImmutableList.Builder<NamedExpression> nonConstAggOutput = ImmutableList.builder();
        for (NamedExpression ne : normalizedAggOutput) {
            if (ne instanceof Alias) {
                nonConstAggOutput.add(ExpressionUtils.replaceNameExpression(ne, slotToLiteral));
                continue;
            } else if (ne instanceof Slot) {
                if (!slotToLiteral.containsKey(ne)) {
                    nonConstAggOutput.add(ne);
                }
                continue;
            }
            nonConstAggOutput.add(ne);
        }

        // 4. The constant expression calculation in bottom projects needs to be deleted
        // and put into upperProjects for calculation
        Plan bottomPlan;
        if (!bottomProjects.isEmpty()) {
            ImmutableList.Builder<NamedExpression> builder = ImmutableList.builder();
            for (NamedExpression bottomProject : bottomProjects) {
                if (!slotToLiteral.containsKey(bottomProject.toSlot())) {
                    builder.add(bottomProject);
                }
            }
            bottomPlan = new LogicalProject<>(builder.build(), aggregate.child());
        } else {
            bottomPlan = aggregate.child();
        }
        LogicalAggregate<Plan> newAggAfterEliminate = aggregate.withNormalized(newNormalizedGroupExprs,
                nonConstAggOutput.build(), bottomPlan);
        // 5. This upperProjects needs to add the constant key that was deleted in the group by key
        // and change the reference to the constant key to a constant expression
        ImmutableList.Builder<NamedExpression> newUpperProjects = ImmutableList.builder();
        for (NamedExpression upperProject : upperProjects) {
            if (upperProject instanceof Alias) {
                newUpperProjects.add(ExpressionUtils.replaceNameExpression(upperProject, slotToLiteral));
                continue;
            } else if (upperProject instanceof Slot) {
                if (slotToLiteral.containsKey(upperProject)) {
                    Alias newLiteral = new Alias(upperProject.getExprId(), slotToLiteral.get(upperProject),
                            upperProject.getName());
                    newUpperProjects.add(newLiteral);
                    continue;
                }
            }
            newUpperProjects.add(upperProject);
        }
        return new LogicalProject<>(newUpperProjects.build(), newAggAfterEliminate);
    }
}
