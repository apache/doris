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

package org.apache.doris.nereids.rules.rewrite;

import org.apache.doris.common.Pair;
import org.apache.doris.nereids.CascadesContext;
import org.apache.doris.nereids.jobs.JobContext;
import org.apache.doris.nereids.properties.DataTrait;
import org.apache.doris.nereids.properties.OrderKey;
import org.apache.doris.nereids.rules.expression.ExpressionNormalizationAndOptimization;
import org.apache.doris.nereids.rules.expression.ExpressionRewriteContext;
import org.apache.doris.nereids.rules.expression.rules.FoldConstantRule;
import org.apache.doris.nereids.rules.expression.rules.SimplifyComparisonPredicate;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.And;
import org.apache.doris.nereids.trees.expressions.CTEId;
import org.apache.doris.nereids.trees.expressions.Cast;
import org.apache.doris.nereids.trees.expressions.ComparisonPredicate;
import org.apache.doris.nereids.trees.expressions.EqualPredicate;
import org.apache.doris.nereids.trees.expressions.EqualTo;
import org.apache.doris.nereids.trees.expressions.ExprId;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.IsNull;
import org.apache.doris.nereids.trees.expressions.Match;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.Or;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.StatementScopeIdGenerator;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Sign;
import org.apache.doris.nereids.trees.expressions.literal.BooleanLiteral;
import org.apache.doris.nereids.trees.expressions.literal.ComparableLiteral;
import org.apache.doris.nereids.trees.expressions.literal.DecimalV3Literal;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLikeLiteral;
import org.apache.doris.nereids.trees.expressions.literal.Literal;
import org.apache.doris.nereids.trees.expressions.literal.NumericLiteral;
import org.apache.doris.nereids.trees.plans.JoinType;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.logical.LogicalAggregate;
import org.apache.doris.nereids.trees.plans.logical.LogicalApply;
import org.apache.doris.nereids.trees.plans.logical.LogicalFilter;
import org.apache.doris.nereids.trees.plans.logical.LogicalHaving;
import org.apache.doris.nereids.trees.plans.logical.LogicalJoin;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.nereids.trees.plans.logical.LogicalProject;
import org.apache.doris.nereids.trees.plans.logical.LogicalSink;
import org.apache.doris.nereids.trees.plans.logical.LogicalSort;
import org.apache.doris.nereids.trees.plans.visitor.CustomRewriter;
import org.apache.doris.nereids.trees.plans.visitor.DefaultPlanRewriter;
import org.apache.doris.nereids.types.DecimalV3Type;
import org.apache.doris.nereids.util.ExpressionUtils;
import org.apache.doris.nereids.util.ImmutableEqualSet;
import org.apache.doris.nereids.util.ImmutableEqualSet.Builder;
import org.apache.doris.nereids.util.JoinUtils;
import org.apache.doris.nereids.util.PlanUtils;
import org.apache.doris.nereids.util.PredicateInferUtils;
import org.apache.doris.nereids.util.TypeCoercionUtils;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * constant propagation, like: a = 10 and a + b > 30 => a = 10 and 10 + b > 30,
 * when processing a plan, it will collect all its children's equal sets and constants uniforms,
 * then use them and the plan's expressions to infer more equal sets and constants uniforms,
 * finally use the combine uniforms to replace this plan's expression's slot with literals.
 */
public class ConstantPropagation extends DefaultPlanRewriter<CascadesContext> implements CustomRewriter {
    /**
     * When this rule replaces a slot with a constant, the new slot describes another value than the replaced
     * slot: the nullable and the data type may differ. Reusing the exprId of the replaced slot would make two
     * different definitions share one exprId, and every rule which only compares exprIds (e.g.
     * EliminateUnnecessaryProject) would treat them as the same column.
     *
     * <p>So the constant slot gets a fresh exprId, and this map records {@code replaced exprId -> fresh exprId}
     * to refresh the references in the plan above.
     */
    private final Map<ExprId, ExprId> replacedExprIds = Maps.newHashMap();
    private ExprIdRewriter exprIdRewriter;

    @Override
    public Plan rewriteRoot(Plan plan, JobContext jobContext) {
        // logical apply uniform maybe not correct.
        if (plan.containsType(LogicalApply.class)) {
            return plan;
        }
        replacedExprIds.clear();
        CascadesContext context = jobContext.getCascadesContext();
        // a present current tree means this plan is the body of a CTE producer, see RewriteCteChildren
        Optional<CTEId> cteId = context.getCurrentTree();
        exprIdRewriter = new ExprIdRewriter(new ExprIdRewriter.ReplaceRule(replacedExprIds, true), jobContext);
        Plan rewrittenPlan = plan.accept(this, context);
        if (cteId.isPresent() && !replacedExprIds.isEmpty()) {
            // The consumers of this CTE map their slots to the outputs of the producer by exprId, and they are
            // rewritten before the producer subtree, so publish the renamed exprIds for RewriteCteChildren to
            // refresh their maps. A rule may rename more than once, so the mappings are accumulated.
            context.getStatementContext().addProducerExprIdRemap(cteId.get(), replacedExprIds);
        }
        return rewrittenPlan;
    }

    @Override
    public Plan visit(Plan plan, CascadesContext context) {
        plan = visitChildren(this, plan, context);
        // the children may have replaced some slots by constants with fresh exprIds, refresh the references of
        // this node before rewriting it
        return exprIdRewriter.rewriteExpr(plan, replacedExprIds);
    }

    @Override
    public Plan visitLogicalFilter(LogicalFilter<? extends Plan> filter, CascadesContext context) {
        filter = visitChildren(this, filter, context);
        filter = (LogicalFilter<? extends Plan>) exprIdRewriter.rewriteExpr(filter, replacedExprIds);
        Expression oldPredicate = filter.getPredicate();
        Expression newPredicate = replaceConstantsAndRewriteExpr(filter, oldPredicate, context);
        if (isExprEqualIgnoreOrder(oldPredicate, newPredicate)) {
            return filter;
        } else {
            Set<Expression> newConjuncts = ImmutableSet.copyOf(ExpressionUtils.extractConjunction(newPredicate));
            return filter.withConjunctsAndChild(newConjuncts, filter.child());
        }
    }

    @Override
    public Plan visitLogicalHaving(LogicalHaving<? extends Plan> having, CascadesContext context) {
        having = visitChildren(this, having, context);
        having = (LogicalHaving<? extends Plan>) exprIdRewriter.rewriteExpr(having, replacedExprIds);
        Expression oldPredicate = having.getPredicate();
        Expression newPredicate = replaceConstantsAndRewriteExpr(having, oldPredicate, context);
        if (isExprEqualIgnoreOrder(oldPredicate, newPredicate)) {
            return having;
        } else {
            Set<Expression> newConjuncts = ImmutableSet.copyOf(ExpressionUtils.extractConjunction(newPredicate));
            return having.withConjunctsAndChild(newConjuncts, having.child());
        }
    }

    @Override
    public Plan visitLogicalProject(LogicalProject<? extends Plan> project, CascadesContext context) {
        project = visitChildren(this, project, context);
        project = (LogicalProject<? extends Plan>) exprIdRewriter.rewriteExpr(project, replacedExprIds);
        ExpressionRewriteContext rewriteContext = new ExpressionRewriteContext(project, context);
        Pair<ImmutableEqualSet<Slot>, Map<Slot, Literal>> childEqualTrait =
                getChildEqualSetAndConstants(project, rewriteContext);
        ImmutableList.Builder<NamedExpression> newProjectsBuilder
                = ImmutableList.builderWithExpectedSize(project.getProjects().size());
        Set<ExprId> childOutputExprIds = project.child().getOutput().stream()
                .map(Slot::getExprId).collect(Collectors.toSet());
        for (NamedExpression expr : project.getProjects()) {
            newProjectsBuilder.add(replaceNameExpressionConstants(
                    expr, rewriteContext, childEqualTrait.first, childEqualTrait.second, childOutputExprIds));
        }

        List<NamedExpression> newProjects = newProjectsBuilder.build();
        return newProjects.equals(project.getProjects()) ? project : project.withProjects(newProjects);
    }

    @Override
    public Plan visitLogicalSort(LogicalSort<? extends Plan> sort, CascadesContext context) {
        sort = visitChildren(this, sort, context);
        sort = (LogicalSort<? extends Plan>) exprIdRewriter.rewriteExpr(sort, replacedExprIds);
        ExpressionRewriteContext rewriteContext = new ExpressionRewriteContext(sort, context);
        Pair<ImmutableEqualSet<Slot>, Map<Slot, Literal>> childEqualTrait
                = getChildEqualSetAndConstants(sort, rewriteContext);
        // for be, order key must be a column, not a literal, so `order by 100#xx` is ok,
        // but `order by 100` will make be core.
        // so after replaced, we need to remove the constant expr.
        ImmutableList.Builder<OrderKey> newOrderKeysBuilder
                = ImmutableList.builderWithExpectedSize(sort.getOrderKeys().size());
        for (OrderKey key : sort.getOrderKeys()) {
            Expression newExpr = replaceConstants(key.getExpr(), false, rewriteContext,
                    childEqualTrait.first, childEqualTrait.second);
            if (!newExpr.isConstant()) {
                newOrderKeysBuilder.add(key.withExpression(newExpr));
            }
        }
        List<OrderKey> newOrderKeys = newOrderKeysBuilder.build();
        if (newOrderKeys.isEmpty()) {
            return sort.child();
        } else if (!newOrderKeys.equals(sort.getOrderKeys())) {
            return sort.withOrderKeys(newOrderKeys);
        } else {
            return sort;
        }
    }

    @Override
    public Plan visitLogicalAggregate(LogicalAggregate<? extends Plan> aggregate, CascadesContext context) {
        aggregate = visitChildren(this, aggregate, context);
        aggregate = (LogicalAggregate<? extends Plan>) exprIdRewriter.rewriteExpr(aggregate, replacedExprIds);
        ExpressionRewriteContext rewriteContext = new ExpressionRewriteContext(aggregate, context);
        Pair<ImmutableEqualSet<Slot>, Map<Slot, Literal>> childEqualTrait =
                getChildEqualSetAndConstants(aggregate, rewriteContext);

        List<Expression> oldGroupByExprs = aggregate.getGroupByExpressions();
        List<Expression> newGroupByExprs = Lists.newArrayListWithExpectedSize(oldGroupByExprs.size());
        for (Expression expr : oldGroupByExprs) {
            Expression newExpr
                    = replaceConstants(expr, false, rewriteContext, childEqualTrait.first, childEqualTrait.second);
            if (newExpr.isConstant() && TypeCoercionUtils.hasDecimalV3Type(expr.getDataType())) {
                // Keep the BE decimal value available to casts above aggregation, even when it is uniform.
                newGroupByExprs.add(expr);
            } else if (!newExpr.isConstant()) {
                newGroupByExprs.add(newExpr);
            }
        }

        // group by with literal and empty group by are different.
        // the former can return 0 row, the latter return at least 1 row.
        // when met all group by expression are constant,
        // 'eliminateGroupByConstant' will put a project(alias constant as slot) below the agg,
        // but this rule cann't put a project below the agg, otherwise this rule may cause a dead loop,
        // so when all replaced group by expression are constant, just let new group by add an origin group by.
        if (newGroupByExprs.isEmpty() && !oldGroupByExprs.isEmpty()) {
            newGroupByExprs.add(oldGroupByExprs.iterator().next());
        }
        Set<Expression> newGroupByExprSet = Sets.newHashSet(newGroupByExprs);

        List<NamedExpression> oldOutputExprs = aggregate.getOutputExpressions();
        List<NamedExpression> newOutputExprs = Lists.newArrayListWithExpectedSize(oldOutputExprs.size());
        ImmutableList.Builder<NamedExpression> projectBuilder
                = ImmutableList.builderWithExpectedSize(oldOutputExprs.size());
        boolean containsConstantOutput = false;
        // the columns the child still produces: when the materialized constant has another nullability than the
        // aggregate output, keeping the exprId would leave two definitions of the same exprId in the plan
        Set<ExprId> childOutputExprIds = aggregate.child().getOutput().stream()
                .map(Slot::getExprId).collect(Collectors.toSet());
        // the fresh exprIds of the constants materialized by the project above the aggregate. They are only
        // published when that project is kept: the aggregate may be returned unchanged below, and in that case
        // nothing defines the fresh exprId any more while the plan above would already consume it.
        Map<ExprId, ExprId> pendingRemaps = Maps.newHashMap();

        // after normal agg, group by expressions and output expressions are slots,
        // after this rule, they may rewrite to literal, since literal are not slot,
        // we need eliminate the rewritten literals.
        for (NamedExpression expr : oldOutputExprs) {
            // ColumnPruning will also add all group by expression into output expressions
            // agg output need contains group by expression
            Expression replacedExpr = replaceConstants(expr, false, rewriteContext,
                    childEqualTrait.first, childEqualTrait.second);
            if (newGroupByExprSet.contains(expr) && TypeCoercionUtils.hasDecimalV3Type(expr.getDataType())) {
                // A retained decimal key must not be rematerialized as an FE literal above aggregation.
                replacedExpr = expr;
            }
            Expression newOutputExpr = newGroupByExprSet.contains(expr) ? expr : replacedExpr;
            if (newOutputExpr instanceof NamedExpression) {
                newOutputExprs.add((NamedExpression) newOutputExpr);
            }

            if (replacedExpr.isConstant() && !replacedExpr.equals(expr)) {
                // The constant is materialized above the aggregate. It keeps the exprId of the aggregate output
                // when the nullability of the column does not change, or when the child does not produce the
                // column any more (then this project item is the only definition of the exprId): the consumers
                // which rely on the identity of the column, e.g. the materialized view matching, keep working.
                // When the child still produces the column and the constant has another nullability, the exprId
                // has to be renamed and the references above have to be refreshed: otherwise the plan keeps two
                // definitions of the same exprId with different nullability, and AdjustNullable widens the
                // column on the way down.
                ExprId outputExprId = expr.getExprId();
                if (childOutputExprIds.contains(outputExprId) && replacedExpr.nullable() != expr.nullable()) {
                    ExprId freshExprId = pendingRemaps.computeIfAbsent(outputExprId,
                            id -> StatementScopeIdGenerator.newExprId());
                    projectBuilder.add(new Alias(freshExprId, replacedExpr, expr.getName()));
                } else {
                    projectBuilder.add(new Alias(outputExprId, replacedExpr, expr.getName()));
                }
                containsConstantOutput = true;
            } else {
                Preconditions.checkArgument(newOutputExpr instanceof NamedExpression, newOutputExpr);
                projectBuilder.add(((NamedExpression) newOutputExpr).toSlot());
            }
        }

        if (newGroupByExprs.equals(oldGroupByExprs) && newOutputExprs.equals(oldOutputExprs)) {
            // the aggregate is not changed, the plan above keeps referencing the output slots of the aggregate,
            // and the project above the aggregate is dropped together with the fresh exprIds it would define
            return aggregate;
        }
        // the project is kept, so the plan above has to follow the fresh exprIds it defines
        replacedExprIds.putAll(pendingRemaps);

        aggregate = aggregate.withGroupByAndOutput(newGroupByExprs, newOutputExprs);
        if (containsConstantOutput) {
            return PlanUtils.projectOrSelf(projectBuilder.build(), aggregate);
        } else {
            return aggregate;
        }
    }

    @Override
    public Plan visitLogicalJoin(LogicalJoin<? extends Plan, ? extends Plan> join, CascadesContext context) {
        // Combine all the join conjuncts together, may infer more constant relations.
        // Then after rewrite the combine conjuncts, we need split the rewritten expression into hash/other/mark
        // join conjuncts. But we can not extract the mark join conjuncts from the rewritten expression.
        // So we only combine the hash conjuncts and other conjuncts.
        // update: BE not support nested loop mark join, so mark join condition need to be an equation,
        // but constant propagation may rewrite an equal to TRUE/FALSE/NULL, so we don't rewrite mark join condition.
        join = visitChildren(this, join, context);
        join = (LogicalJoin<? extends Plan, ? extends Plan>) exprIdRewriter.rewriteExpr(join, replacedExprIds);
        if (join.getJoinType().isAsofJoin()) {
            return join;
        }

        List<Expression> newHashJoinConjuncts = join.getHashJoinConjuncts();
        List<Expression> newOtherJoinConjuncts = join.getOtherJoinConjuncts();
        List<Expression> hashOtherConjuncts = Lists.newArrayListWithExpectedSize(
                join.getHashJoinConjuncts().size() + join.getOtherJoinConjuncts().size());
        hashOtherConjuncts.addAll(join.getHashJoinConjuncts());
        hashOtherConjuncts.addAll(join.getOtherJoinConjuncts());
        if (!hashOtherConjuncts.isEmpty()) {
            Expression oldHashOtherPredicate = ExpressionUtils.and(hashOtherConjuncts);
            Expression newHashOtherPredicate = replaceConstantsAndRewriteExpr(join, oldHashOtherPredicate, context);
            if (!isExprEqualIgnoreOrder(oldHashOtherPredicate, newHashOtherPredicate)) {
                // TODO: code from FindHashConditionForJoin
                Pair<List<Expression>, List<Expression>> pair
                        = JoinUtils.extractExpressionForHashTable(join.left().getOutput(), join.right().getOutput(),
                        ExpressionUtils.extractConjunction(newHashOtherPredicate));
                newHashJoinConjuncts = pair.first;
                newOtherJoinConjuncts = pair.second;
                if (Sets.newHashSet(newHashJoinConjuncts).equals(Sets.newHashSet(join.getHashJoinConjuncts()))) {
                    newHashJoinConjuncts = join.getHashJoinConjuncts();
                }
                if (Sets.newHashSet(newOtherJoinConjuncts).equals(Sets.newHashSet(join.getOtherJoinConjuncts()))) {
                    newOtherJoinConjuncts = join.getOtherJoinConjuncts();
                }
            }
        }

        if (newHashJoinConjuncts.equals(join.getHashJoinConjuncts())
                && newOtherJoinConjuncts.equals(join.getOtherJoinConjuncts())) {
            return join;
        }

        JoinType joinType = join.getJoinType();
        if (joinType == JoinType.CROSS_JOIN && !newHashJoinConjuncts.isEmpty()) {
            joinType = JoinType.INNER_JOIN;
        }

        LogicalJoin<Plan, Plan> rewrittenJoin = new LogicalJoin<>(joinType,
                newHashJoinConjuncts,
                newOtherJoinConjuncts,
                join.getMarkJoinConjuncts(),
                join.getDistributeHint(),
                join.getMarkJoinSlotReference(),
                join.children(), join.getJoinReorderContext());
        Plan eliminatedJoin = EliminateJoinCondition.eliminateJoinCondition(rewrittenJoin);
        return eliminatedJoin == null ? rewrittenJoin : eliminatedJoin;
    }

    @Override
    public Plan visitLogicalSink(LogicalSink<? extends Plan> sink, CascadesContext context) {
        sink = visitChildren(this, sink, context);
        // // for sql: create table t as select cast('1' as varchar(30))
        // // the select will add a parent plan: result sink. the result sink contains a output slot reference, and its
        // // data type is varchar(30),  but if replace the slot reference with a varchar literal '1',
        // // then the data type info varchar(30) will lost, because varchar literal '1' data type is always varchar(1),
        // // so t's column will get a error type. so we don't replace the slots of the sink by literals.
        // Pair<ImmutableEqualSet<Slot>, Map<Slot, Literal>> childEqualTrait
        //         = getChildEqualSetAndConstants(sink, context);
        // List<NamedExpression> newOutputExprs = sink.getOutputExprs().stream()
        //         .map(expr ->
        //                 replaceNameExpressionConstants(expr, context, childEqualTrait.first, childEqualTrait.second))
        //         .collect(ImmutableList.toImmutableList());
        // return newOutputExprs.equals(sink.getOutputExprs()) ? sink : sink.withOutputExprs(newOutputExprs);
        // The sink still has to follow the fresh exprIds of the constants materialized below it, otherwise it
        // would reference a slot which its child does not output any more. Only the exprId is remapped here, so
        // the name and the data type declared by the sink are kept.
        return (LogicalSink<? extends Plan>) exprIdRewriter.rewriteExpr(sink, replacedExprIds);
    }

    /**
     * replace constants and rewrite expression.
     */
    @VisibleForTesting
    public Expression replaceConstantsAndRewriteExpr(LogicalPlan plan, Expression expression, CascadesContext context) {
        // for expression `a = 1 and a + b = 2 and b + c = 2 and c + d =2 and ...`:
        // propagate constant `a = 1`, then get `1 + b = 2`, after rewrite this expression, will get `b = 1`;
        // then propagate constant `b = 1`, then get `1 + c = 2`, after rewrite this expression, will get `c = 1`,
        // ...
        // so constant propagate and rewrite expression need to do in a loop.
        ExpressionRewriteContext rewriteContext = new ExpressionRewriteContext(plan, context);
        Pair<ImmutableEqualSet<Slot>, Map<Slot, Literal>> childEqualTrait
                = getChildEqualSetAndConstants(plan, rewriteContext);
        Expression afterExpression = expression;
        // useInnerInfer = true means for a nullable column 'column_a', will extract constant relation
        // (include 'nullable_a = column_b' and 'nullable_a = literal') from the expression itself,
        // then use the extracted constant relation + children's constant relation to rewrite the expression.
        // then its effect will result in: the special NULL (those all its ancestors are AND/OR) will be replaced
        // with FALSE;
        // so useInnerInfer = false will not replace the NULL with FALSE.
        // For null ware left anti join, NULL can not replace with FALSE.
        boolean useInnerInfer = plan instanceof LogicalFilter
                || plan instanceof LogicalHaving
                || (plan instanceof LogicalJoin
                        && ((LogicalJoin<?, ?>) plan).getJoinType() != JoinType.NULL_AWARE_LEFT_ANTI_JOIN);
        for (int i = 0; i < 100; i++) {
            Expression beforeExpression = afterExpression;
            afterExpression = replaceConstants(beforeExpression, useInnerInfer, rewriteContext,
                    childEqualTrait.first, childEqualTrait.second);
            if (isExprEqualIgnoreOrder(beforeExpression, afterExpression)) {
                break;
            }
            if (afterExpression.isLiteral()) {
                break;
            }
            beforeExpression = afterExpression;
            afterExpression = ExpressionNormalizationAndOptimization.NO_MIN_MAX_RANGE_INSTANCE
                    .rewrite(beforeExpression, rewriteContext);
        }
        return afterExpression;
    }

    // process NameExpression
    private NamedExpression replaceNameExpressionConstants(NamedExpression expr, ExpressionRewriteContext context,
            ImmutableEqualSet<Slot> equalSet, Map<Slot, Literal> constants, Set<ExprId> childOutputExprIds) {
        // if a project item is a slot reference, and the slot equals to a constant value, don't rewrite it.
        // because rule `EliminateUnnecessaryProject ` can eliminate a project when the project's output slots equal to
        // its child's output slots.
        // for example, for `sink -> ... -> project(a, b, c) -> filter(a = 10)`
        // if rewrite project to project(alias 10 as a, b, c), later other rule may prune `alias 10 as a`, and project
        // will become project(b, c), so project and filter's output slot will not equal,
        // then the project cannot be eliminated.
        // so we don't replace SlotReference.
        // for safety reason, we only replace Alias
        if (!(expr instanceof Alias)) {
            return expr;
        }

        // PushProjectThroughUnion require projection is a slot reference, or like (cast slot reference as xx);
        // TODO: if PushProjectThroughUnion support projection like  `literal as xx`, then delete this check.
        if (ExpressionUtils.getExpressionCoveredByCast(expr.child(0)) instanceof SlotReference) {
            return expr;
        }

        // the item is an Alias which is not a plain slot and not a cast of one: replacing the constants of an
        // Alias always yields an Alias again, so only its expression may change
        Expression newExpr = replaceConstants(expr, false, context, equalSet, constants);
        if (!(newExpr instanceof Alias) || newExpr.equals(expr)
                || !childOutputExprIds.contains(expr.getExprId())
                || newExpr.nullable() == expr.nullable()) {
            // unchanged; or the child does not produce the column any more, then this project item is the only
            // definition of the exprId; or the nullability of the column does not change, then the exprId is kept
            return (NamedExpression) newExpr;
        }
        // the child still produces this column and the materialized constant has another nullability than the
        // column: keeping the exprId would leave two definitions of the same exprId with different nullability in
        // the plan, so materialize the constant with a fresh exprId and refresh the references above, see
        // replacedExprIds
        Alias replacedAlias = (Alias) newExpr;
        ExprId freshExprId = replacedExprIds.computeIfAbsent(expr.getExprId(),
                id -> StatementScopeIdGenerator.newExprId());
        return new Alias(freshExprId, replacedAlias.child(0), replacedAlias.getName());
    }

    private Expression replaceConstants(Expression expression, boolean useInnerInfer, ExpressionRewriteContext context,
            ImmutableEqualSet<Slot> parentEqualSet, Map<Slot, Literal> parentConstants) {
        if (expression instanceof And) {
            return replaceAndConstants((And) expression, useInnerInfer, context, parentEqualSet, parentConstants);
        } else if (expression instanceof Or) {
            return replaceOrConstants((Or) expression, useInnerInfer, context, parentEqualSet, parentConstants);
        } else if ((!parentConstants.isEmpty()
                && expression.anyMatch(e -> e instanceof Slot && parentConstants.containsKey(e)))
                || hasKnownDecimalUniform(expression, context)) {
            boolean hasPossibleBeCast = expression.anyMatch(e -> e instanceof Cast
                    && ((Cast) e).requiresBeDecimalCast())
                    || parentConstants.values().stream().anyMatch(value -> value instanceof DecimalV3Literal)
                    || hasBeDecimalUniformInput(expression, context);
            Expression newExpr = expression.rewriteDownShortCircuitDown(expr -> {
                if (expr instanceof ComparisonPredicate) {
                    Optional<Expression> knownRange = simplifyKnownDecimalRange(
                            (ComparisonPredicate) expr, parentConstants);
                    if (knownRange.isPresent()) {
                        return knownRange.get();
                    }
                }
                if (hasPossibleBeCast && expr instanceof Cast) {
                    Optional<Literal> knownIntegral = replaceKnownIntegralDecimalCast(
                            (Cast) expr, parentConstants, context);
                    if (knownIntegral.isPresent()) {
                        return knownIntegral.get();
                    }
                }
                if (hasPossibleBeCast && expr instanceof Sign) {
                    Optional<Expression> concrete = concretizeBeFloatingExpression(expr, parentConstants, context);
                    if (concrete.isPresent()) {
                        Optional<Literal> modeled = ExpressionUtils.foldKnownBeExpression(concrete.get());
                        if (modeled.isPresent()) {
                            // SIGN consumes the BE-rounded floating value, not the FE decimal cast result.
                            return modeled.get();
                        }
                    }
                }
                Literal value = parentConstants.get(expr);
                return value == null ? expr : value;
            }, expr -> canReplaceExpression((Expression) expr, parentConstants), true);
            if (!newExpr.equals(expression)) {
                newExpr = FoldConstantRule.evaluate(newExpr, context);
            }
            return newExpr;
        } else {
            return expression;
        }
    }

    private boolean hasKnownDecimalUniform(Expression expression, ExpressionRewriteContext context) {
        if (!context.plan.isPresent() || context.plan.get().children().stream().noneMatch(child ->
                !child.getLogicalProperties().getTrait().getAllUniformValues().isEmpty())) {
            return false;
        }
        if (!hasBeDecimalUniformInput(expression, context)) {
            // Skip nested cast searches when no input carries a symbolic BE decimal value.
            return false;
        }
        // BE-owned values may feed either an integer cast or an integer-valued scalar function.
        return expression.anyMatch(node -> (node instanceof Cast
                    && ((Cast) node).getDataType().isIntegralType()
                    || node instanceof Sign)
                && node.child(0).getDataType().isFloatLikeType()
                && node.child(0).anyMatch(part -> part instanceof Slot && childUniformValue((Slot) part, context)
                        .filter(value -> value.isConstant() && value.getDataType().isFloatLikeType()
                                && value.anyMatch(cast -> cast instanceof Cast
                                        && ((Cast) cast).requiresBeDecimalCast()))
                        .isPresent()));
    }

    private boolean hasBeDecimalUniformInput(Expression expression, ExpressionRewriteContext context) {
        return expression.getInputSlots().stream().anyMatch(slot -> childUniformValue(slot, context)
                .filter(value -> value.isConstant() && value.anyMatch(cast -> cast instanceof Cast
                        && ((Cast) cast).requiresBeDecimalCast())).isPresent());
    }

    private Optional<Expression> childUniformValue(Slot slot, ExpressionRewriteContext context) {
        if (!context.plan.isPresent()) {
            return Optional.empty();
        }
        // JOIN ON sees both inputs before null extension; a filter above the JOIN sees only its join child.
        for (Plan child : context.plan.get().children()) {
            Optional<Expression> value = child.getLogicalProperties().getTrait().getUniformValue(slot);
            if (value.isPresent()) {
                return value;
            }
        }
        return Optional.empty();
    }

    private Optional<Literal> replaceKnownIntegralDecimalCast(Cast outer, Map<Slot, Literal> constants,
            ExpressionRewriteContext context) {
        if (!outer.getDataType().isIntegralType()) {
            return Optional.empty();
        }
        Expression floating = outer.child();
        if (!floating.getDataType().isFloatLikeType()
                || !floating.getDataType().equals(outer.child().getDataType())
                || !floating.anyMatch(node -> node instanceof Cast && ((Cast) node).requiresBeDecimalCast()
                    || node instanceof Slot && childUniformValue((Slot) node, context)
                        .filter(value -> value.isConstant() && value.anyMatch(cast -> cast instanceof Cast
                                && ((Cast) cast).requiresBeDecimalCast()))
                        .isPresent())) {
            return Optional.empty();
        }
        return concretizeBeFloatingExpression(floating, constants, context).flatMap(concreteFloating -> {
            Cast concreteOuter = (Cast) outer.withChildren(ImmutableList.of(concreteFloating));
            // Only substitute the whole integer cast when BE and FE agree on its final value.
            if (ExpressionUtils.hasUnprovenBeDecimalCast(concreteOuter, Optional.of(context))) {
                return Optional.empty();
            }
            Expression folded = FoldConstantRule.evaluate(concreteOuter, context);
            return folded instanceof Literal ? Optional.of((Literal) folded) : Optional.empty();
        });
    }

    private Optional<Expression> concretizeBeFloatingExpression(Expression expression, Map<Slot, Literal> constants,
            ExpressionRewriteContext context) {
        if (expression instanceof Cast && ((Cast) expression).requiresBeDecimalCast()) {
            Cast cast = (Cast) expression;
            return cast.getDataType().isFloatLikeType()
                    ? knownDecimalBound(cast.child(), constants)
                        .map(bound -> cast.withChildren(ImmutableList.of(bound))) : Optional.empty();
        }
        if (expression instanceof NumericLiteral) {
            return Optional.of(expression);
        }
        if (expression instanceof Slot) {
            Literal value = constants.get(expression);
            if (value instanceof NumericLiteral) {
                return Optional.of(value);
            }
            // A projection can preserve a symbolic BE value across LIMIT, including inside a floating wrapper.
            return childUniformValue((Slot) expression, context)
                    .filter(uniform -> uniform.isConstant() && uniform.getDataType().equals(expression.getDataType()))
                    .flatMap(uniform -> concretizeBeFloatingExpression(uniform, constants, context));
        }
        if (!ExpressionUtils.isSupportedBeFloatingWrapper(expression)
                && !(expression instanceof Cast && expression.getDataType().isFloatLikeType())
                && !(expression instanceof Sign)) {
            return Optional.empty();
        }
        ImmutableList.Builder<Expression> children = ImmutableList.builderWithExpectedSize(expression.arity());
        for (Expression child : expression.children()) {
            Optional<Expression> concrete = concretizeBeFloatingExpression(child, constants, context);
            if (!concrete.isPresent()) {
                return Optional.empty();
            }
            children.add(concrete.get());
        }
        return Optional.of(expression.withChildren(children.build()));
    }

    private Optional<Expression> simplifyKnownDecimalRange(ComparisonPredicate comparison,
            Map<Slot, Literal> constants) {
        if (!(comparison.left() instanceof Cast) || !(comparison.right() instanceof Cast)) {
            return Optional.empty();
        }
        Optional<Expression> result = simplifyKnownDecimalRangeOneSide(comparison, constants);
        return result.isPresent() ? result : simplifyKnownDecimalRangeOneSide(comparison.commute(), constants);
    }

    private Optional<Expression> simplifyKnownDecimalRangeOneSide(ComparisonPredicate comparison,
            Map<Slot, Literal> constants) {
        if (!(comparison.left() instanceof Cast) || !(comparison.right() instanceof Cast)) {
            return Optional.empty();
        }
        Cast left = (Cast) comparison.left();
        Cast right = (Cast) comparison.right();
        if (!left.preservesComparisonRange() || !right.preservesComparisonRange()
                || !left.getDataType().isFloatLikeType() || !right.getDataType().isFloatLikeType()) {
            return Optional.empty();
        }
        return knownDecimalBound(right.child(), constants)
                .flatMap(bound -> SimplifyComparisonPredicate.simplifyKnownDecimalRange(comparison, bound));
    }

    private Optional<DecimalV3Literal> knownDecimalBound(Expression expression, Map<Slot, Literal> constants) {
        if (expression instanceof DecimalV3Literal) {
            return Optional.of((DecimalV3Literal) expression);
        }
        if (expression instanceof Slot) {
            Literal value = constants.get(expression);
            return value instanceof DecimalV3Literal ? Optional.of((DecimalV3Literal) value) : Optional.empty();
        }
        if (expression.getClass() != Cast.class || !expression.getDataType().isDecimalV3Type()
                || !(expression.child(0).getDataType().isDecimalV3Type()
                || expression.child(0).getDataType().isIntegralType())) {
            return Optional.empty();
        }
        Cast cast = (Cast) expression;
        return knownNumericBound(cast.child(), constants).flatMap(value -> {
            DecimalV3Type target = (DecimalV3Type) cast.getDataType();
            // A disabled Decimal256 type can exist in a cast tree, but constructing its literal is invalid.
            if (!DecimalV3Type.narrowToDecimal128IfDisabled(target).equals(target)) {
                return Optional.empty();
            }
            // Apply each decimal cast before comparing the source range; later casts may round the known bound.
            BigDecimal converted = value.setScale(target.getScale(), RoundingMode.HALF_UP);
            return converted.precision() <= target.getPrecision()
                    ? Optional.of(new DecimalV3Literal(target, converted)) : Optional.empty();
        });
    }

    private Optional<BigDecimal> knownNumericBound(Expression expression, Map<Slot, Literal> constants) {
        if (expression instanceof DecimalV3Literal || expression instanceof IntegerLikeLiteral) {
            return Optional.of(((NumericLiteral) expression).getBigDecimalValue());
        }
        if (expression instanceof Slot) {
            Literal value = constants.get(expression);
            if (value instanceof DecimalV3Literal || value instanceof IntegerLikeLiteral) {
                return Optional.of(((NumericLiteral) value).getBigDecimalValue());
            }
            return Optional.empty();
        }
        return knownDecimalBound(expression, constants).map(DecimalV3Literal::getBigDecimalValue);
    }

    // process AND expression
    private Expression replaceAndConstants(And expression, boolean useInnerInfer, ExpressionRewriteContext context,
            ImmutableEqualSet<Slot> parentEqualSet, Map<Slot, Literal> parentConstants) {
        List<Expression> conjunctions = ExpressionUtils.extractConjunction(expression);
        Optional<Pair<ImmutableEqualSet<Slot>, Map<Slot, Literal>>> equalAndConstantOptions =
                expandEqualSetAndConstants(conjunctions, useInnerInfer, parentEqualSet, parentConstants);
        // infer conflict constants like a = 10 and a = 30, then rewrite this AND to 'FALSE'
        // we have considered a may be null, the rewritten to FALSE is safe.
        // the explanation can see the annotation from function expandEqualSetAndConstants
        if (!equalAndConstantOptions.isPresent()) {
            return BooleanLiteral.FALSE;
        }
        Set<Slot> inputSlots = expression.getInputSlots();
        ImmutableEqualSet<Slot> newEqualSet = equalAndConstantOptions.get().first;
        Map<Slot, Literal> newConstants = equalAndConstantOptions.get().second;
        // Track whether each constant inferred by this expression already has an enforcing conjunct.
        Map<Slot, Boolean> myInferConstantSlots = Maps.newLinkedHashMapWithExpectedSize(
                Math.max(0, newConstants.size() - parentConstants.size()));
        for (Slot slot : newConstants.keySet()) {
            if (!parentConstants.containsKey(slot)) {
                myInferConstantSlots.put(slot, false);
            }
        }
        ImmutableList.Builder<Expression> builder = ImmutableList.builderWithExpectedSize(conjunctions.size());
        for (Expression child : conjunctions) {
            Expression newChild = child;
            // for expression, `a = 10 and a > b` will infer constant relation `a = 10`,
            // need to replace a with 10 to this expression,
            // for the first conjunction `a = 10`, no need to replace because after replace will get `10 = 10`,
            // for the second conjunction `a > b`, need replace and got `10 > b`
            if (needReplaceWithConstant(newChild, newConstants, myInferConstantSlots)) {
                newChild = replaceConstants(newChild, useInnerInfer, context, newEqualSet, newConstants);
            }
            if (newChild.equals(BooleanLiteral.FALSE)) {
                return BooleanLiteral.FALSE;
            }
            if (newChild instanceof And) {
                builder.addAll(ExpressionUtils.extractConjunction(newChild));
            } else {
                builder.add(newChild);
            }
        }
        // Add a conjunct for each inferred constant that is not already enforced.
        for (Map.Entry<Slot, Boolean> entry : myInferConstantSlots.entrySet()) {
            // if this expression don't contain the slot, no add it, to avoid the expression size increase too long
            if (!entry.getValue() && inputSlots.contains(entry.getKey())) {
                Slot slot = entry.getKey();
                Literal value = newConstants.get(slot);
                if (value.isNullLiteral()) {
                    // NULL inferred through null-safe equality must still match NULL.
                    builder.add(new IsNull(slot));
                } else {
                    builder.add(TypeCoercionUtils.processComparisonPredicate(new EqualTo(slot, value, true)));
                }
            }
        }
        return expression.withChildren(builder.build());
    }

    // process OR expression
    private Expression replaceOrConstants(Or expression, boolean useInnerInfer, ExpressionRewriteContext context,
            ImmutableEqualSet<Slot> parentEqualSet, Map<Slot, Literal> parentConstants) {
        List<Expression> disjunctions = ExpressionUtils.extractDisjunction(expression);
        ImmutableList.Builder<Expression> builder = ImmutableList.builderWithExpectedSize(disjunctions.size());
        for (Expression child : disjunctions) {
            Expression newChild = replaceConstants(child, useInnerInfer, context, parentEqualSet, parentConstants);
            if (newChild.equals(BooleanLiteral.TRUE)) {
                return BooleanLiteral.TRUE;
            }
            builder.add(newChild);
        }
        return expression.withChildren(builder.build());
    }

    private boolean needReplaceWithConstant(Expression expression, Map<Slot, Literal> constants,
            Map<Slot, Boolean> myInferConstantSlots) {
        if ((expression instanceof EqualTo || expression instanceof IsNull) && expression.child(0) instanceof Slot) {
            Slot slot = (Slot) expression.child(0);
            if (Boolean.FALSE.equals(myInferConstantSlots.get(slot))) {
                Literal value = constants.get(slot);
                boolean enforcesConstant = expression instanceof IsNull
                        ? value.isNullLiteral() : expression.child(1).equals(value);
                if (enforcesConstant) {
                    // Preserve one enforcing conjunct across propagation iterations.
                    myInferConstantSlots.put(slot, true);
                    return false;
                }
            }
        }

        return true;
    }

    private boolean canReplaceExpression(Expression expression, Map<Slot, Literal> parentConstants) {
        // 'a is not null', EliminateOuterJoin will call TypeUtils.isNotNull
        if (ExpressionUtils.isGeneratedNotNull(expression)) {
            return false;
        }

        if (expression instanceof Cast && ((Cast) expression).requiresBeDecimalCast()) {
            Cast cast = (Cast) expression;
            Literal value = cast.child() instanceof Slot ? parentConstants.get(cast.child()) : null;
            // Substitute only when the known scalar keeps the BE result; nested casts and V2 errors remain opaque.
            return value instanceof DecimalV3Literal
                    && cast.hasSameFeAndBeFloatingValue((DecimalV3Literal) value);
        }

        // "https://doris.apache.org/docs/sql-manual/basic-element/operators/conditional-operators
        // /full-text-search-operators", the match function require left is a slot, not a literal.
        if (expression instanceof Match) {
            return false;
        }

        // EliminateJoinByFK, join with materialize view need keep `a = b`.
        // But for a common join, need eliminate `a = b`, after eliminate hash join equations,
        // hash join will change to nested loop join.
        // Join with materialize view will no more need `a = b` later.
        // TODO: replace constants with `a = b`
        if (expression instanceof EqualPredicate
                && expression.child(0) instanceof SlotReference
                && expression.child(1) instanceof SlotReference) {
            SlotReference left = (SlotReference) expression.child(0);
            SlotReference right = (SlotReference) expression.child(1);
            return left.getQualifier().equals(right.getQualifier());
        }

        return true;
    }

    private Pair<ImmutableEqualSet<Slot>, Map<Slot, Literal>> getChildEqualSetAndConstants(
            LogicalPlan plan, ExpressionRewriteContext context) {
        if (plan.children().size() == 1) {
            DataTrait dataTrait = plan.child(0).getLogicalProperties().getTrait();
            return Pair.of(dataTrait.getEqualSet(), getConstantUniforms(dataTrait.getAllUniformValues(), context));
        } else {
            Map<Slot, Literal> uniformConstants = Maps.newHashMap();
            ImmutableEqualSet.Builder<Slot> newEqualSetBuilder = new Builder<>();
            for (Plan child : plan.children()) {
                uniformConstants.putAll(
                        getConstantUniforms(child.getLogicalProperties().getTrait().getAllUniformValues(), context));
                newEqualSetBuilder.addEqualSet(child.getLogicalProperties().getTrait().getEqualSet());
            }
            return Pair.of(newEqualSetBuilder.build(), uniformConstants);
        }
    }

    private Map<Slot, Literal> getConstantUniforms(Map<Slot, Optional<Expression>> uniformValues,
            ExpressionRewriteContext context) {
        Map<Slot, Literal> constantValues = Maps.newHashMap();
        for (Map.Entry<Slot, Optional<Expression>> entry : uniformValues.entrySet()) {
            Expression expr = entry.getValue().isPresent() ? entry.getValue().get() : null;
            if (expr == null || !expr.isConstant()) {
                continue;
            }
            if (ExpressionUtils.hasUnprovenBeDecimalCast(expr, Optional.of(context))) {
                // A uniform expression must not publish FE-rounded values for BE-owned decimal casts.
                continue;
            }
            if (!expr.isLiteral()) {
                // uniforms values contains like 'cast(11 as smallint)'
                expr = FoldConstantRule.evaluate(expr, context);
                if (!expr.isLiteral()) {
                    continue;
                }
            }
            constantValues.put(entry.getKey(), (Literal) expr);
        }

        return constantValues;
    }

    /**
     *
     * Extract equal set and constants from conjunctions, then combine them with parentEqualSet and parentConstants.
     * If met conflict constants relation, return optional.empty().
     */
    private Optional<Pair<ImmutableEqualSet<Slot>, Map<Slot, Literal>>> expandEqualSetAndConstants(
            List<Expression> conjunctions,
            boolean useInnerInfer,
            ImmutableEqualSet<Slot> parentEqualSet,
            Map<Slot, Literal> parentConstants) {
        // infer conflict constants like a = 10 and a = 30, then rewrite this AND to 'FALSE'
        // we think this is conflict only when:
        // 1) a is not nullable;
        // 2) a is nullable, and it must satisfy the below:
        //    i) the expression is FILTER or HAVING or JOIN condition, so for a PROJECT `a = 10 and a = 30`
        //       will not evaluate to FALSE
        //    ii) this expression is an expression root, or all its ancestors are AND/OR,
        //        and then, this expression can never evaluate to 'TRUE', and can safe replace with 'FALSE'.
        //        for example, for a FILTER expression: '(a = 10 and a = 20) or not(b = 10 and b = 20)',
        //        'a = 10 and a = 20' can evaluate to FALSE  because its ancestors {OR} are all AND/OR,
        //        but 'b=10 and b=20' can not evaluate to FALSE because its ancestors {NOT, OR} contains NOT.
        //
        // so how to achieve this ?
        // use arg useInnerInfer means whether extract constant
        // from the rewritten expression itself, for example, for a=10:
        // 1) if a is not nullable, extract it;
        // 2) if a is nullable, then check useInnerInfer, only useInnerInfer=true, can extract it.
        //    i) only FILTER/HAVING/JOIN,  useInnerInfer may be true, and other plan will use useInnerInfer=false
        //    ii) replace the expression from top to down, and split the expression into AND / OR sub expressions,
        //        for '(a = 10 and a = 20) or not(b = 10 and b = 20)'
        //        first split the OR into two sub expression: (a=10 and a=20),   not(b=10 and b=20)
        //        a = 10 and a = 20 is AND, then recurse call replaceAndConstant to handle it,
        //        not(b = 10 and b = 20) is not AND/OR, then just replace the expression with upper constants,
        //        and will not extract b = 10 and b = 20
        Map<Slot, Literal> newConstants = Maps.newLinkedHashMapWithExpectedSize(parentConstants.size());
        newConstants.putAll(parentConstants);
        ImmutableEqualSet.Builder<Slot> newEqualSetBuilder = new Builder<>(parentEqualSet);
        for (Expression child : conjunctions) {
            Optional<Pair<Slot, Expression>> equalItem = findValidEqualItem(child);
            if (!equalItem.isPresent()) {
                continue;
            }
            Slot slot = equalItem.get().first;
            Expression expr = equalItem.get().second;
            // for expression `a = 1 and a * 3 = 10`
            // if it's in LogicalFilter, then we can infer constant relation `a = 1`, then have:
            // `a = 1 and 1 * 3 = 10` => `a = 1 and FALSE` => `FALSE`
            // but if it's in LogicalProject, then we shouldn't propagate `a=1` to this expression,
            // because a may be null, then `a=1 and a * 3 = 10` should evaluate to `NULL` in the project.
            if (!useInnerInfer && (slot.nullable() || expr.nullable())) {
                continue;
            }
            if (expr instanceof Slot) {
                newEqualSetBuilder.addEqualPair(slot, (Slot) expr);
            } else if (!addConstant(newConstants, slot, (Literal) expr)) {
                return Optional.empty();
            }
        }

        ImmutableEqualSet<Slot> newEqualSet = newEqualSetBuilder.build();
        List<Set<Slot>> multiEqualSlots = newEqualSet.calEqualSetList();
        for (Set<Slot> slots : multiEqualSlots) {
            Slot slot = null;
            for (Slot s : slots) {
                if (newConstants.containsKey(s)) {
                    slot = s;
                    break;
                }
            }
            if (slot == null) {
                continue;
            }
            Literal value = newConstants.get(slot);
            for (Slot s : slots) {
                if (!addConstant(newConstants, s, value)) {
                    return Optional.empty();
                }
            }
        }

        return Optional.of(Pair.of(newEqualSet, newConstants));
    }

    // add a unique constant, if a slot have two different constants value, add fail.
    // for example: a = 10 and a = 20, when add 'a = 10', return true,
    // but later add 'a = 20' will meet a conflict and return false
    private boolean addConstant(Map<Slot, Literal> constants, Slot slot, Literal value) {
        Literal existValue = constants.get(slot);
        if (existValue == null) {
            constants.put(slot, value);
            return true;
        }
        // value equals existsValue, or compare them return 0
        return value.equals(existValue)
                || (value instanceof ComparableLiteral
                    && existValue instanceof ComparableLiteral
                    && ((ComparableLiteral) value).compareTo((ComparableLiteral) existValue) == 0);
    }

    private Optional<Pair<Slot, Expression>> findValidEqualItem(Expression expression) {
        if (!(expression instanceof EqualPredicate)) {
            return Optional.empty();
        }

        Expression left = expression.child(0);
        Expression right = expression.child(1);
        if (!PredicateInferUtils.isSlotOrNotNullLiteral(left) || !PredicateInferUtils.isSlotOrNotNullLiteral(right)) {
            return Optional.empty();
        }

        if (left instanceof Slot) {
            return Optional.of(Pair.of((Slot) left, right));
        } else if (right instanceof Slot) {
            return Optional.of(Pair.of((Slot) right, left));
        } else {
            return Optional.empty();
        }
    }

    private boolean isExprEqualIgnoreOrder(Expression oldExpr, Expression newExpr) {
        if (oldExpr instanceof And) {
            return Sets.newHashSet(ExpressionUtils.extractConjunction(oldExpr))
                    .equals(Sets.newHashSet(ExpressionUtils.extractConjunction(newExpr)));
        } else if (oldExpr instanceof Or) {
            return Sets.newHashSet(ExpressionUtils.extractDisjunction(oldExpr))
                    .equals(Sets.newHashSet(ExpressionUtils.extractDisjunction(newExpr)));
        } else {
            return oldExpr.equals(newExpr);
        }
    }
}
