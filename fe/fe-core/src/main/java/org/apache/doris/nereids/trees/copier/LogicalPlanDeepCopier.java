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

package org.apache.doris.nereids.trees.copier;

import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.hint.DistributeHint;
import org.apache.doris.nereids.properties.OrderKey;
import org.apache.doris.nereids.trees.expressions.ExprId;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.MarkJoinSlotReference;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.OrderExpression;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.StatementScopeIdGenerator;
import org.apache.doris.nereids.trees.expressions.functions.Function;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.logical.LogicalAggregate;
import org.apache.doris.nereids.trees.plans.logical.LogicalApply;
import org.apache.doris.nereids.trees.plans.logical.LogicalAssertNumRows;
import org.apache.doris.nereids.trees.plans.logical.LogicalCTEAnchor;
import org.apache.doris.nereids.trees.plans.logical.LogicalCTEConsumer;
import org.apache.doris.nereids.trees.plans.logical.LogicalCTEProducer;
import org.apache.doris.nereids.trees.plans.logical.LogicalCatalogRelation;
import org.apache.doris.nereids.trees.plans.logical.LogicalEmptyRelation;
import org.apache.doris.nereids.trees.plans.logical.LogicalExcept;
import org.apache.doris.nereids.trees.plans.logical.LogicalFileScan;
import org.apache.doris.nereids.trees.plans.logical.LogicalFilter;
import org.apache.doris.nereids.trees.plans.logical.LogicalGenerate;
import org.apache.doris.nereids.trees.plans.logical.LogicalHaving;
import org.apache.doris.nereids.trees.plans.logical.LogicalIntersect;
import org.apache.doris.nereids.trees.plans.logical.LogicalJoin;
import org.apache.doris.nereids.trees.plans.logical.LogicalLimit;
import org.apache.doris.nereids.trees.plans.logical.LogicalOlapScan;
import org.apache.doris.nereids.trees.plans.logical.LogicalOneRowRelation;
import org.apache.doris.nereids.trees.plans.logical.LogicalPartitionTopN;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.nereids.trees.plans.logical.LogicalProject;
import org.apache.doris.nereids.trees.plans.logical.LogicalRecursiveUnion;
import org.apache.doris.nereids.trees.plans.logical.LogicalRecursiveUnionAnchor;
import org.apache.doris.nereids.trees.plans.logical.LogicalRecursiveUnionProducer;
import org.apache.doris.nereids.trees.plans.logical.LogicalRelation;
import org.apache.doris.nereids.trees.plans.logical.LogicalRepeat;
import org.apache.doris.nereids.trees.plans.logical.LogicalSchemaScan;
import org.apache.doris.nereids.trees.plans.logical.LogicalSink;
import org.apache.doris.nereids.trees.plans.logical.LogicalSort;
import org.apache.doris.nereids.trees.plans.logical.LogicalTVFRelation;
import org.apache.doris.nereids.trees.plans.logical.LogicalTopN;
import org.apache.doris.nereids.trees.plans.logical.LogicalUnion;
import org.apache.doris.nereids.trees.plans.logical.LogicalWindow;
import org.apache.doris.nereids.trees.plans.visitor.DefaultPlanRewriter;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.LinkedHashMultimap;
import com.google.common.collect.Multimap;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * deep copy a plan
 */
public class LogicalPlanDeepCopier extends DefaultPlanRewriter<DeepCopierContext> {
    public static final Logger LOG = LogManager.getLogger(LogicalPlanDeepCopier.class);

    public static LogicalPlanDeepCopier INSTANCE = new LogicalPlanDeepCopier();

    public LogicalPlan deepCopy(LogicalPlan plan, DeepCopierContext context) {
        return (LogicalPlan) plan.accept(this, context);
    }

    @Override
    public Plan visitLogicalRelation(LogicalRelation logicalRelation, DeepCopierContext context) {
        if (context.getRelationReplaceMap().containsKey(logicalRelation.getRelationId())) {
            return context.getRelationReplaceMap().get(logicalRelation.getRelationId());
        }
        LogicalRelation newRelation =
                logicalRelation.withRelationId(StatementScopeIdGenerator.newRelationId());
        updateReplaceMapWithOutput(logicalRelation, newRelation, context.exprIdReplaceMap);
        context.putRelation(logicalRelation.getRelationId(), newRelation);
        return newRelation;
    }

    @Override
    public Plan visitLogicalTVFRelation(LogicalTVFRelation relation, DeepCopierContext context) {
        if (context.getRelationReplaceMap().containsKey(relation.getRelationId())) {
            return context.getRelationReplaceMap().get(relation.getRelationId());
        }
        List<Slot> output = relation.getOutput().stream()
                .map(slot -> (Slot) ExpressionDeepCopier.INSTANCE.deepCopy(slot, context))
                .collect(ImmutableList.toImmutableList());
        List<Slot> operative = relation.getOperativeSlots().stream()
                .map(slot -> (Slot) ExpressionDeepCopier.INSTANCE.deepCopy(slot, context))
                .collect(ImmutableList.toImmutableList());
        List<Expression> prefilter = relation.getSearchPrefilter().stream()
                .map(expression -> ExpressionDeepCopier.INSTANCE.deepCopy(expression, context))
                .collect(ImmutableList.toImmutableList());
        LogicalTVFRelation copied = new LogicalTVFRelation(StatementScopeIdGenerator.newRelationId(),
                relation.getFunction(), ImmutableList.copyOf(operative), Optional.of(output),
                Optional.empty(), Optional.empty(), prefilter);
        context.putRelation(relation.getRelationId(), copied);
        return copied;
    }

    @Override
    public Plan visitLogicalCatalogRelation(LogicalCatalogRelation catalogRelation, DeepCopierContext context) {
        if (context.getRelationReplaceMap().containsKey(catalogRelation.getRelationId())) {
            return context.getRelationReplaceMap().get(catalogRelation.getRelationId());
        }
        LogicalCatalogRelation newRelation =
                catalogRelation.withRelationId(StatementScopeIdGenerator.newRelationId());
        if (context.shouldInvalidatePartitionPruning() && newRelation instanceof LogicalOlapScan) {
            newRelation = ((LogicalOlapScan) newRelation).withPartitionPruned(false);
        } else if (context.shouldInvalidatePartitionPruning() && newRelation instanceof LogicalFileScan) {
            newRelation = ((LogicalFileScan) newRelation).withPartitionPruned(false);
        }
        updateReplaceMapWithOutput(catalogRelation, newRelation, context.exprIdReplaceMap);
        if (!catalogRelation.getVirtualColumns().isEmpty()) {
            // A virtual column can refer to the others, so each one gets its new id before any is copied.
            for (NamedExpression column : catalogRelation.getVirtualColumns()) {
                context.exprIdReplaceMap.put(column.getExprId(), StatementScopeIdGenerator.newExprId());
            }
            List<NamedExpression> virtualColumns = catalogRelation.getVirtualColumns().stream()
                    .map(column -> (NamedExpression) ExpressionDeepCopier.INSTANCE.deepCopy(column, context))
                    .collect(ImmutableList.toImmutableList());
            newRelation = newRelation.withVirtualColumns(virtualColumns);
            if (newRelation instanceof LogicalOlapScan) {
                // The score and ANN order keys sort by virtual columns.
                LogicalOlapScan olapScan = (LogicalOlapScan) newRelation;
                newRelation = olapScan.appendVirtualColumnsAndTopN(ImmutableList.of(),
                        copyOrderKeys(olapScan.getAnnOrderKeys(), context), olapScan.getAnnLimit(),
                        copyOrderKeys(olapScan.getScoreOrderKeys(), context), olapScan.getScoreLimit(),
                        olapScan.getScoreRangeInfo());
            }
        }
        if (catalogRelation instanceof LogicalSchemaScan
                && ((LogicalSchemaScan) catalogRelation).isFilterPushed()) {
            LogicalSchemaScan oldSchemaScan = (LogicalSchemaScan) catalogRelation;
            List<Expression> frontendConjuncts = oldSchemaScan.getFrontendConjuncts().stream()
                    .map(expression -> ExpressionDeepCopier.INSTANCE.deepCopy(expression, context))
                    .collect(ImmutableList.toImmutableList());
            newRelation = ((LogicalSchemaScan) newRelation).withFrontendConjuncts(
                    oldSchemaScan.getSchemaCatalog(), oldSchemaScan.getSchemaDatabase(), oldSchemaScan.getSchemaTable(),
                    frontendConjuncts);
        }
        context.putRelation(catalogRelation.getRelationId(), newRelation);
        return updateOperativeSlots(catalogRelation, newRelation);
    }

    @Override
    public Plan visitLogicalEmptyRelation(LogicalEmptyRelation emptyRelation, DeepCopierContext context) {
        if (context.getRelationReplaceMap().containsKey(emptyRelation.getRelationId())) {
            return context.getRelationReplaceMap().get(emptyRelation.getRelationId());
        }
        List<NamedExpression> newProjects = emptyRelation.getProjects().stream()
                .map(p -> (NamedExpression) ExpressionDeepCopier.INSTANCE.deepCopy(p, context))
                .collect(ImmutableList.toImmutableList());
        LogicalEmptyRelation newEmptyRelation =
                new LogicalEmptyRelation(StatementScopeIdGenerator.newRelationId(), newProjects);
        context.putRelation(emptyRelation.getRelationId(), newEmptyRelation);
        return newEmptyRelation;
    }

    @Override
    public Plan visitLogicalOneRowRelation(LogicalOneRowRelation oneRowRelation, DeepCopierContext context) {
        if (context.getRelationReplaceMap().containsKey(oneRowRelation.getRelationId())) {
            return context.getRelationReplaceMap().get(oneRowRelation.getRelationId());
        }
        List<NamedExpression> newProjects = oneRowRelation.getProjects().stream()
                .map(p -> (NamedExpression) ExpressionDeepCopier.INSTANCE.deepCopy(p, context))
                .collect(ImmutableList.toImmutableList());
        LogicalOneRowRelation newOneRowRelation =
                new LogicalOneRowRelation(StatementScopeIdGenerator.newRelationId(), newProjects);
        context.putRelation(oneRowRelation.getRelationId(), newOneRowRelation);
        return newOneRowRelation;
    }

    @Override
    public Plan visitLogicalApply(LogicalApply<? extends Plan, ? extends Plan> apply, DeepCopierContext context) {
        Plan left = apply.left().accept(this, context);
        Plan right = apply.right().accept(this, context);
        List<Slot> correlationSlot = apply.getCorrelationSlot().stream()
                .map(s -> (Slot) ExpressionDeepCopier.INSTANCE.deepCopy(s, context))
                .collect(ImmutableList.toImmutableList());
        Optional<Expression> compareExpr = apply.getCompareExpr()
                .map(f -> ExpressionDeepCopier.INSTANCE.deepCopy(f, context));
        Optional<Expression> typeCoercionExpr = apply.getTypeCoercionExpr()
                .map(f -> ExpressionDeepCopier.INSTANCE.deepCopy(f, context));
        Optional<Expression> correlationFilter = apply.getCorrelationFilter()
                .map(f -> ExpressionDeepCopier.INSTANCE.deepCopy(f, context));
        Optional<MarkJoinSlotReference> markJoinSlotReference = apply.getMarkJoinSlotReference()
                .map(m -> (MarkJoinSlotReference) ExpressionDeepCopier.INSTANCE.deepCopy(m, context));
        return new LogicalApply<>(correlationSlot, apply.getSubqueryType(), apply.isNot(),
                compareExpr, typeCoercionExpr, correlationFilter,
                markJoinSlotReference, apply.isNeedAddSubOutputToProjects(),
                apply.isMarkJoinSlotNotNull(), left, right);
    }

    @Override
    public Plan visitLogicalAggregate(LogicalAggregate<? extends Plan> aggregate, DeepCopierContext context) {
        Plan child = aggregate.child().accept(this, context);
        List<Expression> groupByExpressions = aggregate.getGroupByExpressions().stream()
                .map(k -> ExpressionDeepCopier.INSTANCE.deepCopy(k, context))
                .collect(ImmutableList.toImmutableList());
        List<NamedExpression> outputExpressions = aggregate.getOutputExpressions().stream()
                .map(o -> (NamedExpression) ExpressionDeepCopier.INSTANCE.deepCopy(o, context))
                .collect(ImmutableList.toImmutableList());
        LogicalAggregate<Plan> copiedAggregate = aggregate.withChildGroupByAndOutput(groupByExpressions,
                outputExpressions, child);
        Optional<LogicalRepeat<?>> childRepeat =
                copiedAggregate.collectFirst(LogicalRepeat.class::isInstance);
        List<Expression> partitionExpressions = ImmutableList.of();
        if (aggregate.getPartitionExpressions().isPresent()) {
            partitionExpressions = aggregate.getPartitionExpressions().get().stream()
                    .map(k -> ExpressionDeepCopier.INSTANCE.deepCopy(k, context))
                    .collect(ImmutableList.toImmutableList());
        }
        Optional<List<Expression>> optionalPartitionExpressions = partitionExpressions.isEmpty()
                ? Optional.empty() : Optional.of(partitionExpressions);
        return childRepeat.isPresent() ? aggregate.withChildGroupByAndOutputAndSourceRepeatAndPartitionExpr(
                groupByExpressions, outputExpressions, optionalPartitionExpressions, child, childRepeat)
                : aggregate.withChildGroupByAndOutputAndPartitionExpr(groupByExpressions, outputExpressions,
                        optionalPartitionExpressions, child);
    }

    @Override
    public Plan visitLogicalRepeat(LogicalRepeat<? extends Plan> repeat, DeepCopierContext context) {
        Plan child = repeat.child().accept(this, context);
        List<List<Expression>> groupingSets = repeat.getGroupingSets().stream()
                .map(l -> l.stream()
                        .map(e -> ExpressionDeepCopier.INSTANCE.deepCopy(e, context))
                        .collect(ImmutableList.toImmutableList()))
                .collect(ImmutableList.toImmutableList());
        List<NamedExpression> outputExpressions = repeat.getOutputExpressions().stream()
                .map(e -> (NamedExpression) ExpressionDeepCopier.INSTANCE.deepCopy(e, context))
                .collect(ImmutableList.toImmutableList());
        SlotReference groupingId = (SlotReference) ExpressionDeepCopier.INSTANCE
                .deepCopy(repeat.getGroupingId().get(), context);
        if (repeat.getGroupingIdValues().isPresent()) {
            return new LogicalRepeat<>(groupingSets, outputExpressions, groupingId,
                    repeat.getGroupingIdValues().get(), repeat.getRepeatType(), child);
        }
        return new LogicalRepeat<>(groupingSets, outputExpressions, groupingId, repeat.getRepeatType(), child);
    }

    @Override
    public Plan visitLogicalFilter(LogicalFilter<? extends Plan> filter, DeepCopierContext context) {
        Plan child = filter.child().accept(this, context);
        Set<Expression> conjuncts = filter.getConjuncts().stream()
                .map(p -> ExpressionDeepCopier.INSTANCE.deepCopy(p, context))
                .collect(ImmutableSet.toImmutableSet());
        return new LogicalFilter<>(conjuncts, child);
    }

    @Override
    public Plan visitLogicalProject(LogicalProject<? extends Plan> project, DeepCopierContext context) {
        Plan child = project.child().accept(this, context);
        List<NamedExpression> newProjects = project.getProjects().stream()
                .map(p -> (NamedExpression) ExpressionDeepCopier.INSTANCE.deepCopy(p, context))
                .collect(ImmutableList.toImmutableList());
        List<NamedExpression> newAsteriskOutputs = project.getAsteriskOutputs().stream()
                .map(p -> (NamedExpression) ExpressionDeepCopier.INSTANCE.deepCopy(p, context))
                .collect(ImmutableList.toImmutableList());
        return new LogicalProject<>(newProjects, project.isDistinct(), newAsteriskOutputs, child);
    }

    @Override
    public Plan visitLogicalSort(LogicalSort<? extends Plan> sort, DeepCopierContext context) {
        Plan child = sort.child().accept(this, context);
        List<OrderKey> orderKeys = sort.getOrderKeys().stream()
                .map(o -> new OrderKey(ExpressionDeepCopier.INSTANCE.deepCopy(o.getExpr(), context),
                        o.isAsc(), o.isNullFirst()))
                .collect(ImmutableList.toImmutableList());
        return new LogicalSort<>(orderKeys, child);
    }

    @Override
    public Plan visitLogicalTopN(LogicalTopN<? extends Plan> topN, DeepCopierContext context) {
        Plan child = topN.child().accept(this, context);
        List<OrderKey> orderKeys = copyOrderKeys(topN.getOrderKeys(), context);
        return new LogicalTopN<>(orderKeys, topN.getLimit(), topN.getOffset(), child);
    }

    private static List<OrderKey> copyOrderKeys(List<OrderKey> orderKeys, DeepCopierContext context) {
        return orderKeys.stream()
                .map(o -> new OrderKey(ExpressionDeepCopier.INSTANCE.deepCopy(o.getExpr(), context),
                        o.isAsc(), o.isNullFirst()))
                .collect(ImmutableList.toImmutableList());
    }

    @Override
    public Plan visitLogicalPartitionTopN(LogicalPartitionTopN<? extends Plan> partitionTopN,
            DeepCopierContext context) {
        Plan child = partitionTopN.child().accept(this, context);
        List<Expression> partitionKeys = partitionTopN.getPartitionKeys().stream()
                .map(p -> ExpressionDeepCopier.INSTANCE.deepCopy(p, context))
                .collect(ImmutableList.toImmutableList());
        List<OrderExpression> orderKeys = partitionTopN.getOrderKeys().stream()
                .map(o -> (OrderExpression) ExpressionDeepCopier.INSTANCE.deepCopy(o, context))
                .collect(ImmutableList.toImmutableList());
        return new LogicalPartitionTopN<>(partitionTopN.getFunction(), partitionKeys, orderKeys,
                partitionTopN.hasGlobalLimit(), partitionTopN.getPartitionLimit(), child);
    }

    @Override
    public Plan visitLogicalLimit(LogicalLimit<? extends Plan> limit, DeepCopierContext context) {
        Plan child = limit.child().accept(this, context);
        return new LogicalLimit<>(limit.getLimit(), limit.getOffset(), limit.getPhase(), child);
    }

    @Override
    public Plan visitLogicalJoin(LogicalJoin<? extends Plan, ? extends Plan> join, DeepCopierContext context) {
        List<Plan> children = join.children().stream()
                .map(c -> c.accept(this, context))
                .collect(ImmutableList.toImmutableList());
        List<Expression> otherJoinConjuncts = join.getOtherJoinConjuncts().stream()
                .map(c -> ExpressionDeepCopier.INSTANCE.deepCopy(c, context))
                .collect(ImmutableList.toImmutableList());
        List<Expression> hashJoinConjuncts = join.getHashJoinConjuncts().stream()
                .map(c -> ExpressionDeepCopier.INSTANCE.deepCopy(c, context))
                .collect(ImmutableList.toImmutableList());
        List<Expression> markJoinConjuncts = join.getMarkJoinConjuncts().stream()
                .map(c -> ExpressionDeepCopier.INSTANCE.deepCopy(c, context))
                .collect(ImmutableList.toImmutableList());
        Optional<MarkJoinSlotReference> markJoinSlotReference = Optional.empty();
        if (join.getMarkJoinSlotReference().isPresent()) {
            markJoinSlotReference = Optional.of((MarkJoinSlotReference) ExpressionDeepCopier.INSTANCE
                    .deepCopy(join.getMarkJoinSlotReference().get(), context));

        }
        // The copy needs a hint of its own: the skew expression of the copy reads the slots of the
        // copy, so writing it into the hint of the original join leaves that join with a skew
        // expression which its children do not output. SaltJoin then skips the branch of the
        // original join at the output-membership check of its skew expression, and the two branches
        // would record one status together. The copy reports the rewrites of its hint to the hint
        // which it was copied from, so that the hint of the query reports them as well (see
        // DistributeHint.reportTheRewritesToTheHintWhichWasCopied): the explain of the query prints
        // the hints which the query wrote.
        DistributeHint hint = join.getDistributeHint();
        if (hint.getSkewInfo() != null) {
            Expression skewExpr = ExpressionDeepCopier.INSTANCE.deepCopy(hint.getSkewExpr(), context);
            DistributeHint copiedHint = new DistributeHint(hint.distributeType,
                    hint.getSkewInfo().withSkewExpr(skewExpr));
            copiedHint.setSuccessInLeading(hint.isSuccessInLeading());
            copiedHint.setHintWhichWasCopied(hint);
            hint = copiedHint;
        }
        return new LogicalJoin<>(join.getJoinType(), hashJoinConjuncts, otherJoinConjuncts, markJoinConjuncts,
                hint, markJoinSlotReference, children, join.getJoinReorderContext());
    }

    @Override
    public Plan visitLogicalAssertNumRows(LogicalAssertNumRows<? extends Plan> assertNumRows,
            DeepCopierContext context) {
        Plan child = assertNumRows.child().accept(this, context);
        return new LogicalAssertNumRows<>(assertNumRows.getAssertNumRowsElement(), child);
    }

    @Override
    public Plan visitLogicalHaving(LogicalHaving<? extends Plan> having, DeepCopierContext context) {
        Plan child = having.child().accept(this, context);
        Set<Expression> conjuncts = having.getConjuncts().stream()
                .map(p -> ExpressionDeepCopier.INSTANCE.deepCopy(p, context))
                .collect(ImmutableSet.toImmutableSet());
        return new LogicalHaving<>(conjuncts, child);
    }

    @Override
    public Plan visitLogicalUnion(LogicalUnion union, DeepCopierContext context) {
        List<Plan> children = union.children().stream()
                .map(c -> c.accept(this, context))
                .collect(ImmutableList.toImmutableList());
        List<List<NamedExpression>> constantExprsList = union.getConstantExprsList().stream()
                .map(l -> l.stream()
                        .map(e -> (NamedExpression) ExpressionDeepCopier.INSTANCE.deepCopy(e, context))
                        .collect(ImmutableList.toImmutableList()))
                .collect(ImmutableList.toImmutableList());
        List<NamedExpression> outputs = union.getOutputs().stream()
                .map(o -> (NamedExpression) ExpressionDeepCopier.INSTANCE.deepCopy(o, context))
                .collect(ImmutableList.toImmutableList());
        List<List<SlotReference>> childrenOutputs = union.getRegularChildrenOutputs().stream()
                .map(childOutputs -> childOutputs.stream()
                        .map(o -> (SlotReference) ExpressionDeepCopier.INSTANCE.deepCopy(o, context))
                        .collect(ImmutableList.toImmutableList()))
                .collect(ImmutableList.toImmutableList());
        return new LogicalUnion(union.getQualifier(), outputs, childrenOutputs,
                constantExprsList, union.hasPushedFilter(), children);
    }

    @Override
    public Plan visitLogicalRecursiveUnion(LogicalRecursiveUnion<? extends Plan, ? extends Plan> recursiveCte,
            DeepCopierContext context) {
        List<Plan> children = recursiveCte.children().stream()
                .map(c -> c.accept(this, context))
                .collect(ImmutableList.toImmutableList());
        List<NamedExpression> outputs = recursiveCte.getOutputs().stream()
                .map(o -> (NamedExpression) ExpressionDeepCopier.INSTANCE.deepCopy(o, context))
                .collect(ImmutableList.toImmutableList());
        List<List<SlotReference>> childrenOutputs = recursiveCte.getRegularChildrenOutputs().stream()
                .map(childOutputs -> childOutputs.stream()
                        .map(o -> (SlotReference) ExpressionDeepCopier.INSTANCE.deepCopy(o, context))
                        .collect(ImmutableList.toImmutableList()))
                .collect(ImmutableList.toImmutableList());
        return new LogicalRecursiveUnion(recursiveCte.getCteName(), recursiveCte.getQualifier(), outputs,
                childrenOutputs, children);
    }

    @Override
    public Plan visitLogicalRecursiveUnionAnchor(LogicalRecursiveUnionAnchor<? extends Plan> recursiveAnchor,
            DeepCopierContext context) {
        Plan child = recursiveAnchor.child().accept(this, context);
        return new LogicalRecursiveUnionAnchor<>(recursiveAnchor.getCteId(), child);
    }

    @Override
    public Plan visitLogicalRecursiveUnionProducer(LogicalRecursiveUnionProducer<? extends Plan> recursiveProducer,
            DeepCopierContext context) {
        Plan child = recursiveProducer.child().accept(this, context);
        return new LogicalRecursiveUnionProducer<>(recursiveProducer.getCteName(), child);
    }

    @Override
    public Plan visitLogicalExcept(LogicalExcept except, DeepCopierContext context) {
        List<Plan> children = except.children().stream()
                .map(c -> c.accept(this, context))
                .collect(ImmutableList.toImmutableList());
        List<NamedExpression> outputs = except.getOutputs().stream()
                .map(o -> (NamedExpression) ExpressionDeepCopier.INSTANCE.deepCopy(o, context))
                .collect(ImmutableList.toImmutableList());
        List<List<SlotReference>> childrenOutputs = except.getRegularChildrenOutputs().stream()
                .map(childOutputs -> childOutputs.stream()
                        .map(o -> (SlotReference) ExpressionDeepCopier.INSTANCE.deepCopy(o, context))
                        .collect(ImmutableList.toImmutableList()))
                .collect(ImmutableList.toImmutableList());
        return new LogicalExcept(except.getQualifier(), outputs, childrenOutputs, children);
    }

    @Override
    public Plan visitLogicalIntersect(LogicalIntersect intersect, DeepCopierContext context) {
        List<Plan> children = intersect.children().stream()
                .map(c -> c.accept(this, context))
                .collect(ImmutableList.toImmutableList());
        List<NamedExpression> outputs = intersect.getOutputs().stream()
                .map(o -> (NamedExpression) ExpressionDeepCopier.INSTANCE.deepCopy(o, context))
                .collect(ImmutableList.toImmutableList());
        List<List<SlotReference>> childrenOutputs = intersect.getRegularChildrenOutputs().stream()
                .map(childOutputs -> childOutputs.stream()
                        .map(o -> (SlotReference) ExpressionDeepCopier.INSTANCE.deepCopy(o, context))
                        .collect(ImmutableList.toImmutableList()))
                .collect(ImmutableList.toImmutableList());
        return new LogicalIntersect(intersect.getQualifier(), outputs, childrenOutputs, children);
    }

    @Override
    public Plan visitLogicalGenerate(LogicalGenerate<? extends Plan> generate, DeepCopierContext context) {
        Plan child = generate.child().accept(this, context);
        List<Function> generators = generate.getGenerators().stream()
                .map(g -> (Function) ExpressionDeepCopier.INSTANCE.deepCopy(g, context))
                .collect(ImmutableList.toImmutableList());
        List<Slot> generatorOutput = generate.getGeneratorOutput().stream()
                .map(o -> (Slot) ExpressionDeepCopier.INSTANCE.deepCopy(o, context))
                .collect(ImmutableList.toImmutableList());
        List<Expression> conjuncts = generate.getConjuncts().stream()
                .map(p -> ExpressionDeepCopier.INSTANCE.deepCopy(p, context))
                .collect(ImmutableList.toImmutableList());
        return new LogicalGenerate<>(generators, generatorOutput, generate.getExpandColumnAlias(),
                conjuncts, child);
    }

    @Override
    public Plan visitLogicalWindow(LogicalWindow<? extends Plan> window, DeepCopierContext context) {
        Plan child = window.child().accept(this, context);
        List<NamedExpression> windowExpressions = window.getWindowExpressions().stream()
                .map(w -> (NamedExpression) ExpressionDeepCopier.INSTANCE.deepCopy(w, context))
                .collect(ImmutableList.toImmutableList());
        return new LogicalWindow<>(windowExpressions, window.isChecked(), child);
    }

    @Override
    public Plan visitLogicalSink(LogicalSink<? extends Plan> logicalSink, DeepCopierContext context) {
        Plan child = logicalSink.child().accept(this, context);
        return logicalSink.withChildren(child);
    }

    @Override
    public Plan visitLogicalCTEProducer(LogicalCTEProducer<? extends Plan> cteProducer, DeepCopierContext context) {
        throw new AnalysisException("plan deep copier could not copy CTEProducer.");
    }

    @Override
    public Plan visitLogicalCTEConsumer(LogicalCTEConsumer cteConsumer, DeepCopierContext context) {
        if (context.getRelationReplaceMap().containsKey(cteConsumer.getRelationId())) {
            return context.getRelationReplaceMap().get(cteConsumer.getRelationId());
        }
        Map<Slot, Slot> consumerToProducerOutputMap = new LinkedHashMap<>();
        Multimap<Slot, Slot> producerToConsumerOutputMap = LinkedHashMultimap.create();
        for (Slot consumerOutput : cteConsumer.getOutput()) {
            Slot newOutput = (Slot) ExpressionDeepCopier.INSTANCE.deepCopy(consumerOutput, context);
            consumerToProducerOutputMap.put(newOutput, cteConsumer.getProducerSlot(consumerOutput));
            producerToConsumerOutputMap.put(cteConsumer.getProducerSlot(consumerOutput), newOutput);
        }
        LogicalCTEConsumer newCTEConsumer = new LogicalCTEConsumer(
                StatementScopeIdGenerator.newRelationId(),
                cteConsumer.getCteId(), cteConsumer.getName(),
                consumerToProducerOutputMap, producerToConsumerOutputMap);
        context.putRelation(cteConsumer.getRelationId(), newCTEConsumer);
        return newCTEConsumer;
    }

    @Override
    public Plan visitLogicalCTEAnchor(LogicalCTEAnchor<? extends Plan, ? extends Plan> cteAnchor,
            DeepCopierContext context) {
        throw new AnalysisException("plan deep copier could not copy CTEAnchor.");
    }

    private void updateReplaceMapWithOutput(Plan oldPlan, Plan newPlan, Map<ExprId, ExprId> replaceMap) {
        List<Slot> oldOutput = oldPlan.getOutput();
        List<Slot> newOutput = newPlan.getOutput();
        for (int i = 0; i < newOutput.size(); i++) {
            replaceMap.put(oldOutput.get(i).getExprId(), newOutput.get(i).getExprId());
        }
    }

    private Plan updateOperativeSlots(LogicalCatalogRelation oldRelation, LogicalCatalogRelation newRelation) {
        List<Slot> oldOperativeSlots = oldRelation.getOperativeSlots();
        List<Slot> newOperativeSlots = new ArrayList<>(oldOperativeSlots.size());
        int outputSize = oldRelation.getOutput().size();
        for (Slot opSlot : oldOperativeSlots) {
            int idx;
            for (idx = 0; idx < outputSize; idx++) {
                if (opSlot.equals(oldRelation.getOutput().get(idx))) {
                    newOperativeSlots.add(newRelation.getOutput().get(idx));
                    break;
                }
            }
            if (idx == outputSize) {
                LOG.warn("deep copy failed, cannot find operative slot {} from {}",
                        opSlot, oldRelation.treeString());
            }
        }
        return (Plan) newRelation.withOperativeSlots(newOperativeSlots);
    }

}
