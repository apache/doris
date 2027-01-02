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

import org.apache.doris.nereids.jobs.JobContext;
import org.apache.doris.nereids.properties.OrderKey;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.ArrayItemReference;
import org.apache.doris.nereids.trees.expressions.CaseWhen;
import org.apache.doris.nereids.trees.expressions.Cast;
import org.apache.doris.nereids.trees.expressions.ComparisonPredicate;
import org.apache.doris.nereids.trees.expressions.ExprId;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.InPredicate;
import org.apache.doris.nereids.trees.expressions.MarkJoinSlotReference;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.OrderExpression;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.SubqueryExpr;
import org.apache.doris.nereids.trees.expressions.WhenClause;
import org.apache.doris.nereids.trees.expressions.functions.BoundFunction;
import org.apache.doris.nereids.trees.expressions.functions.Function;
import org.apache.doris.nereids.trees.expressions.functions.scalar.CreateNamedStruct;
import org.apache.doris.nereids.trees.expressions.functions.scalar.CreateStruct;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Lambda;
import org.apache.doris.nereids.trees.expressions.literal.Literal;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.logical.LogicalAggregate;
import org.apache.doris.nereids.trees.plans.logical.LogicalApply;
import org.apache.doris.nereids.trees.plans.logical.LogicalCTEConsumer;
import org.apache.doris.nereids.trees.plans.logical.LogicalCatalogRelation;
import org.apache.doris.nereids.trees.plans.logical.LogicalFilter;
import org.apache.doris.nereids.trees.plans.logical.LogicalGenerate;
import org.apache.doris.nereids.trees.plans.logical.LogicalJoin;
import org.apache.doris.nereids.trees.plans.logical.LogicalPartitionTopN;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.nereids.trees.plans.logical.LogicalProject;
import org.apache.doris.nereids.trees.plans.logical.LogicalRepeat;
import org.apache.doris.nereids.trees.plans.logical.LogicalSetOperation;
import org.apache.doris.nereids.trees.plans.logical.LogicalSink;
import org.apache.doris.nereids.trees.plans.logical.LogicalSort;
import org.apache.doris.nereids.trees.plans.logical.LogicalTopN;
import org.apache.doris.nereids.trees.plans.logical.LogicalUnion;
import org.apache.doris.nereids.trees.plans.logical.LogicalWindow;
import org.apache.doris.nereids.trees.plans.visitor.CustomRewriter;
import org.apache.doris.nereids.trees.plans.visitor.DefaultPlanRewriter;
import org.apache.doris.nereids.types.ArrayType;
import org.apache.doris.nereids.types.DataType;
import org.apache.doris.nereids.types.MapType;
import org.apache.doris.nereids.types.StructField;
import org.apache.doris.nereids.types.StructType;
import org.apache.doris.nereids.util.ExpressionUtils;
import org.apache.doris.nereids.util.MoreFieldsThread;
import org.apache.doris.nereids.util.TypeCoercionUtils;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.SessionVariable;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.LinkedHashMultimap;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Multimap;
import com.google.common.collect.Sets;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * because some rule could change output's nullable.
 * So, we need add a rule to adjust all expression's nullable attribute after rewrite.
 */
public class AdjustNullable extends DefaultPlanRewriter<Map<ExprId, Slot>> implements CustomRewriter {
    private final boolean isAnalyzedPhase;

    public AdjustNullable(boolean isAnalyzedPhase) {
        this.isAnalyzedPhase = isAnalyzedPhase;
    }

    @Override
    public Plan rewriteRoot(Plan plan, JobContext jobContext) {
        return plan.accept(this, Maps.newHashMap());
    }

    @Override
    public Plan visit(Plan plan, Map<ExprId, Slot> replaceMap) {
        LogicalPlan logicalPlan = (LogicalPlan) super.visit(plan, replaceMap);
        logicalPlan = logicalPlan.recomputeLogicalProperties();
        for (Slot slot : logicalPlan.getOutput()) {
            replaceMap.put(slot.getExprId(), slot);
        }
        return logicalPlan;
    }

    @Override
    public Plan visitLogicalCatalogRelation(LogicalCatalogRelation relation, Map<ExprId, Slot> replaceMap) {
        relation = (LogicalCatalogRelation) super.visit(relation, replaceMap);
        relation = (LogicalCatalogRelation) relation.recomputeLogicalProperties();
        for (Slot slot : relation.getOutput()) {
            replaceMap.put(slot.getExprId(), slot);
        }
        Optional<List<NamedExpression>> newVirtualColumns
                = updateExpressions(relation.getVirtualColumns(), replaceMap, true);
        if (!newVirtualColumns.isPresent()) {
            return relation;
        }
        for (NamedExpression newVirtualColumn : newVirtualColumns.get()) {
            replaceMap.put(newVirtualColumn.getExprId(), newVirtualColumn.toSlot());
        }
        return relation.withVirtualColumns(newVirtualColumns.get())
                .recomputeLogicalProperties();
    }

    @Override
    public Plan visitLogicalSink(LogicalSink<? extends Plan> logicalSink, Map<ExprId, Slot> replaceMap) {
        logicalSink = (LogicalSink<? extends Plan>) super.visit(logicalSink, replaceMap);
        Optional<List<NamedExpression>> newOutputExprs
                = updateExpressions(logicalSink.getOutputExprs(), replaceMap, true);
        if (!newOutputExprs.isPresent()) {
            return logicalSink;
        } else {
            return logicalSink.withOutputExprs(newOutputExprs.get());
        }
    }

    @Override
    public Plan visitLogicalAggregate(LogicalAggregate<? extends Plan> aggregate, Map<ExprId, Slot> replaceMap) {
        aggregate = (LogicalAggregate<? extends Plan>) super.visit(aggregate, replaceMap);
        Optional<List<NamedExpression>> newOutputs
                = updateExpressions(aggregate.getOutputExpressions(), replaceMap, true);
        Optional<List<Expression>> newGroupBy = updateExpressions(aggregate.getGroupByExpressions(), replaceMap, true);
        for (NamedExpression newOutput : newOutputs.orElse(aggregate.getOutputExpressions())) {
            replaceMap.put(newOutput.getExprId(), newOutput.toSlot());
        }
        if (!newOutputs.isPresent() && !newGroupBy.isPresent()) {
            return aggregate;
        }
        return aggregate.withGroupByAndOutput(
                newGroupBy.orElse(newGroupBy.orElse(aggregate.getGroupByExpressions())),
                newOutputs.orElse(newOutputs.orElse(aggregate.getOutputs()))
        );
    }

    @Override
    public Plan visitLogicalFilter(LogicalFilter<? extends Plan> filter, Map<ExprId, Slot> replaceMap) {
        filter = (LogicalFilter<? extends Plan>) super.visit(filter, replaceMap);
        Optional<Set<Expression>> conjuncts = updateExpressions(filter.getConjuncts(), replaceMap, true);
        if (!conjuncts.isPresent()) {
            return filter;
        }
        return filter.withConjunctsAndChild(conjuncts.get(), filter.child());
    }

    @Override
    public Plan visitLogicalGenerate(LogicalGenerate<? extends Plan> generate, Map<ExprId, Slot> replaceMap) {
        generate = (LogicalGenerate<? extends Plan>) super.visit(generate, replaceMap);
        Optional<List<Function>> newGenerators = updateExpressions(generate.getGenerators(), replaceMap, true);
        Plan newGenerate = generate;
        if (newGenerators.isPresent()) {
            newGenerate = generate.withGenerators(newGenerators.get()).recomputeLogicalProperties();
        }
        for (Slot slot : newGenerate.getOutput()) {
            replaceMap.put(slot.getExprId(), slot);
        }
        return newGenerate;
    }

    @Override
    public Plan visitLogicalJoin(LogicalJoin<? extends Plan, ? extends Plan> join, Map<ExprId, Slot> replaceMap) {
        join = (LogicalJoin<? extends Plan, ? extends Plan>) super.visit(join, replaceMap);
        return doVisitLogicalJoin(join, replaceMap, isAnalyzedPhase, !isAnalyzedPhase);
    }

    /**
     * Adjust join nullable attribute of slot reference in expression.
     */
    public static LogicalJoin<? extends Plan, ? extends Plan> doVisitLogicalJoin(
            LogicalJoin<? extends Plan, ? extends Plan> join,
            Map<ExprId, Slot> replaceMap, boolean isAnalyzedPhase, boolean check) {
        Optional<List<Expression>> hashConjuncts = doUpdateExpressions(join.getHashJoinConjuncts(), replaceMap, check);
        Optional<List<Expression>> markConjuncts = Optional.empty();
        boolean hadUpdatedMarkConjuncts = false;
        if (isAnalyzedPhase || join.getHashJoinConjuncts().isEmpty()) {
            // if hashConjuncts is empty, mark join conjuncts may use to build hash table
            // so need call updateExpressions for mark join conjuncts before adjust nullable by output slot
            markConjuncts = doUpdateExpressions(join.getMarkJoinConjuncts(), replaceMap, check);
            hadUpdatedMarkConjuncts = true;
        }
        // in fact, otherConjuncts shouldn't use join output nullable attribute,
        // it should use left and right tables' origin nullable attribute.
        // but for history reason, BE use join output nullable attribute for evaluating the other conditions.
        // so here, we make a difference:
        // 1) when at analyzed phase, still update other conjuncts without using join output nullables.
        //    then later at rewrite phase, the join conditions may push down, and the push down condition with proper
        //    nullable attribute.
        // 2) when at the end of rewrite phase, update other conjuncts with join output nullables.
        //    Just change it to be consistent with BE. ASOF match conditions are evaluated on child input blocks before
        //    outer-join null padding, so they keep the child nullable attributes in both phases.
        Optional<List<Expression>> otherConjuncts = Optional.empty();
        boolean useJoinOutputNullableForOtherConjuncts = !isAnalyzedPhase && !join.getJoinType().isAsofJoin();
        if (!useJoinOutputNullableForOtherConjuncts) {
            otherConjuncts = doUpdateExpressions(join.getOtherJoinConjuncts(), replaceMap, false);
        }
        for (Slot slot : join.getOutput()) {
            replaceMap.put(slot.getExprId(), slot);
        }
        if (!hadUpdatedMarkConjuncts) {
            markConjuncts = doUpdateExpressions(join.getMarkJoinConjuncts(), replaceMap, false);
        }
        if (useJoinOutputNullableForOtherConjuncts) {
            otherConjuncts = doUpdateExpressions(join.getOtherJoinConjuncts(), replaceMap, false);
        }
        if (!hashConjuncts.isPresent() && !markConjuncts.isPresent() && !otherConjuncts.isPresent()) {
            return join;
        }
        return (LogicalJoin<? extends Plan, ? extends Plan>) join.withJoinConjuncts(
                hashConjuncts.orElse(join.getHashJoinConjuncts()),
                otherConjuncts.orElse(join.getOtherJoinConjuncts()),
                markConjuncts.orElse(join.getMarkJoinConjuncts()),
                join.getJoinReorderContext()
        ).recomputeLogicalProperties();
    }

    @Override
    public Plan visitLogicalProject(LogicalProject<? extends Plan> project, Map<ExprId, Slot> replaceMap) {
        project = (LogicalProject<? extends Plan>) super.visit(project, replaceMap);
        Optional<List<NamedExpression>> newProjects = updateExpressions(project.getProjects(), replaceMap, true);
        for (NamedExpression newProject : newProjects.orElse(project.getProjects())) {
            replaceMap.put(newProject.getExprId(), newProject.toSlot());
        }
        if (!newProjects.isPresent()) {
            return project;
        }
        return project.withProjects(newProjects.get());
    }

    @Override
    public Plan visitLogicalApply(LogicalApply<? extends Plan, ? extends Plan> apply, Map<ExprId, Slot> replaceMap) {
        apply = (LogicalApply<? extends Plan, ? extends Plan>) super.visit(apply, replaceMap);
        Optional<Expression> newCompareExpr = updateExpression(apply.getCompareExpr(), replaceMap, true);
        Optional<Expression> newTypeCoercionExpr = updateExpression(apply.getTypeCoercionExpr(), replaceMap, true);
        Optional<List<Slot>> newCorrelationSlot = updateExpressions(apply.getCorrelationSlot(), replaceMap, true);
        Optional<Expression> newCorrelationFilter = updateExpression(apply.getCorrelationFilter(), replaceMap, true);
        Optional<MarkJoinSlotReference> newMarkJoinSlotReference =
                updateExpression(apply.getMarkJoinSlotReference(), replaceMap, true);

        for (Slot slot : apply.getOutput()) {
            replaceMap.put(slot.getExprId(), slot);
        }
        if (!newCompareExpr.isPresent() && !newTypeCoercionExpr.isPresent() && !newCorrelationSlot.isPresent()
                && !newCorrelationFilter.isPresent() && !newMarkJoinSlotReference.isPresent()) {
            return apply;
        }

        return new LogicalApply<>(
                newCorrelationSlot.orElse(apply.getCorrelationSlot()),
                apply.getSubqueryType(),
                apply.isNot(),
                newCompareExpr.isPresent() ? newCompareExpr : apply.getCompareExpr(),
                newTypeCoercionExpr.isPresent() ? newTypeCoercionExpr : apply.getTypeCoercionExpr(),
                newCorrelationFilter.isPresent() ? newCorrelationFilter : apply.getCorrelationFilter(),
                newMarkJoinSlotReference.isPresent() ? newMarkJoinSlotReference : apply.getMarkJoinSlotReference(),
                apply.isNeedAddSubOutputToProjects(),
                apply.isMarkJoinSlotNotNull(),
                apply.left(),
                apply.right());
    }

    @Override
    public Plan visitLogicalRepeat(LogicalRepeat<? extends Plan> repeat, Map<ExprId, Slot> replaceMap) {
        repeat = (LogicalRepeat<? extends Plan>) super.visit(repeat, replaceMap);
        Set<Expression> flattenGroupingSetExpr = ImmutableSet.copyOf(
                ExpressionUtils.flatExpressions(repeat.getGroupingSets()));
        List<List<Expression>> newGroupingSets = Lists.newArrayListWithCapacity(repeat.getGroupingSets().size());
        for (List<Expression> groupingSet : repeat.getGroupingSets()) {
            List<Expression> newGroupingSet = Lists.newArrayListWithCapacity(groupingSet.size());
            for (Expression expr : groupingSet) {
                newGroupingSet.add(updateCompositeTypePreservingNullable(expr, replaceMap));
            }
            newGroupingSets.add(newGroupingSet);
        }
        List<NamedExpression> newOutputs = Lists.newArrayList();
        for (NamedExpression output : repeat.getOutputExpressions()) {
            NamedExpression newOutput;
            if (flattenGroupingSetExpr.contains(output)) {
                newOutput = (NamedExpression) updateCompositeTypePreservingNullable(output, replaceMap);
            } else {
                newOutput = updateExpression(output, replaceMap, true).orElse(output);
            }
            newOutputs.add(newOutput);
            replaceMap.put(newOutput.getExprId(), newOutput.toSlot());
        }
        return repeat.withGroupSetsAndOutput(newGroupingSets, newOutputs).recomputeLogicalProperties();
    }

    @Override
    public Plan visitLogicalSetOperation(LogicalSetOperation setOperation, Map<ExprId, Slot> replaceMap) {
        setOperation = (LogicalSetOperation) super.visit(setOperation, replaceMap);
        List<Plan> newChildren = Lists.newArrayList(setOperation.children());
        List<List<SlotReference>> rawChildrenOutputs = Lists.newArrayListWithCapacity(setOperation.arity());
        List<Boolean> inputNullable = null;
        List<DataType> mergedTypes = null;
        boolean[] typeCompatible = null;
        if (!setOperation.children().isEmpty()) {
            int outputSize = setOperation.getOutputs().size();
            inputNullable = Lists.newArrayListWithCapacity(outputSize);
            mergedTypes = Lists.newArrayListWithCapacity(outputSize);
            typeCompatible = new boolean[outputSize];
            for (int i = 0; i < outputSize; i++) {
                inputNullable.add(false);
                mergedTypes.add(null);
                typeCompatible[i] = true;
            }
            for (int i = 0; i < setOperation.arity(); i++) {
                List<Slot> childOutput = setOperation.child(i).getOutput();
                List<SlotReference> setChildOutput = setOperation.getRegularChildOutput(i);
                List<SlotReference> newChildOutputs = Lists.newArrayListWithCapacity(setChildOutput.size());
                for (int j = 0; j < setChildOutput.size(); j++) {
                    for (Slot slot : childOutput) {
                        if (slot.getExprId().equals(setChildOutput.get(j).getExprId())) {
                            inputNullable.set(j, slot.nullable() || inputNullable.get(j));
                            if (typeCompatible[j]) {
                                DataType merged = mergeCompositeNullability(mergedTypes.get(j), slot.getDataType());
                                if (merged == null) {
                                    typeCompatible[j] = false;
                                    mergedTypes.set(j, null);
                                } else {
                                    mergedTypes.set(j, merged);
                                }
                            }
                            newChildOutputs.add((SlotReference) slot);
                            break;
                        }
                    }
                }
                rawChildrenOutputs.add(newChildOutputs);
            }
        }
        if (setOperation instanceof LogicalUnion) {
            LogicalUnion logicalUnion = (LogicalUnion) setOperation;
            if (!logicalUnion.getConstantExprsList().isEmpty() && setOperation.children().isEmpty()) {
                int outputSize = logicalUnion.getConstantExprsList().get(0).size();
                // create the inputNullable list and fill it with all FALSE values
                inputNullable = Lists.newArrayListWithCapacity(outputSize);
                mergedTypes = Lists.newArrayListWithCapacity(outputSize);
                typeCompatible = new boolean[outputSize];
                for (int i = 0; i < outputSize; i++) {
                    inputNullable.add(false);
                    mergedTypes.add(null);
                    typeCompatible[i] = true;
                }
            }
            for (List<NamedExpression> constantExprs : logicalUnion.getConstantExprsList()) {
                for (int j = 0; j < constantExprs.size(); j++) {
                    inputNullable.set(j, inputNullable.get(j) || constantExprs.get(j).nullable());
                    if (typeCompatible[j]) {
                        NamedExpression constExpr = constantExprs.get(j);
                        DataType merged = exprInvolvesStruct(constExpr, replaceMap)
                                ? mergeCompositeNullability(mergedTypes.get(j), constExpr.getDataType())
                                : null;
                        if (merged == null) {
                            typeCompatible[j] = false;
                            mergedTypes.set(j, null);
                        } else {
                            mergedTypes.set(j, merged);
                        }
                    }
                }
            }
        }
        if (inputNullable == null) {
            // this is a fail-safe
            // means there is no children and having no getConstantExprsList
            // no way to update the nullable flag, so just do nothing
            return setOperation;
        }
        // Align any child branch whose composite StructField nullability is narrower than the merged output.
        ImmutableList.Builder<List<SlotReference>> newChildrenOutputs = ImmutableList.builder();
        for (int i = 0; i < rawChildrenOutputs.size(); i++) {
            List<SlotReference> childSlots = rawChildrenOutputs.get(i);
            boolean needCast = false;
            for (int j = 0; j < childSlots.size(); j++) {
                DataType mergedType = mergedTypes.get(j);
                if (mergedType != null
                        && differsOnlyInCompositeNullability(childSlots.get(j).getDataType(), mergedType)) {
                    needCast = true;
                    break;
                }
            }
            if (!needCast) {
                newChildrenOutputs.add(ImmutableList.copyOf(childSlots));
                continue;
            }
            ImmutableList.Builder<NamedExpression> projects = ImmutableList.builderWithExpectedSize(childSlots.size());
            ImmutableList.Builder<SlotReference> alignedSlots =
                    ImmutableList.builderWithExpectedSize(childSlots.size());
            Set<ExprId> addedPassThrough = Sets.newHashSet();
            for (int j = 0; j < childSlots.size(); j++) {
                SlotReference childSlot = childSlots.get(j);
                DataType mergedType = mergedTypes.get(j);
                if (mergedType != null && differsOnlyInCompositeNullability(childSlot.getDataType(), mergedType)) {
                    Alias casted = new Alias(new Cast(childSlot, mergedType), childSlot.getName());
                    projects.add(casted);
                    alignedSlots.add((SlotReference) casted.toSlot());
                } else {
                    if (addedPassThrough.add(childSlot.getExprId())) {
                        projects.add(childSlot);
                    }
                    alignedSlots.add(childSlot);
                }
            }
            newChildren.set(i, new LogicalProject<>(projects.build(), newChildren.get(i)));
            newChildrenOutputs.add(alignedSlots.build());
        }
        List<NamedExpression> outputs = setOperation.getOutputs();
        List<NamedExpression> newOutputs = Lists.newArrayListWithCapacity(outputs.size());
        for (int i = 0; i < inputNullable.size(); i++) {
            NamedExpression ne = outputs.get(i);
            Slot slot = ne instanceof Alias ? (Slot) ((Alias) ne).child() : (Slot) ne;
            DataType mergedType = mergedTypes.get(i);
            if (mergedType != null && differsOnlyInCompositeNullability(slot.getDataType(), mergedType)) {
                slot = slot.withNullableAndDataType(inputNullable.get(i), mergedType);
            } else {
                slot = slot.withNullable(inputNullable.get(i));
            }
            NamedExpression newOutput = ne instanceof Alias ? (NamedExpression) ne.withChildren(slot) : slot;
            newOutputs.add(newOutput);
            replaceMap.put(newOutput.getExprId(), newOutput.toSlot());
        }
        if (setOperation instanceof LogicalUnion && !((LogicalUnion) setOperation).getConstantExprsList().isEmpty()) {
            LogicalUnion logicalUnion = (LogicalUnion) setOperation;
            boolean constChanged = false;
            ImmutableList.Builder<List<NamedExpression>> newConstantExprsList = ImmutableList.builder();
            for (List<NamedExpression> constantExprs : logicalUnion.getConstantExprsList()) {
                ImmutableList.Builder<NamedExpression> alignedConsts =
                        ImmutableList.builderWithExpectedSize(constantExprs.size());
                for (int j = 0; j < constantExprs.size(); j++) {
                    NamedExpression constExpr = constantExprs.get(j);
                    DataType mergedType = mergedTypes.get(j);
                    if (mergedType != null
                            && differsOnlyInCompositeNullability(constExpr.getDataType(), mergedType)) {
                        constChanged = true;
                        if (constExpr instanceof Alias) {
                            alignedConsts.add(new Alias(constExpr.getExprId(),
                                    new Cast(((Alias) constExpr).child(), mergedType), constExpr.getName()));
                        } else {
                            alignedConsts.add(new Alias(constExpr.getExprId(),
                                    new Cast(constExpr, mergedType), constExpr.getName()));
                        }
                    } else {
                        alignedConsts.add(constExpr);
                    }
                }
                newConstantExprsList.add(alignedConsts.build());
            }
            if (constChanged) {
                return logicalUnion.withNewOutputsChildrenAndConstExprsList(
                        newOutputs, newChildren, newChildrenOutputs.build(), newConstantExprsList.build())
                        .recomputeLogicalProperties();
            }
        }
        return setOperation.withNewOutputs(newOutputs)
                .withChildrenAndTheirOutputs(newChildren, newChildrenOutputs.build())
                .recomputeLogicalProperties();
    }

    @Override
    public Plan visitLogicalSort(LogicalSort<? extends Plan> sort, Map<ExprId, Slot> replaceMap) {
        sort = (LogicalSort<? extends Plan>) super.visit(sort, replaceMap);

        boolean changed = false;
        ImmutableList.Builder<OrderKey> newOrderKeys = ImmutableList.builder();
        for (OrderKey orderKey : sort.getOrderKeys()) {
            Optional<Expression> newOrderKey = updateExpression(orderKey.getExpr(), replaceMap, true);
            if (!newOrderKey.isPresent()) {
                newOrderKeys.add(orderKey);
            } else {
                changed = true;
                newOrderKeys.add(orderKey.withExpression(newOrderKey.get()));
            }
        }
        if (!changed) {
            return sort;
        }
        return sort.withOrderKeysAndChild(newOrderKeys.build(), sort.child());
    }

    @Override
    public Plan visitLogicalTopN(LogicalTopN<? extends Plan> topN, Map<ExprId, Slot> replaceMap) {
        topN = (LogicalTopN<? extends Plan>) super.visit(topN, replaceMap);

        boolean changed = false;
        ImmutableList.Builder<OrderKey> newOrderKeys = ImmutableList.builder();
        for (OrderKey orderKey : topN.getOrderKeys()) {
            Optional<Expression> newOrderKey = updateExpression(orderKey.getExpr(), replaceMap, true);
            if (!newOrderKey.isPresent()) {
                newOrderKeys.add(orderKey);
            } else {
                changed = true;
                newOrderKeys.add(orderKey.withExpression(newOrderKey.get()));
            }
        }
        if (!changed) {
            return topN;
        }
        return topN.withOrderKeys(newOrderKeys.build()).recomputeLogicalProperties();
    }

    @Override
    public Plan visitLogicalWindow(LogicalWindow<? extends Plan> window, Map<ExprId, Slot> replaceMap) {
        window = (LogicalWindow<? extends Plan>) super.visit(window, replaceMap);
        Optional<List<NamedExpression>> windowExpressions =
                updateExpressions(window.getWindowExpressions(), replaceMap, true);
        for (NamedExpression w : windowExpressions.orElse(window.getWindowExpressions())) {
            replaceMap.put(w.getExprId(), w.toSlot());
        }
        if (!windowExpressions.isPresent()) {
            return window;
        }
        return window.withExpressionsAndChild(windowExpressions.get(), window.child());
    }

    @Override
    public Plan visitLogicalPartitionTopN(LogicalPartitionTopN<? extends Plan> partitionTopN,
            Map<ExprId, Slot> replaceMap) {
        partitionTopN = (LogicalPartitionTopN<? extends Plan>) super.visit(partitionTopN, replaceMap);
        Optional<List<Expression>> partitionKeys
                = updateExpressions(partitionTopN.getPartitionKeys(), replaceMap, true);
        Optional<List<OrderExpression>> orderKeys = updateExpressions(partitionTopN.getOrderKeys(), replaceMap, true);
        if (!partitionKeys.isPresent() && !orderKeys.isPresent()) {
            return partitionTopN;
        }
        return partitionTopN.withPartitionKeysAndOrderKeys(
                partitionKeys.orElse(partitionTopN.getPartitionKeys()), orderKeys.orElse(partitionTopN.getOrderKeys())
        );
    }

    @Override
    public Plan visitLogicalCTEConsumer(LogicalCTEConsumer cteConsumer, Map<ExprId, Slot> replaceMap) {
        Map<Slot, Slot> consumerToProducerOutputMap = new LinkedHashMap<>();
        Multimap<Slot, Slot> producerToConsumerOutputMap = LinkedHashMultimap.create();
        for (Map.Entry<Slot, Slot> entry : cteConsumer.getConsumerToProducerOutputMap().entrySet()) {
            Slot producerOutputSlot = entry.getValue();
            Slot slot = updateExpression(producerOutputSlot, replaceMap, true).orElse(producerOutputSlot);
            Slot consumerKey = entry.getKey();
            Slot newConsumerOutputSlot = differsOnlyInCompositeNullability(
                    consumerKey.getDataType(), slot.getDataType())
                    ? consumerKey.withNullableAndDataType(slot.nullable(), slot.getDataType())
                    : consumerKey.withNullable(slot.nullable());
            producerToConsumerOutputMap.put(slot, newConsumerOutputSlot);
            consumerToProducerOutputMap.put(newConsumerOutputSlot, slot);
            replaceMap.put(newConsumerOutputSlot.getExprId(), newConsumerOutputSlot);
        }
        return cteConsumer.withTwoMaps(consumerToProducerOutputMap, producerToConsumerOutputMap);
    }

    private <T extends Expression> Optional<T> updateExpression(Optional<T> input,
            Map<ExprId, Slot> replaceMap, boolean debugCheck) {
        return input.isPresent() ? updateExpression(input.get(), replaceMap, debugCheck) : Optional.empty();
    }

    private <T extends Expression> Optional<T> updateExpression(T input,
            Map<ExprId, Slot> replaceMap, boolean debugCheck) {
        AtomicBoolean changed = new AtomicBoolean(false);
        boolean check = !isAnalyzedPhase && debugCheck;
        Expression replaced = exprInvolvesStruct(input, replaceMap)
                ? doUpdateExpression(changed, input, replaceMap, check)
                : input.rewriteDownShortCircuit(e -> e instanceof SlotReference
                        ? updateSlotReference(changed, (SlotReference) e, replaceMap, check) : e);
        return changed.get() ? Optional.of((T) replaced) : Optional.empty();
    }

    /**
     * Checks whether {@code expr} can produce or reference any {@link StructType} without calling
     * {@link Expression#getDataType()} on arbitrary expressions (which can fail on unbound or
     * test-constructed nodes, or prematurely cache lazy function signatures).
     */
    private static boolean exprInvolvesStruct(Expression expr, Map<ExprId, Slot> replaceMap) {
        if (expr instanceof SlotReference) {
            SlotReference slot = (SlotReference) expr;
            if (containsStructType(slot.getDataType())) {
                return true;
            }
            Slot replaced = replaceMap.get(slot.getExprId());
            return replaced != null && containsStructType(replaced.getDataType());
        }
        if (expr instanceof Literal) {
            return containsStructType(expr.getDataType());
        }
        if (expr instanceof Cast) {
            return containsStructType(expr.getDataType()) || exprInvolvesStruct(expr.child(0), replaceMap);
        }
        if (expr instanceof CreateNamedStruct || expr instanceof CreateStruct) {
            return true;
        }
        if (expr instanceof ArrayItemReference) {
            return containsStructType(expr.getDataType())
                    || exprInvolvesStruct(((ArrayItemReference) expr).getArrayExpression(), replaceMap);
        }
        for (Expression child : expr.children()) {
            if (exprInvolvesStruct(child, replaceMap)) {
                return true;
            }
        }
        return false;
    }

    private static boolean anyExprInvolvesStruct(List<Expression> exprs, Map<ExprId, Slot> replaceMap) {
        for (Expression expr : exprs) {
            if (exprInvolvesStruct(expr, replaceMap)) {
                return true;
            }
        }
        return false;
    }

    // !isAnalyzedPhase && debugCheck
    private static Expression doUpdateExpression(AtomicBoolean changed, Expression input,
            Map<ExprId, Slot> replaceMap, boolean check) {
        if (input instanceof SlotReference) {
            return updateSlotReference(changed, (SlotReference) input, replaceMap, check);
        }
        if (input instanceof Lambda) {
            return updateLambda(changed, (Lambda) input, replaceMap, check);
        }
        if (input.arity() == 0) {
            return input;
        }
        ImmutableList.Builder<Expression> newChildrenBuilder = ImmutableList.builderWithExpectedSize(input.arity());
        boolean childrenChanged = false;
        for (Expression child : input.children()) {
            Expression newChild = doUpdateExpression(changed, child, replaceMap, check);
            if (newChild != child) {
                childrenChanged = true;
            }
            newChildrenBuilder.add(newChild);
        }
        List<Expression> newChildren = childrenChanged ? newChildrenBuilder.build() : input.children();
        if (input instanceof Cast) {
            Cast cast = (Cast) input;
            Expression newChild = newChildren.get(0);
            if (!containsStructType(cast.getDataType())) {
                return childrenChanged ? cast.withChildren(ImmutableList.of(newChild)) : input;
            }
            DataType relaxedTarget = relaxCompositeNullability(newChild.getDataType(), cast.getDataType());
            if (!childrenChanged && relaxedTarget.equals(cast.getDataType())) {
                return input;
            }
            changed.set(true);
            Cast rebuiltCast = childrenChanged ? cast.withChildren(ImmutableList.of(newChild)) : cast;
            return rebuiltCast.withTargetType(relaxedTarget);
        }
        if (input instanceof CaseWhen) {
            CaseWhen rebuilt = childrenChanged ? (CaseWhen) input.withChildren(newChildren) : (CaseWhen) input;
            CaseWhen aligned = alignCaseWhenComposite(rebuilt, replaceMap);
            if (aligned != rebuilt) {
                changed.set(true);
            }
            return aligned;
        }
        if (input instanceof ComparisonPredicate || input instanceof InPredicate) {
            Expression rebuilt = childrenChanged ? input.withChildren(newChildren) : input;
            if (!anyExprInvolvesStruct(newChildren, replaceMap)) {
                return rebuilt;
            }
            Expression aligned = alignCompositeChildren(rebuilt);
            if (aligned != rebuilt) {
                changed.set(true);
            }
            return aligned;
        }
        if (input instanceof BoundFunction) {
            BoundFunction fn = (BoundFunction) input;
            boolean hasStruct = fn instanceof CreateNamedStruct || fn instanceof CreateStruct
                    || anyExprInvolvesStruct(newChildren, replaceMap);
            if (!hasStruct) {
                return childrenChanged ? fn.withChildren(newChildren) : fn;
            }
            BoundFunction candidate = MoreFieldsThread.keepFunctionSignature(
                    false, () -> (BoundFunction) fn.withChildren(newChildren));
            BoundFunction rebuilt;
            if (childrenChanged || differsOnlyInCompositeNullability(fn.getDataType(), candidate.getDataType())) {
                changed.set(true);
                rebuilt = candidate;
            } else {
                rebuilt = fn;
            }
            Expression coerced = alignBoundFunctionComposite(rebuilt);
            if (coerced != rebuilt) {
                changed.set(true);
            }
            return coerced;
        }
        return childrenChanged ? input.withChildren(newChildren) : input;
    }

    private static Slot updateSlotReference(AtomicBoolean changed, SlotReference slotReference,
            Map<ExprId, Slot> replaceMap, boolean check) {
        Slot newSlotReference = slotReference;
        Slot replacedSlot = replaceMap.get(slotReference.getExprId());
        if (replacedSlot != null) {
            if (replacedSlot.getDataType().isAggStateType()
                    || differsOnlyInCompositeNullability(slotReference.getDataType(), replacedSlot.getDataType())) {
                if (slotReference.nullable() != replacedSlot.nullable()
                        || !slotReference.getDataType().equals(replacedSlot.getDataType())) {
                    // we must replace data type, because nested type and agg state contains nullable
                    // of their children.
                    // TODO: remove if statement after we ensure be constant folding do not change
                    //  expr type at all.
                    changed.set(true);
                    newSlotReference = slotReference.withNullableAndDataType(
                            replacedSlot.nullable(), replacedSlot.getDataType());
                }
            } else if (slotReference.nullable() != replacedSlot.nullable()) {
                changed.set(true);
                newSlotReference = slotReference.withNullable(replacedSlot.nullable());
            }
        }
        // for join other conditions, debugCheck = false, for other case, debugCheck is always true.
        // Because join other condition use join output's nullable attribute, outer join may check fail.
        // At analyzed phase, the slot reference nullable may change, for example, NormalRepeat may adjust some
        // slot reference to nullable, after this rule, node above repeat need adjust.
        // so analyzed phase don't assert not-nullable -> nullable, otherwise adjust plan above
        // repeat may check fail.
        if (!slotReference.nullable() && newSlotReference.nullable()
                && check && ConnectContext.get() != null) {
            SessionVariable.throwAnalysisExceptionWhenFeDebug("AdjustNullable convert slot "
                    + slotReference
                    + " from not-nullable to nullable. You can disable check by set fe_debug = false.");
        }
        return newSlotReference;
    }

    private static Expression updateLambda(AtomicBoolean changed, Lambda lambda,
            Map<ExprId, Slot> replaceMap, boolean check) {
        Expression[] newChildren = new Expression[lambda.arity()];
        Map<ExprId, Slot> savedEntries = Maps.newHashMap();
        boolean childrenChanged = false;
        try {
            // Rewrite ArrayItemReference arguments first so the lambda body sees refreshed item types.
            for (int i = 0; i < lambda.arity(); i++) {
                Expression child = lambda.child(i);
                if (child instanceof ArrayItemReference) {
                    ArrayItemReference ref = (ArrayItemReference) child;
                    Expression newArray = doUpdateExpression(changed, ref.getArrayExpression(), replaceMap, check);
                    ArrayItemReference newRef = newArray != ref.getArrayExpression()
                            ? ref.withChildren(ImmutableList.of(newArray)) : ref;
                    childrenChanged |= newRef != ref;
                    newChildren[i] = newRef;
                    if (containsStructType(newRef.getDataType())) {
                        savedEntries.put(newRef.getExprId(), replaceMap.get(newRef.getExprId()));
                        replaceMap.put(newRef.getExprId(), newRef.toSlot());
                    }
                } else {
                    newChildren[i] = child;
                }
            }
            for (int i = 0; i < newChildren.length; i++) {
                if (!(newChildren[i] instanceof ArrayItemReference)) {
                    Expression oldBody = newChildren[i];
                    Expression newBody = doUpdateExpression(changed, oldBody, replaceMap, check);
                    childrenChanged |= newBody != oldBody;
                    newChildren[i] = newBody;
                }
            }
        } finally {
            for (Map.Entry<ExprId, Slot> entry : savedEntries.entrySet()) {
                if (entry.getValue() == null) {
                    replaceMap.remove(entry.getKey());
                } else {
                    replaceMap.put(entry.getKey(), entry.getValue());
                }
            }
        }
        return childrenChanged
                ? MoreFieldsThread.keepFunctionSignature(false,
                        () -> lambda.withChildren(ImmutableList.copyOf(newChildren)))
                : lambda;
    }

    private static Expression updateCompositeTypePreservingNullable(Expression expr, Map<ExprId, Slot> replaceMap) {
        if (expr instanceof SlotReference) {
            Slot replaced = replaceMap.get(((SlotReference) expr).getExprId());
            if (replaced != null
                    && differsOnlyInCompositeNullability(expr.getDataType(), replaced.getDataType())) {
                return ((SlotReference) expr).withNullableAndDataType(expr.nullable(), replaced.getDataType());
            }
        }
        return expr;
    }

    private static Expression alignBoundFunctionComposite(BoundFunction fn) {
        for (Expression child : fn.children()) {
            if (child instanceof OrderExpression || child instanceof Lambda || child instanceof SubqueryExpr) {
                return fn;
            }
        }
        return MoreFieldsThread.keepFunctionSignature(false, () -> {
            List<DataType> expectedTypes = fn.expectedInputTypes();
            if (expectedTypes.size() != fn.arity()) {
                return fn;
            }
            boolean changed = false;
            ImmutableList.Builder<Expression> aligned = ImmutableList.builderWithExpectedSize(fn.arity());
            for (int i = 0; i < fn.arity(); i++) {
                Expression child = fn.child(i);
                DataType expectedType = expectedTypes.get(i);
                if (differsOnlyInCompositeNullability(child.getDataType(), expectedType)) {
                    aligned.add(TypeCoercionUtils.castIfNotSameType(child, expectedType));
                    changed = true;
                } else {
                    aligned.add(child);
                }
            }
            return changed ? fn.withChildren(aligned.build()) : fn;
        });
    }

    private static CaseWhen alignCaseWhenComposite(CaseWhen cw, Map<ExprId, Slot> replaceMap) {
        boolean anyResultStruct = false;
        for (WhenClause whenClause : cw.getWhenClauses()) {
            if (exprInvolvesStruct(whenClause.getResult(), replaceMap)) {
                anyResultStruct = true;
                break;
            }
        }
        if (!anyResultStruct && cw.getDefaultValue().isPresent()) {
            anyResultStruct = exprInvolvesStruct(cw.getDefaultValue().get(), replaceMap);
        }
        DataType mergedResult = null;
        if (anyResultStruct) {
            for (WhenClause whenClause : cw.getWhenClauses()) {
                mergedResult = mergeCompositeNullability(mergedResult, whenClause.getResult().getDataType());
                if (mergedResult == null) {
                    break;
                }
            }
            if (mergedResult != null && cw.getDefaultValue().isPresent()) {
                mergedResult = mergeCompositeNullability(mergedResult, cw.getDefaultValue().get().getDataType());
            }
        }
        DataType mergedOperand = null;
        if (cw.getValue().isPresent()) {
            boolean anyOperandStruct = exprInvolvesStruct(cw.getValue().get(), replaceMap);
            if (!anyOperandStruct) {
                for (WhenClause whenClause : cw.getWhenClauses()) {
                    if (exprInvolvesStruct(whenClause.getOperand(), replaceMap)) {
                        anyOperandStruct = true;
                        break;
                    }
                }
            }
            if (anyOperandStruct) {
                mergedOperand = cw.getValue().get().getDataType();
                for (WhenClause whenClause : cw.getWhenClauses()) {
                    mergedOperand = mergeCompositeNullability(mergedOperand, whenClause.getOperand().getDataType());
                    if (mergedOperand == null) {
                        break;
                    }
                }
            }
        }
        if (mergedResult == null && mergedOperand == null) {
            return cw;
        }
        boolean changed = false;
        Expression newValue = cw.getValue().orElse(null);
        if (newValue != null && mergedOperand != null
                && differsOnlyInCompositeNullability(newValue.getDataType(), mergedOperand)) {
            newValue = TypeCoercionUtils.castIfNotSameType(newValue, mergedOperand);
            changed = true;
        }
        ImmutableList.Builder<WhenClause> newWhenClauses =
                ImmutableList.builderWithExpectedSize(cw.getWhenClauses().size());
        for (WhenClause wc : cw.getWhenClauses()) {
            Expression op = wc.getOperand();
            if (mergedOperand != null && differsOnlyInCompositeNullability(op.getDataType(), mergedOperand)) {
                op = TypeCoercionUtils.castIfNotSameType(op, mergedOperand);
                changed = true;
            }
            Expression res = wc.getResult();
            if (mergedResult != null && differsOnlyInCompositeNullability(res.getDataType(), mergedResult)) {
                res = TypeCoercionUtils.castIfNotSameType(res, mergedResult);
                changed = true;
            }
            newWhenClauses.add(op == wc.getOperand() && res == wc.getResult() ? wc : new WhenClause(op, res));
        }
        Expression newDefault = cw.getDefaultValue().orElse(null);
        if (newDefault != null && mergedResult != null
                && differsOnlyInCompositeNullability(newDefault.getDataType(), mergedResult)) {
            newDefault = TypeCoercionUtils.castIfNotSameType(newDefault, mergedResult);
            changed = true;
        }
        if (!changed) {
            return cw;
        }
        if (newValue != null) {
            return newDefault != null
                    ? new CaseWhen(newValue, newWhenClauses.build(), newDefault)
                    : new CaseWhen(newValue, newWhenClauses.build());
        }
        return newDefault != null
                ? new CaseWhen(newWhenClauses.build(), newDefault)
                : new CaseWhen(newWhenClauses.build());
    }

    private static Expression alignCompositeChildren(Expression expr) {
        DataType merged = null;
        for (Expression child : expr.children()) {
            if (child instanceof SubqueryExpr) {
                return expr;
            }
            merged = mergeCompositeNullability(merged, child.getDataType());
            if (merged == null) {
                return expr;
            }
        }
        if (!containsStructType(merged)) {
            return expr;
        }
        boolean changed = false;
        ImmutableList.Builder<Expression> aligned = ImmutableList.builderWithExpectedSize(expr.arity());
        for (Expression child : expr.children()) {
            if (differsOnlyInCompositeNullability(child.getDataType(), merged)) {
                aligned.add(TypeCoercionUtils.castIfNotSameType(child, merged));
                changed = true;
            } else {
                aligned.add(child);
            }
        }
        return changed ? expr.withChildren(aligned.build()) : expr;
    }

    private static boolean containsStructType(DataType type) {
        if (type instanceof StructType) {
            return true;
        }
        if (type instanceof ArrayType) {
            return containsStructType(((ArrayType) type).getItemType());
        }
        if (type instanceof MapType) {
            MapType mapType = (MapType) type;
            return containsStructType(mapType.getKeyType()) || containsStructType(mapType.getValueType());
        }
        return false;
    }

    static boolean differsOnlyInCompositeNullability(DataType a, DataType b) {
        return !a.equals(b) && sameShapeIgnoringStructFieldNullability(a, b);
    }

    private static boolean sameShapeIgnoringStructFieldNullability(DataType a, DataType b) {
        if (a.equals(b)) {
            return true;
        }
        if (a instanceof StructType && b instanceof StructType) {
            List<StructField> fieldsA = ((StructType) a).getFields();
            List<StructField> fieldsB = ((StructType) b).getFields();
            if (fieldsA.size() != fieldsB.size()) {
                return false;
            }
            for (int i = 0; i < fieldsA.size(); i++) {
                StructField fa = fieldsA.get(i);
                StructField fb = fieldsB.get(i);
                if (!fa.getName().equals(fb.getName())
                        || !sameShapeIgnoringStructFieldNullability(fa.getDataType(), fb.getDataType())) {
                    return false;
                }
            }
            return true;
        }
        if (a instanceof ArrayType && b instanceof ArrayType) {
            return sameShapeIgnoringStructFieldNullability(
                    ((ArrayType) a).getItemType(), ((ArrayType) b).getItemType());
        }
        if (a instanceof MapType && b instanceof MapType) {
            MapType ma = (MapType) a;
            MapType mb = (MapType) b;
            return sameShapeIgnoringStructFieldNullability(ma.getKeyType(), mb.getKeyType())
                    && sameShapeIgnoringStructFieldNullability(ma.getValueType(), mb.getValueType());
        }
        return false;
    }

    private static DataType mergeCompositeNullability(DataType a, DataType b) {
        if (a == null) {
            return b;
        }
        if (a.equals(b)) {
            return a;
        }
        if (!sameShapeIgnoringStructFieldNullability(a, b)) {
            return null;
        }
        return relaxCompositeNullability(a, b);
    }

    /**
     * Widens non-nullable {@link StructField}s inside {@code targetType} whenever the corresponding
     * field of {@code inputType} is nullable, preserving all other type attributes.
     */
    static DataType relaxCompositeNullability(DataType inputType, DataType targetType) {
        if (inputType instanceof StructType && targetType instanceof StructType) {
            List<StructField> inputFields = ((StructType) inputType).getFields();
            List<StructField> targetFields = ((StructType) targetType).getFields();
            if (inputFields.size() != targetFields.size()) {
                return targetType;
            }
            ImmutableList.Builder<StructField> relaxedFields =
                    ImmutableList.builderWithExpectedSize(targetFields.size());
            boolean changed = false;
            for (int i = 0; i < targetFields.size(); i++) {
                StructField inField = inputFields.get(i);
                StructField tgtField = targetFields.get(i);
                DataType relaxedChildType = relaxCompositeNullability(
                        inField.getDataType(), tgtField.getDataType());
                boolean relaxedNullable = inField.isNullable() || tgtField.isNullable();
                if (relaxedNullable != tgtField.isNullable()
                        || !relaxedChildType.equals(tgtField.getDataType())) {
                    changed = true;
                    relaxedFields.add(tgtField.withDataTypeAndNullable(relaxedChildType, relaxedNullable));
                } else {
                    relaxedFields.add(tgtField);
                }
            }
            return changed ? new StructType(relaxedFields.build()) : targetType;
        }
        if (inputType instanceof ArrayType && targetType instanceof ArrayType) {
            DataType inItem = ((ArrayType) inputType).getItemType();
            DataType tgtItem = ((ArrayType) targetType).getItemType();
            DataType relaxedItem = relaxCompositeNullability(inItem, tgtItem);
            return relaxedItem.equals(tgtItem) ? targetType : ArrayType.of(relaxedItem);
        }
        if (inputType instanceof MapType && targetType instanceof MapType) {
            DataType inKey = ((MapType) inputType).getKeyType();
            DataType tgtKey = ((MapType) targetType).getKeyType();
            DataType inVal = ((MapType) inputType).getValueType();
            DataType tgtVal = ((MapType) targetType).getValueType();
            DataType relaxedKey = relaxCompositeNullability(inKey, tgtKey);
            DataType relaxedVal = relaxCompositeNullability(inVal, tgtVal);
            return (relaxedKey.equals(tgtKey) && relaxedVal.equals(tgtVal))
                    ? targetType : MapType.of(relaxedKey, relaxedVal);
        }
        return targetType;
    }

    private <T extends Expression> Optional<List<T>> updateExpressions(List<T> inputs,
            Map<ExprId, Slot> replaceMap, boolean debugCheck) {
        ImmutableList.Builder<T> result = ImmutableList.builderWithExpectedSize(inputs.size());
        boolean changed = false;
        for (T input : inputs) {
            Optional<T> newInput = updateExpression(input, replaceMap, debugCheck);
            changed |= newInput.isPresent();
            result.add(newInput.orElse(input));
        }
        return changed ? Optional.of(result.build()) : Optional.empty();
    }

    private <T extends Expression> Optional<Set<T>> updateExpressions(Set<T> inputs,
            Map<ExprId, Slot> replaceMap, boolean debugCheck) {
        boolean changed = false;
        ImmutableSet.Builder<T> result = ImmutableSet.builderWithExpectedSize(inputs.size());
        for (T input : inputs) {
            Optional<T> newInput = updateExpression(input, replaceMap, debugCheck);
            changed |= newInput.isPresent();
            result.add(newInput.orElse(input));
        }
        return changed ? Optional.of(result.build()) : Optional.empty();
    }

    /**
     * Static methods cannot use generics, so the following method was added
     */
    private static Optional<List<Expression>> doUpdateExpressions(List<Expression> inputs,
            Map<ExprId, Slot> replaceMap, boolean check) {
        ImmutableList.Builder<Expression> result = ImmutableList.builderWithExpectedSize(inputs.size());
        boolean changed = false;
        for (Expression input : inputs) {
            AtomicBoolean eachChanged = new AtomicBoolean(false);
            Expression newInput = doUpdateExpression(
                    eachChanged, input, replaceMap, check);
            changed |= eachChanged.get();
            result.add(eachChanged.get() ? newInput : input);
        }
        return changed ? Optional.of(result.build()) : Optional.empty();
    }
}
