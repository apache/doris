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

package org.apache.doris.mtmv.ivm;

import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.ArrayItemReference;
import org.apache.doris.nereids.trees.expressions.CaseWhen;
import org.apache.doris.nereids.trees.expressions.Cast;
import org.apache.doris.nereids.trees.expressions.ComparisonPredicate;
import org.apache.doris.nereids.trees.expressions.ExprId;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.InPredicate;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.WhenClause;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Array;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ArrayConcat;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ArrayPushBack;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ArrayPushFront;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ArraySortedMerge;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Coalesce;
import org.apache.doris.nereids.trees.expressions.functions.scalar.CreateMap;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ElementAt;
import org.apache.doris.nereids.trees.expressions.functions.scalar.If;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Lambda;
import org.apache.doris.nereids.trees.expressions.functions.scalar.NullIf;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Nullable;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Nvl;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.logical.LogicalAggregate;
import org.apache.doris.nereids.trees.plans.logical.LogicalCTEConsumer;
import org.apache.doris.nereids.trees.plans.logical.LogicalFilter;
import org.apache.doris.nereids.trees.plans.logical.LogicalJoin;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.nereids.trees.plans.logical.LogicalProject;
import org.apache.doris.nereids.trees.plans.logical.LogicalRepeat;
import org.apache.doris.nereids.trees.plans.logical.LogicalUnion;
import org.apache.doris.nereids.trees.plans.visitor.DefaultPlanRewriter;
import org.apache.doris.nereids.types.ArrayType;
import org.apache.doris.nereids.types.DataType;
import org.apache.doris.nereids.types.MapType;
import org.apache.doris.nereids.types.StructField;
import org.apache.doris.nereids.types.StructType;
import org.apache.doris.nereids.util.MoreFieldsThread;
import org.apache.doris.nereids.util.TypeCoercionUtils;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.LinkedHashMultimap;
import com.google.common.collect.Multimap;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * Propagates post-{@code AdjustNullable} composite {@link DataType} updates (such as nested
 * {@link StructField} nullability widened by stream scans or aggregate merges) bottom-up across
 * an IVM delta plan, relaxes inner composite casts (preserving top-level {@link Nullable} on
 * eliminated {@code TryCast}), refreshes {@code Lambda} {@code ArrayItemSlot}s (including
 * fixed-point alignment for {@code ArraySortedMerge}), and realigns mixed-nullability composite
 * expressions ({@code If}, {@code CaseWhen}, {@code Array}, {@code ArrayConcat},
 * {@code ArrayPushBack}, {@code ArrayPushFront}, {@code CreateMap}, {@code ElementAt(MAP)},
 * {@code Coalesce}, {@code Nvl}, {@code NullIf}, {@code ComparisonPredicate}, {@code InPredicate}).
 */
final class IvmCompositeTypeRefresher extends DefaultPlanRewriter<Map<ExprId, Slot>> {
    private static final IvmCompositeTypeRefresher INSTANCE = new IvmCompositeTypeRefresher();

    private IvmCompositeTypeRefresher() {
    }

    static Plan refresh(Plan plan) {
        return MoreFieldsThread.keepFunctionSignature(false, () -> plan.accept(INSTANCE, new HashMap<>()));
    }

    static Expression relaxCompositeCasts(Expression expr) {
        return MoreFieldsThread.keepFunctionSignature(false, () -> expr.rewriteUp(node -> {
            if (node instanceof Cast) {
                return relaxSingleCast((Cast) node, ((Cast) node).child());
            }
            return node;
        }));
    }

    /**
     * Relaxes non-nullable STRUCT fields inside {@code targetType} whenever the corresponding field
     * of {@code inputType} is nullable, so Nereids {@code CheckCast} does not reject delta-side
     * composite casts (for example CTAS-widened STRUCT fields or dry-run sink coercion) while BE
     * tablet validation still enforces runtime nullability on live rows.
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

    @Override
    public Plan visit(Plan node, Map<ExprId, Slot> slotByExprId) {
        LogicalPlan visited = (LogicalPlan) super.visit(node, slotByExprId);
        visited = visited.recomputeLogicalProperties();
        recordOutputs(visited, slotByExprId);
        return visited;
    }

    @Override
    public Plan visitLogicalProject(LogicalProject<? extends Plan> project, Map<ExprId, Slot> slotByExprId) {
        project = (LogicalProject<? extends Plan>) super.visit(project, slotByExprId);
        List<NamedExpression> refreshed = rewriteNamedExpressions(project.getProjects(), slotByExprId);
        LogicalProject<?> resultProject = refreshed != null ? project.withProjects(refreshed) : project;
        recordOutputs(resultProject, slotByExprId);
        return resultProject;
    }

    @Override
    public Plan visitLogicalAggregate(LogicalAggregate<? extends Plan> aggregate, Map<ExprId, Slot> slotByExprId) {
        aggregate = (LogicalAggregate<? extends Plan>) super.visit(aggregate, slotByExprId);
        List<Expression> refreshedGroupBy = rewriteExpressions(aggregate.getGroupByExpressions(), slotByExprId);
        List<NamedExpression> refreshedOutputs = rewriteNamedExpressions(
                aggregate.getOutputExpressions(), slotByExprId);
        LogicalAggregate<?> resultAgg = (refreshedGroupBy != null || refreshedOutputs != null)
                ? aggregate.withGroupByAndOutput(
                        refreshedGroupBy != null ? refreshedGroupBy : aggregate.getGroupByExpressions(),
                        refreshedOutputs != null ? refreshedOutputs : aggregate.getOutputExpressions())
                : aggregate;
        recordOutputs(resultAgg, slotByExprId);
        return resultAgg;
    }

    @Override
    public Plan visitLogicalRepeat(LogicalRepeat<? extends Plan> repeat, Map<ExprId, Slot> slotByExprId) {
        repeat = (LogicalRepeat<? extends Plan>) super.visit(repeat, slotByExprId);
        boolean groupingChanged = false;
        ImmutableList.Builder<List<Expression>> newGroupingSets =
                ImmutableList.builderWithExpectedSize(repeat.getGroupingSets().size());
        for (List<Expression> groupingSet : repeat.getGroupingSets()) {
            List<Expression> refreshedSet = rewriteExpressions(groupingSet, slotByExprId);
            if (refreshedSet != null) {
                groupingChanged = true;
                newGroupingSets.add(refreshedSet);
            } else {
                newGroupingSets.add(groupingSet);
            }
        }
        List<NamedExpression> refreshedOutputs = rewriteNamedExpressions(repeat.getOutputExpressions(), slotByExprId);
        LogicalRepeat<?> resultRepeat = (groupingChanged || refreshedOutputs != null)
                ? repeat.withGroupSetsAndOutput(
                        groupingChanged ? newGroupingSets.build() : repeat.getGroupingSets(),
                        refreshedOutputs != null ? refreshedOutputs : repeat.getOutputExpressions())
                : repeat;
        recordOutputs(resultRepeat, slotByExprId);
        return resultRepeat;
    }

    @Override
    public Plan visitLogicalUnion(LogicalUnion union, Map<ExprId, Slot> slotByExprId) {
        union = (LogicalUnion) super.visit(union, slotByExprId);
        int numCols = union.getOutputs().size();
        int numChildren = union.children().size();
        boolean changed = false;

        List<List<SlotReference>> refreshedChildOutputs = new ArrayList<>(numChildren);
        for (int c = 0; c < numChildren; c++) {
            List<SlotReference> childSlots = union.getRegularChildrenOutputs().get(c);
            List<SlotReference> updatedSlots = new ArrayList<>(childSlots.size());
            for (SlotReference slotRef : childSlots) {
                SlotReference updated = refreshSlotReference(slotRef, slotByExprId);
                if (updated != slotRef) {
                    changed = true;
                }
                updatedSlots.add(updated);
            }
            refreshedChildOutputs.add(updatedSlots);
        }

        List<List<NamedExpression>> refreshedConstants = new ArrayList<>(union.getConstantExprsList().size());
        for (List<NamedExpression> row : union.getConstantExprsList()) {
            List<NamedExpression> updatedRow = rewriteNamedExpressions(row, slotByExprId);
            if (updatedRow != null) {
                changed = true;
                refreshedConstants.add(new ArrayList<>(updatedRow));
            } else {
                refreshedConstants.add(new ArrayList<>(row));
            }
        }

        DataType[] commonTypes = new DataType[numCols];
        boolean[] colNeedsAlign = new boolean[numCols];
        for (int j = 0; j < numCols; j++) {
            boolean hasComplex = union.getOutputs().get(j).getDataType().isComplexType();
            List<DataType> branchTypes = new ArrayList<>(numChildren + refreshedConstants.size());
            for (int c = 0; c < numChildren; c++) {
                DataType dt = refreshedChildOutputs.get(c).get(j).getDataType();
                hasComplex |= dt.isComplexType();
                branchTypes.add(dt);
            }
            for (List<NamedExpression> row : refreshedConstants) {
                DataType dt = row.get(j).getDataType();
                hasComplex |= dt.isComplexType();
                branchTypes.add(dt);
            }
            if (!hasComplex || branchTypes.isEmpty()) {
                continue;
            }
            Optional<DataType> commonOpt = findCommonComplexType(branchTypes);
            if (!commonOpt.isPresent()) {
                continue;
            }
            DataType common = commonOpt.get();
            boolean differs = !union.getOutputs().get(j).getDataType().equals(common);
            for (DataType dt : branchTypes) {
                if (!dt.equals(common)) {
                    differs = true;
                    break;
                }
            }
            if (differs) {
                commonTypes[j] = common;
                colNeedsAlign[j] = true;
                changed = true;
            }
        }

        if (!changed) {
            recordOutputs(union, slotByExprId);
            return union;
        }

        List<Plan> newChildren = new ArrayList<>(numChildren);
        List<List<SlotReference>> finalChildOutputs = new ArrayList<>(numChildren);
        for (int c = 0; c < numChildren; c++) {
            List<SlotReference> childSlots = refreshedChildOutputs.get(c);
            boolean childNeedsCast = false;
            for (int j = 0; j < numCols; j++) {
                if (colNeedsAlign[j] && !childSlots.get(j).getDataType().equals(commonTypes[j])) {
                    childNeedsCast = true;
                    break;
                }
            }
            if (!childNeedsCast) {
                newChildren.add(union.child(c));
                finalChildOutputs.add(ImmutableList.copyOf(childSlots));
                continue;
            }
            List<NamedExpression> projExprs = new ArrayList<>(numCols);
            Set<ExprId> emittedSlots = new HashSet<>();
            List<SlotReference> alignedSlots = new ArrayList<>(numCols);
            for (int j = 0; j < numCols; j++) {
                SlotReference slot = childSlots.get(j);
                if (colNeedsAlign[j] && !slot.getDataType().equals(commonTypes[j])) {
                    Expression casted = TypeCoercionUtils.castIfNotSameType(slot, commonTypes[j]);
                    Alias alias = new Alias(casted, slot.getName());
                    projExprs.add(alias);
                    alignedSlots.add((SlotReference) alias.toSlot());
                } else {
                    if (emittedSlots.add(slot.getExprId())) {
                        projExprs.add(slot);
                    }
                    alignedSlots.add(slot);
                }
            }
            newChildren.add(new LogicalProject<>(ImmutableList.copyOf(projExprs), union.child(c)));
            finalChildOutputs.add(ImmutableList.copyOf(alignedSlots));
        }

        List<List<NamedExpression>> finalConstants = new ArrayList<>(refreshedConstants.size());
        for (List<NamedExpression> row : refreshedConstants) {
            ImmutableList.Builder<NamedExpression> alignedRow = ImmutableList.builderWithExpectedSize(numCols);
            for (int j = 0; j < numCols; j++) {
                NamedExpression expr = row.get(j);
                if (colNeedsAlign[j] && !expr.getDataType().equals(commonTypes[j])) {
                    Expression inner = expr instanceof Alias ? ((Alias) expr).child() : expr;
                    Expression casted = TypeCoercionUtils.castIfNotSameType(inner, commonTypes[j]);
                    alignedRow.add(expr instanceof Alias
                            ? new Alias(expr.getExprId(), casted, expr.getName())
                            : new Alias(casted, expr.getName()));
                } else {
                    alignedRow.add(expr);
                }
            }
            finalConstants.add(alignedRow.build());
        }

        ImmutableList.Builder<NamedExpression> newOutputs = ImmutableList.builderWithExpectedSize(numCols);
        for (int j = 0; j < numCols; j++) {
            NamedExpression out = union.getOutputs().get(j);
            if (colNeedsAlign[j] && out instanceof SlotReference && !out.getDataType().equals(commonTypes[j])) {
                newOutputs.add((SlotReference) ((SlotReference) out).withNullableAndDataType(
                        out.nullable(), commonTypes[j]));
            } else {
                newOutputs.add(out);
            }
        }

        LogicalUnion resultUnion = new LogicalUnion(union.getQualifier(), newOutputs.build(),
                finalChildOutputs, finalConstants, union.hasPushedFilter(), newChildren);
        recordOutputs(resultUnion, slotByExprId);
        return resultUnion;
    }

    @Override
    public Plan visitLogicalCTEConsumer(LogicalCTEConsumer cteConsumer, Map<ExprId, Slot> slotByExprId) {
        Map<Slot, Slot> newConsumerToProducer = new LinkedHashMap<>();
        Multimap<Slot, Slot> newProducerToConsumer = LinkedHashMultimap.create();
        boolean changed = false;
        for (Map.Entry<Slot, Slot> entry : cteConsumer.getConsumerToProducerOutputMap().entrySet()) {
            Slot consumerSlot = entry.getKey();
            Slot producerSlot = entry.getValue();
            Slot updatedProducer = slotByExprId.get(producerSlot.getExprId());
            if (updatedProducer != null && updatedProducer.getDataType().isComplexType()
                    && !producerSlot.getDataType().equals(updatedProducer.getDataType())) {
                changed = true;
                producerSlot = producerSlot.withNullableAndDataType(
                        producerSlot.nullable(), updatedProducer.getDataType());
                consumerSlot = consumerSlot.withNullableAndDataType(
                        consumerSlot.nullable(), updatedProducer.getDataType());
            }
            newConsumerToProducer.put(consumerSlot, producerSlot);
            newProducerToConsumer.put(producerSlot, consumerSlot);
            slotByExprId.put(consumerSlot.getExprId(), consumerSlot);
        }
        if (!changed) {
            return cteConsumer;
        }
        Plan resultConsumer = cteConsumer.withTwoMaps(newConsumerToProducer, newProducerToConsumer);
        recordOutputs(resultConsumer, slotByExprId);
        return resultConsumer;
    }

    @Override
    public Plan visitLogicalFilter(LogicalFilter<? extends Plan> filter, Map<ExprId, Slot> slotByExprId) {
        filter = (LogicalFilter<? extends Plan>) super.visit(filter, slotByExprId);
        boolean changed = false;
        ImmutableSet.Builder<Expression> newConjuncts = ImmutableSet.builderWithExpectedSize(
                filter.getConjuncts().size());
        for (Expression conjunct : filter.getConjuncts()) {
            Expression updated = rewriteExpression(conjunct, slotByExprId);
            if (updated != conjunct) {
                changed = true;
            }
            newConjuncts.add(updated);
        }
        LogicalFilter<?> resultFilter = changed ? filter.withConjuncts(newConjuncts.build()) : filter;
        recordOutputs(resultFilter, slotByExprId);
        return resultFilter;
    }

    @Override
    public Plan visitLogicalJoin(LogicalJoin<? extends Plan, ? extends Plan> join, Map<ExprId, Slot> slotByExprId) {
        join = (LogicalJoin<? extends Plan, ? extends Plan>) super.visit(join, slotByExprId);
        List<Expression> refreshedHash = rewriteExpressions(join.getHashJoinConjuncts(), slotByExprId);
        List<Expression> refreshedOther = rewriteExpressions(join.getOtherJoinConjuncts(), slotByExprId);
        LogicalJoin<?, ?> resultJoin = (refreshedHash != null || refreshedOther != null)
                ? join.withJoinConjuncts(
                        refreshedHash != null ? refreshedHash : join.getHashJoinConjuncts(),
                        refreshedOther != null ? refreshedOther : join.getOtherJoinConjuncts(),
                        join.getJoinReorderContext())
                : join;
        recordOutputs(resultJoin, slotByExprId);
        return resultJoin;
    }

    private void recordOutputs(Plan plan, Map<ExprId, Slot> slotByExprId) {
        for (Slot slot : plan.getOutput()) {
            slotByExprId.put(slot.getExprId(), slot);
        }
    }

    private SlotReference refreshSlotReference(SlotReference slotRef, Map<ExprId, Slot> slotByExprId) {
        Slot updated = slotByExprId.get(slotRef.getExprId());
        if (updated != null && updated.getDataType().isComplexType()
                && !slotRef.getDataType().equals(updated.getDataType())) {
            return (SlotReference) slotRef.withNullableAndDataType(slotRef.nullable(), updated.getDataType());
        }
        return slotRef;
    }

    private List<NamedExpression> rewriteNamedExpressions(
            List<NamedExpression> expressions, Map<ExprId, Slot> slotByExprId) {
        boolean changed = false;
        ImmutableList.Builder<NamedExpression> refreshed = ImmutableList.builderWithExpectedSize(expressions.size());
        for (NamedExpression expr : expressions) {
            NamedExpression updated = (NamedExpression) rewriteExpression(expr, slotByExprId);
            if (updated != expr) {
                changed = true;
            }
            refreshed.add(updated);
        }
        return changed ? refreshed.build() : null;
    }

    private List<Expression> rewriteExpressions(List<Expression> expressions, Map<ExprId, Slot> slotByExprId) {
        boolean changed = false;
        ImmutableList.Builder<Expression> refreshed = ImmutableList.builderWithExpectedSize(expressions.size());
        for (Expression expr : expressions) {
            Expression updated = rewriteExpression(expr, slotByExprId);
            if (updated != expr) {
                changed = true;
            }
            refreshed.add(updated);
        }
        return changed ? refreshed.build() : null;
    }

    private Expression rewriteExpression(Expression expr, Map<ExprId, Slot> slotByExprId) {
        if (expr instanceof ArraySortedMerge && expr.child(0) instanceof Lambda) {
            Expression rewrittenLambda = rewriteLambda((Lambda) expr.child(0), slotByExprId, true);
            Expression rewrittenAsc = rewriteExpression(expr.child(1), slotByExprId);
            if (rewrittenLambda != expr.child(0) || rewrittenAsc != expr.child(1)) {
                return expr.withChildren(ImmutableList.of(rewrittenLambda, rewrittenAsc));
            }
            return expr;
        }
        if (expr instanceof Lambda) {
            return rewriteLambda((Lambda) expr, slotByExprId, false);
        }
        if (expr instanceof Cast) {
            Cast cast = (Cast) expr;
            Expression newChild = rewriteExpression(cast.child(), slotByExprId);
            return relaxSingleCast(cast, newChild);
        }
        if (expr instanceof SlotReference) {
            return refreshSlotReference((SlotReference) expr, slotByExprId);
        }

        boolean changed = false;
        List<Expression> newChildren = new ArrayList<>(expr.arity());
        for (Expression child : expr.children()) {
            Expression newChild = rewriteExpression(child, slotByExprId);
            if (newChild != child) {
                changed = true;
            }
            newChildren.add(newChild);
        }

        Expression rebuilt = changed ? expr.withChildren(newChildren) : expr;
        return alignComplexSiblingArms(rebuilt);
    }

    private Expression rewriteLambda(
            Lambda lambda, Map<ExprId, Slot> slotByExprId, boolean alignArrayReferences) {
        Expression[] newChildren = new Expression[lambda.arity()];
        Map<ExprId, Slot> previousBindings = new HashMap<>();
        boolean changed = false;
        try {
            Expression[] baseArrayExprs = new Expression[lambda.arity()];
            List<Integer> refIndices = new ArrayList<>();
            for (int i = 0; i < lambda.arity(); i++) {
                Expression child = lambda.child(i);
                if (child instanceof ArrayItemReference) {
                    ArrayItemReference ref = (ArrayItemReference) child;
                    Expression newArrayExpr = rewriteExpression(ref.child(0), slotByExprId);
                    ArrayItemReference newRef = newArrayExpr != ref.child(0)
                            ? ref.withChildren(ImmutableList.of(newArrayExpr)) : ref;
                    if (newRef != ref) {
                        changed = true;
                    }
                    baseArrayExprs[i] = newRef.child(0);
                    newChildren[i] = newRef;
                    refIndices.add(i);
                } else {
                    newChildren[i] = child;
                }
            }
            DataType alignedItemType = null;
            if (alignArrayReferences && refIndices.size() >= 2) {
                List<DataType> itemTypes = new ArrayList<>(refIndices.size());
                boolean allArrays = true;
                boolean hasComplex = false;
                for (int idx : refIndices) {
                    Expression arrExpr = baseArrayExprs[idx];
                    if (!(arrExpr.getDataType() instanceof ArrayType)) {
                        allArrays = false;
                        break;
                    }
                    DataType itemType = ((ArrayType) arrExpr.getDataType()).getItemType();
                    hasComplex |= itemType.isComplexType();
                    itemTypes.add(itemType);
                }
                if (allArrays && hasComplex) {
                    Optional<DataType> commonOpt = findCommonComplexType(itemTypes);
                    if (commonOpt.isPresent()) {
                        alignedItemType = commonOpt.get();
                        ArrayType commonArrType = ArrayType.of(alignedItemType);
                        for (int idx : refIndices) {
                            ArrayItemReference ref = (ArrayItemReference) newChildren[idx];
                            Expression baseArr = baseArrayExprs[idx];
                            Expression alignedArr = TypeCoercionUtils.castIfNotSameType(baseArr, commonArrType);
                            if (alignedArr != ref.child(0)) {
                                newChildren[idx] = ref.withChildren(ImmutableList.of(alignedArr));
                                changed = true;
                            }
                        }
                    }
                }
            }
            for (int idx : refIndices) {
                ArrayItemReference ref = (ArrayItemReference) newChildren[idx];
                if (ref.child(0).getDataType() instanceof ArrayType) {
                    previousBindings.put(ref.getExprId(), slotByExprId.put(ref.getExprId(), ref.toSlot()));
                }
            }
            for (int i = 0; i < newChildren.length; i++) {
                if (!(newChildren[i] instanceof ArrayItemReference)) {
                    Expression oldBody = newChildren[i];
                    Expression newBody = rewriteExpression(oldBody, slotByExprId);
                    while (alignedItemType != null && !newBody.getDataType().equals(alignedItemType)) {
                        Optional<DataType> widerOpt = findCommonComplexType(
                                ImmutableList.of(alignedItemType, newBody.getDataType()));
                        if (!widerOpt.isPresent() || widerOpt.get().equals(alignedItemType)) {
                            break;
                        }
                        alignedItemType = widerOpt.get();
                        ArrayType commonArrType = ArrayType.of(alignedItemType);
                        for (int idx : refIndices) {
                            ArrayItemReference ref = (ArrayItemReference) newChildren[idx];
                            Expression baseArr = baseArrayExprs[idx];
                            Expression alignedArr = TypeCoercionUtils.castIfNotSameType(baseArr, commonArrType);
                            if (alignedArr != ref.child(0)) {
                                newChildren[idx] = ref.withChildren(ImmutableList.of(alignedArr));
                                changed = true;
                            }
                            ArrayItemReference updatedRef = (ArrayItemReference) newChildren[idx];
                            slotByExprId.put(updatedRef.getExprId(), updatedRef.toSlot());
                        }
                        newBody = rewriteExpression(oldBody, slotByExprId);
                    }
                    if (alignedItemType != null && !newBody.getDataType().equals(alignedItemType)) {
                        newBody = TypeCoercionUtils.castIfNotSameType(newBody, alignedItemType);
                    }
                    if (newBody != oldBody) {
                        changed = true;
                    }
                    newChildren[i] = newBody;
                }
            }
        } finally {
            for (Map.Entry<ExprId, Slot> entry : previousBindings.entrySet()) {
                if (entry.getValue() == null) {
                    slotByExprId.remove(entry.getKey());
                } else {
                    slotByExprId.put(entry.getKey(), entry.getValue());
                }
            }
        }
        return changed ? lambda.withChildren(newChildren) : lambda;
    }

    private static Expression relaxSingleCast(Cast cast, Expression newChild) {
        if (!cast.getDataType().isComplexType()) {
            return newChild != cast.child() ? cast.withChildren(ImmutableList.of(newChild)) : cast;
        }
        DataType relaxedTarget = relaxCompositeNullability(newChild.getDataType(), cast.getDataType());
        if (relaxedTarget.equals(newChild.getDataType())) {
            // Preserve top-level nullability when eliminating an AlwaysNullable TryCast on a
            // non-null child; otherwise an enclosing named_struct/array/map field turns non-null
            // while BE storage expects a nullable nested column writer.
            return cast.nullable() && !newChild.nullable() ? new Nullable(newChild) : newChild;
        }
        if (!relaxedTarget.equals(cast.getDataType())) {
            return cast.withChildren(ImmutableList.of(newChild)).withTargetType(relaxedTarget);
        }
        return newChild != cast.child() ? cast.withChildren(ImmutableList.of(newChild)) : cast;
    }

    private static Expression alignComplexSiblingArms(Expression expr) {
        if (expr instanceof If) {
            return alignIndexedChildren(expr, new int[] {1, 2});
        }
        if (expr instanceof CaseWhen) {
            return alignCaseWhen((CaseWhen) expr);
        }
        if (expr instanceof Array || expr instanceof ArrayConcat || expr instanceof Coalesce
                || expr instanceof Nvl || expr instanceof NullIf
                || expr instanceof ComparisonPredicate || expr instanceof InPredicate) {
            int arity = expr.arity();
            if (arity < 2) {
                return expr;
            }
            int[] indices = new int[arity];
            for (int i = 0; i < arity; i++) {
                indices[i] = i;
            }
            return alignIndexedChildren(expr, indices);
        }
        if ((expr instanceof ArrayPushBack || expr instanceof ArrayPushFront) && expr.arity() == 2) {
            return alignArrayAndElement(expr);
        }
        if (expr instanceof ElementAt && expr.arity() == 2 && expr.child(0).getDataType() instanceof MapType) {
            return alignMapElementAt(expr);
        }
        if (expr instanceof CreateMap) {
            int arity = expr.arity();
            if (arity < 4 || (arity & 1) != 0) {
                return expr;
            }
            int pairs = arity / 2;
            int[] keyIndices = new int[pairs];
            int[] valIndices = new int[pairs];
            for (int i = 0; i < pairs; i++) {
                keyIndices[i] = i * 2;
                valIndices[i] = i * 2 + 1;
            }
            return alignIndexedChildren(alignIndexedChildren(expr, keyIndices), valIndices);
        }
        return expr;
    }

    private static Expression alignArrayAndElement(Expression expr) {
        Expression arrExpr = expr.child(0);
        Expression elemExpr = expr.child(1);
        if (!(arrExpr.getDataType() instanceof ArrayType)) {
            return expr;
        }
        DataType itemType = ((ArrayType) arrExpr.getDataType()).getItemType();
        DataType elemType = elemExpr.getDataType();
        if (!(itemType.isComplexType() || elemType.isComplexType()) || itemType.equals(elemType)) {
            return expr;
        }
        Optional<DataType> commonOpt = findCommonComplexType(ImmutableList.of(itemType, elemType));
        if (!commonOpt.isPresent()) {
            return expr;
        }
        DataType commonElem = commonOpt.get();
        Expression alignedArr = TypeCoercionUtils.castIfNotSameType(arrExpr, ArrayType.of(commonElem));
        Expression alignedElem = TypeCoercionUtils.castIfNotSameType(elemExpr, commonElem);
        return (alignedArr != arrExpr || alignedElem != elemExpr)
                ? expr.withChildren(ImmutableList.of(alignedArr, alignedElem)) : expr;
    }

    private static Expression alignMapElementAt(Expression expr) {
        Expression mapExpr = expr.child(0);
        Expression keyExpr = expr.child(1);
        MapType mapType = (MapType) mapExpr.getDataType();
        DataType mapKeyType = mapType.getKeyType();
        DataType keyType = keyExpr.getDataType();
        if (!(mapKeyType.isComplexType() || keyType.isComplexType()) || mapKeyType.equals(keyType)) {
            return expr;
        }
        Optional<DataType> commonOpt = findCommonComplexType(ImmutableList.of(mapKeyType, keyType));
        if (!commonOpt.isPresent()) {
            return expr;
        }
        DataType commonKey = commonOpt.get();
        Expression alignedMap = TypeCoercionUtils.castIfNotSameType(
                mapExpr, MapType.of(commonKey, mapType.getValueType()));
        Expression alignedKey = TypeCoercionUtils.castIfNotSameType(keyExpr, commonKey);
        return (alignedMap != mapExpr || alignedKey != keyExpr)
                ? expr.withChildren(ImmutableList.of(alignedMap, alignedKey)) : expr;
    }

    private static Expression alignCaseWhen(CaseWhen caseWhen) {
        List<WhenClause> clauses = caseWhen.getWhenClauses();
        Optional<Expression> valueOpt = caseWhen.getValue();
        Optional<Expression> defaultOpt = caseWhen.getDefaultValue();

        Expression newValue = valueOpt.orElse(null);
        List<Expression> operandExprs = new ArrayList<>(clauses.size() + 1);
        boolean alignOperands = false;
        if (valueOpt.isPresent()) {
            operandExprs.add(valueOpt.get());
            for (WhenClause clause : clauses) {
                operandExprs.add(clause.getOperand());
            }
            alignOperands = needsComplexAlignment(operandExprs);
        }

        List<Expression> resultExprs = new ArrayList<>(clauses.size() + 1);
        for (WhenClause clause : clauses) {
            resultExprs.add(clause.getResult());
        }
        defaultOpt.ifPresent(resultExprs::add);
        boolean alignResults = needsComplexAlignment(resultExprs);

        if (!alignOperands && !alignResults) {
            return caseWhen;
        }

        DataType operandCommon = alignOperands ? findCommonComplexTypeFromExprs(operandExprs).orElse(null) : null;
        DataType resultCommon = alignResults ? findCommonComplexTypeFromExprs(resultExprs).orElse(null) : null;
        if (operandCommon == null && resultCommon == null) {
            return caseWhen;
        }

        ImmutableList.Builder<Expression> newChildren = ImmutableList.builderWithExpectedSize(caseWhen.arity());
        boolean changed = false;
        if (newValue != null) {
            Expression alignedVal = operandCommon != null
                    ? TypeCoercionUtils.castIfNotSameType(newValue, operandCommon) : newValue;
            changed |= alignedVal != newValue;
            newChildren.add(alignedVal);
        }
        for (WhenClause clause : clauses) {
            Expression op = clause.getOperand();
            Expression res = clause.getResult();
            Expression alignedOp = operandCommon != null
                    ? TypeCoercionUtils.castIfNotSameType(op, operandCommon) : op;
            Expression alignedRes = resultCommon != null
                    ? TypeCoercionUtils.castIfNotSameType(res, resultCommon) : res;
            if (alignedOp != op || alignedRes != res) {
                changed = true;
                newChildren.add(new WhenClause(alignedOp, alignedRes));
            } else {
                newChildren.add(clause);
            }
        }
        if (defaultOpt.isPresent()) {
            Expression def = defaultOpt.get();
            Expression alignedDef = resultCommon != null
                    ? TypeCoercionUtils.castIfNotSameType(def, resultCommon) : def;
            changed |= alignedDef != def;
            newChildren.add(alignedDef);
        }
        return changed ? caseWhen.withChildren(newChildren.build()) : caseWhen;
    }

    private static Expression alignIndexedChildren(Expression expr, int[] indices) {
        List<Expression> group = new ArrayList<>(indices.length);
        for (int idx : indices) {
            group.add(expr.child(idx));
        }
        if (!needsComplexAlignment(group)) {
            return expr;
        }
        Optional<DataType> commonOpt = findCommonComplexTypeFromExprs(group);
        if (!commonOpt.isPresent()) {
            return expr;
        }
        DataType common = commonOpt.get();
        List<Expression> newChildren = new ArrayList<>(expr.children());
        boolean changed = false;
        for (int idx : indices) {
            Expression child = newChildren.get(idx);
            Expression aligned = TypeCoercionUtils.castIfNotSameType(child, common);
            if (aligned != child) {
                changed = true;
                newChildren.set(idx, aligned);
            }
        }
        return changed ? expr.withChildren(newChildren) : expr;
    }

    private static boolean needsComplexAlignment(List<Expression> exprs) {
        if (exprs.size() < 2) {
            return false;
        }
        boolean hasComplex = false;
        DataType first = exprs.get(0).getDataType();
        boolean differs = false;
        for (Expression expr : exprs) {
            DataType dt = expr.getDataType();
            hasComplex |= dt.isComplexType();
            if (!dt.equals(first)) {
                differs = true;
            }
        }
        return hasComplex && differs;
    }

    private static Optional<DataType> findCommonComplexTypeFromExprs(List<Expression> exprs) {
        List<DataType> types = new ArrayList<>(exprs.size());
        for (Expression expr : exprs) {
            types.add(expr.getDataType());
        }
        return findCommonComplexType(types);
    }

    private static Optional<DataType> findCommonComplexType(List<DataType> types) {
        if (types.isEmpty()) {
            return Optional.empty();
        }
        DataType acc = types.get(0);
        for (int i = 1; i < types.size(); i++) {
            DataType next = types.get(i);
            if (acc.equals(next)) {
                continue;
            }
            Optional<DataType> wider = TypeCoercionUtils.findWiderTypeForTwo(acc, next, false, false);
            if (!wider.isPresent()) {
                return Optional.empty();
            }
            acc = wider.get();
        }
        return Optional.of(acc);
    }
}
