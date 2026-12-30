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

import org.apache.doris.catalog.Column;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.ArrayItemReference;
import org.apache.doris.nereids.trees.expressions.ComparisonPredicate;
import org.apache.doris.nereids.trees.expressions.EqualTo;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.Or;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.functions.scalar.If;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Lambda;
import org.apache.doris.nereids.trees.expressions.literal.TinyIntLiteral;
import org.apache.doris.nereids.trees.expressions.literal.VarcharLiteral;
import org.apache.doris.nereids.trees.expressions.typecoercion.ImplicitCastInputTypes;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.UnaryPlan;
import org.apache.doris.nereids.trees.plans.logical.LogicalFilter;
import org.apache.doris.nereids.trees.plans.logical.LogicalOlapScan;
import org.apache.doris.nereids.trees.plans.logical.LogicalOlapTableStreamScan;
import org.apache.doris.nereids.trees.plans.logical.LogicalOneRowRelation;
import org.apache.doris.nereids.trees.plans.logical.LogicalProject;
import org.apache.doris.nereids.trees.plans.logical.LogicalRepeat;
import org.apache.doris.nereids.trees.plans.logical.LogicalSubQueryAlias;
import org.apache.doris.nereids.trees.plans.logical.LogicalUnion;
import org.apache.doris.nereids.types.DataType;
import org.apache.doris.nereids.util.TypeCoercionUtils;

import com.google.common.collect.ImmutableList;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * Rewrites plan nodes whose delta propagates linearly through the plan.
 */
class IvmLinearDeltaHandler {
    private final IvmDeltaRewriteHelper helper = IvmDeltaRewriteHelper.INSTANCE;

    Optional<IvmDeltaRewriteResult> rewriteOlapScan(LogicalOlapScan scan, IvmDeltaRewriteState state) {
        Optional<LogicalOlapTableStreamScan> deltaScan = state.createDeltaScan(scan);
        if (!deltaScan.isPresent()) {
            return Optional.empty();
        }
        return buildDeltaScanResult(scan, deltaScan.get(), state);
    }

    /**
     * One-row relations are static inputs of an incremental plan, so they do not produce a delta.
     */
    Optional<IvmDeltaRewriteResult> rewriteOneRowRelation(LogicalOneRowRelation oneRowRelation) {
        return Optional.empty();
    }

    private Optional<IvmDeltaRewriteResult> buildDeltaScanResult(LogicalOlapScan originalScan,
            LogicalOlapTableStreamScan deltaScan, IvmDeltaRewriteState state) {
        int deltaIndex = state.nextDeltaIndex();
        Expression factorExpr = buildDmlFactorExpr(deltaScan);
        Alias factorAlias = new Alias(factorExpr, Column.IVM_DML_FACTOR_COL);
        Expression sequenceExpr = state.toSequenceByDmlFactor(factorExpr, deltaIndex);
        Alias sequenceAlias = new Alias(sequenceExpr, Column.SEQUENCE_COL);
        ImmutableList.Builder<NamedExpression> outputs = ImmutableList.builderWithExpectedSize(
                deltaScan.getOutput().size() + 2);
        deltaScan.getOutput().forEach(outputs::add);
        outputs.add(factorAlias);
        outputs.add(sequenceAlias);
        LogicalProject<?> deltaProject = new LogicalProject<>(outputs.build(), deltaScan);
        ImmutableList.Builder<NamedExpression> remappedOutputs = ImmutableList.builderWithExpectedSize(
                originalScan.getOutput().size() + 2);
        remappedOutputs.addAll(helper.remapDeltaScanOutputs(originalScan, deltaProject));
        remappedOutputs.add(helper.findSlotByName(deltaProject.getOutput(), Column.IVM_DML_FACTOR_COL));
        remappedOutputs.add(helper.findSlotByName(deltaProject.getOutput(), Column.SEQUENCE_COL));
        LogicalProject<?> project = new LogicalProject<>(remappedOutputs.build(), deltaProject);
        int lastIdx = project.getOutput().size() - 1;
        Slot dmlFactorSlot = project.getOutput().get(lastIdx - 1);
        Slot sequenceSlot = project.getOutput().get(lastIdx);
        return Optional.of(new IvmDeltaRewriteResult(project, dmlFactorSlot, sequenceSlot,
                deltaIndex));
    }

    private Expression buildDmlFactorExpr(LogicalOlapTableStreamScan scan) {
        Slot opSlot = IvmDeltaRewriteHelper.INSTANCE.findSlotByName(
                scan.getOutput(), Column.STREAM_CHANGE_TYPE_COL);
        return new If(
                new Or(new EqualTo(new VarcharLiteral("APPEND"), opSlot),
                        new EqualTo(new VarcharLiteral("UPDATE_AFTER"), opSlot)),
                new TinyIntLiteral((byte) 1),
                new TinyIntLiteral((byte) -1));
    }

    Optional<IvmDeltaRewriteResult> rewriteProject(LogicalProject<? extends Plan> project,
            IvmDeltaRewriteVisitor visitor, IvmIncrRefreshContext ctx) {
        Optional<IvmDeltaRewriteResult> childResult = project.child().accept(visitor, ctx);
        if (!childResult.isPresent()) {
            return Optional.empty();
        }
        IvmDeltaRewriteResult child = childResult.get();
        ImmutableList.Builder<NamedExpression> newOutputs = ImmutableList.builderWithExpectedSize(
                project.getProjects().size() + 2);
        Map<Slot, Slot> childOutputMapping = new HashMap<>();
        for (int i = 0; i < project.child().getOutput().size(); i++) {
            childOutputMapping.put(project.child().getOutput().get(i), child.plan.getOutput().get(i));
        }
        for (NamedExpression output : project.getProjects()) {
            // A hidden state the child computes itself wins over a project-level derivation of it:
            // above the aggregate, normalize derives the MIN/MAX bound from the array for a full
            // refresh, while the apply result is the bound the merge computed. Only the states the
            // child reports as its own are replaced; everything else (row_id, other hidden
            // expressions) keeps the normal rewrite.
            if (child.ownedHiddenStateNames.contains(output.getName())) {
                Slot childState = helper.findSlotByNameOrNull(child.plan.getOutput(),
                        output.getName());
                if (childState != null) {
                    newOutputs.add(childState);
                    continue;
                }
            }
            for (Slot inputSlot : output.getInputSlots()) {
                if (!childOutputMapping.containsKey(inputSlot)) {
                    childOutputMapping.put(inputSlot, helper.findSlotByName(child.plan.getOutput(),
                            inputSlot.getName()));
                }
            }
            newOutputs.add((NamedExpression) replaceChildSlots(output, childOutputMapping));
        }
        newOutputs.add(child.dmlFactorSlot);
        newOutputs.add(child.sequenceSlot);
        LogicalProject<?> newProject = project.withProjectsAndChild(newOutputs.build(), child.plan);
        Slot newDmlFactor = helper.findSlotByName(newProject.getOutput(), Column.IVM_DML_FACTOR_COL);
        Slot newSequence = helper.findSlotByName(newProject.getOutput(), Column.SEQUENCE_COL);
        return Optional.of(new IvmDeltaRewriteResult(newProject, newDmlFactor, newSequence,
                child.maxDeltaIndex, child.ownedHiddenStateNames));
    }

    /**
     * Replaces references to child slots while keeping bound {@link Lambda} parameter slots and
     * parent coercions consistent when an aggregate apply child emits a converted MV storage type
     * (e.g. {@code ARRAY<DATETIMEV2(0)>} in place of {@code ARRAY<DATETIMEV1>}).
     */
    private Expression replaceChildSlots(Expression expr, Map<Slot, Slot> slotMapping) {
        if (expr instanceof Slot) {
            return slotMapping.getOrDefault(expr, (Slot) expr);
        }
        if (expr instanceof Lambda) {
            Lambda lambda = (Lambda) expr;
            List<ArrayItemReference> oldArgs = lambda.getLambdaArguments();
            List<ArrayItemReference> newArgs = new ArrayList<>(oldArgs.size());
            Map<Slot, Slot> bodyMapping = slotMapping;
            boolean argsChanged = false;
            for (ArrayItemReference oldArg : oldArgs) {
                ArrayItemReference newArg = (ArrayItemReference) replaceChildSlots(oldArg, slotMapping);
                newArgs.add(newArg);
                if (newArg != oldArg || !newArg.getDataType().equals(oldArg.getDataType())) {
                    argsChanged = true;
                    if (!newArg.getDataType().equals(oldArg.getDataType())) {
                        if (bodyMapping == slotMapping) {
                            bodyMapping = new HashMap<>(slotMapping);
                        }
                        bodyMapping.put(oldArg.toSlot(), newArg.toSlot());
                    }
                }
            }
            Expression oldBody = lambda.getLambdaFunction();
            Expression newBody = replaceChildSlots(oldBody, bodyMapping);
            if (!argsChanged && newBody == oldBody) {
                return lambda;
            }
            return lambda.withLambdaFunctionArguments(newBody, newArgs);
        }
        List<Expression> children = expr.children();
        if (children.isEmpty()) {
            return expr;
        }
        List<Expression> newChildren = new ArrayList<>(children.size());
        boolean changed = false;
        boolean childTypeChanged = false;
        for (Expression child : children) {
            Expression newChild = replaceChildSlots(child, slotMapping);
            newChildren.add(newChild);
            if (newChild != child) {
                changed = true;
                if (!newChild.getDataType().equals(child.getDataType())) {
                    childTypeChanged = true;
                }
            }
        }
        if (!changed) {
            return expr;
        }
        Expression rewritten = expr.withChildren(newChildren);
        if (childTypeChanged) {
            rewritten = reCoerceAfterTypeChange(rewritten);
        }
        return rewritten;
    }

    private Expression reCoerceAfterTypeChange(Expression expr) {
        if (expr instanceof ComparisonPredicate) {
            return TypeCoercionUtils.processComparisonPredicate((ComparisonPredicate) expr);
        }
        if (expr instanceof ImplicitCastInputTypes) {
            List<DataType> expectedInputTypes = ((ImplicitCastInputTypes) expr).expectedInputTypes();
            if (!expectedInputTypes.isEmpty()) {
                return TypeCoercionUtils.implicitCastInputTypes(expr, expectedInputTypes);
            }
        }
        return expr;
    }

    Optional<IvmDeltaRewriteResult> rewriteFilter(LogicalFilter<? extends Plan> filter,
            IvmDeltaRewriteVisitor visitor, IvmIncrRefreshContext ctx) {
        return rewritePassThroughPlan(filter, visitor, ctx, false);
    }

    Optional<IvmDeltaRewriteResult> rewriteSubQueryAlias(LogicalSubQueryAlias<? extends Plan> alias,
            IvmDeltaRewriteVisitor visitor, IvmIncrRefreshContext ctx) {
        return rewritePassThroughPlan(alias, visitor, ctx, true);
    }

    private Optional<IvmDeltaRewriteResult> rewritePassThroughPlan(UnaryPlan<? extends Plan> plan,
            IvmDeltaRewriteVisitor visitor,
            IvmIncrRefreshContext ctx, boolean remapHiddenSlotsFromOutput) {
        Optional<IvmDeltaRewriteResult> childResult = plan.child().accept(visitor, ctx);
        if (!childResult.isPresent()) {
            return Optional.empty();
        }
        IvmDeltaRewriteResult deltaChild = childResult.get();
        Plan newPlan = plan.withChildren(ImmutableList.of(deltaChild.plan));
        if (!remapHiddenSlotsFromOutput) {
            return Optional.of(new IvmDeltaRewriteResult(newPlan,
                    deltaChild.dmlFactorSlot, deltaChild.sequenceSlot, deltaChild.maxDeltaIndex,
                    deltaChild.ownedHiddenStateNames));
        } else {
            Slot newDmlFactorSlot = helper.findSlotByName(newPlan.getOutput(), Column.IVM_DML_FACTOR_COL);
            Slot newSequenceSlot = helper.findSlotByName(newPlan.getOutput(), Column.SEQUENCE_COL);
            return Optional.of(new IvmDeltaRewriteResult(newPlan, newDmlFactorSlot,
                    newSequenceSlot, deltaChild.maxDeltaIndex, deltaChild.ownedHiddenStateNames));
        }
    }

    Optional<IvmDeltaRewriteResult> rewriteUnion(LogicalUnion union,
            IvmDeltaRewriteVisitor visitor, IvmIncrRefreshContext ctx) {
        List<IvmDeltaRewriteResult> childResults = new ArrayList<>();
        for (int i = 0; i < union.children().size(); i++) {
            Optional<IvmDeltaRewriteResult> childResult = union.child(i).accept(visitor, ctx);
            if (!childResult.isPresent()) {
                continue;
            }
            IvmDeltaRewriteResult deltaChild = childResult.get();
            List<SlotReference> childMapping = union.getRegularChildrenOutputs().get(i);
            List<NamedExpression> unionOutputs = union.getOutputs();
            ImmutableList.Builder<NamedExpression> projections = ImmutableList.builder();
            for (int j = 0; j < unionOutputs.size(); j++) {
                NamedExpression unionOut = unionOutputs.get(j);
                SlotReference childSlot = childMapping.get(j);
                projections.add(new Alias(unionOut.getExprId(), childSlot, unionOut.getName()));
            }
            projections.add(deltaChild.dmlFactorSlot);
            projections.add(deltaChild.sequenceSlot);
            LogicalProject<Plan> mappedProject = new LogicalProject<>(projections.build(), deltaChild.plan);
            Slot newDmlFactor = helper.findSlotByName(mappedProject.getOutput(), Column.IVM_DML_FACTOR_COL);
            Slot newSequence = helper.findSlotByName(mappedProject.getOutput(), Column.SEQUENCE_COL);
            childResults.add(new IvmDeltaRewriteResult(mappedProject, newDmlFactor, newSequence,
                    deltaChild.maxDeltaIndex));
        }
        return helper.combineDeltaResults(childResults, union.getOutput());
    }

    Optional<IvmDeltaRewriteResult> rewriteRepeat(LogicalRepeat<? extends Plan> repeat,
            IvmDeltaRewriteVisitor visitor, IvmIncrRefreshContext ctx) {
        Optional<IvmDeltaRewriteResult> childResult = repeat.child().accept(visitor, ctx);
        if (!childResult.isPresent()) {
            return Optional.empty();
        }
        IvmDeltaRewriteResult child = childResult.get();
        List<NamedExpression> newOutputs = new ArrayList<>(repeat.getOutputExpressions());
        newOutputs.add(child.dmlFactorSlot);
        newOutputs.add(child.sequenceSlot);
        LogicalRepeat<Plan> newRepeat = repeat.withAggOutput(newOutputs)
                .withChildren(ImmutableList.of(child.plan));
        // LogicalRepeat appends GROUPING_ID after outputExpressions. Restore the original output order before
        // appending delta metadata, otherwise an upper Project maps GROUPING_ID to a hidden delta slot.
        ImmutableList.Builder<NamedExpression> projects = ImmutableList.builderWithExpectedSize(
                repeat.getOutput().size() + 2);
        // withAggOutput keeps the outputExpressions list order, so newRepeat.getOutput() aligns
        // with the original outputExpressions by position. Resolve them by position, not by
        // name: the original outputs of different grouping sets can carry the same column name
        // (e.g. two grouping sets over same-named join keys l.id / r.id), and a name lookup
        // would resolve every one of them to the first matching slot and corrupt all later
        // grouping sets. The trailing GROUPING_ID slot (appended after outputExpressions, and
        // after the delta metadata in newRepeat) has a unique name, so resolve it by name.
        List<Slot> newRepeatOutputs = newRepeat.getOutput();
        int outputIndex = 0;
        for (Slot output : repeat.getOutput()) {
            Slot repeatedOutput = outputIndex < repeat.getOutputExpressions().size()
                    ? newRepeatOutputs.get(outputIndex)
                    : helper.findSlotByName(newRepeatOutputs, output.getName());
            outputIndex++;
            projects.add(new Alias(output.getExprId(), repeatedOutput, output.getName()));
        }
        Slot repeatDmlFactorSlot = helper.findSlotByName(newRepeat.getOutput(), Column.IVM_DML_FACTOR_COL);
        Slot repeatSequenceSlot = helper.findSlotByName(newRepeat.getOutput(), Column.SEQUENCE_COL);
        projects.add(repeatDmlFactorSlot);
        projects.add(repeatSequenceSlot);
        LogicalProject<Plan> project = new LogicalProject<>(projects.build(), newRepeat);
        return Optional.of(new IvmDeltaRewriteResult(project,
                helper.findSlotByName(project.getOutput(), Column.IVM_DML_FACTOR_COL),
                helper.findSlotByName(project.getOutput(), Column.SEQUENCE_COL), child.maxDeltaIndex));
    }
}
