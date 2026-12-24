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

package org.apache.doris.nereids.processor.post;

import org.apache.doris.nereids.processor.post.RuntimeFilterPushDownVisitor.PushDownContext;
import org.apache.doris.nereids.trees.expressions.Cast;
import org.apache.doris.nereids.trees.expressions.EqualPredicate;
import org.apache.doris.nereids.trees.expressions.EqualTo;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.NullSafeEqual;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.functions.PropagateNullable;
import org.apache.doris.nereids.trees.plans.JoinType;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.physical.AbstractPhysicalJoin;
import org.apache.doris.nereids.trees.plans.physical.AbstractPhysicalPlan;
import org.apache.doris.nereids.trees.plans.physical.PhysicalDistribute;
import org.apache.doris.nereids.trees.plans.physical.PhysicalHashJoin;
import org.apache.doris.nereids.trees.plans.physical.PhysicalLazyMaterializeOlapScan;
import org.apache.doris.nereids.trees.plans.physical.PhysicalNestedLoopJoin;
import org.apache.doris.nereids.trees.plans.physical.PhysicalProject;
import org.apache.doris.nereids.trees.plans.physical.PhysicalRelation;
import org.apache.doris.nereids.trees.plans.physical.PhysicalSetOperation;
import org.apache.doris.nereids.trees.plans.physical.PhysicalWindow;
import org.apache.doris.nereids.trees.plans.physical.RuntimeFilter;
import org.apache.doris.nereids.types.coercion.NumericType;
import org.apache.doris.nereids.util.ExpressionUtils;
import org.apache.doris.nereids.util.PlanUtils;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.thrift.TMinMaxRuntimeFilterType;
import org.apache.doris.thrift.TRuntimeFilterType;

import com.google.common.collect.ImmutableMap;

import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Push down runtime filters using tree-traversal approach.
 * Rewrites probeExpr through Projects and SetOperations, expands through join conditions,
 * and creates RuntimeFilter at scan nodes when probeExpr resolves to a scan slot.
 */
public class RuntimeFilterPushDownVisitor extends AbstractRuntimeFilterPushDownVisitor<PushDownContext> {

    /**
     * PushDownContext carries the information needed to push a runtime filter down the plan tree.
     * The probeExpr is progressively rewritten as it passes through Projects/SetOps.
     */
    public static class PushDownContext {
        final Expression srcExpr;
        final Expression probeExpr;
        final RuntimeFilterContext rfContext;
        final AbstractPhysicalPlan builderNode;
        final TRuntimeFilterType type;
        final TMinMaxRuntimeFilterType singleSideMinMax;
        final boolean hasUnknownColStats;
        final long buildSideNdv;
        final int exprOrder;
        final boolean nonBlocking;
        final Map<Integer, Expression> exchangeTargets;

        private PushDownContext(RuntimeFilterContext rfContext,
                AbstractPhysicalPlan builderNode, Expression srcExpr, Expression probeExpr,
                TRuntimeFilterType type, TMinMaxRuntimeFilterType singleSideMinMax,
                boolean hasUnknownColStats, long buildSideNdv, int exprOrder, boolean nonBlocking,
                Map<Integer, Expression> exchangeTargets) {
            this.rfContext = rfContext;
            this.builderNode = builderNode;
            this.srcExpr = srcExpr;
            this.probeExpr = probeExpr;
            this.type = type;
            this.singleSideMinMax = singleSideMinMax;
            this.hasUnknownColStats = hasUnknownColStats;
            this.buildSideNdv = buildSideNdv;
            this.exprOrder = exprOrder;
            this.nonBlocking = nonBlocking;
            this.exchangeTargets = exchangeTargets;
        }

        public static PushDownContext createPushDownContext(RuntimeFilterContext rfContext,
                AbstractPhysicalPlan builderNode, Expression srcExpr, Expression probeExpr,
                TRuntimeFilterType type) {
            return createPushDownContext(rfContext, builderNode, srcExpr, probeExpr,
                    type, false, -1, -1);
        }

        public static PushDownContext createPushDownContext(RuntimeFilterContext rfContext,
                AbstractPhysicalPlan builderNode, Expression srcExpr, Expression probeExpr,
                TRuntimeFilterType type, boolean hasUnknownColStats, long buildSideNdv, int exprOrder) {
            return createPushDownContext(rfContext, builderNode, srcExpr, probeExpr,
                    type, TMinMaxRuntimeFilterType.MIN_MAX, hasUnknownColStats, buildSideNdv, exprOrder);
        }

        /**
         * singleSideMinMax is only meaningful for MIN_MAX runtime filters.
         * Non-MIN_MAX callers should use the simplified overload above or pass
         * TMinMaxRuntimeFilterType.MIN_MAX as a placeholder.
         */
        public static PushDownContext createPushDownContext(RuntimeFilterContext rfContext,
                AbstractPhysicalPlan builderNode, Expression srcExpr, Expression probeExpr,
                TRuntimeFilterType type, TMinMaxRuntimeFilterType singleSideMinMax,
                boolean hasUnknownColStats, long buildSideNdv, int exprOrder) {
            return new PushDownContext(rfContext, builderNode, srcExpr, probeExpr,
                    type, singleSideMinMax, hasUnknownColStats, buildSideNdv, exprOrder, false, ImmutableMap.of());
        }

        /**
         * A context is valid if probeExpr references exactly one input slot and both expressions
         * have supported predicate types. Spatial types have no BE runtime predicate kernel;
         * Variant canonical equality is also unsupported. Supported scalar projections can still filter.
         * Invalid when probeExpr is a constant (e.g., from OneRowRelation) or multi-slot.
         */
        public boolean isValid() {
            return !srcExpr.getDataType().isVariantType()
                    && !probeExpr.getDataType().isVariantType()
                    && !srcExpr.getDataType().toCatalogDataType().typeContainsSpatialType()
                    && !probeExpr.getDataType().toCatalogDataType().typeContainsSpatialType()
                    && probeExpr.getInputSlots().size() == 1;
        }

        public PushDownContext withExchangeTargets(Map<Integer, Expression> targets) {
            return new PushDownContext(rfContext, builderNode, srcExpr, probeExpr,
                    type, singleSideMinMax, hasUnknownColStats, buildSideNdv, exprOrder, nonBlocking,
                    ImmutableMap.copyOf(targets));
        }

        public PushDownContext withNewProbeExpression(Expression newProbe) {
            return new PushDownContext(rfContext, builderNode, srcExpr, newProbe,
                    type, singleSideMinMax, hasUnknownColStats, buildSideNdv, exprOrder, nonBlocking, exchangeTargets);
        }

        /**
         * Carry the requirement not to be waited for into the filter which is created for this context. The
         * caller sets it when the created filter replaces filters which must not be waited for, see
         * {@code RuntimeFilterGenerator#pushDownIdenticalFilters}.
         */
        public PushDownContext withNonBlocking(boolean nonBlocking) {
            return new PushDownContext(rfContext, builderNode, srcExpr, probeExpr,
                    type, singleSideMinMax, hasUnknownColStats, buildSideNdv, exprOrder, nonBlocking, exchangeTargets);
        }
    }

    @Override
    protected Expression getProbeExpression(PushDownContext ctx) {
        return ctx.probeExpr;
    }

    @Override
    public Boolean visit(Plan plan, PushDownContext ctx) {
        boolean pushed = false;
        for (Plan child : plan.children()) {
            if (child.getOutputSet().containsAll(ctx.probeExpr.getInputSlots())) {
                pushed |= pushDown(child, ctx);
            }
        }
        return pushed;
    }

    @Override
    public Boolean visitPhysicalDistribute(PhysicalDistribute<? extends Plan> distribute, PushDownContext ctx) {
        if (!ctx.rfContext.getSessionVariable().enableRuntimeFilterOnExchange) {
            return visit(distribute, ctx);
        }
        // Keep the expression at this boundary. Projects and set operations below it can rename
        // or consume its slots, so the final scan expression cannot reconstruct this target.
        Map<Integer, Expression> targets = new LinkedHashMap<>(ctx.exchangeTargets);
        targets.put(distribute.getId(), ctx.probeExpr);
        return visit(distribute, ctx.withExchangeTargets(targets));
    }

    @Override
    public Boolean visitPhysicalLazyMaterializeOlapScan(PhysicalLazyMaterializeOlapScan scan, PushDownContext ctx) {
        return visitPhysicalRelation(scan, ctx);
    }

    @Override
    public Boolean visitPhysicalRelation(PhysicalRelation scan, PushDownContext ctx) {
        // Recheck after rewrites: direct or nested Iceberg spatial slots otherwise reach
        // the BE predicate factory, which has no spatial IN/Bloom implementation.
        if (ctx.srcExpr.getDataType().isVariantType() || ctx.probeExpr.getDataType().isVariantType()
                || ctx.srcExpr.getDataType().toCatalogDataType().typeContainsSpatialType()
                || ctx.probeExpr.getDataType().toCatalogDataType().typeContainsSpatialType()) {
            return false;
        }
        if (!scan.canPushDownRuntimeFilter()) {
            return false;
        }

        Set<Slot> inputSlots = ctx.probeExpr.getInputSlots();
        if (inputSlots.size() != 1) {
            return false;
        }
        Slot scanSlot = inputSlots.iterator().next();
        if (!scan.getOutputSet().contains(scanSlot)) {
            return false;
        }

        // For non-numeric types, reject function expressions (e.g. substring()) as RF targets
        // because evaluating such functions at scan time is too expensive.
        // Only bare slots or cast-wrapped slots are allowed for non-numeric types.
        if (!isScanAcceptableProbeExpr(ctx.probeExpr, scanSlot)) {
            return false;
        }

        // Prune decoupled RF targeting small scans: the RF cannot arrive before
        // a small scan completes, so generating it wastes resources.
        if (ctx.exprOrder < 0) {
            org.apache.doris.statistics.model.Statistics scanStats = ((AbstractPhysicalPlan) scan).getStats();
            if (scanStats != null && ConnectContext.get() != null) {
                long minRows = ConnectContext.get().getSessionVariable().minDecoupledRfTargetRows;
                if (scanStats.getRowCount() < minRows) {
                    return false;
                }
            }
        }

        TRuntimeFilterType type = ctx.type;

        // V2-style: always create a separate RF per target.
        // Dedup: skip if this scan already has an RF from the same (src, type, builder).
        RuntimeFilter alreadyApplied = scan.getAppliedRuntimeFilters().stream()
                .filter(rf -> rf.getSrcExpr().equals(ctx.srcExpr)
                        && rf.getType() == type
                        && rf.getBuilderNode().equals(ctx.builderNode)
                        && rf.getExprOrder() == ctx.exprOrder
                        && rf.gettMinMaxType() == ctx.singleSideMinMax)
                .findFirst().orElse(null);
        if (alreadyApplied != null) {
            alreadyApplied.addExchangeTargets(ctx.exchangeTargets);
            // The filter which is already applied on this scan stands in for the one this context describes,
            // so it has to keep the non-blocking requirement of both.
            if (ctx.nonBlocking) {
                alreadyApplied.setNonBlocking(true);
            }
            return true;
        }

        RuntimeFilter filter = new RuntimeFilter(ctx.rfContext.getRuntimeFilterIdGen().getNextId(),
                ctx.srcExpr, scanSlot, ctx.probeExpr,
                type, ctx.exprOrder, ctx.builderNode, ctx.buildSideNdv,
                !ctx.hasUnknownColStats, ctx.singleSideMinMax, scan);
        filter.setNonBlocking(ctx.nonBlocking);
        filter.addExchangeTargets(ctx.exchangeTargets);
        ctx.rfContext.generateRuntimeFilterPruneMetadata(filter);
        scan.addAppliedRuntimeFilter(filter);
        ctx.rfContext.addJoinToTargetMap(ctx.builderNode, scanSlot.getExprId());
        ctx.rfContext.setTargetExprIdToFilter(scanSlot.getExprId(), filter);
        ctx.rfContext.setTargetsOnScanNode(scan, scanSlot);
        return true;
    }

    /**
     * For non-numeric types, only bare slots or cast-wrapped slots are acceptable
     * as RF probe expressions at scan level. Function calls like substring() are too
     * expensive to evaluate per-row at scan time.
     * For numeric types, any single-slot expression is acceptable.
     */
    private boolean isScanAcceptableProbeExpr(Expression probeExpr, Slot scanSlot) {
        if (scanSlot.getDataType() instanceof NumericType) {
            return true;
        }
        Expression unwrapped = probeExpr;
        while (unwrapped instanceof Cast) {
            unwrapped = ((Cast) unwrapped).child();
        }
        return unwrapped instanceof Slot;
    }

    @Override
    public Boolean visitPhysicalHashJoin(PhysicalHashJoin<? extends Plan, ? extends Plan> join,
            PushDownContext ctx) {
        if (!ctx.builderNode.equals(join)
                && !join.getOutputSet().containsAll(ctx.probeExpr.getInputSlots())) {
            return false;
        }
        if (join.getJoinType().isAsofJoin()) {
            return false;
        }

        // NullSafeEqual cannot be pushed through outer joins
        // Skip for decoupled RF (exprOrder < 0): the predicate comes from a parent join, not builderNode
        if (ctx.exprOrder >= 0 && ctx.builderNode instanceof PhysicalHashJoin) {
            /*
             hashJoin( t1.A <=> t2.A )
                +---->left outer Join(t1.B=T3.B)
                            +--->t1
                            +--->t3
                +---->t2
             RF(t1.A <=> t2.A) cannot be pushed down through left outer join
             */
            EqualPredicate equal = (EqualPredicate) ((AbstractPhysicalJoin<?, ?>) ctx.builderNode)
                    .getHashJoinConjuncts().get(ctx.exprOrder);
            if (equal instanceof NullSafeEqual) {
                if (join.getJoinType().isOuterJoin()) {
                    return false;
                }
            }
        }

        boolean pushed = false;
        // Push to children whose output contains the probe slots
        Plan leftNode = join.child(0);
        Plan rightNode = join.child(1);
        if (leftNode.getOutputSet().containsAll(ctx.probeExpr.getInputSlots())
                && canPushThroughJoinChild(join, true, ctx)) {
            pushed |= pushDown(leftNode, ctx);
        }
        if (rightNode.getOutputSet().containsAll(ctx.probeExpr.getInputSlots())
                && canPushThroughJoinChild(join, false, ctx)) {
            pushed |= pushDown(rightNode, ctx);
        }

        // Outer joins only propagate a parent's ordinary join RF from the preserved side.
        // Decoupled RFs do not carry the parent equality here, so leave them out of this expansion.
        boolean expandByOuterJoin = !join.isMarkJoin()
                && ctx.exprOrder >= 0 && ctx.builderNode instanceof PhysicalHashJoin
                && (join.getJoinType().isLeftOuterJoin() || join.getJoinType().isRightOuterJoin());
        // Expand through join conditions at non-builder joins.
        if (!join.equals(ctx.builderNode)
                && ConnectContext.get() != null
                && ConnectContext.get().getSessionVariable().expandRuntimeFilterByInnerJoin
                && (join.getJoinType() == JoinType.INNER_JOIN || join.getJoinType().isSemiJoin()
                        || expandByOuterJoin)) {
            for (Expression expr : join.getHashJoinConjuncts()) {
                EqualPredicate equalTo = (EqualPredicate) expr;
                Expression newTarget = null;
                if (ctx.probeExpr.equals(equalTo.left())) {
                    newTarget = equalTo.right();
                } else if (ctx.probeExpr.equals(equalTo.right())) {
                    newTarget = equalTo.left();
                }
                if (newTarget != null && newTarget.getInputSlots().size() == 1
                        && !newTarget.equals(ctx.srcExpr)) {
                    if (expandByOuterJoin) {
                        Plan preserved = join.getJoinType().isLeftOuterJoin() ? leftNode : rightNode;
                        Plan nonPreserved = join.getJoinType().isLeftOuterJoin() ? rightNode : leftNode;
                        // For (L LEFT JOIN R ON L.k = R.k) JOIN E ON L.k = E.k, an R row
                        // matching a needed L row must pass the same RF(E.k). Only derive
                        // from the preserved side: outer join output keys are not equivalent.
                        // Limit this to direct keys with identical types so both targets use
                        // the same equality and RF encoding without additional conversions.
                        // A computed key such as R.k + 1 may already be a projected slot;
                        // unlike a direct column alias, it has no original column metadata.
                        if (!(equalTo instanceof EqualTo)
                                || !PlanUtils.isColumnRef(ctx.probeExpr) || !PlanUtils.isColumnRef(newTarget)
                                || !ctx.srcExpr.getDataType().equals(ctx.probeExpr.getDataType())
                                || !ctx.probeExpr.getDataType().equals(newTarget.getDataType())
                                || !preserved.getOutputSet().contains(ctx.probeExpr)
                                || !nonPreserved.getOutputSet().contains(newTarget)) {
                            continue;
                        }
                    }
                    PushDownContext expanded = ctx.withNewProbeExpression(newTarget);
                    if (leftNode.getOutputSet().containsAll(newTarget.getInputSlots())) {
                        pushed |= pushDown(leftNode, expanded);
                    }
                    if (rightNode.getOutputSet().containsAll(newTarget.getInputSlots())) {
                        pushed |= pushDown(rightNode, expanded);
                    }
                }
            }
        }
        return pushed;
    }

    @Override
    public Boolean visitPhysicalNestedLoopJoin(PhysicalNestedLoopJoin<? extends Plan, ? extends Plan> join,
            PushDownContext ctx) {
        if (!join.getOutputSet().containsAll(ctx.probeExpr.getInputSlots())) {
            return false;
        }
        // NullSafeEqual cannot be pushed through outer joins
        // Skip for decoupled RF (exprOrder < 0): the predicate comes from a parent join, not builderNode
        if (ctx.exprOrder >= 0 && ctx.builderNode instanceof PhysicalHashJoin) {
            /*
             hashJoin( t1.A <=> t2.A )
                +---->left outer Join(t1.B=T3.B)
                            +--->t1
                            +--->t3
                +---->t2
             RF(t1.A <=> t2.A) cannot be pushed down through left outer join
             */
            EqualPredicate equal = (EqualPredicate) ((AbstractPhysicalJoin<?, ?>) ctx.builderNode)
                    .getHashJoinConjuncts().get(ctx.exprOrder);
            if (equal instanceof NullSafeEqual) {
                if (join.getJoinType().isOuterJoin()) {
                    return false;
                }
            }
        }
        boolean pushed = false;
        Plan left = join.left();
        Plan right = join.right();
        if (left.getOutputSet().containsAll(ctx.probeExpr.getInputSlots())
                && canPushThroughJoinChild(join, true, ctx)) {
            pushed |= pushDown(left, ctx);
        }
        if (right.getOutputSet().containsAll(ctx.probeExpr.getInputSlots())
                && canPushThroughJoinChild(join, false, ctx)) {
            pushed |= pushDown(right, ctx);
        }
        return pushed;
    }

    private boolean canPushThroughJoinChild(AbstractPhysicalJoin<? extends Plan, ? extends Plan> join,
            boolean isLeftChild, PushDownContext ctx) {
        if (join.equals(ctx.builderNode) || !isNullGeneratingChild(join.getJoinType(), isLeftChild)) {
            return true;
        }
        // A runtime filter is still safe on the null-generating side if generated NULL rows
        // cannot become non-NULL before the parent join condition is evaluated. For example,
        // `b.pk = c.pk` rejects generated NULLs, while `coalesce(b.pk, 0) = c.pk` may match them.
        return isNullPropagating(ctx.probeExpr);
    }

    private boolean isNullGeneratingChild(JoinType joinType, boolean isLeftChild) {
        if (joinType.isFullOuterJoin()) {
            return true;
        }
        if (isLeftChild) {
            return joinType.isRightOuterJoin() || joinType.isAsofRightOuterJoin();
        }
        return joinType.isLeftOuterJoin() || joinType.isAsofLeftOuterJoin();
    }

    private boolean isNullPropagating(Expression expression) {
        if (expression instanceof Slot) {
            return true;
        }
        if (expression instanceof Cast) {
            return isNullPropagating(((Cast) expression).child());
        }
        if (expression instanceof PropagateNullable) {
            for (Expression child : expression.children()) {
                if (!child.getInputSlots().isEmpty() && !isNullPropagating(child)) {
                    return false;
                }
            }
            return true;
        }
        return false;
    }

    @Override
    public Boolean visitPhysicalProject(PhysicalProject<? extends Plan> project, PushDownContext ctx) {
        if (!project.getOutputSet().containsAll(ctx.probeExpr.getInputSlots())) {
            return false;
        }
        // Rewrite probeExpr through project aliases using v2-style replaceMap
        Map<Slot, Expression> replaceMap = ExpressionUtils.generateReplaceMap(project.getProjects());
        Expression newProbeExpr = ctx.probeExpr.rewriteDownShortCircuit(
                e -> replaceMap.getOrDefault(e, e));
        if (newProbeExpr.getInputSlots().size() == 1) {
            return pushDown(project.child(), ctx.withNewProbeExpression(newProbeExpr));
        }
        return false;
    }

    @Override
    public Boolean visitPhysicalSetOperation(PhysicalSetOperation setOperation, PushDownContext ctx) {
        if (!setOperation.getOutputSet().containsAll(ctx.probeExpr.getInputSlots())) {
            return false;
        }
        List<Slot> output = setOperation.getOutput();
        List<List<SlotReference>> childrenOutputs = setOperation.getRegularChildrenOutputs();
        if (childrenOutputs.isEmpty()) {
            return false;
        }
        boolean pushedDown = false;
        for (int i = 0; i < setOperation.children().size(); i++) {
            Map<Slot, Expression> replaceMap = new HashMap<>();
            for (int j = 0; j < output.size(); j++) {
                replaceMap.put(output.get(j), childrenOutputs.get(i).get(j));
            }
            Expression newProbeExpr = ctx.probeExpr.rewriteDownShortCircuit(
                    e -> replaceMap.getOrDefault(e, e));
            if (newProbeExpr.getInputSlots().size() == 1) {
                pushedDown |= pushDown(setOperation.child(i), ctx.withNewProbeExpression(newProbeExpr));
            }
        }
        return pushedDown;
    }

    @Override
    public Boolean visitPhysicalWindow(PhysicalWindow<? extends Plan> window, PushDownContext ctx) {
        if (!window.getOutputSet().containsAll(ctx.probeExpr.getInputSlots())) {
            return false;
        }

        Set<SlotReference> commonPartitionKeys = window.getCommonPartitionKeyFromWindowExpressions();
        if (commonPartitionKeys.containsAll(ctx.probeExpr.getInputSlots())) {
            return pushDown(window.child(), ctx);
        }
        return false;
    }

}
