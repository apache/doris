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

import org.apache.doris.nereids.processor.post.TopnFilterPushDownVisitor.PushDownContext;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.NullToNonNullFunction;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Nullable;
import org.apache.doris.nereids.trees.expressions.visitor.ExpressionVisitors;
import org.apache.doris.nereids.trees.plans.JoinType;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.algebra.TopN;
import org.apache.doris.nereids.trees.plans.algebra.Union;
import org.apache.doris.nereids.trees.plans.physical.PhysicalAssertNumRows;
import org.apache.doris.nereids.trees.plans.physical.PhysicalCTEAnchor;
import org.apache.doris.nereids.trees.plans.physical.PhysicalCTEProducer;
import org.apache.doris.nereids.trees.plans.physical.PhysicalFileScan;
import org.apache.doris.nereids.trees.plans.physical.PhysicalHashJoin;
import org.apache.doris.nereids.trees.plans.physical.PhysicalLazyMaterializeOlapScan;
import org.apache.doris.nereids.trees.plans.physical.PhysicalNestedLoopJoin;
import org.apache.doris.nereids.trees.plans.physical.PhysicalOdbcScan;
import org.apache.doris.nereids.trees.plans.physical.PhysicalOlapScan;
import org.apache.doris.nereids.trees.plans.physical.PhysicalProject;
import org.apache.doris.nereids.trees.plans.physical.PhysicalRelation;
import org.apache.doris.nereids.trees.plans.physical.PhysicalRepeat;
import org.apache.doris.nereids.trees.plans.physical.PhysicalSetOperation;
import org.apache.doris.nereids.trees.plans.physical.PhysicalTopN;
import org.apache.doris.nereids.trees.plans.physical.PhysicalWindow;
import org.apache.doris.nereids.trees.plans.visitor.PlanVisitor;
import org.apache.doris.nereids.util.ExpressionUtils;
import org.apache.doris.qe.ConnectContext;

import com.google.common.collect.Maps;

import java.util.List;
import java.util.Map;

/**
 * push down topn filter
 */
public class TopnFilterPushDownVisitor extends PlanVisitor<Boolean, PushDownContext> {

    private final TopnFilterContext topnFilterContext;

    public TopnFilterPushDownVisitor(TopnFilterContext topnFilterContext) {
        this.topnFilterContext = topnFilterContext;
    }

    /**
     * topn filter push-down context
     */
    public static class PushDownContext {
        final Expression probeExpr;
        final TopN topn;
        final boolean nullsFirst;

        public PushDownContext(TopN topn, Expression probeExpr, boolean nullsFirst) {
            this.topn = topn;
            this.probeExpr = probeExpr;
            this.nullsFirst = nullsFirst;
        }

        public PushDownContext withNewProbeExpression(Expression newProbe) {
            return new PushDownContext(topn, newProbe, nullsFirst);
        }

    }

    @Override
    public Boolean visit(Plan plan, PushDownContext ctx) {
        // A bound on a grouping key can exclude whole groups. Stopping at unlisted operators
        // here would disable existing scan filters below aggregates and their join inputs.
        boolean pushed = false;
        for (Plan child : plan.children()) {
            pushed |= child.accept(this, ctx);
        }
        return pushed;
    }

    @Override
    public Boolean visitPhysicalProject(
            PhysicalProject<? extends Plan> project, PushDownContext ctx) {
        // project ( A+1 as x)
        // probeExpr: abs(x) => abs(A+1)
        PushDownContext ctxProjectProbeExpr = ctx;
        Map<Expression, Expression> replaceMap = Maps.newHashMap();
        for (NamedExpression ne : project.getProjects()) {
            if (ne instanceof Alias && ctx.probeExpr.getInputSlots().contains(ne.toSlot())) {
                replaceMap.put(ctx.probeExpr.getInputSlots().iterator().next(), ((Alias) ne).child());
            }
        }
        if (! replaceMap.isEmpty()) {
            Expression newProbeExpr = ctx.probeExpr.accept(ExpressionVisitors.EXPRESSION_MAP_REPLACER, replaceMap);
            ctxProjectProbeExpr = ctx.withNewProbeExpression(newProbeExpr);
        }
        return project.child().accept(this, ctxProjectProbeExpr);
    }

    @Override
    public Boolean visitPhysicalSetOperation(
            PhysicalSetOperation setOperation, PushDownContext ctx) {
        boolean pushedDown = false;
        if (setOperation.arity() > 0) {
            pushedDown = pushDownFilterToSetOperatorChild(setOperation, ctx, 0);
        }

        if (setOperation instanceof Union) {
            for (int i = 1; i < setOperation.arity(); i++) {
                // push down to the other children
                pushedDown |= pushDownFilterToSetOperatorChild(setOperation, ctx, i);
            }
        }
        return pushedDown;
    }

    private Boolean pushDownFilterToSetOperatorChild(PhysicalSetOperation setOperation,
            PushDownContext ctx, int childIdx) {
        Plan child = setOperation.child(childIdx);
        Map<Expression, Expression> replaceMap = Maps.newHashMap();

        List<NamedExpression> setOutputs = setOperation.getOutputs();
        for (int i = 0; i < setOutputs.size(); i++) {
            replaceMap.put(setOutputs.get(i).toSlot(),
                    setOperation.getRegularChildrenOutputs().get(childIdx).get(i));
        }
        if (!replaceMap.isEmpty()) {
            Expression newProbeExpr = ctx.probeExpr.accept(ExpressionVisitors.EXPRESSION_MAP_REPLACER,
                    replaceMap);
            PushDownContext childPushDownContext = ctx.withNewProbeExpression(newProbeExpr);
            return child.accept(this, childPushDownContext);
        }
        return false;
    }

    @Override
    public Boolean visitPhysicalCTEAnchor(PhysicalCTEAnchor<? extends Plan, ? extends Plan> anchor,
            PushDownContext ctx) {
        return false;
    }

    @Override
    public Boolean visitPhysicalCTEProducer(PhysicalCTEProducer<? extends Plan> anchor,
            PushDownContext ctx) {
        return false;
    }

    @Override
    public Boolean visitPhysicalAssertNumRows(
            PhysicalAssertNumRows<? extends Plan> assertNumRows, PushDownContext ctx) {
        // Filtering its input can hide a cardinality error or make a scalar subquery
        // synthesize a NULL row that did not exist before filtering.
        return false;
    }

    @Override
    public Boolean visitPhysicalTopN(PhysicalTopN<? extends Plan> topn, PushDownContext ctx) {
        if (topn.equals(ctx.topn)) {
            return topn.child().accept(this, ctx);
        }
        return false;
    }

    @Override
    public Boolean visitPhysicalRepeat(PhysicalRepeat<? extends Plan> repeat, PushDownContext ctx) {
        // Repeat erases grouping keys absent from a grouping set to NULL. Filtering those
        // keys before Repeat can discard rows that still contribute to the NULL group.
        if (!repeat.getCommonGroupingSetExpressions().containsAll(ctx.probeExpr.getInputSlots())) {
            return false;
        }
        return repeat.child().accept(this, ctx);
    }

    @Override
    public Boolean visitPhysicalWindow(PhysicalWindow<? extends Plan> window, PushDownContext ctx) {
        return false;
    }

    private PushDownContext adjustProbeExprNullableThroughOuterJoin(Plan leftChild, PushDownContext ctx) {
        Expression probeExpr = ctx.probeExpr;
        Map<Expression, Expression> replaceMap = Maps.newHashMap();
        boolean changed = false;
        for (Slot probSlot : probeExpr.getInputSlots()) {
            for (Slot childSlot : leftChild.getOutput()) {
                if (probSlot.getExprId().asInt() == childSlot.getExprId().asInt()
                        && probSlot.nullable() && !childSlot.nullable()) {
                    replaceMap.put(probSlot, new Nullable(childSlot));
                    changed = true;
                    break;
                }
            }
        }
        if (changed) {
            return ctx.withNewProbeExpression(ExpressionUtils.replace(probeExpr, replaceMap));
        }
        return ctx;
    }

    @Override
    public Boolean visitPhysicalHashJoin(PhysicalHashJoin<? extends Plan, ? extends Plan> join,
            PushDownContext ctx) {
        if (!canPushToJoinLeft(join.getJoinType(), ctx)) {
            return false;
        }
        if (join.left().getOutputSet().containsAll(ctx.probeExpr.getInputSlots())) {
            PushDownContext childPushDownContext = adjustProbeExprNullableThroughOuterJoin(join.left(), ctx);
            return join.left().accept(this, childPushDownContext);
        }
        if (join.right().getOutputSet().containsAll(ctx.probeExpr.getInputSlots())) {
            // expand expr to the other side of hash join condition:
            // T1 join T2 on T1.x = T2.y order by T2.y limit 10
            // we rewrite probeExpr from T2.y to T1.x and try to push T1.x to left side
            if (join.getJoinType().isRightSideNullable() && ctx.probeExpr.anyMatch(e ->
                    NullToNonNullFunction.canConvertNullToNonNull((Expression) e))) {
                return false;
            }
            for (Expression conj : join.getHashJoinConjuncts()) {
                if (ctx.probeExpr.equals(conj.child(1))) {
                    // push to left child. right child is blocking operator, do not need topn-filter
                    PushDownContext ctxOnLeftChild = ctx.withNewProbeExpression(conj.child(0));
                    if (!canPushToJoinLeft(join.getJoinType(), ctxOnLeftChild)) {
                        continue;
                    }
                    PushDownContext childPushDownContext = adjustProbeExprNullableThroughOuterJoin(join.left(),
                            ctxOnLeftChild);
                    return join.left().accept(this, childPushDownContext);
                }
            }
        }
        // topn key is combination of left and right
        // select * from (select T1.A+T2.B as x from T1 join T2) T3 order by x limit 1;
        return false;
    }

    @Override
    public Boolean visitPhysicalNestedLoopJoin(PhysicalNestedLoopJoin<? extends Plan, ? extends Plan> join,
            PushDownContext ctx) {
        if (!canPushToJoinLeft(join.getJoinType(), ctx)) {
            return false;
        }
        // push to left child. right child is blocking operator, do not need topn-filter
        if (join.left().getOutputSet().containsAll(ctx.probeExpr.getInputSlots())) {
            return join.left().accept(this, ctx);
        }
        return false;
    }

    private boolean canPushToJoinLeft(JoinType joinType, PushDownContext ctx) {
        if (ctx.nullsFirst && (joinType.isOuterJoin() || joinType.isAsofOuterJoin())) {
            // PushDownTopNThroughJoin already creates a child TopN for safe preserved-side pushdown.
            // Its filter is generated separately; the parent filter must not create leading NULL rows.
            return false;
        }
        // Filtering a left match may make a RIGHT/FULL join emit a new null-extended row.
        // NULLS LAST cannot protect expressions such as COALESCE that turn those NULLs into values.
        return !joinType.isLeftSideNullable()
                || !ctx.probeExpr.anyMatch(e -> NullToNonNullFunction.canConvertNullToNonNull((Expression) e));
    }

    @Override
    public Boolean visitPhysicalRelation(PhysicalRelation relation, PushDownContext ctx) {
        if (supportPhysicalRelations(relation) && relation.getOutputSet().containsAll(ctx.probeExpr.getInputSlots())) {
            // in ut, relation.getStats() may return null
            if (relation.getStats() == null || ConnectContext.get() == null
                    || ConnectContext.get().getSessionVariable() == null
                    || Math.max(relation.getStats().getRowCount(), 1)
                            * ConnectContext.get().getSessionVariable().topnFilterRatio > ctx.topn.getLimit()
                                    + ctx.topn.getOffset()) {
                topnFilterContext.addTopnFilter(ctx.topn, relation, ctx.probeExpr);
                return true;
            }
        }
        return false;
    }

    @Override
    public Boolean visitPhysicalLazyMaterializeOlapScan(PhysicalLazyMaterializeOlapScan lazyScan, PushDownContext ctx) {
        return visitPhysicalRelation(lazyScan, ctx);
    }

    private boolean supportPhysicalRelations(PhysicalRelation relation) {
        if (relation instanceof PhysicalOlapScan
                && ((PhysicalOlapScan) relation).getTable().hasRowTtl()) {
            return false;
        }
        return relation instanceof PhysicalOlapScan
                || relation instanceof PhysicalOdbcScan
                || relation instanceof PhysicalFileScan
                || relation instanceof PhysicalLazyMaterializeOlapScan;
    }
}
