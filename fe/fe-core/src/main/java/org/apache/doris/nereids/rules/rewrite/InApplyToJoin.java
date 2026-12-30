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

import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.hint.DistributeHint;
import org.apache.doris.nereids.rules.Rule;
import org.apache.doris.nereids.rules.RuleType;
import org.apache.doris.nereids.spm.SPMOptimizer;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.And;
import org.apache.doris.nereids.trees.expressions.EqualTo;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.GreaterThanEqual;
import org.apache.doris.nereids.trees.expressions.IsNull;
import org.apache.doris.nereids.trees.expressions.LessThan;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.Not;
import org.apache.doris.nereids.trees.expressions.NullSafeEqual;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.functions.agg.BitmapUnion;
import org.apache.doris.nereids.trees.expressions.functions.scalar.BitmapContains;
import org.apache.doris.nereids.trees.expressions.functions.scalar.If;
import org.apache.doris.nereids.trees.expressions.literal.BigIntLiteral;
import org.apache.doris.nereids.trees.expressions.literal.BooleanLiteral;
import org.apache.doris.nereids.trees.plans.DistributeType;
import org.apache.doris.nereids.trees.plans.JoinType;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.logical.LogicalAggregate;
import org.apache.doris.nereids.trees.plans.logical.LogicalApply;
import org.apache.doris.nereids.trees.plans.logical.LogicalJoin;
import org.apache.doris.nereids.trees.plans.logical.LogicalProject;
import org.apache.doris.nereids.util.ExpressionUtils;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.Lists;

import java.util.List;

/**
 * Convert InApply to LogicalJoin.
 * <p>
 * Not In -> NULL_AWARE_LEFT_ANTI_JOIN
 * In -> LEFT_SEMI_JOIN
 */
public class InApplyToJoin extends OneRewriteRuleFactory {
    @Override
    public Rule build() {
        return logicalApply().when(LogicalApply::isIn).then(apply -> {
            if (needBitmapUnion(apply)) {
                if (apply.isCorrelated()) {
                    throw new AnalysisException("In bitmap does not support correlated subquery");
                }
                /*
                case 1: in
                select t1.k1 from bigtable t1 where t1.k1 in (select t2.k2 from bitmap_table t2);
                =>
                select t1.k1 from bigtable t1 where t1.k1 in (select bitmap_union(k2) from bitmap_table t2);
                =>
                select t1.k1 from bigtable t1 left semi join (select bitmap_union(k2) x from bitmap_table ) t2
                on t1.k1 >= 0 and bitmap_contains(x, if(t1.k1 < 0, 0, t1.k1));

                case 2: not in
                select t1.k1 from bigtable t1 where t1.k1 not in (select t2.k2 from bitmap_table t2);
                =>
                select t1.k1 from bigtable t1 where t1.k1 not in (select bitmap_union(k2) from bitmap_table t2);
                =>
                select t1.k1 from bigtable t1 left semi join (select bitmap_union(k2) x from bitmap_table ) t2
                on not (t1.k1 >= 0 and bitmap_contains(x, if(t1.k1 < 0, 0, t1.k1)));
                 */
                List<Expression> groupExpressions = ImmutableList.of();
                Expression bitmapCol = apply.right().getOutput().get(0);
                BitmapUnion union = new BitmapUnion(bitmapCol);
                Alias alias = new Alias(union);
                List<NamedExpression> outputExpressions = Lists.newArrayList(alias);

                LogicalAggregate agg = new LogicalAggregate(groupExpressions, outputExpressions, apply.right());
                Expression compareExpr = apply.getCompareExpr().get();
                Plan left = apply.left();
                // The guard and the lookup share one probe value. Materialize expressions such as
                // cast(rand() * 2 as bigint) - 1 once, so the two checks cannot see different values.
                if (!(compareExpr instanceof Slot)) {
                    Alias probe = new Alias(compareExpr);
                    left = new LogicalProject<>(ImmutableList.<NamedExpression>builder()
                            .addAll(left.getOutput()).add(probe).build(), left);
                    compareExpr = probe.toSlot();
                }
                BigIntLiteral zero = new BigIntLiteral(0);
                // IN accepts signed probes, but direct bitmap_contains rejects negative elements.
                // Clamp before the call: AND does not guarantee short-circuit evaluation. The guard
                // prevents -1 from matching bitmap element 0. Keep NULL in the IF's else branch.
                Expression safeProbe = new If(new LessThan(compareExpr, zero), zero, compareExpr);
                Expression expr = new And(new GreaterThanEqual(compareExpr, zero),
                        new BitmapContains(agg.getOutput().get(0), safeProbe));
                if (apply.isNot()) {
                    expr = new Not(expr);
                }
                LogicalJoin<Plan, Plan> join = new LogicalJoin<>(JoinType.LEFT_SEMI_JOIN, Lists.newArrayList(),
                        Lists.newArrayList(expr),
                        new DistributeHint(DistributeType.NONE),
                        apply.getMarkJoinSlotReference(),
                        left, agg, null);
                // Remove the temporary probe slot while preserving the mark slot, when present.
                return new LogicalProject<>(ImmutableList.copyOf(apply.getOutput()), join);
            }

            // WHERE k NOT IN (SELECT CAST(COALESCE(v,1) AS TINYINT) FROM b) can encounter
            // NULL after 1 becomes 200. Keep NULL-aware semantics even if v and 1 fit at capture.
            // An implicit conversion may make the predicate nullable after substitution.
            boolean capture = SPMOptimizer.isCaptureInProgress();
            Expression left = apply.getCompareExpr().get();
            // TODO: trick here, because when deep copy logical plan the apply right child
            //  is not same with query plan in subquery expr, since the scan node copy twice
            Expression right = apply.getSubqueryOutput();
            // SELECT RAND() IN (SELECT v FROM b) FROM a must draw just once per a row.
            // Materialize the probe before joining so repeated comparisons see the same value.
            Plan probeInput = apply.left();
            boolean materializeProbe = apply.isMarkJoin() && left.containsVolatileExpression();
            if (materializeProbe) {
                Alias probe = new Alias(left);
                probeInput = new LogicalProject<>(ImmutableList.<NamedExpression>builder()
                        .addAll(probeInput.getOutput()).add(probe).build(), probeInput);
                left = probe.toSlot();
            }
            Expression comparison = new EqualTo(left, right);
            boolean mayBeNull = capture || comparison.nullable();
            if (apply.isMarkJoin()) {
                List<Expression> joinConjuncts = apply.getCorrelationFilter().isPresent()
                        ? ExpressionUtils.extractConjunction(apply.getCorrelationFilter().get())
                        : Lists.newArrayList();
                // SELECT k IN (SELECT v FROM b) FROM a must distinguish a miss with b.v=NULL
                // from FALSE. Keep the comparison in MARK when the distinction is observable.
                List<Expression> markConjuncts = Lists.newArrayList(comparison);
                if (!mayBeNull || (apply.isMarkJoinSlotNotNull() && !apply.isNot())) {
                    // we can merge mark conjuncts with hash conjuncts in 2 scenarios
                    // 1. the mark join predicate is not nullable, so no null value would be produced
                    // 2. semi join with non-nullable mark slot.
                    // because semi join only care about mark slot with true value and discard false and null
                    // it's safe the use false instead of null in this case
                    joinConjuncts.addAll(markConjuncts);
                    markConjuncts.clear();
                }
                LogicalJoin<Plan, Plan> join = new LogicalJoin<>(
                        apply.isNot() ? JoinType.LEFT_ANTI_JOIN : JoinType.LEFT_SEMI_JOIN,
                        Lists.newArrayList(), joinConjuncts, markConjuncts,
                        new DistributeHint(DistributeType.NONE), apply.getMarkJoinSlotReference(),
                        probeInput, apply.right(), null);
                // SELECT RAND() IN (SELECT v FROM b) exposes only the mark. Hide the extra probe slot.
                return materializeProbe ? new LogicalProject<>(ImmutableList.copyOf(apply.getOutput()), join) : join;
            } else {
                Expression predicate = comparison;
                // WHERE a.k NOT IN (SELECT b.k FROM b WHERE b.g=a.g OR TRUE) can lose its filter
                // but retain the correlation slot. Decide both predicate and join type from the surviving filter.
                boolean effectivelyCorrelated = apply.isCorrelated() && apply.getCorrelationFilter().isPresent();
                if (effectivelyCorrelated) {
                    if (apply.isNot()) {
                        // For a.k NOT IN (SELECT b.k FROM b WHERE b.g=a.g), a same-group NULL must
                        // block a.k. Test whether the rebound equality is anything other than FALSE,
                        // so a NULL introduced by the caller's implicit conversion also blocks it.
                        predicate = capture
                                ? new Not(new NullSafeEqual(comparison, BooleanLiteral.FALSE))
                                : ExpressionUtils.or(comparison, new IsNull(left), new IsNull(right));
                    }
                    predicate = ExpressionUtils.and(predicate, apply.getCorrelationFilter().get());
                }

                List<Expression> conjuncts = ExpressionUtils.extractConjunction(predicate);
                if (apply.isNot()) {
                    // For WHERE k NOT IN (SELECT v FROM b), one NULL in b can disqualify every
                    // unmatched k. An ordinary anti join would return those rows.
                    return new LogicalJoin<>(
                            mayBeNull && !effectivelyCorrelated
                                    ? JoinType.NULL_AWARE_LEFT_ANTI_JOIN
                                    : JoinType.LEFT_ANTI_JOIN,
                            Lists.newArrayList(), conjuncts, new DistributeHint(DistributeType.NONE),
                            apply.getMarkJoinSlotReference(), apply.children(), null);
                } else {
                    return new LogicalJoin<>(JoinType.LEFT_SEMI_JOIN, Lists.newArrayList(),
                            conjuncts,
                            new DistributeHint(DistributeType.NONE), apply.getMarkJoinSlotReference(),
                            apply.children(), null);
                }
            }
        }).toRule(RuleType.IN_APPLY_TO_JOIN);
    }

    private boolean needBitmapUnion(LogicalApply<Plan, Plan> apply) {
        return apply.right().getOutput().get(0).getDataType().isBitmapType()
                && !apply.getCompareExpr().get().getDataType().isBitmapType();
    }
}
