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
import org.apache.doris.nereids.annotation.DependsRules;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.rules.Rule;
import org.apache.doris.nereids.rules.RuleType;
import org.apache.doris.nereids.trees.expressions.EqualPredicate;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.plans.JoinType;
import org.apache.doris.nereids.trees.plans.logical.LogicalJoin;
import org.apache.doris.nereids.util.ExpressionUtils;
import org.apache.doris.nereids.util.JoinUtils;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.Streams;

import java.util.List;
import java.util.Set;

/**
 * this rule aims to find a conjunct list from on clause expression, which could
 * be used to build hash-table.
 * <p>
 * For example:
 * A join B on A.x=B.x and A.y>1 and A.x+1=B.x+B.y and A.z=B.z+A.x and (A.z=B.z or A.x=B.x)
 * {A.x=B.x, A.x+1=B.x+B.y} could be used to build hash table,
 * but {A.y>1, A.z=B.z+A.z, (A.z=B.z or A.x=B.x)} are not.
 * <p>
 * CAUTION:
 * This rule must be applied after BindSlotReference
 */
@DependsRules({
    PushFilterInsideJoin.class
})
public class FindHashConditionForJoin extends OneRewriteRuleFactory {
    @Override
    public Rule build() {
        return logicalJoin().then(join -> {
            List<Slot> leftSlots = join.left().getOutput();
            List<Slot> rightSlots = join.right().getOutput();
            Pair<List<Expression>, List<Expression>> pair = JoinUtils.extractExpressionForHashTable(leftSlots,
                    rightSlots, join.getOtherJoinConjuncts());

            List<Expression> extractedHashJoinConjuncts = pair.first;
            List<Expression> remainedNonHashJoinConjuncts = pair.second;
            // For SELECT k IN (SELECT k FROM b) FROM a the only equality can be a MARK key.
            // Validate it even when ON contributes no new hash key.
            JoinType joinType = join.getJoinType();
            if (extractedHashJoinConjuncts.isEmpty() && !joinType.isNullAwareLeftAntiJoin()
                    && !join.isMarkJoin()) {
                return join;
            }
            List<Expression> combinedHashJoinConjuncts = Streams
                    .concat(join.getHashJoinConjuncts().stream(),
                            extractedHashJoinConjuncts.stream())
                    .distinct()
                    .collect(ImmutableList.toImmutableList());
            // WHERE a.k NOT IN (SELECT b.k FROM b) needs one NULL-aware hash comparison.
            // Reject a written LEFT NULL_AWARE ANTI JOIN with ON a.k=b.k AND a.g=b.g.
            if (joinType.isNullAwareLeftAntiJoin() && combinedHashJoinConjuncts.size() > 1) {
                throw new AnalysisException("NULL_AWARE ANTI JOIN supports only one hash equality");
            }
            List<Expression> markKeys = join.getMarkJoinConjuncts();
            // SELECT m FROM a LEFT SEMI MARK JOIN b MARK_CONDITION(a.k=b.k) MARK_SLOT m ON TRUE
            // needs one build key and one probe key when no ordinary hash key is available.
            if (combinedHashJoinConjuncts.isEmpty() && !markKeys.isEmpty()
                    && markKeys.get(0) instanceof EqualPredicate
                    && (markKeys.size() != 1
                        || (JoinUtils.extractExpressionForHashTable(leftSlots, rightSlots, markKeys)
                                .first.size() != 1
                            && !isConstantMarkKey((EqualPredicate) markKeys.get(0),
                                    join.left().getOutputSet(), join.right().getOutputSet())))) {
                throw new AnalysisException("MARK-only hash join supports only one cross-input equality");
            }
            if (extractedHashJoinConjuncts.isEmpty()) {
                return join;
            }
            if (joinType == JoinType.CROSS_JOIN && !combinedHashJoinConjuncts.isEmpty()) {
                joinType = JoinType.INNER_JOIN;
            }
            return new LogicalJoin<>(joinType,
                    combinedHashJoinConjuncts,
                    remainedNonHashJoinConjuncts,
                    join.getMarkJoinConjuncts(),
                    join.getDistributeHint(),
                    join.getMarkJoinSlotReference(),
                    join.children(), join.getJoinReorderContext());
        }).toRule(RuleType.FIND_HASH_CONDITION_FOR_JOIN);
    }

    /** IN-to-MARK can generate constant keys on either or both sides of the equality. */
    private static boolean isConstantMarkKey(EqualPredicate equality, Set<Slot> leftSlots, Set<Slot> rightSlots) {
        // SELECT 1 IN (SELECT k FROM b) FROM a can produce b.k=1 after propagation.
        // Orient it as probe 1 and build b.k before checking the slots of each input.
        EqualPredicate ordered = JoinUtils.swapEqualToForChildrenOrder(equality, leftSlots);
        boolean constantProbe = ExpressionUtils.isUnparameterizedConstant(ordered.left());
        boolean constantBuild = ExpressionUtils.isUnparameterizedConstant(ordered.right());
        return (constantProbe || constantBuild) && !ordered.containsVolatileExpression()
                && (constantProbe || (!ordered.left().getInputSlots().isEmpty()
                        && leftSlots.containsAll(ordered.left().getInputSlots())))
                && (constantBuild || (!ordered.right().getInputSlots().isEmpty()
                        && rightSlots.containsAll(ordered.right().getInputSlots())));
    }
}
