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
import org.apache.doris.nereids.rules.Rule;
import org.apache.doris.nereids.rules.RuleType;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.Cast;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.Match;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.literal.Literal;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.logical.LogicalFilter;
import org.apache.doris.nereids.util.ExpressionUtils;

import java.util.List;

/**
 * Check match expression
 */
public class CheckMatchExpression extends OneRewriteRuleFactory {

    @Override
    public Rule build() {
        return logicalFilter(logicalOlapScan())
                .when(filter -> ExpressionUtils.containsTypes(filter.getExpressions(), Match.class))
                .then(this::checkChildren)
                .toRule(RuleType.CHECK_MATCH_EXPRESSION);
    }

    private Plan checkChildren(LogicalFilter<? extends Plan> filter) {
        List<Expression> expressions = filter.getExpressions();
        List<Match> matchExpressions = ExpressionUtils.collectToList(expressions, Match.class::isInstance);
        for (Match matchExpression : matchExpressions) {
            if (isValidForScan(matchExpression)) {
                continue;
            }
            SlotReference slotReference = getSlotFromSlotCastOrAliasChain(matchExpression.left());
            if (slotReference == null
                    || !(matchExpression.right() instanceof Literal)) {
                throw new AnalysisException(String.format("Only support match left operand is SlotRef,"
                        + " right operand is Literal. But meet expression %s", matchExpression));
            }
            throw new AnalysisException(String.format("VARIANT root column does not support MATCH predicates. "
                            + "Please query a subcolumn instead, for example %s['field'] MATCH 'xxx'",
                    slotReference.getName()));
        }
        return filter;
    }

    static boolean isValidForScan(Match match) {
        SlotReference slot = getSlotFromSlotCastOrAliasChain(match.left());
        return slot != null && match.right() instanceof Literal
                && (!Match.isVariantRootSlot(slot) || Match.hasVariantValuesIndex(match.left()));
    }

    static SlotReference getSlotFromSlotCastOrAliasChain(Expression expression) {
        Expression current = expression;
        while (current instanceof Cast || current instanceof Alias) {
            current = current.child(0);
        }
        return current instanceof SlotReference ? (SlotReference) current : null;
    }
}
