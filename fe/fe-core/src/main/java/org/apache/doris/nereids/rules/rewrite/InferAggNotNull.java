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

import org.apache.doris.nereids.CascadesContext;
import org.apache.doris.nereids.rules.Rule;
import org.apache.doris.nereids.rules.RuleType;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.Not;
import org.apache.doris.nereids.trees.expressions.functions.agg.AggregateFunction;
import org.apache.doris.nereids.trees.expressions.functions.agg.NullIgnoringAggregateFunction;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.algebra.Filter;
import org.apache.doris.nereids.trees.plans.logical.LogicalAggregate;
import org.apache.doris.nereids.trees.plans.logical.LogicalFilter;
import org.apache.doris.nereids.util.ExpressionUtils;

import com.google.common.collect.ImmutableSet;

import java.util.Collections;
import java.util.HashSet;
import java.util.Set;

/** Infer not-null predicates from null-ignoring global aggregate arguments. */
public class InferAggNotNull extends OneRewriteRuleFactory {
    @Override
    public Rule build() {
        return logicalAggregate()
                .when(agg -> agg.getGroupByExpressions().size() == 0)
                .thenApply(ctx -> {
                    LogicalAggregate<Plan> agg = ctx.root;
                    Set<AggregateFunction> aggregateFunctions = agg.getAggregateFunctions();
                    Set<Expression> isNotNulls = inferCommonNotNulls(aggregateFunctions, ctx.cascadesContext);
                    // Read every filter in the chain right under the aggregate, not only the first one. This
                    // rule puts what it generates into a filter of its own on top, and that filter hides the
                    // ones below it: reading only the first, the rule would generate again, on every pass, a
                    // not-null that a lower filter holds. This rule leaves the filters below unchanged, so none
                    // of them holds a not-null generated here, and InferFilterNotNull, which skips a filter that
                    // holds a generated not-null, still infers from the written filter under this rule's one
                    // (EliminateAggCaseWhen puts the conditions of all levels of a nested CASE into one filter).
                    ImmutableSet.Builder<Expression> predicatesBuilder = ImmutableSet.builder();
                    for (Plan child = agg.child(); child instanceof Filter; child = child.child(0)) {
                        predicatesBuilder.addAll(((Filter) child).getConjuncts());
                    }
                    Set<Expression> predicates = predicatesBuilder.build();
                    ImmutableSet.Builder<Expression> needGenerateNotNullsBuilder = ImmutableSet.builder();
                    for (Expression isNotNull : isNotNulls) {
                        if (!predicates.contains(isNotNull)) {
                            isNotNull = ((Not) isNotNull).withGeneratedIsNotNull(true);
                            if (!predicates.contains(isNotNull)) {
                                needGenerateNotNullsBuilder.add(isNotNull);
                            }
                        }
                    }
                    Set<Expression> needGenerateNotNulls = needGenerateNotNullsBuilder.build();
                    if (needGenerateNotNulls.isEmpty()) {
                        return null;
                    }
                    // A new filter, not PlanUtils.filter: that helper merges the predicates into a filter directly
                    // below, and InferFilterNotNull, which runs next in the same batch, skips a filter that holds a
                    // generated not-null, so the conjuncts of that filter would no longer be inferred from.
                    return agg.withChildren(new LogicalFilter<>(needGenerateNotNulls, agg.child()));
                }).toRule(RuleType.INFER_AGG_NOT_NULL);
    }

    private Set<Expression> inferCommonNotNulls(
            Set<AggregateFunction> aggregateFunctions, CascadesContext cascadesContext) {
        if (aggregateFunctions.isEmpty()) {
            return Collections.emptySet();
        }
        for (AggregateFunction aggregateFunction : aggregateFunctions) {
            if (!canInferFunctionNotNull(aggregateFunction)) {
                return Collections.emptySet();
            }
        }
        Set<Expression> commonNotNulls = null;
        for (AggregateFunction aggregateFunction : aggregateFunctions) {
            Set<Expression> functionNotNulls = inferFunctionNotNulls(aggregateFunction, cascadesContext);
            if (functionNotNulls.isEmpty()) {
                return Collections.emptySet();
            }
            if (commonNotNulls == null) {
                commonNotNulls = new HashSet<>(functionNotNulls);
            } else {
                commonNotNulls.retainAll(functionNotNulls);
                if (commonNotNulls.isEmpty()) {
                    return Collections.emptySet();
                }
            }
        }
        return commonNotNulls == null ? Collections.emptySet() : commonNotNulls;
    }

    private Set<Expression> inferFunctionNotNulls(
            AggregateFunction aggregateFunction, CascadesContext cascadesContext) {
        return ExpressionUtils.inferNotNullForNullIgnoringAggregate(
                ImmutableSet.copyOf(aggregateFunction.children()), cascadesContext);
    }

    private boolean canInferFunctionNotNull(AggregateFunction aggregateFunction) {
        return aggregateFunction instanceof NullIgnoringAggregateFunction
                && !aggregateFunction.children().isEmpty();
    }

}
