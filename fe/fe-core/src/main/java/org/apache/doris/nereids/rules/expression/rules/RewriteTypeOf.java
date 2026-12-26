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

package org.apache.doris.nereids.rules.expression.rules;

import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.rules.expression.ExpressionPatternMatcher;
import org.apache.doris.nereids.rules.expression.ExpressionPatternRuleFactory;
import org.apache.doris.nereids.rules.expression.ExpressionRuleType;
import org.apache.doris.nereids.rules.expression.check.CheckCast;
import org.apache.doris.nereids.trees.expressions.Cast;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.SubqueryExpr;
import org.apache.doris.nereids.trees.expressions.WindowExpression;
import org.apache.doris.nereids.trees.expressions.functions.agg.AggregateFunction;
import org.apache.doris.nereids.trees.expressions.functions.generator.TableGeneratingFunction;
import org.apache.doris.nereids.trees.expressions.functions.scalar.GroupingScalarFunction;
import org.apache.doris.nereids.trees.expressions.functions.scalar.TypeOf;
import org.apache.doris.nereids.trees.expressions.functions.window.WindowFunction;
import org.apache.doris.nereids.trees.expressions.literal.StringLiteral;
import org.apache.doris.nereids.trees.expressions.typecoercion.TypeCheckResult;
import org.apache.doris.nereids.types.AggStateType;
import org.apache.doris.qe.SessionVariable;

import com.google.common.collect.ImmutableList;

import java.util.List;

/** Rewrite typeof after analysis has completed. */
public class RewriteTypeOf implements ExpressionPatternRuleFactory {
    public static final RewriteTypeOf INSTANCE = new RewriteTypeOf();

    @Override
    public List<ExpressionPatternMatcher<? extends Expression>> buildRules() {
        return ImmutableList.of(
                matchesType(TypeOf.class)
                        .when(RewriteTypeOf::canRewrite)
                        .then(RewriteTypeOf::rewrite)
                        .toRule(ExpressionRuleType.REWRITE_TYPE_OF)
        );
    }

    /** Return true when lowering typeof cannot hide unresolved or plan-level expressions. */
    public static boolean canRewrite(TypeOf typeOf) {
        Expression child = typeOf.child();
        return !child.hasUnbound() && !child.containsType(
                AggregateFunction.class,
                WindowExpression.class,
                WindowFunction.class,
                TableGeneratingFunction.class,
                GroupingScalarFunction.class,
                SubqueryExpr.class);
    }

    /** Validate nested casts within a typeof argument before erasing the subtree. */
    public static void validateCasts(Expression expression) {
        if (expression instanceof Cast) {
            Cast cast = (Cast) expression;
            Cast converted = cast;
            if (cast.child().getDataType() instanceof AggStateType
                    && cast.getDataType() instanceof AggStateType
                    && CheckCast.checkWithLooseAggState(
                            cast.child().getDataType(), cast.getDataType(),
                            SessionVariable.enableStrictCast())) {
                converted = ConvertAggStateCast.convert(cast);
            }
            CheckCast.validate(converted);
            validateCasts(converted.child());
            return;
        }
        for (Expression child : expression.children()) {
            validateCasts(child);
        }
    }

    /** Validate a typeof call and lower it to its static type-name literal. */
    public static StringLiteral rewrite(TypeOf typeOf) {
        Expression child = typeOf.child();
        TypeCheckResult typeCheckResult = child.checkInputDataTypes();
        if (typeCheckResult.failed()) {
            throw new AnalysisException(typeCheckResult.getMessage());
        }
        validateCasts(child);
        return new StringLiteral(TypeOf.typeName(child.getDataType()));
    }
}
