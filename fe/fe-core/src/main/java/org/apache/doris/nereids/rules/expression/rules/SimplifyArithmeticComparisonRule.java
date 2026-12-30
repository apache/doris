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

import org.apache.doris.nereids.rules.expression.ExpressionPatternMatcher;
import org.apache.doris.nereids.rules.expression.ExpressionPatternRuleFactory;
import org.apache.doris.nereids.rules.expression.ExpressionRewriteContext;
import org.apache.doris.nereids.rules.expression.ExpressionRuleType;
import org.apache.doris.nereids.trees.expressions.Add;
import org.apache.doris.nereids.trees.expressions.ComparisonPredicate;
import org.apache.doris.nereids.trees.expressions.Divide;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.Multiply;
import org.apache.doris.nereids.trees.expressions.Subtract;
import org.apache.doris.nereids.trees.expressions.functions.BoundFunction;
import org.apache.doris.nereids.trees.expressions.functions.DateAddSubRearrangeable;
import org.apache.doris.nereids.trees.expressions.functions.scalar.DaysAdd;
import org.apache.doris.nereids.trees.expressions.functions.scalar.DaysSub;
import org.apache.doris.nereids.trees.expressions.functions.scalar.HoursAdd;
import org.apache.doris.nereids.trees.expressions.functions.scalar.HoursSub;
import org.apache.doris.nereids.trees.expressions.functions.scalar.MinutesAdd;
import org.apache.doris.nereids.trees.expressions.functions.scalar.MinutesSub;
import org.apache.doris.nereids.trees.expressions.functions.scalar.SecondsAdd;
import org.apache.doris.nereids.trees.expressions.functions.scalar.SecondsSub;
import org.apache.doris.nereids.trees.expressions.functions.scalar.WeeksAdd;
import org.apache.doris.nereids.trees.expressions.functions.scalar.WeeksSub;
import org.apache.doris.nereids.trees.expressions.literal.ComparableLiteral;
import org.apache.doris.nereids.trees.expressions.literal.DateLiteral;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLiteral;
import org.apache.doris.nereids.trees.expressions.literal.Literal;
import org.apache.doris.nereids.util.TypeCoercionUtils;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;

import java.util.Arrays;
import java.util.List;
import java.util.Map;
import javax.annotation.Nullable;

/**
 * Simplify arithmetic comparison rule.
 * a + 1 > 1 => a > 0
 * a / -2 > 1 => a < -2
 */
public class SimplifyArithmeticComparisonRule implements ExpressionPatternRuleFactory {
    public static SimplifyArithmeticComparisonRule INSTANCE = new SimplifyArithmeticComparisonRule();

    // don't rearrange multiplication because divide may loss precision
    private static final Map<Class<? extends Expression>, Class<? extends Expression>> REARRANGEMENT_MAP = ImmutableMap
            .<Class<? extends Expression>, Class<? extends Expression>>builder()
            .put(Add.class, Subtract.class)
            .put(Subtract.class, Add.class)
            .put(Divide.class, Multiply.class)
            // ATTN: YearsAdd, MonthsAdd can not reverse
            //       for example, months_add(date '2024-01-31', 1) = date '2024-02-29' can not reverse to
            //       date '2024-01-31' = months_sub(date '2024-02-29', 1)
            .put(WeeksSub.class, WeeksAdd.class)
            .put(WeeksAdd.class, WeeksSub.class)
            .put(DaysSub.class, DaysAdd.class)
            .put(DaysAdd.class, DaysSub.class)
            .put(HoursSub.class, HoursAdd.class)
            .put(HoursAdd.class, HoursSub.class)
            .put(MinutesSub.class, MinutesAdd.class)
            .put(MinutesAdd.class, MinutesSub.class)
            .put(SecondsSub.class, SecondsAdd.class)
            .put(SecondsAdd.class, SecondsSub.class)
            .build();

    @Override
    public List<ExpressionPatternMatcher<? extends Expression>> buildRules() {
        return ImmutableList.of(
                matchesType(ComparisonPredicate.class)
                        .thenApply(ctx -> simplify(ctx.expr, ctx.rewriteContext))
                        .toRule(ExpressionRuleType.SIMPLIFY_ARITHMETIC_COMPARISON)
        );
    }

    /** Without a planner context (statistics only), evaluate constants locally on the FE. */
    public static Expression simplify(ComparisonPredicate comparison, @Nullable ExpressionRewriteContext context) {
        // For WHERE k+2<10 the estimate can use k<8. Keep the original operands in the frozen SQL.
        if (!couldRearrange(comparison)) {
            return comparison;
        }
        ComparisonPredicate newComparison = normalize(comparison);
        if (newComparison == null) {
            return comparison;
        }
        try {
            List<Expression> children = tryRearrangeChildren(newComparison.left(), newComparison.right(), context);
            if (children == null) {
                return comparison;
            }
            newComparison = (ComparisonPredicate) simplify(
                    (ComparisonPredicate) newComparison.withChildren(children), context);
            return TypeCoercionUtils.processComparisonPredicate(newComparison);
        } catch (Exception e) {
            return comparison;
        }
    }

    private static boolean couldRearrange(ComparisonPredicate cmp) {
        if (!REARRANGEMENT_MAP.containsKey(cmp.left().getClass()) || cmp.left().isConstant()) {
            return false;
        }

        // Date functions must opt in to exact inverse comparisons for their bound input domain.
        // Monotonicity alone proves neither invertibility nor preservation of range errors.
        if (cmp.left() instanceof BoundFunction
                && (!(cmp.left() instanceof DateAddSubRearrangeable)
                    || !((DateAddSubRearrangeable) cmp.left()).canRearrangeComparison())) {
            return false;
        }

        for (Expression child : cmp.left().children()) {
            if (child.isConstant()) {
                return true;
            }
        }
        return false;
    }

    private static @Nullable List<Expression> tryRearrangeChildren(Expression left, Expression right,
            @Nullable ExpressionRewriteContext context) throws Exception {
        if (!left.child(1).isConstant()) {
            throw new RuntimeException(String.format("Expected literal when arranging children for Expr %s", left));
        }
        // For WHERE k+(1+2)<10, obtain the offset 3 locally when costing without a planner.
        ComparableLiteral leftLiteral = (ComparableLiteral) (context == null
                ? FoldConstantRuleOnFE.evaluateWithoutContext(left.child(1))
                : FoldConstantRule.evaluate(left.child(1), context));
        Expression leftExpr = left.child(0);

        Class<? extends Expression> oppositeOperator = REARRANGEMENT_MAP.get(left.getClass());
        Expression newChild = oppositeOperator.getConstructor(Expression.class, Expression.class)
                .newInstance(right, leftLiteral);

        if (newChild instanceof BoundFunction) {
            // Date arithmetic has a finite range. For example, days_sub(d, 1) < MAX must not
            // become d < days_add(MAX, 1). Check the inverse on FE before accepting the rewrite.
            // NULL and expressions that cannot fold are not valid date boundaries. This also
            // excludes a boundary supplied by a column, which can contain MAX at execution time.
            // For DAYS_ADD(d,1)<DATE '2024-01-02', the estimate also needs a bound and folded
            // DAYS_SUB(DATE '2024-01-02',1) before it can use d<DATE '2024-01-01'.
            newChild = TypeCoercionUtils.processBoundFunction((BoundFunction) newChild);
            newChild = context == null ? FoldConstantRuleOnFE.evaluateWithoutContext(newChild)
                    : FoldConstantRuleOnFE.evaluate(newChild, context);
            if (!(newChild instanceof DateLiteral)) {
                return null;
            }
        }

        if (left instanceof Divide && leftLiteral.compareTo(new IntegerLiteral(0)) < 0) {
            // Multiplying by a negative number will change the operator.
            return Arrays.asList(newChild, leftExpr);
        }
        return Arrays.asList(leftExpr, newChild);
    }

    // Ensure that the second child must be Literal, such as
    private static @Nullable ComparisonPredicate normalize(ComparisonPredicate comparison) {
        Expression left = comparison.left();
        Expression leftRight = left.child(1);
        if (leftRight instanceof Literal) {
            return comparison;
        }
        if (left instanceof Add) {
            // 1 + a > 1 => a + 1 > 1
            Expression newLeft = left.withChildren(leftRight, left.child(0));
            return (ComparisonPredicate) comparison.withChildren(newLeft, comparison.right());
        } else if (left instanceof Subtract) {
            // 1 - a > 1 => a + 1 < 1
            Expression newLeft = left.child(0);
            Expression newRight = new Add(leftRight, comparison.right());
            comparison = (ComparisonPredicate) comparison.withChildren(newLeft, newRight);
            return comparison.commute();
        } else {
            // Don't normalize division/multiplication because the slot sign is undecided.
            return null;
        }
    }
}
