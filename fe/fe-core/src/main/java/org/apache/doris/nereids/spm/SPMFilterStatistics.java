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

package org.apache.doris.nereids.spm;

import org.apache.doris.nereids.exceptions.NotSupportedException;
import org.apache.doris.nereids.rules.RuleType;
import org.apache.doris.nereids.rules.expression.ExpressionRuleType;
import org.apache.doris.nereids.rules.expression.rules.AddMinMax;
import org.apache.doris.nereids.rules.expression.rules.CaseWhenToCompoundPredicate;
import org.apache.doris.nereids.rules.expression.rules.CaseWhenToIf;
import org.apache.doris.nereids.rules.expression.rules.DateFunctionRewrite;
import org.apache.doris.nereids.rules.expression.rules.ExtractCommonFactorRule;
import org.apache.doris.nereids.rules.expression.rules.InPredicateDedup;
import org.apache.doris.nereids.rules.expression.rules.LikeToEqualRewrite;
import org.apache.doris.nereids.rules.expression.rules.OrToIn;
import org.apache.doris.nereids.rules.expression.rules.SimplifyArithmeticComparisonRule;
import org.apache.doris.nereids.rules.expression.rules.SimplifyArithmeticRule;
import org.apache.doris.nereids.rules.expression.rules.SimplifyComparisonPredicate;
import org.apache.doris.nereids.rules.expression.rules.SimplifyRange;
import org.apache.doris.nereids.spm.placeholder.SpmConstList;
import org.apache.doris.nereids.spm.placeholder.SpmConstVar;
import org.apache.doris.nereids.trees.expressions.And;
import org.apache.doris.nereids.trees.expressions.BinaryArithmetic;
import org.apache.doris.nereids.trees.expressions.CaseWhen;
import org.apache.doris.nereids.trees.expressions.Cast;
import org.apache.doris.nereids.trees.expressions.ComparisonPredicate;
import org.apache.doris.nereids.trees.expressions.CompoundPredicate;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.InPredicate;
import org.apache.doris.nereids.trees.expressions.Like;
import org.apache.doris.nereids.trees.expressions.Or;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.functions.NoneMovableFunction;
import org.apache.doris.nereids.trees.expressions.functions.PropagateNullable;
import org.apache.doris.nereids.trees.expressions.functions.RequiresShortCircuitEvaluation;
import org.apache.doris.nereids.trees.expressions.functions.Udf;
import org.apache.doris.nereids.trees.expressions.functions.scalar.If;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ScalarFunction;
import org.apache.doris.nereids.trees.expressions.literal.Literal;
import org.apache.doris.nereids.trees.expressions.literal.NullLiteral;
import org.apache.doris.nereids.trees.expressions.literal.VarcharLiteral;
import org.apache.doris.nereids.types.DataType;
import org.apache.doris.nereids.util.ExpressionUtils;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.SessionVariable;

import java.util.ArrayList;
import java.util.BitSet;
import java.util.List;

/** A temporary predicate for selectivity estimation. Never install it in the memo or the frozen plan. */
public final class SPMFilterStatistics {
    private final BitSet disabled;
    private final boolean fold;

    private SPMFilterStatistics(SessionVariable session) {
        // Read the session mask before the additional, capture-only expression restrictions.
        disabled = session == null ? new BitSet() : session.getDisableNereidsExpressionRules();
        fold = enabled(ExpressionRuleType.FOLD_CONSTANT_ON_FE)
                && (session == null || !session.isDebugSkipFoldConstant());
    }

    private boolean enabled(ExpressionRuleType rule) {
        return !disabled.get(rule.type());
    }

    /** Let the ordinary estimator see literals, including hot values and individual IN options. */
    public static Expression forEstimation(Expression predicate) {
        if (!SPMOptimizer.isCaptureInProgress()
                || !predicate.containsType(SpmConstVar.class, SpmConstList.class)) {
            return predicate;
        }
        ConnectContext ctx = ConnectContext.get();
        SessionVariable session = ctx == null ? null : ctx.getSessionVariable();
        SPMFilterStatistics copy = new SPMFilterStatistics(session);
        return copy.normalizeDisjunction(copy.restoreFilter(predicate), session);
    }

    private Expression restoreFilter(Expression predicate) {
        if (!fold || !enabled(ExpressionRuleType.PUSH_INTO_CASE_WHEN_BRANCH)
                || !enabled(ExpressionRuleType.IF_TO_COMPOUND_PREDICATE)
                || !predicate.containsType(CaseWhen.class, If.class)) {
            return restore(predicate);
        }
        // Only a filter conjunct can treat UNKNOWN as FALSE. Combine all bounds before estimating.
        List<Expression> conjuncts = new ArrayList<>();
        for (Expression conjunct : ExpressionUtils.extractConjunction(predicate)) {
            conjuncts.addAll(ExpressionUtils.extractConjunction(expandConditional(conjunct)));
        }
        Expression restored = restore(ExpressionUtils.and(conjuncts));
        // Distinct markers can restore to the same guard. Range inference skips scalar functions
        // (e.g. ABS), so remove duplicates even when that rule cannot simplify the conjunction.
        return restored instanceof And ? ExpressionUtils.and(restored.children()) : restored;
    }

    private Expression expandConditional(Expression predicate) {
        if (!(predicate instanceof ComparisonPredicate && predicate instanceof PropagateNullable)
                || predicate.containsVolatileOrNoneMovableExpression()) {
            return predicate;
        }
        for (int i = 0; i < 2; i++) {
            Expression branch = predicate.child(i);
            if (branch instanceof CaseWhen && enabled(ExpressionRuleType.CASE_WHEN_TO_IF)) {
                branch = CaseWhenToIf.rewrite((CaseWhen) branch);
            }
            if (!(branch instanceof If) || branch instanceof RequiresShortCircuitEvaluation) {
                continue;
            }
            If conditional = (If) branch;
            // Push only the comparison. A strict comparison with NULL is NULL without evaluating
            // either arm. In particular, never run the general branch folder on an unselected arm.
            if (!isNullBranch(conditional.getFalseValue())
                    || !(restore(predicate.child(1 - i)) instanceof Literal)
                    || conditional.getTrueValue().anyMatch(node -> node instanceof Expression
                            && !(node instanceof Literal) && ((Expression) node).getInputSlots().isEmpty())) {
                return predicate;
            }
            Expression comparison = i == 0
                    ? predicate.withChildren(conditional.getTrueValue(), predicate.child(1))
                    : predicate.withChildren(predicate.child(0), conditional.getTrueValue());
            return CaseWhenToCompoundPredicate.rewriteIfInCondition(
                    new If(conditional.getCondition(), comparison, NullLiteral.BOOLEAN_INSTANCE));
        }
        return predicate;
    }

    private static boolean isNullBranch(Expression branch) {
        // Inspect the payload without evaluating a potentially unselected branch.
        Expression source = SPMImplicitTargets.stripImplicit(branch);
        return source.isNullLiteral()
                || (source instanceof SpmConstVar && ((SpmConstVar) source).getValue().isNullLiteral());
    }

    // Work on the entire restored filter once. Computing selectivity for an extracted IN independently
    // of the original OR can count the same restriction twice.
    private Expression normalizeDisjunction(Expression expr, SessionVariable session) {
        if (!(expr instanceof CompoundPredicate) || !expr.containsType(Or.class)
                || expr.containsType(ScalarFunction.class, SpmConstVar.class, SpmConstList.class)
                || expr.containsVolatileOrNoneMovableExpression()) {
            return expr;
        }
        if (enabled(ExpressionRuleType.EXTRACT_COMMON_FACTOR)) {
            expr = ExtractCommonFactorRule.extractCommonFactor((CompoundPredicate) expr);
        }
        if (fold && expr instanceof CompoundPredicate && enabled(ExpressionRuleType.ADD_MIN_MAX)) {
            expr = AddMinMax.INSTANCE.rewrite((CompoundPredicate) expr, null);
        }
        if (session == null || !session.getDisableNereidsRules().get(RuleType.EXTRACT_IN_PREDICATE_FROM_OR.type())) {
            expr = OrToIn.EXTRACT_MODE_INSTANCE.rewriteTree(expr);
        }
        return expr;
    }

    private Expression restore(Expression expr) {
        if (expr instanceof SpmConstVar) {
            return ((SpmConstVar) expr).getValue();
        }
        if (expr instanceof InPredicate && expr.arity() == 2) {
            Expression option = expr.child(1);
            Expression source = option;
            while (source instanceof Cast) {
                source = source.child(0);
            }
            if (source instanceof SpmConstList) {
                List<Expression> values = ((SpmConstList) source).getValues();
                List<Expression> options = new ArrayList<>(values.size());
                DataType target = option.getDataType();
                for (Expression value : values) {
                    // The list is a single operand during binding. Apply its common type to each item.
                    options.add(value.getDataType().equals(target) ? value
                            : fold(new Cast(value, target)));
                }
                // The ordinary dedup rule could only see one marker before expansion.
                InPredicate expanded = new InPredicate(restore(expr.child(0)), options);
                return enabled(ExpressionRuleType.IN_PREDICATE_DEDUP) ? InPredicateDedup.dedup(expanded) : expanded;
            }
        }
        // Do not visit branches that runtime short-circuiting may never evaluate.
        if (SPMOptimizer.shouldPreserveConditionalStructure(expr)) {
            return expr;
        }
        // A column-side identity cast hides the slot statistics even when the marker is on the other side.
        if (expr instanceof Cast && expr.child(0) instanceof Slot && enabled(ExpressionRuleType.SIMPLIFY_CAST)
                && expr.getDataType().equals(expr.child(0).getDataType())) {
            return expr.child(0);
        }
        Expression restored = expr.withChildren(this::restore);
        if (restored == expr) {
            return expr;
        }
        if (restored instanceof Cast && restored.child(0) instanceof Literal) {
            return fold(restored);
        }
        if (restored instanceof ScalarFunction && !(restored instanceof NoneMovableFunction)
                && !(restored instanceof Udf) && ExpressionUtils.isAllLiteral(restored.children())) {
            // foldConstantArgument only accepts deterministic constants and literal FE results.
            return fold(restored);
        }
        if (restored instanceof BinaryArithmetic) {
            if (!restored.isConstant() && enabled(ExpressionRuleType.SIMPLIFY_ARITHMETIC)) {
                // Reassociation can introduce a new constant child, e.g. x + (1 + 2).
                restored = SimplifyArithmeticRule.simplify((BinaryArithmetic) restored).withChildren(this::fold);
            }
            return fold(restored);
        }
        if (restored instanceof ComparisonPredicate) {
            if (fold && enabled(ExpressionRuleType.SIMPLIFY_ARITHMETIC_COMPARISON)) {
                Expression moved = SimplifyArithmeticComparisonRule.simplify((ComparisonPredicate) restored, null);
                if (moved != restored) {
                    // Moving a term produces a new boundary, e.g. x + 3 < 23 becomes x < 23 - 3.
                    restored = moved.withChildren(this::fold);
                }
            }
            if (enabled(ExpressionRuleType.SIMPLIFY_COMPARISON_PREDICATE)) {
                Expression simplified = SimplifyComparisonPredicate.simplifyForEstimation(
                        (ComparisonPredicate) restored);
                // Normalizing INT < 1.5 can introduce a new protected CAST(2 AS INT).
                // Range inference needs the literal, just as it does for the original operands.
                if (simplified != restored && simplified instanceof ComparisonPredicate) {
                    simplified = simplified.withChildren(this::fold);
                }
                restored = simplified;
            }
            if (restored instanceof ComparisonPredicate && enabled(ExpressionRuleType.DATE_FUNCTION_REWRITE)) {
                return DateFunctionRewrite.rewrite((ComparisonPredicate) restored);
            }
        }
        if (restored instanceof Like && enabled(ExpressionRuleType.LIKE_TO_EQUAL)
                && (restored.arity() == 2 || restored.child(2) instanceof VarcharLiteral)) {
            return LikeToEqualRewrite.rewriteLikeToEqual((Like) restored);
        }
        if (restored instanceof CompoundPredicate && fold && enabled(ExpressionRuleType.SIMPLIFY_RANGE)
                && !restored.containsType(ScalarFunction.class, SpmConstVar.class, SpmConstList.class)) {
            return SimplifyRange.INSTANCE.rewrite((CompoundPredicate) restored, null);
        }
        return restored;
    }

    private Expression fold(Expression expr) {
        if (!fold) {
            return expr;
        }
        if (expr instanceof Cast && expr.child(0) instanceof Literal) {
            expr = ((Cast) expr).withoutSpmProtection();
        }
        try {
            return ExpressionUtils.foldConstantArgument(expr);
        } catch (NotSupportedException e) {
            // Some FE functions (e.g. SOUNDEX on non-ASCII text) decline specific inputs.
            // Only estimation is optional. Ordinary planning and execution still check the query.
            return expr;
        }
    }
}
