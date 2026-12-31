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

import org.apache.doris.nereids.rules.rewrite.PullUpPredicates;
import org.apache.doris.nereids.spm.placeholder.SpmConstVar;
import org.apache.doris.nereids.trees.expressions.Add;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.CaseWhen;
import org.apache.doris.nereids.trees.expressions.Cast;
import org.apache.doris.nereids.trees.expressions.ComparisonPredicate;
import org.apache.doris.nereids.trees.expressions.EqualTo;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.IsNull;
import org.apache.doris.nereids.trees.expressions.Not;
import org.apache.doris.nereids.trees.expressions.Or;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.Subtract;
import org.apache.doris.nereids.trees.expressions.functions.PropagateNullable;
import org.apache.doris.nereids.trees.expressions.functions.scalar.If;
import org.apache.doris.nereids.trees.expressions.literal.Literal;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.logical.LogicalAggregate;
import org.apache.doris.nereids.trees.plans.logical.LogicalFilter;
import org.apache.doris.nereids.trees.plans.logical.LogicalJoin;
import org.apache.doris.nereids.trees.plans.logical.LogicalOlapScan;
import org.apache.doris.nereids.trees.plans.logical.LogicalProject;
import org.apache.doris.nereids.trees.plans.logical.LogicalSetOperation;
import org.apache.doris.nereids.trees.plans.logical.LogicalUnion;
import org.apache.doris.nereids.types.DataType;
import org.apache.doris.nereids.util.ExpressionUtils;

import com.google.common.collect.Iterables;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;

/** Structural proofs that remain valid after replacing the creation literals. */
public final class SPMCaptureRules {
    private SPMCaptureRules() {
    }

    /** A grouping key contained in the window partition proves uniqueness independently of table constraints. */
    public static boolean groupedByPartition(Plan plan, Set<Slot> partitions) {
        while (plan instanceof LogicalProject) {
            Set<Slot> inputs = new LinkedHashSet<>();
            for (Slot slot : partitions) {
                Expression input = ((LogicalProject<?>) plan).pushDownExpressionPastProject(slot);
                if (input instanceof Slot) {
                    inputs.add((Slot) input);
                }
            }
            partitions = inputs;
            plan = plan.child(0);
        }
        if (!(plan instanceof LogicalAggregate)) {
            return false;
        }
        LogicalAggregate<?> agg = (LogicalAggregate<?>) plan;
        return !agg.getSourceRepeat().isPresent() && partitions.containsAll(agg.getGroupByExpressions());
    }

    /** Moving the predicate must not bypass a type conversion that disappears in the frozen SQL. */
    public static boolean canPushThroughSetOperation(Expression predicate, LogicalSetOperation set) {
        if (!isStableFilter(predicate)) {
            return false;
        }
        return predicate.getInputSlots().stream().allMatch(key -> isTypeStable(set, key));
    }

    private static boolean isStableFilter(Expression expr) {
        if (expr instanceof Not && ((Not) expr).isGeneratedIsNotNull()) {
            return expr.child(0) instanceof IsNull && expr.child(0).child(0) instanceof Slot;
        }
        if (expr instanceof Or) {
            return expr.children().stream().allMatch(SPMCaptureRules::isStableFilter);
        }
        return expr instanceof ComparisonPredicate && expr instanceof PropagateNullable
                && expr.child(0) instanceof Slot && isParameterBound(expr.child(1));
    }

    private static boolean isParameterBound(Expression value) {
        while (value instanceof Cast) {
            value = value.child(0);
        }
        return value instanceof SpmConstVar || isIntegerConstant(value);
    }

    private static boolean isIntegerConstant(Expression expr) {
        if (!expr.getDataType().isIntegralType()) {
            return false;
        }
        if (expr instanceof Add || expr instanceof Subtract) {
            return expr.children().stream().allMatch(SPMCaptureRules::isIntegerConstant);
        }
        if (expr.getClass() == Cast.class && !((Cast) expr).isExplicitOrSpmSemanticCast()) {
            return isIntegerConstant(expr.child(0));
        }
        return expr instanceof SpmConstVar;
    }

    /**
     * Prove the type after decompilation and rebinding. A marker's admission target does not cast
     * the caller's value. Only a retained cast fixes that type. Restrict new operands to leaves
     * so extracting a branch cannot cause early evaluation of an arbitrary computation.
     */
    static boolean isTypeStable(Plan plan, Expression expression) {
        if (expression instanceof Literal) {
            return !expression.isNullLiteral();
        }
        if (expression.getClass() == Cast.class) {
            Cast cast = (Cast) expression;
            if (!cast.isExplicitOrSpmSemanticCast() || cast.isSpmImplicitCoercion() || !cast.isDeterministic()) {
                return false;
            }
            Expression input = cast.child();
            return input instanceof SpmConstVar || input instanceof Literal
                    || input instanceof Slot && isTypeStable(plan, input);
        }
        if (!(expression instanceof Slot)) {
            return false;
        }
        Slot key = (Slot) expression;
        if (!plan.getOutputSet().contains(key)) {
            return false;
        }
        if (plan instanceof LogicalSetOperation) {
            LogicalSetOperation set = (LogicalSetOperation) plan;
            if (set instanceof LogicalUnion && !((LogicalUnion) set).getConstantExprsList().isEmpty()) {
                return false;
            }
            int index = set.getOutput().indexOf(key);
            for (int i = 0; i < set.arity(); i++) {
                Slot input = set.getRegularChildOutput(i).get(index);
                if (!input.getDataType().equals(key.getDataType()) || !isTypeStable(set.child(i), input)) {
                    return false;
                }
            }
            return true;
        }
        if (plan instanceof LogicalProject) {
            Expression input = ((LogicalProject<?>) plan).pushDownExpressionPastProject(key);
            return isTypeStable(plan.child(0), input);
        }
        if (plan instanceof LogicalFilter) {
            return isTypeStable(plan.child(0), key);
        }
        if (plan instanceof LogicalJoin) {
            return isTypeStable(plan.child(0), key) || isTypeStable(plan.child(1), key);
        }
        if (plan instanceof LogicalAggregate) {
            LogicalAggregate<?> aggregate = (LogicalAggregate<?>) plan;
            Expression output = aggregate.getOutputExpressions().get(plan.getOutput().indexOf(key));
            if (output instanceof Alias && PullUpPredicates.supportPullUpAgg(output.child(0))) {
                Expression argument = output.child(0).child(0);
                return argument instanceof Slot && argument.getDataType().equals(key.getDataType())
                        && isTypeStable(aggregate.child(), (Slot) argument);
            }
        }
        return plan instanceof LogicalOlapScan;
    }

    /** Only propagate a directly constrained INT key. Retain the filter and its admission target. */
    public static Map<Slot, Expression> constantGroupKeys(LogicalAggregate<?> aggregate) {
        if (aggregate.getSourceRepeat().isPresent()) {
            return Collections.emptyMap();
        }
        Map<Slot, Expression> result = new LinkedHashMap<>();
        for (Expression key : aggregate.getGroupByExpressions()) {
            if (key instanceof Slot && key.getDataType().isIntegerType()) {
                Expression value = findGroupConstant(aggregate.child(), (Slot) key);
                if (value != null) {
                    result.put((Slot) key, value);
                }
            }
        }
        return result;
    }

    private static Expression findGroupConstant(Plan plan, Slot key) {
        if (!plan.getOutputSet().contains(key)) {
            return null;
        }
        if (plan instanceof LogicalProject) {
            Expression input = ((LogicalProject<?>) plan).pushDownExpressionPastProject(key);
            return input instanceof Slot ? findGroupConstant(plan.child(0), (Slot) input) : null;
        }
        if (plan instanceof LogicalJoin && ((LogicalJoin<?, ?>) plan).getJoinType().isInnerJoin()
                && !((LogicalJoin<?, ?>) plan).isMarkJoin()) {
            return findGroupConstant(plan.child(plan.child(0).getOutputSet().contains(key) ? 0 : 1), key);
        }
        if (plan instanceof LogicalFilter && isTypeStable(plan.child(0), key)) {
            for (Expression expr : ((LogicalFilter<?>) plan).getConjuncts()) {
                if (!(expr instanceof EqualTo) || expr.isInferred()) {
                    continue;
                }
                EqualTo eq = (EqualTo) expr;
                Expression value = eq.left().equals(key) ? eq.right() : eq.right().equals(key) ? eq.left() : null;
                if (value instanceof Cast && value.child(0) instanceof SpmConstVar
                        && key.getDataType().equals(value.getDataType()) && isIntegerConstant(value)) {
                    // The output has the column's declared type, even when the caller supplies a smaller literal.
                    return ((Cast) value).withSpmSemanticCast();
                }
            }
        }
        return null;
    }

    /** Extracting a branch removes the common type chosen by CASE. After replay each
     * branch must still have that type even when evaluated outside the conditional. */
    public static boolean canExtractJoinBranches(LogicalJoin<?, ?> join, Expression predicate) {
        if (!(predicate instanceof ComparisonPredicate) || join.isMarkJoin()
                || predicate.containsVolatileOrNoneMovableExpression()) {
            return false;
        }
        for (Expression child : predicate.children()) {
            if (!ExpressionUtils.containsCaseWhenLikeType(child)) {
                continue;
            }
            if (!(child instanceof CaseWhen || child instanceof If)) {
                return false;
            }
            for (Expression branch : ExpressionUtils.getCaseWhenLikeBranchResults(child).get()) {
                if (!branch.getDataType().equals(child.getDataType())
                        || !isTypeStable(join.left(), branch) && !isTypeStable(join.right(), branch)) {
                    return false;
                }
            }
        }
        return true;
    }

    /** Restrict equivalence classes to JOIN keys whose types survive replay without implicit casts. */
    public static Set<Expression> stableJoinEqualities(LogicalJoin<?, ?> join) {
        Set<Expression> equalities = new LinkedHashSet<>();
        for (Expression condition : Iterables.concat(join.getHashJoinConjuncts(), join.getOtherJoinConjuncts())) {
            if (!(condition instanceof EqualTo) || !(condition.child(0) instanceof SlotReference)
                    || !(condition.child(1) instanceof SlotReference)) {
                continue;
            }
            Slot a = (Slot) condition.child(0);
            Slot b = (Slot) condition.child(1);
            // A semi/anti join exposes only one input in its output.
            boolean forward = join.left().getOutputSet().contains(a);
            DataType type = a.getDataType();
            if (type.equals(b.getDataType()) && (type.isIntegralType() || type.isDecimalLikeType()
                    || type.isDateLikeType() || type.isStringLikeType())
                    && isTypeStable(join.left(), forward ? a : b)
                    && isTypeStable(join.right(), forward ? b : a)) {
                equalities.add(condition);
            }
        }
        return equalities;
    }
}
