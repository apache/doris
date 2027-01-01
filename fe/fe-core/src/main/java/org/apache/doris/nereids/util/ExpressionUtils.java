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

package org.apache.doris.nereids.util;

import org.apache.doris.catalog.AliasFunction;
import org.apache.doris.common.Config;
import org.apache.doris.common.MaterializedViewException;
import org.apache.doris.common.NereidsException;
import org.apache.doris.common.Pair;
import org.apache.doris.common.UserException;
import org.apache.doris.nereids.CascadesContext;
import org.apache.doris.nereids.analyzer.Scope;
import org.apache.doris.nereids.analyzer.UnboundSlot;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.properties.DataTrait;
import org.apache.doris.nereids.properties.PhysicalProperties;
import org.apache.doris.nereids.rules.analysis.ExpressionAnalyzer;
import org.apache.doris.nereids.rules.expression.ExpressionRewriteContext;
import org.apache.doris.nereids.rules.expression.rules.FoldConstantRule;
import org.apache.doris.nereids.rules.expression.rules.FoldConstantRuleOnFE;
import org.apache.doris.nereids.rules.expression.rules.TrySimplifyPredicateWithMarkJoinSlot;
import org.apache.doris.nereids.trees.SuperClassId;
import org.apache.doris.nereids.trees.TreeNode;
import org.apache.doris.nereids.trees.expressions.Add;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.And;
import org.apache.doris.nereids.trees.expressions.CaseWhen;
import org.apache.doris.nereids.trees.expressions.Cast;
import org.apache.doris.nereids.trees.expressions.ComparisonPredicate;
import org.apache.doris.nereids.trees.expressions.CompoundPredicate;
import org.apache.doris.nereids.trees.expressions.Divide;
import org.apache.doris.nereids.trees.expressions.EqualTo;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.InPredicate;
import org.apache.doris.nereids.trees.expressions.IsNull;
import org.apache.doris.nereids.trees.expressions.MarkJoinSlotReference;
import org.apache.doris.nereids.trees.expressions.Multiply;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.Not;
import org.apache.doris.nereids.trees.expressions.Or;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.Subtract;
import org.apache.doris.nereids.trees.expressions.VolatileExpression;
import org.apache.doris.nereids.trees.expressions.WhenClause;
import org.apache.doris.nereids.trees.expressions.WindowExpression;
import org.apache.doris.nereids.trees.expressions.functions.BoundFunction;
import org.apache.doris.nereids.trees.expressions.functions.DateAddSubMonotonic;
import org.apache.doris.nereids.trees.expressions.functions.DateCeilFloorMonotonic;
import org.apache.doris.nereids.trees.expressions.functions.NoneMovableFunction;
import org.apache.doris.nereids.trees.expressions.functions.Udf;
import org.apache.doris.nereids.trees.expressions.functions.agg.Avg;
import org.apache.doris.nereids.trees.expressions.functions.agg.Count;
import org.apache.doris.nereids.trees.expressions.functions.agg.Max;
import org.apache.doris.nereids.trees.expressions.functions.agg.Min;
import org.apache.doris.nereids.trees.expressions.functions.agg.Ndv;
import org.apache.doris.nereids.trees.expressions.functions.agg.Sum;
import org.apache.doris.nereids.trees.expressions.functions.generator.Explode;
import org.apache.doris.nereids.trees.expressions.functions.generator.ExplodeBitmap;
import org.apache.doris.nereids.trees.expressions.functions.generator.ExplodeBitmapOuter;
import org.apache.doris.nereids.trees.expressions.functions.generator.ExplodeMap;
import org.apache.doris.nereids.trees.expressions.functions.generator.ExplodeMapOuter;
import org.apache.doris.nereids.trees.expressions.functions.generator.ExplodeOuter;
import org.apache.doris.nereids.trees.expressions.functions.generator.PosExplode;
import org.apache.doris.nereids.trees.expressions.functions.generator.PosExplodeOuter;
import org.apache.doris.nereids.trees.expressions.functions.generator.Unnest;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Abs;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Ceil;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Floor;
import org.apache.doris.nereids.trees.expressions.functions.scalar.If;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Length;
import org.apache.doris.nereids.trees.expressions.functions.scalar.NonNullable;
import org.apache.doris.nereids.trees.expressions.functions.scalar.NullIf;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Nullable;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Nvl;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Round;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Sign;
import org.apache.doris.nereids.trees.expressions.functions.scalar.UniqueFunction;
import org.apache.doris.nereids.trees.expressions.literal.BooleanLiteral;
import org.apache.doris.nereids.trees.expressions.literal.ComparableLiteral;
import org.apache.doris.nereids.trees.expressions.literal.DecimalV3Literal;
import org.apache.doris.nereids.trees.expressions.literal.DoubleLiteral;
import org.apache.doris.nereids.trees.expressions.literal.FloatLiteral;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLikeLiteral;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLiteral;
import org.apache.doris.nereids.trees.expressions.literal.Literal;
import org.apache.doris.nereids.trees.expressions.literal.NullLiteral;
import org.apache.doris.nereids.trees.expressions.literal.StringLiteral;
import org.apache.doris.nereids.trees.expressions.visitor.DefaultExpressionRewriter;
import org.apache.doris.nereids.trees.expressions.visitor.DefaultExpressionVisitor;
import org.apache.doris.nereids.trees.expressions.visitor.ExpressionVisitors;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.algebra.Except;
import org.apache.doris.nereids.trees.plans.algebra.Filter;
import org.apache.doris.nereids.trees.plans.algebra.Generate;
import org.apache.doris.nereids.trees.plans.algebra.Intersect;
import org.apache.doris.nereids.trees.plans.algebra.Join;
import org.apache.doris.nereids.trees.plans.algebra.Limit;
import org.apache.doris.nereids.trees.plans.logical.LogicalCTEConsumer;
import org.apache.doris.nereids.trees.plans.logical.LogicalEmptyRelation;
import org.apache.doris.nereids.trees.plans.logical.LogicalUnion;
import org.apache.doris.nereids.trees.plans.physical.PhysicalCTEConsumer;
import org.apache.doris.nereids.trees.plans.visitor.ExpressionLineageReplacer;
import org.apache.doris.nereids.types.DataType;
import org.apache.doris.nereids.types.DecimalV3Type;
import org.apache.doris.nereids.types.VariantType;
import org.apache.doris.nereids.types.coercion.NumericType;
import org.apache.doris.qe.ConnectContext;

import com.google.common.base.Preconditions;
import com.google.common.base.Predicate;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableList.Builder;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.math.RoundingMode;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.Collection;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;

/**
 * Expression rewrite helper class.
 */
public class ExpressionUtils {

    public static final List<Expression> EMPTY_CONDITION = ImmutableList.of();
    private static final int MAX_INFER_NOT_NULL_EXPR_WIDTH = 256;
    private static final int MAX_INFER_NOT_NULL_EXPR_DEPTH = 64;
    private static final int MAX_INFER_NOT_NULL_INPUT_SLOTS = 32;
    // inferMarkSlotNotNullMap enumerates the other mark slots in base-3: per target mark slot
    // it runs 3^(N-1) tuples (N = number of mark slots in the conjunct), each doing 4 folds
    // (original/simplified x false/null), and repeats this for every one of the N target slots,
    // i.e. N * 3^(N-1) tuples and 4 * N * 3^(N-1) fold passes over the whole conjunct in total
    // (worst case 4 * 4 * 3^3 = 432 for N = MAX_MARK_SLOT_COUNT = 4, each pass rebuilding and
    // folding the conjunct). We restrict MAX_MARK_SLOT_COUNT to 4 to bound this cost.
    private static final int MAX_MARK_SLOT_COUNT = 4;

    /**
     * Date arithmetic can throw for values outside its valid range. Keep it above a lower
     * condition, join, limit, rejecting set operation, generate, or CTE consumer so rejected
     * rows are not evaluated early.
     * A date add/subtract with literal zero is an identity and remains safe to push through.
     */
    public static boolean requiresDateArithmeticProtection(Expression expression, Plan input) {
        return expression.anyMatch(expr -> isUnsafeDateArithmetic((Expression) expr))
                && input.anyMatch(plan -> plan instanceof Filter || plan instanceof Join || plan instanceof Limit
                        || plan instanceof Except || plan instanceof Intersect || plan instanceof Generate
                        || plan instanceof LogicalCTEConsumer || plan instanceof PhysicalCTEConsumer);
    }

    private static boolean isUnsafeDateArithmetic(Expression expression) {
        if (expression instanceof DateCeilFloorMonotonic) {
            return true;
        }
        if (!(expression instanceof DateAddSubMonotonic)) {
            return false;
        }
        DateAddSubMonotonic dateArithmetic = (DateAddSubMonotonic) expression;
        int dateChildIndex = dateArithmetic.getMonotonicFunctionChildIndex();
        for (int i = 0; i < expression.children().size(); i++) {
            if (i != dateChildIndex && !(expression.child(i) instanceof IntegerLikeLiteral
                    && ((IntegerLikeLiteral) expression.child(i)).compareTo(new IntegerLiteral(0)) == 0)) {
                return true;
            }
        }
        return false;
    }

    /** Whether evaluating these expressions can produce results unsuitable for reuse across queries. */
    public static boolean containsNonCacheableExpression(Collection<? extends Expression> expressions) {
        return expressions.stream().anyMatch(expression ->
                expression.containsType(AliasFunction.class, Udf.class, UniqueFunction.class)
                        || expression.containsNondeterministic());
    }

    public static List<Expression> extractConjunction(Expression expr) {
        return extract(And.class, expr);
    }

    public static Set<Expression> extractConjunctionToSet(Expression expr) {
        Set<Expression> exprSet = Sets.newLinkedHashSet();
        extract(And.class, expr, exprSet);
        return exprSet;
    }

    public static List<Expression> extractDisjunction(Expression expr) {
        return extract(Or.class, expr);
    }

    /**
     * Split predicates with `And/Or` form recursively.
     * Some examples for `And`:
     * <p>
     * a and b -> a, b
     * (a and b) and c -> a, b, c
     * (a or b) and (c and d) -> (a or b), c , d
     * <p>
     * Stop recursion when meeting `Or`, so this func will ignore `And` inside `Or`.
     * Warning examples:
     * (a and b) or c -> (a and b) or c
     */
    public static List<Expression> extract(CompoundPredicate expr) {
        return extract(expr.getClass(), expr);
    }

    private static List<Expression> extract(Class<? extends Expression> type, Expression expr) {
        List<Expression> result = Lists.newArrayList();
        Deque<Expression> stack = new ArrayDeque<>();
        stack.push(expr);
        while (!stack.isEmpty()) {
            Expression current = stack.pop();
            if (type.isInstance(current)) {
                for (Expression child : current.children()) {
                    stack.push(child);
                }
            } else {
                result.add(current);
            }
        }
        result = Lists.reverse(result);
        return result;
    }

    private static void extract(Class<? extends Expression> type, Expression expr, Collection<Expression> result) {
        result.addAll(extract(type, expr));
    }

    public static Optional<Pair<Slot, Slot>> extractEqualSlot(Expression expr) {
        if (expr instanceof EqualTo && expr.child(0).isSlot() && expr.child(1).isSlot()) {
            return Optional.of(Pair.of((Slot) expr.child(0), (Slot) expr.child(1)));
        }
        return Optional.empty();
    }

    public static Optional<Expression> optionalAnd(List<Expression> expressions) {
        if (expressions.isEmpty()) {
            return Optional.empty();
        } else {
            return Optional.of(ExpressionUtils.and(expressions));
        }
    }

    /**
     * And two list.
     */
    public static Optional<Expression> optionalAnd(List<Expression> left, List<Expression> right) {
        if (left.isEmpty() && right.isEmpty()) {
            return Optional.empty();
        } else if (left.isEmpty()) {
            return optionalAnd(right);
        } else if (right.isEmpty()) {
            return optionalAnd(left);
        } else {
            return Optional.of(new And(optionalAnd(left).get(), optionalAnd(right).get()));
        }
    }

    public static Optional<Expression> optionalAnd(Expression... expressions) {
        return optionalAnd(Lists.newArrayList(expressions));
    }

    public static Optional<Expression> optionalAnd(Collection<Expression> collection) {
        return optionalAnd(ImmutableList.copyOf(collection));
    }

    /**
     * Rebuild expression tree and refresh BoundFunction signatures.
     * If an expression is a BoundFunction, recreate it with rebuilt children and
     * reset its signature.
     * Other expressions are recreated only when children change.
     *
     * @return rebuilt expression (may be the same instance when unchanged and
     *         non-BoundFunction)
     */
    public static Expression rebuildSignature(Expression expr) {
        List<Expression> newChildren = expr.children().stream()
                .map(ExpressionUtils::rebuildSignature)
                .collect(Collectors.toList());
        return MoreFieldsThread.keepFunctionSignature(false,
                () -> {
                    boolean childrenUnchanged = true;
                    List<Expression> originChildren = expr.children();
                    if (originChildren.size() != newChildren.size()) {
                        childrenUnchanged = false;
                    } else {
                        for (int i = 0; i < originChildren.size(); i++) {
                            if (originChildren.get(i) != newChildren.get(i)) {
                                childrenUnchanged = false;
                                break;
                            }
                        }
                    }

                    if (expr instanceof BoundFunction) {
                        BoundFunction fn = (BoundFunction) expr;
                        BoundFunction rebuilt = (BoundFunction) fn.withChildren(newChildren);
                        rebuilt = (BoundFunction) TypeCoercionUtils.processBoundFunction(rebuilt);
                        return rebuilt;
                    }

                    if (childrenUnchanged) {
                        return expr;
                    }
                    return expr.withChildren(newChildren);
                });

    }

    /**
     * AND / OR expression, also remove duplicate expression, boolean literal
     */
    public static Expression compound(boolean isAnd, Collection<Expression> expressions) {
        return isAnd ? and(expressions) : or(expressions);
    }

    /**
     * AND expression, also remove duplicate expression, boolean literal
     */
    public static Expression and(Collection<Expression> expressions) {
        if (expressions.size() == 1) {
            return expressions.iterator().next();
        }
        Set<Expression> distinctExpressions = Sets.newLinkedHashSetWithExpectedSize(expressions.size());
        for (Expression expression : expressions) {
            if (expression.equals(BooleanLiteral.FALSE)) {
                return BooleanLiteral.FALSE;
            } else if (!expression.equals(BooleanLiteral.TRUE)) {
                distinctExpressions.add(expression);
            }
        }

        List<Expression> exprList = ImmutableList.copyOf(distinctExpressions);
        if (exprList.isEmpty()) {
            return BooleanLiteral.TRUE;
        } else if (exprList.size() == 1) {
            return exprList.get(0);
        } else {
            return new And(exprList);
        }
    }

    /**
     * AND expression, also remove duplicate expression, boolean literal
     */
    public static Expression and(Expression... expressions) {
        return and(Lists.newArrayList(expressions));
    }

    public static Optional<Expression> optionalOr(List<Expression> expressions) {
        if (expressions.isEmpty()) {
            return Optional.empty();
        } else {
            return Optional.of(ExpressionUtils.or(expressions));
        }
    }

    /**
     * OR expression, also remove duplicate expression, boolean literal
     */
    public static Expression or(Expression... expressions) {
        return or(Lists.newArrayList(expressions));
    }

    /**
     * OR expression, also remove duplicate expression, boolean literal
     */
    public static Expression or(Collection<Expression> expressions) {
        if (expressions.size() == 1) {
            return expressions.iterator().next();
        }
        Set<Expression> distinctExpressions = Sets.newLinkedHashSetWithExpectedSize(expressions.size());
        for (Expression expression : expressions) {
            if (expression.equals(BooleanLiteral.TRUE)) {
                return BooleanLiteral.TRUE;
            } else if (!expression.equals(BooleanLiteral.FALSE)) {
                distinctExpressions.add(expression);
            }
        }

        List<Expression> exprList = ImmutableList.copyOf(distinctExpressions);
        if (exprList.isEmpty()) {
            return BooleanLiteral.FALSE;
        } else if (exprList.size() == 1) {
            return exprList.get(0);
        } else {
            return new Or(exprList);
        }
    }

    public static Expression falseOrNull(Expression expression) {
        if (expression.nullable()) {
            return new And(new IsNull(expression), NullLiteral.BOOLEAN_INSTANCE);
        } else {
            return BooleanLiteral.FALSE;
        }
    }

    public static Expression trueOrNull(Expression expression) {
        if (expression.nullable()) {
            return new Or(new Not(new IsNull(expression)), NullLiteral.BOOLEAN_INSTANCE);
        } else {
            return BooleanLiteral.TRUE;
        }
    }

    public static Expression notIsNull(Expression expression) {
        return new Not(new IsNull(expression));
    }

    public static Expression toInPredicateOrEqualTo(Expression reference, Collection<? extends Expression> values) {
        if (values.size() < 2) {
            return or(values.stream().map(value -> new EqualTo(reference, value)).collect(Collectors.toList()));
        } else {
            return new InPredicate(reference, ImmutableList.copyOf(values));
        }
    }

    public static Expression shuttleExpressionWithLineage(Expression expression, Plan plan) {
        return shuttleExpressionWithLineage(Lists.newArrayList(expression), plan).get(0);
    }

    /**
     * Replace the slot in expressions with the lineage identifier from specifiedbaseTable sets or target table types
     * example as following:
     * select a + 10 as a1, d from (
     * select b - 5 as a, d from table
     * );
     * op expression before is: a + 10 as a1, d. after is: b - 5 + 10, d
     */
    public static List<? extends Expression> shuttleExpressionWithLineage(List<? extends Expression> expressions,
            Plan plan) {
        if (expressions.isEmpty()) {
            return ImmutableList.of();
        }
        ExpressionLineageReplacer.ExpressionReplaceContext replaceContext =
                new ExpressionLineageReplacer.ExpressionReplaceContext(expressions);

        plan.accept(ExpressionLineageReplacer.INSTANCE, replaceContext);
        // Replace expressions by expression map
        List<? extends Expression> replacedExpressions = replaceContext.getReplacedExpressions();
        if (replacedExpressions == null || expressions.size() != replacedExpressions.size()) {
            throw new NereidsException("shuttle expression fail",
                    new MaterializedViewException("shuttle expression fail"));
        }
        return replacedExpressions;
    }

    /**
     * Choose the minimum slot from input parameter.
     */
    public static <S extends NamedExpression> S selectMinimumColumn(Collection<S> slots) {
        return selectMinimumColumn(slots, true);
    }

    /** Choose a fallback while optionally retaining the historical authorization policy. */
    public static <S extends NamedExpression> S selectMinimumColumn(Collection<S> slots,
            boolean requireSupportedFallback) {
        Preconditions.checkArgument(!slots.isEmpty());
        S minSlot = null;
        for (S slot : slots) {
            // Positive-width composite or computed outputs may still require UNSUPPORTED inputs.
            if (requireSupportedFallback && slot.anyMatch(expression ->
                    ((Expression) expression).getDataType().typeContainsUnsupported())) {
                continue;
            }
            if (minSlot == null) {
                minSlot = slot;
            } else {
                int slotDataTypeWidth = slot.getDataType().width();
                if (slotDataTypeWidth < 0) {
                    continue;
                }
                minSlot = slotDataTypeWidth < minSlot.getDataType().width()
                        || minSlot.getDataType().width() <= 0 ? slot : minSlot;
            }
        }
        // Keep an output for row cardinality; the type check rejects it if no readable output exists.
        return minSlot != null ? minSlot : slots.iterator().next();
    }

    /**
     * Generate replaceMap Slot -> Expression from NamedExpression[Expression as name]
     */
    public static Map<Slot, Expression> generateReplaceMap(List<? extends NamedExpression> namedExpressions) {
        Map<Slot, Expression> replaceMap = Maps.newLinkedHashMapWithExpectedSize(namedExpressions.size());
        for (NamedExpression namedExpression : namedExpressions) {
            if (namedExpression instanceof Alias) {
                // Avoid cast to alias, retrieving the first child expression.
                Slot slot = namedExpression.toSlot();
                replaceMap.putIfAbsent(slot, namedExpression.child(0));
            }
        }
        return replaceMap;
    }

    /**
     * replace NameExpression.
     */
    public static NamedExpression replaceNameExpression(NamedExpression expr,
            Map<? extends Expression, ? extends Expression> replaceMap) {
        Expression newExpr = replace(expr, replaceMap);
        if (newExpr instanceof NamedExpression) {
            return (NamedExpression) newExpr;
        } else {
            return new Alias(expr.getExprId(), newExpr, expr.getName());
        }
    }

    /**
     * Replace expression node with predicate in the expression tree by `replaceMap` in top-down manner.
     */
    public static Expression replaceIf(Expression expr, Map<? extends Expression, ? extends Expression> replaceMap,
            Predicate<Expression> predicate, boolean stopWhenNotMatched) {
        return expr.rewriteDownShortCircuitDown(e -> {
            Expression replacedExpr = replaceMap.get(e);
            return replacedExpr == null ? e : replacedExpr;
        }, predicate, stopWhenNotMatched);
    }

    public static Set<Expression> replaceWithCounter(Set<Expression> exprs,
            Map<? extends Expression, ? extends Expression> replaceMap, Map<Expression, Integer> counterMap) {
        ImmutableSet.Builder<Expression> result = ImmutableSet.builderWithExpectedSize(exprs.size());
        for (Expression expr : exprs) {
            result.add(replaceWithCounter(expr, replaceMap, counterMap));
        }
        return result.build();
    }

    public static List<Expression> replaceWithCounter(List<Expression> exprs,
            Map<? extends Expression, ? extends Expression> replaceMap,
            Map<Expression, Integer> counterMap) {
        ImmutableList.Builder<Expression> result = ImmutableList.builderWithExpectedSize(exprs.size());
        for (Expression expr : exprs) {
            result.add(replaceWithCounter(expr, replaceMap, counterMap));
        }
        return result.build();
    }

    /**
     * Replace expression node in the expression tree by `replaceMap` in top-down manner.
     * This function gives counter map to record replace count.
     * For example.
     * <pre>
     * input expression: a > 1
     * replaceMap: a -> b + c
     *
     * output:
     * b + c > 1
     * </pre>
     */
    public static Expression replaceWithCounter(Expression expr,
            Map<? extends Expression, ? extends Expression> replaceMap,
            Map<Expression, Integer> counterMap) {
        return expr.rewriteDownShortCircuit(e -> {
            Expression replacedExpr = replaceMap.get(e);
            if (replacedExpr != null) {
                if (!counterMap.containsKey(e)) {
                    counterMap.put(e, 1);
                } else {
                    counterMap.put(e, counterMap.get(e) + 1);
                }
                return replacedExpr;
            }
            return e;
        });
    }

    /**
     * Replace expression node in the expression tree by `replaceMap` in top-down manner.
     * For example.
     * <pre>
     * input expression: a > 1
     * replaceMap: a -> b + c
     *
     * output:
     * b + c > 1
     * </pre>
     */
    public static Expression replace(Expression expr, Map<? extends Expression, ? extends Expression> replaceMap) {
        return expr.rewriteDownShortCircuit(e -> {
            Expression replacedExpr = replaceMap.get(e);
            return replacedExpr == null ? e : replacedExpr;
        });
    }

    /**
     * Replace expression node in the expression tree by `replaceMap` in top-down manner.
     * For example.
     * <pre>
     * input expression: a > 1
     * replaceMap: d -> b + c, transferMap: a -> d
     * firstly try to get mapping expression from replaceMap by a, if can not then
     * get mapping d from transferMap by a
     * and get mapping b + c from replaceMap by d
     * output:
     * b + c > 1
     * </pre>
     */
    public static Expression replace(Expression expr, Map<? extends Expression, ? extends Expression> replaceMap,
            Map<? extends Expression, ? extends Expression> transferMap) {
        return expr.rewriteDownShortCircuit(e -> {
            Expression replacedExpr = replaceMap.get(e);
            if (replacedExpr != null) {
                return replacedExpr;
            }
            replacedExpr = replaceMap.get(transferMap.get(e));
            return replacedExpr == null ? e : replacedExpr;
        });
    }

    public static List<Expression> replace(List<Expression> exprs,
            Map<? extends Expression, ? extends Expression> replaceMap) {
        ImmutableList.Builder<Expression> result = ImmutableList.builderWithExpectedSize(exprs.size());
        for (Expression expr : exprs) {
            result.add(replace(expr, replaceMap));
        }
        return result.build();
    }

    public static Set<Expression> replace(Set<Expression> exprs,
            Map<? extends Expression, ? extends Expression> replaceMap) {
        ImmutableSet.Builder<Expression> result = ImmutableSet.builderWithExpectedSize(exprs.size());
        for (Expression expr : exprs) {
            result.add(replace(expr, replaceMap));
        }
        return result.build();
    }

    /**
     * replaceNullAware, if could not be replaced by map, the return null
     */
    public static Expression replaceNullAware(Expression expr,
            Map<? extends Expression, ? extends Expression> replaceMap) {
        Set<Boolean> containNull = new HashSet<>();
        Expression finalReplacedExpr = expr.rewriteDownShortCircuit(e -> {
            if (!containNull.isEmpty()) {
                return e;
            }
            Expression replacedExpr = replaceMap.get(e);
            if (replacedExpr == null && e instanceof SlotReference
                    && e.getDataType() instanceof VariantType) {
                // this is valid, because the variant expression would be extended in expression rewrite
                return e;
            }
            if (replacedExpr == null && e instanceof NamedExpression) {
                // if replace named expression failed, return null directly
                containNull.add(true);
                return e;
            }
            return replacedExpr == null ? e : replacedExpr;
        });
        return containNull.isEmpty() ? finalReplacedExpr : null;
    }

    /**
     * Replace expression node in the expression tree by `replaceMap` in top-down manner.
     */
    public static List<NamedExpression> replaceNamedExpressions(List<? extends NamedExpression> namedExpressions,
            Map<? extends Expression, ? extends Expression> replaceMap) {
        Builder<NamedExpression> replaceExprs = ImmutableList.builderWithExpectedSize(namedExpressions.size());
        for (NamedExpression namedExpression : namedExpressions) {
            NamedExpression newExpr = replaceNameExpression(namedExpression, replaceMap);
            if (newExpr.getExprId().equals(namedExpression.getExprId())) {
                replaceExprs.add(newExpr);
            } else {
                replaceExprs.add(new Alias(namedExpression.getExprId(), newExpr, namedExpression.getName()));
            }
        }
        return replaceExprs.build();
    }

    /**
     * Set ignore unique id for volatile expressions.
     */
    public static Expression setIgnoreUniqueIdForVolatileExpression(Expression expression, boolean ignoreUniqueId) {
        return expression.rewriteDownShortCircuit(e ->
                e.isVolatile()
                        ? ((VolatileExpression) e).withIgnoreUniqueId(ignoreUniqueId) : e);
    }

    public static <E extends Expression> List<E> rewriteDownShortCircuit(
            Collection<E> exprs, Function<Expression, Expression> rewriteFunction) {
        ImmutableList.Builder<E> result = ImmutableList.builderWithExpectedSize(exprs.size());
        for (E expr : exprs) {
            result.add((E) expr.rewriteDownShortCircuit(rewriteFunction));
        }
        return result.build();
    }

    /**
     * merge arguments into an expression array
     *
     * @param arguments instance of Expression or Expression Array
     * @return Expression Array
     */
    public static List<Expression> mergeArguments(Object... arguments) {
        Builder<Expression> builder = ImmutableList.builder();
        for (Object argument : arguments) {
            if (argument instanceof Expression[]) {
                builder.addAll(Arrays.asList((Expression[]) argument));
            } else {
                builder.add((Expression) argument);
            }
        }
        return builder.build();
    }

    /** isAllLiteral */
    public static boolean isAllLiteral(List<Expression> children) {
        for (Expression child : children) {
            if (!(child instanceof Literal)) {
                return false;
            }
        }
        return true;
    }

    /**
     * return true if all children are literal but not null literal.
     */
    public static boolean isAllNonNullComparableLiteral(List<Expression> children) {
        for (Expression child : children) {
            if ((!(child instanceof ComparableLiteral)) || (child instanceof NullLiteral)) {
                return false;
            }
        }
        return true;
    }

    /** hasNullLiteral */
    public static boolean hasNullLiteral(List<Expression> children) {
        for (Expression child : children) {
            if (child instanceof NullLiteral) {
                return true;
            }
        }
        return false;
    }

    /**
     * infer the null and false behavior of each mark join slot in the predicate.
     * the predicate is first simplified by TrySimplifyPredicateWithMarkJoinSlot, which
     * replaces the conjuncts without any mark slot in And with true and in Or with false,
     * then both the original predicate and the simplified predicate are evaluated.
     * return a map from mark join slot to a pair:
     * Pair.first: whether the simplified predicate taking false or null always
     *             evaluates to a value that is either false or null, i.e. the
     *             target mark slot's null value can be replaced by false
     * Pair.second: whether the original predicate taking false or null always
     *              evaluates to a value that is either false or null, i.e. the
     *              false and null values of the target mark slot are
     *              indistinguishable in the original predicate
     */
    public static Map<MarkJoinSlotReference, Pair<Boolean, Boolean>> inferMarkSlotNotNullMap(
            Expression predicate, ExpressionRewriteContext ctx) {
        // the evaluation domain defaults to the predicate itself for callers that only
        // have the single conjunct at hand
        return inferMarkSlotNotNullMap(predicate, ctx, ImmutableList.of(predicate));
    }

    /**
     * infer the null and false behavior of the mark slots in the given predicate
     * the evaluationDomain is the complete set of expressions that are evaluated together
     * with the predicate: the containing conjunct set of the filter/join, plus all the
     * expressions inside the correlated subquery plans. a sensitive expression (e.g.
     * assert_true) does not need to be inside the current predicate, it may be a sibling
     * conjunct or live in a later subquery plan whose input rows are pruned when the mark
     * join is eliminated, so pair.second must be validated against the whole evaluation
     * domain. the same domain is used for every target mark slot here.
     */
    public static Map<MarkJoinSlotReference, Pair<Boolean, Boolean>> inferMarkSlotNotNullMap(
            Expression predicate, ExpressionRewriteContext ctx, Collection<Expression> evaluationDomain) {
        return inferMarkSlotNotNullMap(predicate, ctx, ignored -> evaluationDomain);
    }

    /**
     * same as inferMarkSlotNotNullMap(predicate, ctx, Collection), but the evaluation domain
     * is resolved PER TARGET MARK SLOT through the provider. when a conjunct contains several
     * subqueries, subqueryToApply stacks their applies, and eliminating a mark join only
     * prunes the rows below the applies built after it: the target's own and already-lower
     * applies are evaluated identically or before the target, while the subsequent (higher)
     * same-conjunct applies and their generated assertions are evaluated above it and CAN be
     * suppressed by the elimination. the provider lets the caller give each target exactly the
     * domain that can observe the elimination.
     */
    public static Map<MarkJoinSlotReference, Pair<Boolean, Boolean>> inferMarkSlotNotNullMap(
            Expression predicate, ExpressionRewriteContext ctx,
            Function<MarkJoinSlotReference, Collection<Expression>> evaluationDomainProvider) {
        Expression simplifiedPredicate = TrySimplifyPredicateWithMarkJoinSlot.INSTANCE.rewrite(predicate, ctx);
        Map<MarkJoinSlotReference, Pair<Boolean, Boolean>> result = Maps.newLinkedHashMap();
        List<MarkJoinSlotReference> markJoinSlotReferenceList = new ArrayList<>(
                (predicate.collect(MarkJoinSlotReference.class::isInstance)));
        int markSlotSize = markJoinSlotReferenceList.size();
        // if the conjunct has mark slot, and maximum 4 mark slots(for performance)
        if (markSlotSize > 0 && markSlotSize <= MAX_MARK_SLOT_COUNT) {
            // predicateSensitive is per-conjunct (the same predicate for every target); the
            // evaluation-domain sensitivity is per-target and resolved through the provider
            boolean predicateSensitive = containsNoneMovableOrVolatile(ImmutableList.of(predicate));
            for (int targetIdx = 0; targetIdx < markSlotSize; ++targetIdx) {
                MarkJoinSlotReference target = markJoinSlotReferenceList.get(targetIdx);
                boolean evaluationDomainSensitive =
                        containsNoneMovableOrVolatile(evaluationDomainProvider.apply(target));
                result.put(target, inferMarkSlotNotNullForTargetMarkSlot(
                                predicate, simplifiedPredicate, markJoinSlotReferenceList, targetIdx, ctx,
                                predicateSensitive, evaluationDomainSensitive));
            }
        }
        return result;
    }

    /**
     * infer the null and false behavior of the target mark slot
     * replace the target slot with false and null, and replace other mark slots with
     * true, false and null, and evaluate both the original predicate and the simplified
     * predicate for every combination of other mark slots' values
     * return a pair:
     * Pair.first: whether the simplified predicate taking false or null always evaluates to
     *             a value that is either false or null
     * Pair.second: whether the original predicate taking false or null always evaluates to
     *              a value that is either false or null
     */
    private static Pair<Boolean, Boolean> inferMarkSlotNotNullForTargetMarkSlot(Expression predicate,
            Expression simplifiedPredicate,
            List<MarkJoinSlotReference> markJoinSlotReferenceList, int targetIdx, ExpressionRewriteContext ctx,
            boolean predicateSensitive, boolean evaluationDomainSensitive) {
        int markSlotSize = markJoinSlotReferenceList.size();
        /*
         * target slot enumerates false and null, other mark slots enumerate true, false and null
         * markSlotSize = 1 -> otherMarkSlotCount = 0 -> loopCount = 1
         * markSlotSize = 2 -> otherMarkSlotCount = 1 -> loopCount = 3
         * markSlotSize = 3 -> otherMarkSlotCount = 2 -> loopCount = 9
         * markSlotSize = 4 -> otherMarkSlotCount = 3 -> loopCount = 27
         */
        int otherMarkSlotCount = markSlotSize - 1;
        int loopCount = 1;
        for (int i = 0; i < otherMarkSlotCount; ++i) {
            loopCount *= 3;
        }
        ImmutableList<Literal> otherLiterals = ImmutableList.of(
                BooleanLiteral.TRUE, BooleanLiteral.FALSE, NullLiteral.BOOLEAN_INSTANCE);
        /*
         * pair.second is a row-truth proof: it only proves that the filter treats the target
         * mark slot taking false or null identically. dropping the mark join (turning the
         * Apply into a plain semi join) also changes which rows reach the other expressions
         * in the filter. for a NoneMovableFunction (e.g. assert_true) or a volatile
         * expression in the evaluation domain, the semi join prunes the unmatched rows before
         * the filter, so these expressions may no longer be evaluated on the same rows, which
         * changes error behavior or results. fence pair.second to false so that the mark join
         * is never eliminated across such expressions.
         *
         * pair.first is only fenced by the CURRENT predicate's sensitive expressions. treating
         * the mark slot as non-nullable (isMarkJoinSlotNotNull) turns a null mark value into
         * false, and a sensitive expression inside the current predicate can observe that
         * null-vs-false distinction: the vectorized AND must evaluate its right operand for a
         * nullable null input (NULL AND x depends on x), but can return early when the left
         * operand is an all-false non-null column, so converting the mark's null to false may
         * skip evaluating e.g. assert_true and suppress its error. a sensitive expression in a
         * sibling conjunct or a later subquery plan cannot observe this distinction: pair.first
         * keeps the apply (all rows are preserved) and those expressions do not reference the
         * generated marker, so the complete evaluation domain fences pair.second only.
         *
         * this split also fixes an over-conservative fence: before it, any sensitive expression
         * in the complete evaluation domain fenced BOTH fields, so a join ON condition such as
         * `t1.k in (select c from t3) and assert_true(t1.k > 0, 'bad')` (clean current
         * predicate, sensitive sibling) lost isMarkJoinSlotNotNull: the nullable IN equality
         * stayed in the markConjuncts of a standalone mark join and, with no hash conjunct,
         * JoinUtils.couldShuffle returned false, forcing the join to broadcast. keeping
         * pair.first (isMarkJoinSlotNotNull=true) moves the equality into the hash conjuncts,
         * which preserves the shuffle alternative.
         *
         * the sensitive expression is not necessarily inside the current conjunct. it may be a
         * sibling conjunct of the same filter/join, or live in a later subquery plan whose
         * input rows are also pruned when the mark join is eliminated. those expressions are
         * invisible to the single-conjunct inference, so pair.second is validated against the
         * complete evaluation domain (the containing conjunct set and all affected subquery
         * plans) instead of the current conjunct alone.
         *
         * the current conjunct's OWN subquery plans are deliberately not part of the
         * evaluation domain: the apply and the resulting semi/anti join both evaluate the
         * inner plan (per outer row for correlated, once for uncorrelated), only the output
         * row set differs, so a sensitive expression inside them cannot be affected by the
         * elimination. the caller (collectEvaluationDomain) excludes them when building the
         * domain.
         *
         * scope caveat: the fence covers exactly the classes detected by
         * containsNoneMovableOrVolatile, i.e. NoneMovableFunction (assert_true is the only
         * implementation in Doris today) and volatile expressions. other error-raising
         * expressions in the evaluation domain are deliberately NOT fenced: e.g. with
         * enable_strict_division_by_zero or on cast errors, a sibling conjunct such as
         * `ifnull(k in (...), false) and 1/(x) > 0` raises in the retained plan (the division
         * is evaluated on the rows the filter later discards) but is silently skipped after
         * the elimination prunes those rows inside the semi join, so the query returns a
         * result instead of failing. the same holds for the current conjunct when pair.first
         * turns a null mark into false. only NoneMovableFunction/volatile error semantics are
         * guaranteed to survive an elimination; other error behaviors are best-effort.
         */
        if (predicateSensitive) {
            // a sensitive expression inside the current predicate can observe the marker's
            // null-vs-false distinction, so both fields are fenced and the base-3 enumeration
            // below would be discarded entirely; skip it to avoid the exponential
            // N * 3^(N-1) * 4 fold cost for every such conjunct
            return Pair.of(false, false);
        }
        Map<Expression, Expression> replaceMap = Maps.newHashMap();
        boolean sameResultForFalseAndNull = true;
        boolean simplifiedForFalseAndNull = true;
        for (int i = 0; i < loopCount; ++i) {
            if (!sameResultForFalseAndNull && !simplifiedForFalseAndNull) {
                // both fields are monotonic: they start true and only become false, never
                // back to true, so once both are false no remaining tuple can change the
                // result and the rest of the enumeration can be skipped
                break;
            }
            replaceMap.clear();
            /*
             * replace other mark slots with true, false or null
             * otherLiterals.get(0) -> BooleanLiteral.TRUE
             * otherLiterals.get(1) -> BooleanLiteral.FALSE
             * otherLiterals.get(2) -> NullLiteral(BooleanType.INSTANCE)
             */
            int code = i;
            for (int j = 0; j < markSlotSize; ++j) {
                if (j == targetIdx) {
                    continue;
                }
                replaceMap.put(markJoinSlotReferenceList.get(j), otherLiterals.get(code % 3));
                code /= 3;
            }
            // a field is monotonic, so once it is false its folds are only used to flip it
            // from true to false and can be skipped for the rest of the enumeration
            if (sameResultForFalseAndNull) {
                // evaluate the original predicate with target slot taking false
                replaceMap.put(markJoinSlotReferenceList.get(targetIdx), BooleanLiteral.FALSE);
                Expression evalResultWithFalse = FoldConstantRule.evaluate(
                        ExpressionUtils.replace(predicate, replaceMap), ctx);
                // evaluate the original predicate with target slot taking null
                replaceMap.put(markJoinSlotReferenceList.get(targetIdx), NullLiteral.BOOLEAN_INSTANCE);
                Expression evalResultWithNull = FoldConstantRule.evaluate(
                        ExpressionUtils.replace(predicate, replaceMap), ctx);
                /*
                 * if the original predicate taking false or null evaluates to a value other than
                 * false or null, the false and null values of the target mark slot are
                 * distinguishable in the original predicate
                 */
                if (!isFalseOrNull(evalResultWithFalse) || !isFalseOrNull(evalResultWithNull)) {
                    sameResultForFalseAndNull = false;
                }
            }
            if (simplifiedForFalseAndNull) {
                // evaluate the simplified predicate with target slot taking false
                replaceMap.put(markJoinSlotReferenceList.get(targetIdx), BooleanLiteral.FALSE);
                Expression simplifiedEvalResultWithFalse = FoldConstantRule.evaluate(
                        ExpressionUtils.replace(simplifiedPredicate, replaceMap), ctx);
                // evaluate the simplified predicate with target slot taking null
                replaceMap.put(markJoinSlotReferenceList.get(targetIdx), NullLiteral.BOOLEAN_INSTANCE);
                Expression simplifiedEvalResultWithNull = FoldConstantRule.evaluate(
                        ExpressionUtils.replace(simplifiedPredicate, replaceMap), ctx);
                /*
                 * if the simplified predicate taking false or null evaluates to a value other than
                 * false or null, the target slot's null value cannot be replaced by false
                 */
                if (!isFalseOrNull(simplifiedEvalResultWithFalse)
                        || !isFalseOrNull(simplifiedEvalResultWithNull)) {
                    simplifiedForFalseAndNull = false;
                }
            }
        }
        // complete evaluation-domain fence: a sensitive expression anywhere in the evaluation
        // domain must fence pair.second (the elimination prunes the unmatched rows before the
        // sibling conjuncts and later subquery expressions), while pair.first is left as
        // inferred (the apply is kept and sibling/later expressions cannot observe the marker's
        // null-vs-false mapping)
        if (evaluationDomainSensitive) {
            sameResultForFalseAndNull = false;
        }
        return Pair.of(simplifiedForFalseAndNull, sameResultForFalseAndNull);
    }

    /*
     * whether any expression in the evaluation domain is sensitive for mark join elimination:
     * a NoneMovableFunction (assert_true is the only implementation today) or a volatile
     * expression. other error-raising expressions (strict division-by-zero, cast errors) are
     * deliberately not covered here, so only the NoneMovableFunction/volatile error semantics
     * are guaranteed to survive a mark join elimination.
     */
    private static boolean containsNoneMovableOrVolatile(Collection<Expression> expressions) {
        for (Expression expression : expressions) {
            if (expression.containsVolatileExpression() || expression.containsType(NoneMovableFunction.class)) {
                return true;
            }
        }
        return false;
    }

    private static boolean isFalseOrNull(Expression expression) {
        return expression.isNullLiteral() || BooleanLiteral.FALSE.equals(expression);
    }

    /**
     * infer notNulls slot from predicate
     */
    public static Set<Slot> inferNotNullSlots(Set<Expression> predicates, CascadesContext cascadesContext) {
        return inferNotNullSlots(predicates, collectNotNullInferenceTargetSlots(predicates), cascadesContext);
    }

    /**
     * infer notNulls slot from predicate but these slots must be in the given target slots.
     */
    public static Set<Slot> inferNotNullSlots(Set<Expression> predicates, Set<Slot> targetSlots,
            CascadesContext cascadesContext) {
        return inferNotNullSlots(predicates, targetSlots, cascadesContext, ExpressionUtils::isFalseOrNull);
    }

    private static Set<Slot> inferNotNullSlots(Set<Expression> predicates, Set<Slot> targetSlots,
            CascadesContext cascadesContext, Predicate<Expression> nullInputResultPredicate) {
        ImmutableSet.Builder<Slot> notNullSlots = ImmutableSet.builderWithExpectedSize(targetSlots.size());
        Set<Slot> inputSlots = new HashSet<>();
        for (Expression predicate : predicates) {
            if (predicate.getWidth() > MAX_INFER_NOT_NULL_EXPR_WIDTH
                    || predicate.getDepth() > MAX_INFER_NOT_NULL_EXPR_DEPTH) {
                continue;
            }
            Set<Slot> predicateInputSlots = predicate.getInputSlots();
            Set<Slot> candidateSlots = Sets.intersection(predicateInputSlots, targetSlots);
            if (candidateSlots.isEmpty()) {
                continue;
            }
            Optional<Set<Slot>> mergedInputSlots = mergeInputSlotsWithinLimit(inputSlots, predicateInputSlots);
            if (!mergedInputSlots.isPresent()) {
                continue;
            }
            inputSlots = mergedInputSlots.get();
            for (Slot slot : candidateSlots) {
                if (matchesWhenSlotIsNull(predicate, slot, cascadesContext, nullInputResultPredicate)) {
                    notNullSlots.add(slot);
                }
            }
        }
        return notNullSlots.build();
    }

    private static Set<Slot> collectNotNullInferenceTargetSlots(Set<Expression> expressions) {
        Set<Slot> targetSlots = new HashSet<>();
        for (Expression expression : expressions) {
            for (Slot slot : expression.getInputSlots()) {
                if (!(slot instanceof MarkJoinSlotReference)) {
                    targetSlots.add(slot);
                }
            }
        }
        return targetSlots;
    }

    private static boolean matchesWhenSlotIsNull(Expression expression, Slot slot, CascadesContext cascadesContext,
            Predicate<Expression> nullInputResultPredicate) {
        Map<Expression, Expression> replaceMap = new HashMap<>();
        Literal nullLiteral = new NullLiteral(slot.getDataType());
        replaceMap.put(slot, nullLiteral);
        Expression evalExpr = FoldConstantRule.evaluate(
                ExpressionUtils.replace(expression, replaceMap),
                new ExpressionRewriteContext(cascadesContext));
        return nullInputResultPredicate.apply(evalExpr);
    }

    private static Optional<Set<Slot>> mergeInputSlotsWithinLimit(Set<Slot> inputSlots, Set<Slot> predicateInputSlots) {
        if (predicateInputSlots.size() > MAX_INFER_NOT_NULL_INPUT_SLOTS) {
            return Optional.empty();
        }
        Set<Slot> mergedInputSlots = new HashSet<>(inputSlots);
        mergedInputSlots.addAll(predicateInputSlots);
        if (mergedInputSlots.size() > MAX_INFER_NOT_NULL_INPUT_SLOTS) {
            return Optional.empty();
        }
        return Optional.of(mergedInputSlots);
    }

    /**
     * infer notNulls slot from predicate
     */
    public static Set<Expression> inferNotNull(Set<Expression> predicates, CascadesContext cascadesContext) {
        return buildNotNullPredicates(inferNotNullSlots(predicates, cascadesContext));
    }

    /**
     * Infer not-null predicates for an aggregate that ignores rows with SQL NULL arguments.
     *
     * <p>The caller must first establish the aggregate's null-input contract. Even for a
     * null-ignoring aggregate, a row can only be discarded when its argument evaluates to SQL
     * NULL. FALSE is null-rejecting as a filter predicate, but it is a valid aggregate argument
     * and must be kept.
     */
    public static Set<Expression> inferNotNullForNullIgnoringAggregate(
            Set<Expression> arguments, CascadesContext cascadesContext) {
        Set<Slot> targetSlots = collectNotNullInferenceTargetSlots(arguments);
        Set<Slot> notNullSlots = inferNotNullSlots(
                arguments, targetSlots, cascadesContext, Expression::isNullLiteral);
        return buildNotNullPredicates(notNullSlots);
    }

    private static Set<Expression> buildNotNullPredicates(Set<Slot> notNullSlots) {
        ImmutableSet.Builder<Expression> newPredicates = ImmutableSet.builderWithExpectedSize(notNullSlots.size());
        for (Slot slot : notNullSlots) {
            newPredicates.add(new Not(new IsNull(slot), false));
        }
        return newPredicates.build();
    }

    public static boolean isGeneratedNotNull(Expression expression) {
        return expression instanceof Not
                && ((Not) expression).isGeneratedIsNotNull()
                && ((Not) expression).child() instanceof IsNull;
    }

    /** flatExpressions */
    public static <E extends Expression> Set<E> flatExpressions(List<List<E>> expressionLists) {
        int num = 0;
        for (List<E> expressionList : expressionLists) {
            num += expressionList.size();
        }

        ImmutableSet.Builder<E> flatten = ImmutableSet.builderWithExpectedSize(num);
        for (List<E> expressionList : expressionLists) {
            flatten.addAll(expressionList);
        }
        return flatten.build();
    }

    /** containsTypes */
    public static boolean containsTypes(
            Collection<? extends Expression> expressions, Collection<Class<? extends Expression>> types) {
        return containsTypes(expressions, types.toArray(new Class[0]));
    }

    /** containsTypes */
    public static boolean containsTypes(
            Collection<? extends Expression> expressions, Class<? extends Expression>... types) {
        if (types.length == 1) {
            int classId = SuperClassId.getClassId(types[0]);
            for (Expression expression : expressions) {
                if (expression.getAllChildrenTypes().get(classId)) {
                    return true;
                }
            }
        } else {
            BitSet typeIds = new BitSet();
            for (Class<?> type : types) {
                typeIds.set(SuperClassId.getClassId(type));
            }
            for (Expression expression : expressions) {
                if (expression.getAllChildrenTypes().intersects(typeIds)) {
                    return true;
                }
            }
        }
        return false;
    }

    /** allMatch */
    public static boolean allMatch(
            Collection<? extends Expression> expressions, Predicate<Expression> predicate) {
        for (Expression expression : expressions) {
            if (!predicate.test(expression)) {
                return false;
            }
        }
        return true;
    }

    /** anyMatch */
    public static boolean anyMatch(
            Collection<? extends Expression> expressions, Predicate<Expression> predicate) {
        for (Expression expression : expressions) {
            if (predicate.test(expression)) {
                return true;
            }
        }
        return false;
    }

    /** deapAnyMatch */
    public static boolean deepAnyMatch(
            Collection<? extends Expression> expressions, Predicate<TreeNode<Expression>> predicate) {
        for (Expression expression : expressions) {
            if (expression.anyMatch(predicate)) {
                return true;
            }
        }
        return false;
    }

    /** deapNoneMatch */
    public static boolean deepNoneMatch(
            Collection<? extends Expression> expressions, Predicate<TreeNode<Expression>> predicate) {
        for (Expression expression : expressions) {
            if (expression.anyMatch(predicate)) {
                return false;
            }
        }
        return true;
    }

    public static <E> Set<E> collect(Collection<? extends Expression> expressions,
            Predicate<TreeNode<Expression>> predicate) {
        ImmutableSet.Builder<E> set = ImmutableSet.builder();
        for (Expression expr : expressions) {
            set.addAll(expr.collect(predicate));
        }
        return set.build();
    }

    public static <E> Set<E> collectWithTest(Collection<? extends Expression> expressions,
            Predicate<TreeNode<Expression>> predicate, Predicate<TreeNode<Expression>> test) {
        ImmutableSet.Builder<E> set = ImmutableSet.builder();
        for (Expression expr : expressions) {
            set.addAll(expr.collectWithTest(predicate, test));
        }
        return set.build();
    }

    public static <E> List<E> collectToList(Collection<? extends Expression> expressions,
            Predicate<TreeNode<Expression>> predicate) {
        ImmutableList.Builder<E> list = ImmutableList.builder();
        for (Expression expr : expressions) {
            list.addAll(expr.collectToList(predicate));
        }
        return list.build();
    }

    /**
     * extract uniform slot for the given predicate, such as a = 1 and b = 2
     */
    public static ImmutableMap<Slot, Expression> extractUniformSlot(Expression expression) {
        ImmutableMap.Builder<Slot, Expression> builder = new ImmutableMap.Builder<>();
        if (expression instanceof And) {
            expression.children().forEach(child -> builder.putAll(extractUniformSlot(child)));
        }
        if (expression instanceof EqualTo) {
            if (isInjective(expression.child(0)) && expression.child(1).isConstant()) {
                builder.put((Slot) expression.child(0), expression.child(1));
            } else {
                // length(str_col)=0 => str_col=''
                if (expression.child(0) instanceof Length
                        && expression.child(1).equals(new IntegerLiteral(0))) {
                    Length len = (Length) expression.child(0);
                    if (len.child() instanceof Slot && len.child().getDataType().isStringLikeType()) {
                        builder.put((Slot) len.child(), new StringLiteral(""));
                    }
                }
            }
        }
        return builder.build();
    }

    // TODO: Add more injective functions
    public static boolean isInjective(Expression expression) {
        return expression instanceof Slot;
    }

    /**
     * Whether this aggregate preserves the uniqueness of its argument for single-row groups.
     *
     * <p>The argument must trace back to one slot through injective casts only. MIN and MAX then
     * return that argument value unchanged. SUM and AVG can additionally coerce the argument to
     * their result type, so that conversion must also be injective over the original slot type.</p>
     */
    public static boolean isInjectiveAgg(Expression agg) {
        if (!(agg instanceof Sum || agg instanceof Avg || agg instanceof Max || agg instanceof Min)) {
            return false;
        }

        Expression source = getExpressionCoveredBySafetyCast(agg.child(0));
        if (!(source instanceof Slot)) {
            return false;
        }

        if (agg instanceof Max || agg instanceof Min) {
            return true;
        }
        return source.getDataType().isInjectiveCastTo(agg.getDataType());
    }

    /**
     * Whether a single-row group always produces the same aggregate result.
     *
     * <p>COUNT(*) always consumes its only row. Argument-based COUNT and NDV consume the row only
     * when every argument is non-null, so nullable arguments may produce either zero or one across
     * otherwise single-row groups. Keep the proof conservative and inspect the complete argument
     * expressions rather than only their input slots.</p>
     */
    public static boolean isUniformAgg(Expression agg) {
        if (agg instanceof Count && ((Count) agg).isCountStar()) {
            return true;
        }
        if (!(agg instanceof Count || agg instanceof Ndv)) {
            return false;
        }
        return agg.getArguments().stream().allMatch(Expression::notNullable);
    }

    public static <E> Set<E> mutableCollect(List<? extends Expression> expressions,
            Predicate<TreeNode<Expression>> predicate) {
        Set<E> set = new HashSet<>();
        for (Expression expr : expressions) {
            set.addAll(expr.collect(predicate));
        }
        return set;
    }

    /** collectAll */
    public static <E> List<E> collectAll(Collection<? extends Expression> expressions,
            Predicate<TreeNode<Expression>> predicate) {
        switch (expressions.size()) {
            case 0:
                return ImmutableList.of();
            default: {
                ImmutableList.Builder<E> result = ImmutableList.builder();
                for (Expression expr : expressions) {
                    result.addAll((Set) expr.collect(predicate));
                }
                return result.build();
            }
        }
    }

    public static List<List<Expression>> rollupToGroupingSets(List<Expression> rollupExpressions) {
        List<List<Expression>> groupingSets = Lists.newArrayList();
        for (int end = rollupExpressions.size(); end >= 0; --end) {
            groupingSets.add(rollupExpressions.subList(0, end));
        }
        return groupingSets;
    }

    /**
     * check and maybe commute for predications except not pred.
     */
    public static Optional<Expression> checkAndMaybeCommute(Expression expression) {
        if (expression instanceof Not) {
            return Optional.empty();
        }
        if (expression instanceof InPredicate) {
            InPredicate predicate = ((InPredicate) expression);
            if (!predicate.getCompareExpr().isSlot()
                    || predicate.getOptions().size() > Config.max_distribution_pruner_recursion_depth) {
                return Optional.empty();
            }
            return Optional.ofNullable(predicate.optionsAreLiterals() ? expression : null);
        } else if (expression instanceof ComparisonPredicate) {
            ComparisonPredicate predicate = ((ComparisonPredicate) expression);
            if (predicate.left() instanceof Literal) {
                predicate = predicate.commute();
            }
            return Optional.ofNullable(predicate.left().isSlot() && predicate.right().isLiteral() ? predicate : null);
        } else if (expression instanceof IsNull) {
            return Optional.ofNullable(((IsNull) expression).child().isSlot() ? expression : null);
        }
        return Optional.empty();
    }

    public static List<List<Expression>> cubeToGroupingSets(List<Expression> cubeExpressions) {
        List<List<Expression>> groupingSets = Lists.newArrayList();
        cubeToGroupingSets(cubeExpressions, 0, Lists.newArrayList(), groupingSets);
        return groupingSets;
    }

    private static void cubeToGroupingSets(List<Expression> cubeExpressions, int activeIndex,
            List<Expression> currentGroupingSet, List<List<Expression>> groupingSets) {
        if (activeIndex == cubeExpressions.size()) {
            groupingSets.add(currentGroupingSet);
            return;
        }

        // use current expression
        List<Expression> newCurrentGroupingSet = Lists.newArrayList(currentGroupingSet);
        newCurrentGroupingSet.add(cubeExpressions.get(activeIndex));
        cubeToGroupingSets(cubeExpressions, activeIndex + 1, newCurrentGroupingSet, groupingSets);

        // skip current expression
        cubeToGroupingSets(cubeExpressions, activeIndex + 1, currentGroupingSet, groupingSets);
    }

    /**
     * Get input slot set from list of expressions.
     */
    public static Set<Slot> getInputSlotSet(Collection<? extends Expression> exprs) {
        Set<Slot> set = new HashSet<>();
        for (Expression expr : exprs) {
            set.addAll(expr.getInputSlots());
        }
        return set;
    }

    public static Expression getExpressionCoveredByCast(Expression expression) {
        while (expression instanceof Cast) {
            expression = ((Cast) expression).child();
        }
        return expression;
    }

    /**
     * Strip only casts that preserve distinctness of the child expression.
     */
    public static Expression getExpressionCoveredBySafetyCast(Expression expression) {
        while (expression instanceof Cast) {
            if (((Cast) expression).child().getDataType().isInjectiveCastTo(expression.getDataType())) {
                expression = ((Cast) expression).child();
            } else {
                break;
            }
        }
        return expression;
    }

    /**
     * the expressions can be used as runtime filter targets
     */
    public static Expression getSingleNumericSlotOrExpressionCoveredByCast(Expression expression) {
        if (expression.getInputSlots().size() == 1) {
            Slot slot = expression.getInputSlots().iterator().next();
            if (slot.getDataType() instanceof NumericType) {
                return expression.getInputSlots().iterator().next();
            }
        }
        // for other datatype, only support cast.
        // example: T1 join T2 on subStr(T1.a, 1,4) = subStr(T2.a, 1,4)
        // the cost of subStr is too high, and hence we do not generate RF subStr(T2.a, 1,4)->subStr(T1.a, 1,4)
        while (expression instanceof Cast) {
            expression = ((Cast) expression).child();
        }
        return expression;
    }

    /**
     * To check whether a slot is constant after passing through a filter
     */
    public static boolean checkSlotConstant(Slot slot, Set<Expression> predicates) {
        return predicates.stream().anyMatch(predicate -> {
            if (predicate instanceof EqualTo) {
                EqualTo equalTo = (EqualTo) predicate;
                return (equalTo.left() instanceof Literal && equalTo.right().equals(slot))
                        || (equalTo.right() instanceof Literal && equalTo.left().equals(slot));
            }
            return false;
        });
    }

    /**
     * Check the expression is inferred or not, if inferred return true, nor return false
     */
    public static boolean isInferred(Expression expression) {
        return expression.accept(new DefaultExpressionVisitor<Boolean, Void>() {

            @Override
            public Boolean visit(Expression expr, Void context) {
                boolean inferred = expr.isInferred();
                if (expr.isInferred() || expr.children().isEmpty()) {
                    return inferred;
                }
                inferred = true;
                for (Expression child : expr.children()) {
                    inferred = inferred && child.accept(this, context);
                }
                return inferred;
            }
        }, null);
    }

    /** distinctSlotByName */
    public static List<Slot> distinctSlotByName(List<Slot> slots) {
        Set<String> existSlotNames = new HashSet<>(slots.size() * 2);
        Builder<Slot> distinctSlots = ImmutableList.builderWithExpectedSize(slots.size());
        for (Slot slot : slots) {
            String name = slot.getName();
            if (existSlotNames.add(name)) {
                distinctSlots.add(slot);
            }
        }
        return distinctSlots.build();
    }

    /** containsWindowExpression */
    public static boolean containsWindowExpression(List<NamedExpression> expressions) {
        for (NamedExpression expression : expressions) {
            if (expression.containsType(WindowExpression.class)) {
                return true;
            }
        }
        return false;
    }

    /** filter */
    public static <E extends Expression> List<E> filter(List<? extends Expression> expressions, Class<E> clazz) {
        ImmutableList.Builder<E> result = ImmutableList.builderWithExpectedSize(expressions.size());
        for (Expression expression : expressions) {
            if (clazz.isInstance(expression)) {
                result.add((E) expression);
            }
        }
        return result.build();
    }

    /** test whether unionConstExprs satisfy conjuncts */
    public static boolean unionConstExprsSatisfyConjuncts(LogicalUnion union, Set<Expression> conjuncts) {
        CascadesContext tempCascadeContext = CascadesContext.initContext(
                ConnectContext.get().getStatementContext(), union, PhysicalProperties.ANY);
        ExpressionRewriteContext rewriteContext = new ExpressionRewriteContext(tempCascadeContext);
        for (List<NamedExpression> constOutput : union.getConstantExprsList()) {
            Map<Expression, Expression> replaceMap = new HashMap<>();
            for (int i = 0; i < constOutput.size(); i++) {
                Expression output = constOutput.get(i);
                if (output instanceof Alias) {
                    replaceMap.put(union.getOutput().get(i), ((Alias) output).child());
                } else {
                    replaceMap.put(union.getOutput().get(i), output);
                }
            }
            for (Expression conjunct : conjuncts) {
                Expression res = FoldConstantRule.evaluate(ExpressionUtils.replace(conjunct, replaceMap),
                        rewriteContext);
                if (!res.equals(BooleanLiteral.TRUE)) {
                    return false;
                }
            }
        }
        return true;
    }

    /**
     * Try to substitute the uniform constant values of {@code childTrait} into {@code expr}. If all
     * input slots of {@code expr} have a known uniform constant value in {@code childTrait} and the
     * substituted expression is a constant, return it. e.g. for a project expression
     * `days_sub(begin_time, 1)` over a child where `begin_time` is a uniform constant slot, returns
     * `days_sub('2026-07-28 00:00:00', 1)`, so the projected slot can also be registered as a
     * uniform constant and downstream constant propagation can fold predicates over it.
     */
    public static Optional<Expression> foldToConstantByUniformValues(Expression expr, DataTrait childTrait) {
        Set<Slot> inputSlots = expr.getInputSlots();
        if (inputSlots.isEmpty()) {
            return Optional.empty();
        }
        Map<Expression, Expression> replaceMap = new HashMap<>();
        for (Slot slot : inputSlots) {
            if (!childTrait.isUniformAndHasConstValue(slot)) {
                return Optional.empty();
            }
            replaceMap.put(slot, childTrait.getUniformValue(slot).get());
        }
        // Fold native decimal casts before slot replacement so only slot-derived casts use BE rounding.
        Expression prepared = expr.anyMatch(node -> node instanceof Cast && ((Cast) node).isConstant()
                && ((Cast) node).requiresBeDecimalCast())
                ? FoldConstantRuleOnFE.evaluateWithoutContext(expr) : expr;
        Expression constantExpr = replace(prepared, replaceMap);
        if (hasUnsupportedBeDecimalCast(constantExpr)) {
            // A uniform trait must not suppress a cast error that only BE can detect.
            return Optional.empty();
        }
        if (constantExpr.isConstant()) {
            // Only slot-derived expressions ran their decimal cast in BE; SQL constants keep FE semantics.
            Optional<Literal> modeled = foldKnownBeExpression(constantExpr);
            if (modeled.isPresent()) {
                return Optional.of(modeled.get());
            }
        }
        return constantExpr.isConstant() ? Optional.of(constantExpr) : Optional.empty();
    }

    /** Model a known BE decimal cast only inside wrappers with a matching FE fold. */
    public static Optional<Literal> foldKnownBeExpression(Expression expr) {
        if (expr instanceof Cast || !expr.isConstant()
                || !expr.anyMatch(node -> node instanceof Cast && ((Cast) node).requiresBeDecimalCast())) {
            return Optional.empty();
        }
        Optional<Expression> modeled = substituteBeFloatingCasts(expr, Optional.empty(), new IdentityHashMap<>());
        if (!modeled.isPresent()) {
            return Optional.empty();
        }
        try {
            Expression folded = FoldConstantRuleOnFE.evaluateWithoutContext(modeled.get());
            if (folded instanceof Literal && !(folded instanceof NullLiteral)
                    && (!(folded instanceof FloatLiteral || folded instanceof DoubleLiteral)
                    || Double.isFinite(((Number) ((Literal) folded).getValue()).doubleValue()))) {
                return Optional.of((Literal) folded);
            }
        } catch (IllegalArgumentException | ArithmeticException ignored) {
            // Invalid arithmetic stays symbolic until BE evaluates it.
        }
        return Optional.empty();
    }

    /** FE evaluates a native SQL constant before BE sees it, so retain its FE value in uniform traits. */
    public static Expression foldNativeConstantForUniform(Expression expr) {
        if (!expr.isConstant() || !expr.anyMatch(node -> node instanceof Cast
                && ((Cast) node).requiresBeDecimalCast())) {
            return expr;
        }
        Expression folded = FoldConstantRuleOnFE.evaluateWithoutContext(expr);
        return folded instanceof Literal ? folded : expr;
    }

    /** check constant value the expression */
    public static Optional<Literal> checkConstantExpr(Expression expr, Optional<ExpressionRewriteContext> context) {
        // Identity keys keep distinct implicit casts separate while reusing values verified in this proof.
        return checkConstantExpr(expr, context, new IdentityHashMap<>(), !containsBeDecimalCast(expr));
    }

    private static Optional<Literal> checkConstantExpr(Expression expr, Optional<ExpressionRewriteContext> context,
            Map<Expression, Optional<Literal>> known, boolean alreadyProven) {
        if (known.containsKey(expr)) {
            return known.get(expr);
        }
        Optional<Literal> result = Optional.empty();
        if (expr instanceof Literal) {
            result = Optional.of((Literal) expr);
        } else if (expr instanceof Alias) {
            result = checkConstantExpr(((Alias) expr).child(), context, known, false);
        } else if (context.isPresent()) {
            if (!alreadyProven && hasUnprovenBeDecimalCast(expr, context, known)) {
                // Keep the symbolic uniform value for non-null proofs, but do not publish FE-rounded BE casts.
                result = Optional.empty();
            } else if (known.containsKey(expr)) {
                result = known.get(expr);
            } else {
                // Proof can populate known descendants; rebuild only after it has finished.
                Expression prepared = withVerifiedChildren(expr, known);
                if (prepared.isConstant()) {
                    Expression evalExpr = FoldConstantRule.evaluate(prepared, context.get());
                    if (evalExpr instanceof Literal) {
                        result = Optional.of((Literal) evalExpr);
                    }
                }
            }
        }
        known.put(expr, result);
        return result;
    }

    private static Expression withVerifiedChildren(Expression expr, Map<Expression, Optional<Literal>> known) {
        Optional<Literal> verifiedValue = known.get(expr);
        if (verifiedValue != null && verifiedValue.isPresent()) {
            return verifiedValue.get();
        }
        if (expr.arity() == 0) {
            return expr;
        }
        boolean changed = false;
        ImmutableList.Builder<Expression> children = ImmutableList.builderWithExpectedSize(expr.arity());
        for (Expression child : expr.children()) {
            // A verified value can sit below a wrapper; do not fold its original subtree again.
            Expression verified = withVerifiedChildren(child, known);
            changed |= verified != child;
            children.add(verified);
        }
        return changed ? expr.withChildren(children.build()) : expr;
    }

    /** Preserve an identical BE-owned uniform expression without evaluating its value on FE. */
    public static Optional<Expression> checkUniformValue(Expression expr,
            Optional<ExpressionRewriteContext> context) {
        while (expr instanceof Alias) {
            expr = ((Alias) expr).child();
        }
        Map<Expression, Optional<Literal>> known = new IdentityHashMap<>();
        if (containsBeDecimalCast(expr) && hasUnprovenBeDecimalCast(expr, context, known)) {
            Optional<Literal> modeled = foldKnownBeExpression(expr);
            if (modeled.isPresent()) {
                return Optional.of(modeled.get());
            }
            // Compare identical symbolic floating expressions only when every operation is total.
            return canKeepSymbolicUniform(expr, context, known) ? Optional.of(expr) : Optional.empty();
        }
        return checkConstantExpr(expr, context, known, true).map(value -> value);
    }

    /** Floating wrappers whose FE literal folds use the same operations as BE after BE casts are modeled. */
    public static boolean isSupportedBeFloatingWrapper(Expression expr) {
        return (expr instanceof Add || expr instanceof Subtract || expr instanceof Multiply
                    || expr instanceof Divide || expr instanceof Abs || expr instanceof Floor
                    || expr instanceof Ceil || expr instanceof Round)
                && expr.getDataType().isFloatLikeType();
    }

    private static boolean hasUnsupportedBeDecimalCast(Expression expr) {
        return expr.anyMatch(node -> node instanceof Cast && ((Cast) node).requiresBeDecimalCast()
                && !(((Cast) node).child().getDataType().isDecimalV3Type()
                && ((Cast) node).getDataType().isFloatLikeType()));
    }

    private static boolean canKeepSymbolicUniform(Expression expr,
            Optional<ExpressionRewriteContext> context, Map<Expression, Optional<Literal>> known) {
        if (expr instanceof Cast && expr.child(0).getDataType().isDecimalV3Type()
                && expr.getDataType().isFloatLikeType()) {
            Optional<Literal> input = checkConstantExpr(expr.child(0), context, known, false);
            return input.isPresent() && input.get() instanceof DecimalV3Literal;
        }
        if (expr instanceof Cast && expr.child(0).getDataType().isFloatType()
                && expr.getDataType().isDoubleType()) {
            // Widening a symbolic FLOAT is total and preserves its already rounded value.
            return canKeepSymbolicUniform(expr.child(0), context, known);
        }
        if ((expr instanceof Add || expr instanceof Subtract || expr instanceof Multiply)
                && expr.getDataType().isFloatLikeType()) {
            return expr.children().stream().allMatch(child -> canKeepSymbolicUniform(child, context, known));
        }
        if (expr instanceof Abs && expr.getDataType().isFloatLikeType()) {
            return canKeepSymbolicUniform(expr.child(0), context, known);
        }
        if (expr instanceof ComparisonPredicate || expr instanceof InPredicate || expr instanceof And
                || expr instanceof Or
                || expr instanceof Not || expr instanceof IsNull) {
            // These operators are total for known numeric operands and preserve identical symbolic casts.
            return expr.children().stream().allMatch(child -> canKeepSymbolicUniform(child, context, known));
        }
        return checkConstantExpr(expr, context, known, false).isPresent();
    }

    /** Whether FE evaluation could disagree with a BE-owned decimal cast in this expression. */
    public static boolean hasUnprovenBeDecimalCast(Expression expr,
            Optional<ExpressionRewriteContext> context) {
        return containsBeDecimalCast(expr)
                && hasUnprovenBeDecimalCast(expr, context, new IdentityHashMap<>());
    }

    private static boolean hasUnprovenBeDecimalCast(Expression expr,
            Optional<ExpressionRewriteContext> context, Map<Expression, Optional<Literal>> known) {
        if (known.containsKey(expr) && known.get(expr).isPresent()) {
            return false;
        }
        if (expr instanceof Cast && ((Cast) expr).getDataType().isIntegralType()
                && ((Cast) expr).child() instanceof Cast
                && ((Cast) ((Cast) expr).child()).requiresBeDecimalCast()) {
            // This proof already visits the decimal input; descending again can double work at every nesting level.
            return !hasSameIntegralValueAfterBeCast((Cast) expr, context, known);
        }
        if (expr instanceof Cast && ((Cast) expr).getDataType().isIntegralType()
                && expr.child(0).getDataType().isFloatLikeType()
                && containsUnverifiedBeDecimalCast(expr.child(0), known)) {
            // Integer widening only needs the already verified child; its input is not a floating wrapper.
            return !hasSameWrappedIntegralValueAfterBeCast((Cast) expr, context, known);
        }
        if (expr instanceof Cast && ((Cast) expr).getDataType().isFloatType()
                && ((Cast) expr).child() instanceof Cast
                && ((Cast) ((Cast) expr).child()).requiresBeDecimalCast()) {
            return !hasSameFloatValueAfterBeCast((Cast) expr, context, known);
        }
        if (expr instanceof Cast && ((Cast) expr).requiresBeDecimalCast()) {
            Cast cast = (Cast) expr;
            Optional<Literal> input = checkConstantExpr(cast.child(), context, known, false);
            return !input.isPresent() || !(input.get() instanceof DecimalV3Literal)
                    || !cast.hasSameFeAndBeFloatingValue((DecimalV3Literal) input.get());
        }
        for (Expression child : expr.children()) {
            if (hasUnprovenBeDecimalCast(child, context, known)) {
                return true;
            }
        }
        return false;
    }

    private static boolean containsBeDecimalCast(Expression expr) {
        return expr.anyMatch(node -> node instanceof Cast && ((Cast) node).requiresBeDecimalCast());
    }

    private static boolean containsUnverifiedBeDecimalCast(Expression expr,
            Map<Expression, Optional<Literal>> known) {
        if (known.containsKey(expr) && known.get(expr).isPresent()) {
            return false;
        }
        if (expr instanceof Cast && ((Cast) expr).requiresBeDecimalCast()) {
            return true;
        }
        for (Expression child : expr.children()) {
            if (containsUnverifiedBeDecimalCast(child, known)) {
                return true;
            }
        }
        return false;
    }

    private static boolean hasSameIntegralValueAfterBeCast(Cast outer,
            Optional<ExpressionRewriteContext> context, Map<Expression, Optional<Literal>> known) {
        if (!outer.getDataType().isIntegralType() || !(outer.child() instanceof Cast)) {
            return false;
        }
        Cast inner = (Cast) outer.child();
        if (!inner.requiresBeDecimalCast() || !inner.getDataType().isFloatLikeType()) {
            return false;
        }
        Optional<Literal> input = checkConstantExpr(inner.child(), context, known, false);
        if (!input.isPresent() || !(input.get() instanceof DecimalV3Literal)) {
            return false;
        }
        DecimalV3Literal decimal = (DecimalV3Literal) input.get();
        Optional<Double> beValue = inner.getBeFloatingValue(decimal);
        double feValue = inner.getDataType().isFloatType()
                ? decimal.getBigDecimalValue().floatValue() : decimal.getBigDecimalValue().doubleValue();
        if (!Double.isFinite(feValue)) {
            return false;
        }
        BigInteger feInteger = new BigDecimal(feValue).toBigInteger();
        BigInteger beInteger;
        if (beValue.isPresent()) {
            beInteger = new BigDecimal(beValue.get()).toBigInteger();
        } else if (inner.child().getDataType() instanceof DecimalV3Type
                && ((DecimalV3Type) inner.child().getDataType()).getPrecision() > 38) {
            // BE's wide-integer path has several floating rounds. A wider error interval must
            // stay wholly within one integer before it can establish the final cast result.
            BigDecimal exact = decimal.getBigDecimalValue();
            DecimalV3Type sourceType = (DecimalV3Type) inner.child().getDataType();
            if (sourceType.getScale() < 0 || exact.stripTrailingZeros().scale() > sourceType.getScale()) {
                return false;
            }
            BigInteger raw = exact.setScale(sourceType.getScale(), RoundingMode.UNNECESSARY).unscaledValue();
            if (raw.abs().compareTo(BigInteger.TEN.pow(sourceType.getPrecision())) >= 0) {
                return false;
            }
            BigDecimal magnitude = exact.abs().max(BigDecimal.ONE);
            BigDecimal error = magnitude.multiply(inner.getDataType().isFloatType()
                    ? new BigDecimal("0.000001") : new BigDecimal("0.000000000001"));
            BigInteger low = exact.subtract(error).toBigInteger();
            BigInteger high = exact.add(error).toBigInteger();
            if (!low.equals(high)) {
                return false;
            }
            beInteger = low;
        } else {
            return false;
        }
        Optional<Pair<BigDecimal, BigDecimal>> range = TypeCoercionUtils.getDataTypeMinMaxValue(outer.getDataType());
        boolean same = feInteger.equals(beInteger) && range.isPresent()
                && new BigDecimal(feInteger).compareTo(range.get().first) >= 0
                && new BigDecimal(feInteger).compareTo(range.get().second) <= 0;
        if (same) {
            // Fold the verified decimal literal once, so a parent cast need not revisit its entire subtree.
            Cast concreteInner = (Cast) inner.withChildren(ImmutableList.of(decimal));
            Expression concreteOuter = outer.withChildren(ImmutableList.of(concreteInner));
            Expression folded = context.isPresent() ? FoldConstantRule.evaluate(concreteOuter, context.get())
                    : FoldConstantRuleOnFE.evaluateWithoutContext(concreteOuter);
            if (folded instanceof IntegerLikeLiteral) {
                known.put(outer, Optional.of((Literal) folded));
            }
        }
        return same;
    }

    private static boolean hasSameFloatValueAfterBeCast(Cast outer,
            Optional<ExpressionRewriteContext> context, Map<Expression, Optional<Literal>> known) {
        if (!outer.getDataType().isFloatType() || !(outer.child() instanceof Cast)) {
            return false;
        }
        Cast inner = (Cast) outer.child();
        if (!inner.getDataType().isDoubleType() || !inner.requiresBeDecimalCast()) {
            return false;
        }
        Optional<Literal> input = checkConstantExpr(inner.child(), context, known, false);
        if (!input.isPresent() || !(input.get() instanceof DecimalV3Literal)) {
            return false;
        }
        DecimalV3Literal decimal = (DecimalV3Literal) input.get();
        Optional<Double> beValue = inner.getBeFloatingValue(decimal);
        return beValue.isPresent() && Float.floatToRawIntBits(beValue.get().floatValue())
                == Float.floatToRawIntBits((float) decimal.getBigDecimalValue().doubleValue());
    }

    private static boolean hasSameWrappedIntegralValueAfterBeCast(Cast outer,
            Optional<ExpressionRewriteContext> context, Map<Expression, Optional<Literal>> known) {
        Optional<Expression> beChild = substituteBeFloatingCasts(outer.child(), context, known);
        if (!beChild.isPresent()) {
            return false;
        }
        Optional<BigInteger> feValue = integralValueOfFloat(outer.child(), outer.getDataType(), context, known);
        Optional<BigInteger> beValue = integralValueOfFloat(beChild.get(), outer.getDataType(), context, known);
        if (!feValue.isPresent() || !feValue.equals(beValue)) {
            return false;
        }
        Literal verified = outer.getDataType().isLargeIntType() ? Literal.of(feValue.get())
                : Literal.convertToTypedLiteral(feValue.get(), outer.getDataType());
        if (verified != null) {
            // Cache the final integer after both paths agree, so enclosing casts reuse this proof.
            known.put(outer, Optional.of(verified));
        }
        return true;
    }

    private static Optional<BigInteger> integralValueOfFloat(Expression floating, DataType integralType,
            Optional<ExpressionRewriteContext> context, Map<Expression, Optional<Literal>> known) {
        Expression prepared = withVerifiedChildren(floating, known);
        Expression folded = context.isPresent() ? FoldConstantRule.evaluate(prepared, context.get())
                : FoldConstantRuleOnFE.evaluateWithoutContext(prepared);
        if (!(folded instanceof FloatLiteral || folded instanceof DoubleLiteral)) {
            return Optional.empty();
        }
        // FloatLiteral's decimal string is shorter than its stored binary32 value near wide integers.
        double value = ((Number) ((Literal) folded).getValue()).doubleValue();
        if (!Double.isFinite(value)) {
            return Optional.empty();
        }
        BigInteger integer = new BigDecimal(value).toBigInteger();
        Optional<Pair<BigDecimal, BigDecimal>> range = TypeCoercionUtils.getDataTypeMinMaxValue(integralType);
        return range.isPresent() && new BigDecimal(integer).compareTo(range.get().first) >= 0
                && new BigDecimal(integer).compareTo(range.get().second) <= 0
                ? Optional.of(integer) : Optional.empty();
    }

    private static Optional<Expression> substituteBeFloatingCasts(Expression expr,
            Optional<ExpressionRewriteContext> context, Map<Expression, Optional<Literal>> known) {
        if (expr instanceof Cast && ((Cast) expr).requiresBeDecimalCast()) {
            Cast cast = (Cast) expr;
            Optional<Literal> input = checkConstantExpr(cast.child(), context, known, false);
            if (!input.isPresent() && cast.child() instanceof Cast
                    && cast.child().getDataType().isDecimalV3Type()
                    && (cast.child().child(0) instanceof IntegerLikeLiteral
                    || cast.child().child(0) instanceof DecimalV3Literal)) {
                // A filter's typed numeric bound is a native FE cast, before the outer BE floating cast.
                Expression foldedInput = FoldConstantRuleOnFE.evaluateWithoutContext(cast.child());
                if (foldedInput instanceof DecimalV3Literal) {
                    input = Optional.of((DecimalV3Literal) foldedInput);
                }
            }
            if (!cast.getDataType().isFloatLikeType() || !input.isPresent()
                    || !(input.get() instanceof DecimalV3Literal)) {
                return Optional.empty();
            }
            return cast.getBeFloatingValue((DecimalV3Literal) input.get())
                    .map(value -> cast.getDataType().isFloatType()
                            ? new FloatLiteral(value.floatValue()) : new DoubleLiteral(value));
        }
        if (expr instanceof Literal) {
            return Optional.of(expr);
        }
        // Unsupported wrappers can differ on FE and BE even when their decimal inputs are known.
        if (!isSupportedBeFloatingWrapper(expr)
                && !(expr instanceof Cast && expr.getDataType().isFloatLikeType())
                && !(expr instanceof ComparisonPredicate || expr instanceof InPredicate || expr instanceof And
                        || expr instanceof Or || expr instanceof Not || expr instanceof IsNull
                        || expr instanceof Sign)) {
            return Optional.empty();
        }
        ImmutableList.Builder<Expression> children = ImmutableList.builderWithExpectedSize(expr.arity());
        for (Expression child : expr.children()) {
            Optional<Expression> replaced = substituteBeFloatingCasts(child, context, known);
            if (!replaced.isPresent()) {
                return Optional.empty();
            }
            children.add(replaced.get());
        }
        return Optional.of(expr.withChildren(children.build()));
    }

    /**
     * Fold a constant function argument to the literal it evaluates to on FE, for a function that needs the
     * value of the argument before the rewrite phase folds it: to compute its signature in
     * prepareBeforeTypeCoercion, or to validate the value in checkLegalityBeforeTypeCoercion.
     * An argument that is not constant, or that FE cannot fold, is returned unchanged.
     */
    public static Expression foldConstantArgument(Expression argument) {
        if (argument instanceof Literal || !argument.isConstant()) {
            return argument;
        }
        Expression folded = FoldConstantRuleOnFE.evaluateWithoutContext(argument);
        return folded instanceof Literal ? folded : argument;
    }

    public static Optional<Literal> getLiteralAfterUnwrapNullable(Expression expr) {
        while (expr instanceof Nullable || expr instanceof NonNullable) {
            expr = expr.child(0);
        }
        return expr instanceof Literal ? Optional.of((Literal) expr) : Optional.empty();
    }

    /** analyze the unbound expression and fold it to literal */
    public static Literal analyzeAndFoldToLiteral(ConnectContext ctx, Expression expression) throws UserException {
        Scope scope = new Scope(new ArrayList<>());
        LogicalEmptyRelation plan = new LogicalEmptyRelation(
                ConnectContext.get().getStatementContext().getNextRelationId(),
                new ArrayList<>());
        CascadesContext cascadesContext = CascadesContext.initContext(ctx.getStatementContext(), plan,
                PhysicalProperties.ANY);
        ExpressionAnalyzer analyzer = new ExpressionAnalyzer(null, scope, cascadesContext, false, false);
        Expression boundExpr = UnboundSlotRewriter.INSTANCE.rewrite(expression, null);
        Expression analyzedExpr;
        try {
            analyzedExpr = analyzer.analyze(boundExpr, new ExpressionRewriteContext(cascadesContext));
        } catch (AnalysisException e) {
            throw new UserException(expression + " must be constant value");
        }
        ExpressionRewriteContext context = new ExpressionRewriteContext(cascadesContext);
        Expression foldExpression = FoldConstantRule.evaluate(analyzedExpr, context);
        if (foldExpression instanceof Literal) {
            return (Literal) foldExpression;
        } else {
            throw new UserException(expression + " must be constant value");
        }
    }

    /**
     * mergeList
     */
    public static List<Expression> mergeList(List<Expression> list1, List<Expression> list2) {
        ImmutableList.Builder<Expression> builder = ImmutableList.builder();
        for (Expression expression : list1) {
            if (expression != null) {
                builder.add(expression);
            }
        }
        for (Expression expression : list2) {
            if (expression != null) {
                builder.add(expression);
            }
        }
        return builder.build();
    }

    private static class UnboundSlotRewriter extends DefaultExpressionRewriter<Void> {
        public static final UnboundSlotRewriter INSTANCE = new UnboundSlotRewriter();

        public Expression rewrite(Expression e, Void ctx) {
            return e.accept(this, ctx);
        }

        @Override
        public Expression visitUnboundSlot(UnboundSlot unboundSlot, Void ctx) {
            // set exec_mem_limit=21G, '21G' will be parsed as unbound slot
            // we need to rewrite it to String Literal '21G'
            return new StringLiteral(unboundSlot.getName());
        }
    }

    /**
     * format a list of slots
     */
    public static String slotListShapeInfo(List<Slot> materializedSlots) {
        StringBuilder shapeBuilder = new StringBuilder();
        shapeBuilder.append("(");
        boolean isFirst = true;
        for (Slot slot : materializedSlots) {
            if (isFirst) {
                shapeBuilder.append(slot.shapeInfo());
                isFirst = false;
            } else {
                shapeBuilder.append(",").append(slot.shapeInfo());
            }
        }
        shapeBuilder.append(")");
        return shapeBuilder.toString();
    }

    /**
     * check whether the expression contains CaseWhen like type
     */
    public static boolean containsCaseWhenLikeType(Expression expression) {
        return expression.containsType(CaseWhen.class, If.class, NullIf.class, Nvl.class);
    }

    /**
     * get the results of each branch in CaseWhen like expression
     */
    public static Optional<List<Expression>> getCaseWhenLikeBranchResults(Expression expression) {
        if (expression instanceof CaseWhen) {
            CaseWhen caseWhen = (CaseWhen) expression;
            ImmutableList.Builder<Expression> builder = ImmutableList
                    .builderWithExpectedSize(caseWhen.getWhenClauses().size() + 1);
            for (WhenClause whenClause : caseWhen.getWhenClauses()) {
                builder.add(whenClause.getResult());
            }
            builder.add(caseWhen.getDefaultValue().orElse(new NullLiteral(caseWhen.getDataType())));
            return Optional.of(builder.build());
        } else if (expression instanceof If) {
            If ifExpr = (If) expression;
            return Optional.of(ImmutableList.of(ifExpr.getTrueValue(), ifExpr.getFalseValue()));
        } else if (expression instanceof NullIf) {
            NullIf nullIf = (NullIf) expression;
            return Optional.of(ImmutableList.of(new NullLiteral(nullIf.getDataType()), nullIf.left()));
        } else if (expression instanceof Nvl) {
            Nvl nvl = (Nvl) expression;
            return Optional.of(ImmutableList.of(nvl.left(), nvl.right()));
        } else {
            return Optional.empty();
        }
    }

    /**
     * has aggregate function, exclude the window function
     */
    public static boolean hasNonWindowAggregateFunction(Collection<? extends Expression> expressions) {
        for (Expression expression : expressions) {
            if (hasNonWindowAggregateFunction(expression)) {
                return true;
            }
        }
        return false;
    }

    /**
     * has aggregate function, exclude the window function
     */
    public static boolean hasNonWindowAggregateFunction(Expression expression) {
        return expression.accept(ExpressionVisitors.CONTAINS_AGGREGATE_CHECKER, null);
    }

    /**
     * check if the expressions contain a volatile expression which exists multiple times
     */
    public static boolean containVolatileExpressionExistMultiple(Collection<? extends Expression> expressions) {
        Set<Expression> counterSet = Sets.newHashSet();
        for (Expression expression : expressions) {
            if (expression.anyMatch(
                    expr -> ((Expression) expr).isVolatile() && !counterSet.add((Expression) expr))) {
                return true;
            }
        }
        return false;
    }

    /**
     * convert unnest to explode_* functions
     * because we have import java.util.function.Function, so use full-qualified package name here
     */
    public static org.apache.doris.nereids.trees.expressions.functions.Function convertUnnest(Unnest unnest) {
        DataType dataType = unnest.child(0).getDataType();
        List<Expression> args = unnest.getArguments();
        if (args.isEmpty()) {
            throw new AnalysisException("UNNEST function's arguments can not be empty");
        }
        if (dataType.isArrayType()) {
            Expression[] others = args.subList(1, args.size()).toArray(new Expression[0]);
            return unnest.isOuter()
                    ? unnest.needOrdinality() ? new PosExplodeOuter(args.get(0), others)
                            : new ExplodeOuter(args.get(0), others)
                    : unnest.needOrdinality() ? new PosExplode(args.get(0), others) : new Explode(args.get(0), others);
        } else {
            if (unnest.needOrdinality()) {
                throw new AnalysisException(String.format("only ARRAY support WITH ORDINALITY,"
                        + " but argument's type is %s", dataType));
            }
            if (dataType.isMapType()) {
                return unnest.isOuter() ? new ExplodeMapOuter(args.get(0)) : new ExplodeMap(args.get(0));
            } else if (dataType.isBitmapType()) {
                return unnest.isOuter() ? new ExplodeBitmapOuter(args.get(0)) : new ExplodeBitmap(args.get(0));
            } else {
                throw new AnalysisException(String.format("UNNEST function doesn't support %s argument type, "
                        + "please try to use lateral view and explode_* function set instead", dataType.toSql()));
            }
        }
    }
}
